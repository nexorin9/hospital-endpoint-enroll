// Package state — T20 状态回放与漂移检测。
//
// 现场问题：「面板显示的 current_state 和 endpoint_registry 里实际的配置历史
// 对不上」。本文件从 append-only 的 endpoint_config_event 链（按 event_id 顺序）
// 取每个 state_after，再用 heartbeat_log 里晚于最后一个配置事件的心跳推进
// 恢复路径，重建出「应当由事件链推导出的状态」；然后与 endpoint_registry.
// current_state 比对，不一致就是漂移。
//
// 关键约束：
//   - Replay 只读状态 + 写 drift_event，绝不自动修正 current_state。
//   - 只有显式调用 Repair 才写回，且写回前重新计算一遍做二次确认。
package state

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

// EnsureSchema 幂等创建漂移事件表。生产路径上 storage.Migrate 已经建过这张表，
// 这里保留 CREATE TABLE IF NOT EXISTS 是为了让 Replay 在裸 *sql.DB 上同样可用
// （例如单测里直接 sql.Open），与 schema.sql 的列定义保持一致。
func EnsureSchema(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errors.New("state: EnsureSchema: db is nil")
	}
	_, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS drift_event (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		endpoint_id TEXT NOT NULL,
		expected TEXT NOT NULL,
		actual TEXT NOT NULL,
		last_event_id INTEGER,
		detail_json TEXT,
		created_at DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
	)`)
	if err != nil {
		return fmt.Errorf("state: EnsureSchema: drift_event: %w", err)
	}
	return nil
}

// replaySnapshot 是一次回放的只读结果。拆出来是为了让 Repair 能做「二次确认」
// 而不重复写 drift_event（Replay 会在检出漂移时写一行）。
type replaySnapshot struct {
	state       EndpointState
	lastEventID int64
	current     string
	heartbeats  int
	lastApplied string
}

// Replay 从事件链重建 endpoint 的应有状态，并与 endpoint_registry.current_state
// 比对。
//
// 返回值：
//   - replayedState：由 config_event + heartbeat_log 推导出的状态
//   - driftReason：空串表示一致；非空表示检出漂移，含具体预期/实际值
//   - lastEventID：参与回放的最后一个 config_event 的 event_id（无事件为 0）
//   - err：DB 错误或 endpoint 不存在
//
// 回放规则：
//  1. 无 config_event → 初始态 pending，lastEventID=0。
//  2. 有 config_event → 取 event_id 最大的那行 state_after 作为基准。
//  3. 取所有 received_at 晚于最后一条事件 applied_at 的心跳，按状态机恢复路径
//     逐条推进：disconnected → checking → connected（每次心跳推进一格，
//     connected / pending / disabled 不再变化）。applied_at 为 NULL 时视为
//     「无时间下界」，所有心跳参与回放。
//  4. 与 registry.current_state 比对，不一致写 drift_event 并返回漂移原因。
func Replay(ctx context.Context, db *sql.DB, endpointID string) (replayedState EndpointState, driftReason string, lastEventID int64, err error) {
	if db == nil {
		return "", "", 0, errors.New("state: Replay: db is nil")
	}
	if err := EnsureSchema(ctx, db); err != nil {
		return "", "", 0, err
	}

	snap, err := computeReplay(ctx, db, endpointID)
	if err != nil {
		return "", "", 0, err
	}
	if snap.current == string(snap.state) {
		return snap.state, "", snap.lastEventID, nil
	}

	reason := fmt.Sprintf("state drift: registry current_state=%q but replayed=%q from last_event_id=%d (last config state_after=%q, %d post-event heartbeat(s))",
		snap.current, string(snap.state), snap.lastEventID, string(snap.state), snap.heartbeats)

	detail := map[string]any{
		"expected":        string(snap.state),
		"actual":          snap.current,
		"last_event_id":   snap.lastEventID,
		"heartbeats":      snap.heartbeats,
		"last_applied_at": snap.lastApplied,
	}
	writeDriftEvent(ctx, db, endpointID, detail)
	return snap.state, reason, snap.lastEventID, nil
}

// Repair 把检测到漂移的 endpoint 写回到回放出的状态。
//
// 这是 T20 里唯一的修正入口——Replay 永不自动写回。写回前会再跑一次
// computeReplay 做二次确认：若两次计算得到的状态、registry 现值或
// lastEventID 有任何变化（并发修复或新事件到达），放弃本次写回并报错，
// 让调用方重新执行 Replay 观察最新情况。disabled 是终态 sink，触发器的
// 存在也拒绝复活，因此这里直接拒绝修正 disabled 端点。
//
// 成功写回后追加一行 drift_event，detail_json 里带 repaired=true 作为修复审计。
func Repair(ctx context.Context, db *sql.DB, endpointID string) (EndpointState, error) {
	if db == nil {
		return "", errors.New("state: Repair: db is nil")
	}
	if err := EnsureSchema(ctx, db); err != nil {
		return "", err
	}

	first, err := computeReplay(ctx, db, endpointID)
	if err != nil {
		return "", err
	}
	if first.current == string(first.state) {
		// 无漂移：不写回，也不写修复审计。
		return first.state, nil
	}

	// 写回前二次确认。
	second, err := computeReplay(ctx, db, endpointID)
	if err != nil {
		return "", err
	}
	if second.state != first.state || second.current != first.current || second.lastEventID != first.lastEventID {
		return second.state, fmt.Errorf("state: Repair: drift changed during confirm (state %s→%s, actual %s→%s, lastEvent %d→%d); aborting write-back",
			first.state, second.state, first.current, second.current, first.lastEventID, second.lastEventID)
	}
	if second.current == string(StateDisabled) {
		return second.state, fmt.Errorf("state: Repair: refusing to revive disabled endpoint %s", endpointID)
	}

	res, err := db.ExecContext(ctx, `UPDATE endpoint_registry
		SET current_state = ?, updated_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')
		WHERE endpoint_id = ? AND current_state = ?`,
		string(second.state), endpointID, second.current)
	if err != nil {
		return "", fmt.Errorf("state: Repair: write-back: %w", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return "", fmt.Errorf("state: Repair: write-back affected %d rows (expected 1)", n)
	}

	detail := map[string]any{
		"expected":        string(second.state),
		"actual":          second.current,
		"last_event_id":   second.lastEventID,
		"heartbeats":      second.heartbeats,
		"last_applied_at": second.lastApplied,
		"repaired":        true,
	}
	writeDriftEvent(ctx, db, endpointID, detail)
	return second.state, nil
}

// computeReplay 是纯只读的回放核心：事件链 → 心跳推进 → registry 现值。
func computeReplay(ctx context.Context, db *sql.DB, endpointID string) (replaySnapshot, error) {
	snap := replaySnapshot{state: StatePending}

	rows, err := db.QueryContext(ctx, `SELECT event_id, state_after, applied_at
		FROM endpoint_config_event WHERE endpoint_id = ? ORDER BY event_id ASC`, endpointID)
	if err != nil {
		return snap, fmt.Errorf("state: Replay: query config_event: %w", err)
	}
	for rows.Next() {
		var eventID int64
		var stateAfter string
		var applied sql.NullString
		if err := rows.Scan(&eventID, &stateAfter, &applied); err != nil {
			rows.Close()
			return snap, fmt.Errorf("state: Replay: scan config_event: %w", err)
		}
		if !EndpointState(stateAfter).Valid() {
			rows.Close()
			return snap, fmt.Errorf("state: Replay: event %d has invalid state_after=%q", eventID, stateAfter)
		}
		snap.state = EndpointState(stateAfter)
		snap.lastEventID = eventID
		if applied.Valid {
			snap.lastApplied = applied.String
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return snap, fmt.Errorf("state: Replay: iterate config_event: %w", err)
	}
	rows.Close()

	// 心跳只补「最后一条配置事件之后」到达的那些。这样一条历史心跳不会
	// 把已经由后续事件改写的状态又拉回 connected。
	hbQuery := `SELECT received_at FROM heartbeat_log WHERE endpoint_id = ?`
	args := []any{endpointID}
	if snap.lastApplied != "" {
		hbQuery += ` AND received_at > ?`
		args = append(args, snap.lastApplied)
	}
	hbQuery += ` ORDER BY id ASC`

	hbRows, err := db.QueryContext(ctx, hbQuery, args...)
	if err != nil {
		return snap, fmt.Errorf("state: Replay: query heartbeat_log: %w", err)
	}
	for hbRows.Next() {
		var received string
		if err := hbRows.Scan(&received); err != nil {
			hbRows.Close()
			return snap, fmt.Errorf("state: Replay: scan heartbeat_log: %w", err)
		}
		snap.heartbeats++
		// 恢复路径每心跳推进一格，与 transition.go 的 heartbeat_arrived
		// 语义一致：disconnected → checking → connected。
		switch snap.state {
		case StateDisconnected:
			snap.state = StateChecking
		case StateChecking:
			snap.state = StateConnected
		}
	}
	if err := hbRows.Err(); err != nil {
		hbRows.Close()
		return snap, fmt.Errorf("state: Replay: iterate heartbeat_log: %w", err)
	}
	hbRows.Close()

	if err := db.QueryRowContext(ctx,
		`SELECT current_state FROM endpoint_registry WHERE endpoint_id = ?`, endpointID,
	).Scan(&snap.current); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return snap, fmt.Errorf("state: Replay: endpoint %s not registered", endpointID)
		}
		return snap, fmt.Errorf("state: Replay: query registry: %w", err)
	}
	return snap, nil
}

func writeDriftEvent(ctx context.Context, db *sql.DB, endpointID string, detail map[string]any) {
	blob, err := json.Marshal(detail)
	if err != nil {
		blob = []byte(fmt.Sprintf("%v", detail))
	}
	_, _ = db.ExecContext(ctx, `INSERT INTO drift_event
		(endpoint_id, expected, actual, last_event_id, detail_json)
		VALUES (?, ?, ?, ?, ?)`,
		endpointID, detail["expected"], detail["actual"], detail["last_event_id"], string(blob))
}

// DriftDetail 是 drift_event.detail_json 的解码结构，供面板 / CLI 展示。
type DriftDetail struct {
	Expected    string `json:"expected"`
	Actual      string `json:"actual"`
	LastEventID int64  `json:"last_event_id"`
	Heartbeats  int    `json:"heartbeats"`
	LastApplied string `json:"last_applied_at"`
	Repaired    bool   `json:"repaired,omitempty"`
}

// ParseDriftDetail 解码一行漂移详情。
func ParseDriftDetail(blob string) (DriftDetail, error) {
	var d DriftDetail
	err := json.Unmarshal([]byte(blob), &d)
	return d, err
}
