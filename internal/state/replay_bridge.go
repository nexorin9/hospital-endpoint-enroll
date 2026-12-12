package state

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// replay_bridge.go — T20 的便捷读取 API。
//
// 同包的 replay.go 已经实现了完整的回放/修复引擎（Replay 返回 4 个值，
// 另有 Repair）。本文件不改动它，只是在其上加一层团队接口约定的封装：
//   - ReplayedState 把结果收进一个结构体；
//   - ReplayState 兼容 storage.Store 与 *sql.DB；
//   - DetectDrift 提供只读的布尔判定。
//
// 底层语义完全复用 replay.go：事件链推导状态、心跳推进恢复路径、漂移时写
// drift_event。这里没有任何新的状态推导逻辑，避免两份实现解释同一条事件链。

// ReplayedState 是一次回放的结论。
type ReplayedState struct {
	State       EndpointState // 事件链推导出的状态
	Reason      string        // 漂移说明；一致时为空串
	LastEventID int64         // 参与回放的最后一条 config_event id，无事件为 0
	Drift       bool          // registry.current_state 与推导状态是否不一致
}

// ReplayDB 是回放封装接受的最小数据库能力。*sql.DB 与 storage.Store 均满足。
type ReplayDB interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// ReplayState 以结构体形式返回回放结论。底层 Replay 只接受 *sql.DB，
// 这里在入口处做一次适配，让调用方可以直接传 storage.Store。
func ReplayState(ctx context.Context, db ReplayDB, endpointID string) (ReplayedState, error) {
	raw, err := rawReplayDB(db)
	if err != nil {
		return ReplayedState{}, err
	}
	st, reason, lastID, err := Replay(ctx, raw, endpointID)
	if err != nil {
		return ReplayedState{}, err
	}
	return ReplayedState{
		State:       st,
		Reason:      reason,
		LastEventID: lastID,
		Drift:       reason != "",
	}, nil
}

// DetectDrift 只回答「有没有漂移」，适合面板轮询与巡检脚本。
func DetectDrift(ctx context.Context, db ReplayDB, endpointID string) (bool, error) {
	r, err := ReplayState(ctx, db, endpointID)
	if err != nil {
		return false, err
	}
	return r.Drift, nil
}

func rawReplayDB(db ReplayDB) (*sql.DB, error) {
	switch v := db.(type) {
	case *sql.DB:
		if v == nil {
			return nil, errors.New("state: ReplayState: db is nil")
		}
		return v, nil
	case interface{ DB() *sql.DB }:
		raw := v.DB()
		if raw == nil {
			return nil, errors.New("state: ReplayState: store.DB() is nil")
		}
		return raw, nil
	default:
		return nil, fmt.Errorf("state: ReplayState: unsupported db type %T (need *sql.DB or store with DB() *sql.DB)", db)
	}
}
