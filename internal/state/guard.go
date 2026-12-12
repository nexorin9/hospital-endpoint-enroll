// Package state —— T19：并发跃迁守卫（CAS）与状态回写节流。
//
// machine.go 里的 StateMachine 是进程内、单线程的对象：它保证「非法跃迁不改
// Current」，但保护不了数据库里那一行的并发更新。两个 watcher goroutine 同时
// 读到 connected、同时判定可以转 checking 时，后写者会把先写者那份
// endpoint_config_event 对应不上的状态覆盖掉，审计链就此分叉。
//
// Guard 把「先读再写」换成一次带条件的 UPDATE（compare-and-swap）：
//
//	UPDATE ... WHERE current_state = 期望值 AND endpoint_config_version = 期望版本
//
// SQLite 对单条 UPDATE 是原子的，RowsAffected=0 就说明有人抢先改了，调用方
// 必须重读后重试，而不是把别人的状态当成自己的 successes。
package state

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// DB 是 Guard 需要的最小数据库能力。*sql.DB、*sql.Tx、storage.Store 都满足
// 这个接口，所以调用方可以直接把生产 store 或测试里的 sql.DB 传进来。
type DB interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Guard 是单个 endpoint 的状态写入守卫。它不持有可变状态；并发安全由底层
// SQLite 的单写者连接与 CAS 条件共同提供。
type Guard struct {
	Store DB
}

// ErrCASConflict 表示 CAS 条件不成立：期望的 (current_state,
// endpoint_config_version) 已被另一个写入者改变，或该 endpoint 根本不存在。
// 调用方应重读 registry 后用新的期望值重试。
var ErrCASConflict = errors.New("state: CAS conflict: state or config version changed concurrently")

// ErrIllegalTransition 是 state.ErrInvalidTransition 的别名，方便调用方在
// 守卫层用 errors.Is 区分「非法跃迁」与「并发冲突」两种失败。
// 它指向同一个 sentinel，不是新错误类型。
var ErrIllegalTransition = ErrInvalidTransition

// txBeginner 是可选能力：底层是 *sql.DB 时用真实事务把 CAS 更新与审计写入
// 包在一起；底层是不支持 BeginTx 的 store（如 storage.Store）时退化为单条
// 原子 UPDATE，语义不变。
type txBeginner interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// runInTx 在可用的情况下把 fn 包进事务，否则直接执行 fn。
func (g *Guard) runInTx(ctx context.Context, fn func(DB) error) error {
	if g == nil || g.Store == nil {
		return errors.New("state: Guard: store is nil")
	}
	if bt, ok := g.Store.(txBeginner); ok {
		tx, err := bt.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("state: Guard: BeginTx: %w", err)
		}
		defer tx.Rollback() // Commit 之后是 no-op
		if err := fn(tx); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("state: Guard: Commit: %w", err)
		}
		return nil
	}
	return fn(g.Store)
}

// Transition 尝试把 endpointID 从 expectFrom 以 expectVersion 版本跃迁到 to。
//
// 失败模式：
//   - expectFrom / to 非法          → ErrUnknownState
//   - (expectFrom,to) 不在跃迁矩阵里 → ErrIllegalTransition，并写 audit_log；
//     数据库状态绝不被静默改写
//   - DB 中 (state,version) 与期望不符 → ErrCASConflict
//
// 自跃迁（expectFrom == to）按 machine.go 的 no-op 约定处理：只校验 CAS 条件，
// 不写库、不递增 endpoint_config_version。
func (g *Guard) Transition(ctx context.Context, endpointID string, expectFrom EndpointState, expectVersion int, to EndpointState, reason string) error {
	if !expectFrom.Valid() {
		return fmt.Errorf("%w: from=%q", ErrUnknownState, string(expectFrom))
	}
	if !to.Valid() {
		return fmt.Errorf("%w: to=%q", ErrUnknownState, string(to))
	}
	// illegalErr 在事务内赋值、事务提交后返回：审计行必须随事务一起提交，
	// 若直接返回错误会让 runInTx 回滚，把审计行一起丢掉。
	var illegalErr error
	runErr := g.runInTx(ctx, func(db DB) error {
		// 1) CAS 优先。若调用方拿的是过期快照，即使 (expectFrom,to) 这对组合
		//    本身非法，也应先报冲突：请求基于的前提已被别人改写，此时记一条
		//    「非法跃迁」审计会误导排查方向。
		var curState string
		var curVersion int
		if err := db.QueryRowContext(ctx, `
			SELECT current_state, endpoint_config_version
			FROM endpoint_registry
			WHERE endpoint_id = ?`, endpointID).Scan(&curState, &curVersion); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: endpoint=%s expectFrom=%s expectVersion=%d",
					ErrCASConflict, endpointID, expectFrom, expectVersion)
			}
			return fmt.Errorf("state: Guard.Transition: read registry: %w", err)
		}
		if curState != string(expectFrom) || curVersion != expectVersion {
			return fmt.Errorf("%w: endpoint=%s expect=(%s,%d) actual=(%s,%d)",
				ErrCASConflict, endpointID, expectFrom, expectVersion, curState, curVersion)
		}

		// 2) 几何合法性 —— 前提已确认，非法请求写结构化审计且状态不变。
		if !CanTransition(expectFrom, to) {
			if err := g.auditIllegal(ctx, db, endpointID, reason, expectFrom, to); err != nil {
				return fmt.Errorf("state: Guard.Transition: audit: %w", err)
			}
			illegalErr = fmt.Errorf("%w: from=%q to=%q reason=%q",
				ErrIllegalTransition, expectFrom, to, reason)
			return nil // 提交事务以保留审计行；本分支没有改任何状态。
		}

		// 3) 自跃迁 no-op：只校验 CAS 条件，不写库、不递增版本。
		if expectFrom == to {
			return nil
		}

		// 4) 真正的 CAS 更新，WHERE 再比较一次作为数据库层最后防线。
		res, err := db.ExecContext(ctx, `
			UPDATE endpoint_registry
			SET current_state = ?,
			    updated_at = ?,
			    endpoint_config_version = endpoint_config_version + 1
			WHERE endpoint_id = ?
			  AND current_state = ?
			  AND endpoint_config_version = ?`,
			string(to), time.Now().UTC().Format(time.RFC3339Nano),
			endpointID, string(expectFrom), expectVersion)
		if err != nil {
			return fmt.Errorf("state: Guard.Transition: CAS update: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("state: Guard.Transition: RowsAffected: %w", err)
		}
		if n == 0 {
			return fmt.Errorf("%w: endpoint=%s expectFrom=%s expectVersion=%d to=%s",
				ErrCASConflict, endpointID, expectFrom, expectVersion, to)
		}
		return nil
	})
	if runErr != nil {
		return runErr
	}
	return illegalErr
}

// audit 写一行审计日志，记录「谁被拒绝、为什么」。
func (g *Guard) audit(ctx context.Context, endpointID, action, reason, detail string) error {
	if g == nil || g.Store == nil {
		return errors.New("state: Guard: store is nil")
	}
	payload, err := json.Marshal(map[string]string{
		"endpoint_id": endpointID,
		"action":      action,
		"reason":      reason,
		"detail":      detail,
	})
	if err != nil {
		return err
	}
	_, err = g.Store.ExecContext(ctx, `
		INSERT INTO audit_log(endpoint_id, component, action, detail_json)
		VALUES (?, ?, ?, ?)`, endpointID, "state.guard", action, string(payload))
	return err
}

// auditIllegal 写一行结构化非法跃迁审计，字段按任务要求固定为
// who / attempted_from / attempted_to / allowed_set / reason / action。
func (g *Guard) auditIllegal(ctx context.Context, exec DB, endpointID, reason string, from, to EndpointState) error {
	if exec == nil {
		return errors.New("state: Guard: audit exec is nil")
	}
	payload, err := json.Marshal(map[string]any{
		"who":            "system:state_guard",
		"action":         "illegal_transition",
		"attempted_from": string(from),
		"attempted_to":   string(to),
		"allowed_set":    allowedNext(from),
		"reason":         reason,
		"detail":         fmt.Sprintf("from=%q to=%q", from, to),
	})
	if err != nil {
		return err
	}
	_, err = exec.ExecContext(ctx, `
		INSERT INTO audit_log(endpoint_id, component, action, detail_json)
		VALUES (?, ?, ?, ?)`, endpointID, "state.guard", "illegal_transition", string(payload))
	return err
}

// allowedNext 返回 from 在几何矩阵里可达的下一状态集合，供审计 allowed_set 使用。
func allowedNext(from EndpointState) []string {
	dests := (&StateMachine{Current: from}).AllowedNext()
	out := make([]string, 0, len(dests))
	for _, d := range dests {
		out = append(out, string(d))
	}
	return out
}

// Throttle 决定一次状态回写现在能不能落库。
//
// 语义：
//   - 首次调用（无记录）→ write=true，建立 last_write_at 基线；
//   - 距上次写入不足 minInterval → write=false，把 wantState 记进
//     pending_state 并置 pending_flush=1（合并这段窗口里的多次回写）；
//   - 间隔已到 → write=true，清空 pending 标记，把时间基线推进到当前时刻。
//     实际的状态写入由调用方在拿到 write=true 后执行（通常紧接着调用
//     Transition 走合法跃迁），Guard 不绕过跃迁矩阵直接改 current_state。
//
// 返回值 write=false 不代表失败，而是「这次不写、已排队」，调用方据此跳过
// 昂贵的堡垒机/MDM 回写。minInterval<=0 表示不节流，恒为 write=true。
func (g *Guard) Throttle(ctx context.Context, endpointID string, minInterval time.Duration, wantState EndpointState) (write bool, err error) {
	if g == nil || g.Store == nil {
		return false, errors.New("state: Guard: store is nil")
	}
	if endpointID == "" {
		return false, errors.New("state: Guard: endpoint_id is required")
	}
	if !wantState.Valid() {
		return false, fmt.Errorf("%w: wantState=%q", ErrUnknownState, string(wantState))
	}

	now := time.Now().UTC()
	var lastRaw, pendingRaw sql.NullString
	var flush int
	readErr := g.Store.QueryRowContext(ctx, `
		SELECT last_write_at, pending_state, pending_flush
		FROM state_write_throttle
		WHERE endpoint_id = ?`, endpointID).Scan(&lastRaw, &pendingRaw, &flush)

	allow := true
	newLast := now.Format(time.RFC3339Nano)
	var newPending any // nil → SQL NULL
	newFlush := 0
	if readErr == nil && lastRaw.Valid {
		if last, ok := parseDBTime(lastRaw.String); ok && minInterval > 0 && now.Sub(last) < minInterval {
			// 窗口内：保留原时间基线，让待写状态持续累积到窗口结束。
			allow = false
			newLast = lastRaw.String
			newPending = string(wantState)
			newFlush = 1
		}
	} else if readErr != nil && !errors.Is(readErr, sql.ErrNoRows) {
		return false, fmt.Errorf("state: Guard.Throttle: read: %w", readErr)
	}

	_, err = g.Store.ExecContext(ctx, `
		INSERT INTO state_write_throttle(endpoint_id, last_write_at, pending_state, pending_flush)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(endpoint_id) DO UPDATE SET
		    last_write_at = excluded.last_write_at,
		    pending_state = excluded.pending_state,
		    pending_flush = excluded.pending_flush`,
		endpointID, newLast, newPending, newFlush)
	if err != nil {
		return false, fmt.Errorf("state: Guard.Throttle: upsert: %w", err)
	}
	return allow, nil
}

// parseDBTime 兼容本仓库里出现过的几种 DATETIME 文本格式：应用层写入的
// RFC3339Nano、schema 默认值的 strftime('%Y-%m-%dT%H:%M:%fZ')，以及部分
// 老数据用的 SQLite "YYYY-MM-DD HH:MM:SS" 形式。认不出来的值当作「很久以前」，
// 让下一写正常放行，而不是把 endpoint 永久卡在节流窗口里。
func parseDBTime(raw string) (time.Time, bool) {
	for _, layout := range []string{
		time.RFC3339Nano,
		time.RFC3339,
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05",
	} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}
