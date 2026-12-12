// Package invariants 实现跨模块不变量检查器。
//
// 五个模块（pipeline / storage / state / configevent / heartbeat）各自都可以通过
// 自己的单测，但拼在一起才可能出现状态、事件链、版本三者互相矛盾的情况。本包
// 提供统一的只读检查入口 Check，逐条校验五条不变量，并把每条违规定位到具体的
// terminal_id 与 event_id：
//
//  1. event_chain_immutable 相邻事件 prev_yaml == 上一条 next_yaml（首条为 NULL）
//  2. state_consistency     endpoint_registry.current_state 与最后一条已生效事件
//     的 state_after 一致（允许心跳驱动的 connected→checking 不记事件的特例）
//  3. version_monotonic     endpoint_config_version 不回退（至少等于自动接入事件数）
//  4. transition_legal      每条事件 state_after 在合法枚举内且跃迁在矩阵内
//  5. ack_before_apply      ack_at 不晚于 applied_at（两者均为 NULL 时跳过）
//
// Check 是纯只读的：它不会自动修复任何数据，修复入口属于调用方（doctor / API）。
package invariants

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/Masterminds/semver/v3"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/state"
)

// 五条不变量的稳定标识。调用方（doctor / API / 报告）按此值分类，而不是解析中文描述。
const (
	RuleEventChainImmutable = "event_chain_immutable"
	RuleStateConsistency    = "state_consistency"
	RuleVersionMonotonic    = "version_monotonic"
	RuleTransitionLegal     = "transition_legal"
	RuleAckBeforeApply      = "ack_before_apply"
)

// autoEnrollOperator 与 pipeline.InitialOperator 保持一致。本地再定义一份是为了
// 让本包只依赖 state 这一叶子包，避免把 JSON Schema 校验器等重依赖拖进 doctor。
const autoEnrollOperator = "system:auto_enroll"

// Violation 是一条不变量违规。字段刻意使用 snake_case JSON tag，便于
// GET /api/v1/invariants 直接序列化成前端可读的结构。
//
// EventID 为 0 表示这是注册表级别的违规（例如版本号回退），此时 EventID 会
// 尽量填入参与判定的最后一条事件的 id，方便人工定位。
type Violation struct {
	TerminalID string `json:"terminal_id"`
	EventID    int64  `json:"event_id"`
	Expected   string `json:"expected"`
	Actual     string `json:"actual"`
	Rule       string `json:"rule"`
}

// Stats 记录一次 Check 扫描的数据规模，供 doctor 输出与规模边界测试记录行数。
type Stats struct {
	Endpoints  int `json:"endpoints"`
	Events     int `json:"events"`
	Heartbeats int `json:"heartbeats"`
}

// eventRow 是 endpoint_config_event 的一行，时间列保持 SQL 的可空语义。
type eventRow struct {
	ID         int64
	PrevYAML   sql.NullString
	NextYAML   string
	Operator   string
	RequiresV  string
	AckAt      sql.NullTime
	AppliedAt  sql.NullTime
	StateAfter string
}

// endpointRow 是 endpoint_registry 的一行加上它的完整事件链。
type endpointRow struct {
	ID      string
	Version int
	State   string
	Events  []eventRow // 按 event_id ASC
}

// Check 对 db 做一次全量只读扫描，返回所有违规。
//
// 空库返回空 slice 与 nil error。数据库错误（表缺失、驱动异常）以 error 返回，
// 与「检查出违规」严格区分：前者是检查器自身无法工作，后者才是业务数据有问题。
func Check(db *sql.DB) ([]Violation, error) {
	violations, _, err := CheckWithStats(context.Background(), db)
	return violations, err
}

// CheckWithStats 与 Check 相同，但额外返回扫描到的行数统计。
func CheckWithStats(ctx context.Context, db *sql.DB) ([]Violation, Stats, error) {
	var stats Stats
	if db == nil {
		return nil, stats, errors.New("invariants: db is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, stats, err
	}

	endpoints, err := loadEndpoints(ctx, db, &stats)
	if err != nil {
		return nil, stats, err
	}

	violations := make([]Violation, 0)
	for _, ep := range endpoints {
		if err := ctx.Err(); err != nil {
			return nil, stats, err
		}
		violations = append(violations, checkChainImmutable(ep)...)
		violations = append(violations, checkStateConsistency(ctx, db, ep)...)
		violations = append(violations, checkVersionMonotonic(ep)...)
		violations = append(violations, checkTransitionsLegal(ep)...)
		violations = append(violations, checkAckBeforeApply(ep)...)
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM heartbeat_log`).Scan(&stats.Heartbeats); err != nil {
		return nil, stats, fmt.Errorf("invariants: count heartbeat_log: %w", err)
	}
	return violations, stats, nil
}

// loadEndpoints 一次性读入所有注册表行，再按 endpoint_id 载入各自事件链。
// 事件按 event_id ASC 读取，AUTOINCREMENT 是链的唯一规范顺序。
func loadEndpoints(ctx context.Context, db *sql.DB, stats *Stats) ([]endpointRow, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT endpoint_id, endpoint_config_version, current_state
		   FROM endpoint_registry ORDER BY endpoint_id`)
	if err != nil {
		return nil, fmt.Errorf("invariants: query endpoint_registry: %w", err)
	}
	var endpoints []endpointRow
	for rows.Next() {
		var ep endpointRow
		if err := rows.Scan(&ep.ID, &ep.Version, &ep.State); err != nil {
			rows.Close()
			return nil, fmt.Errorf("invariants: scan endpoint_registry: %w", err)
		}
		endpoints = append(endpoints, ep)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("invariants: iterate endpoint_registry: %w", err)
	}
	rows.Close()
	stats.Endpoints = len(endpoints)

	for i := range endpoints {
		evs, err := loadEvents(ctx, db, endpoints[i].ID)
		if err != nil {
			return nil, err
		}
		endpoints[i].Events = evs
		stats.Events += len(evs)
	}
	return endpoints, nil
}

func loadEvents(ctx context.Context, db *sql.DB, endpointID string) ([]eventRow, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT event_id, prev_yaml, next_yaml, operator, requires_v, ack_at, applied_at, state_after
		   FROM endpoint_config_event WHERE endpoint_id = ? ORDER BY event_id ASC`, endpointID)
	if err != nil {
		return nil, fmt.Errorf("invariants: query config_event (%s): %w", endpointID, err)
	}
	defer rows.Close()

	var out []eventRow
	for rows.Next() {
		var e eventRow
		if err := rows.Scan(&e.ID, &e.PrevYAML, &e.NextYAML, &e.Operator, &e.RequiresV,
			&e.AckAt, &e.AppliedAt, &e.StateAfter); err != nil {
			return nil, fmt.Errorf("invariants: scan config_event (%s): %w", endpointID, err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("invariants: iterate config_event (%s): %w", endpointID, err)
	}
	return out, nil
}

// ① 事件链不可改写。首条事件 prev_yaml 必须是 NULL；其后的每一条都必须
// 逐字节等于上一条的 next_yaml。NULL 与空字符串是两种不同状态，不可混用。
func checkChainImmutable(ep endpointRow) []Violation {
	var out []Violation
	for i, e := range ep.Events {
		if i == 0 {
			if e.PrevYAML.Valid {
				out = append(out, Violation{
					TerminalID: ep.ID, EventID: e.ID,
					Expected: "<NULL>", Actual: e.PrevYAML.String, Rule: RuleEventChainImmutable,
				})
			}
			continue
		}
		prev := ep.Events[i-1]
		if prev.NextYAML != e.PrevYAML.String || !e.PrevYAML.Valid {
			out = append(out, Violation{
				TerminalID: ep.ID, EventID: e.ID,
				Expected: prev.NextYAML, Actual: nullableString(e.PrevYAML), Rule: RuleEventChainImmutable,
			})
		}
	}
	return out
}

// ② 状态守恒。基准状态 = 最后一条事件的 state_after（无事件时为 pending）。
//
// 例外：心跳看门狗的 connected→checking 是唯一一个刻意不写配置事件的状态迁移
// （见 heartbeat/watcher.go 的 ToChecking）。当基准为 connected、当前为 checking、
// 且存在晚于最后 applied_at 的 unreachable 心跳时，认为这是合法的心跳推进。
func checkStateConsistency(ctx context.Context, db *sql.DB, ep endpointRow) []Violation {
	expected := "pending"
	var eventID int64
	var appliedAt string
	if n := len(ep.Events); n > 0 {
		last := ep.Events[n-1]
		expected = last.StateAfter
		eventID = last.ID
		if last.AppliedAt.Valid {
			appliedAt = last.AppliedAt.Time.UTC().Format("2006-01-02T15:04:05.000Z")
		}
	}
	if ep.State == expected {
		return nil
	}
	if ep.State == string(state.StateChecking) && expected == string(state.StateConnected) &&
		hasUnreachableHeartbeat(ctx, db, ep.ID, appliedAt) {
		return nil
	}
	return []Violation{{
		TerminalID: ep.ID, EventID: eventID,
		Expected: expected, Actual: ep.State, Rule: RuleStateConsistency,
	}}
}

func hasUnreachableHeartbeat(ctx context.Context, db *sql.DB, endpointID, appliedAt string) bool {
	q := `SELECT 1 FROM heartbeat_log
	      WHERE endpoint_id = ? AND bastion_status = 'unreachable'`
	args := []any{endpointID}
	if appliedAt != "" {
		q += ` AND received_at > ?`
		args = append(args, appliedAt)
	}
	q += ` LIMIT 1`
	var one int
	err := db.QueryRowContext(ctx, q, args...).Scan(&one)
	return err == nil
}

// ③ 版本单调不回退。每次 pipeline.WriteEndpointManifest 都会 bump 一次版本并
// 追加一条 system:auto_enroll 事件，因此当前版本至少应等于自动接入事件数。
// 版本「回退」表现为注册表版本小于链中已发生的接入次数。
func checkVersionMonotonic(ep endpointRow) []Violation {
	enrolls := 0
	var lastID int64
	var out []Violation
	for i, e := range ep.Events {
		if e.Operator == autoEnrollOperator {
			enrolls++
		}
		lastID = e.ID
		// 配置 schema 版本沿链不得回退。不可解析的历史值跳过，避免误报。
		if i > 0 {
			from, fromErr := semver.NewVersion(ep.Events[i-1].RequiresV)
			to, toErr := semver.NewVersion(e.RequiresV)
			if fromErr == nil && toErr == nil && to.LessThan(from) {
				out = append(out, Violation{
					TerminalID: ep.ID, EventID: e.ID,
					Expected: ">=" + ep.Events[i-1].RequiresV, Actual: e.RequiresV,
					Rule: RuleVersionMonotonic,
				})
			}
		}
	}
	if ep.Version < enrolls || ep.Version < 1 {
		out = append(out, Violation{
			TerminalID: ep.ID, EventID: lastID,
			Expected: fmt.Sprintf(">= %d", enrolls), Actual: fmt.Sprintf("%d", ep.Version),
			Rule: RuleVersionMonotonic,
		})
	}
	return out
}

// ④ 每条事件的 state_after 必须在合法枚举内，且相对前一条事件的跃迁必须在
// 状态机矩阵内。首条事件从初始态 pending 起算；pending→pending 是无操作，合法。
func checkTransitionsLegal(ep endpointRow) []Violation {
	var out []Violation
	from := string(state.StatePending)
	fromValid := true
	for _, e := range ep.Events {
		to := e.StateAfter
		if !state.EndpointState(to).Valid() {
			out = append(out, Violation{
				TerminalID: ep.ID, EventID: e.ID,
				Expected: "one of " + strings.Join(stateStrings(), "|"), Actual: to, Rule: RuleTransitionLegal,
			})
			fromValid = false
			continue
		}
		if fromValid && !state.CanTransition(state.EndpointState(from), state.EndpointState(to)) && !isRollback(e.Operator) {
			out = append(out, Violation{
				TerminalID: ep.ID, EventID: e.ID,
				Expected: "legal transition from " + from, Actual: from + "->" + to, Rule: RuleTransitionLegal,
			})
		}
		from, fromValid = to, true
	}
	return out
}

// ⑤ ack_at 早于（或等于）applied_at。任一为 NULL 时该条事件不适用此规则。
func checkAckBeforeApply(ep endpointRow) []Violation {
	var out []Violation
	for _, e := range ep.Events {
		if !e.AckAt.Valid || !e.AppliedAt.Valid {
			continue
		}
		if e.AckAt.Time.After(e.AppliedAt.Time) {
			out = append(out, Violation{
				TerminalID: ep.ID, EventID: e.ID,
				Expected: "ack_at <= applied_at",
				Actual: fmt.Sprintf("ack_at=%s applied_at=%s",
					e.AckAt.Time.UTC().Format("2006-01-02T15:04:05Z"),
					e.AppliedAt.Time.UTC().Format("2006-01-02T15:04:05Z")),
				Rule: RuleAckBeforeApply,
			})
		}
	}
	return out
}

// isRollback 识别系统回滚事件。回滚的目的就是把配置恢复到旧版本，因此它
// 不受「只能向前跃迁」约束（operator 形如 system:rollback 或 system:rollback:<人>）。
func isRollback(operator string) bool {
	return operator == "system:rollback" || strings.HasPrefix(operator, "system:rollback:")
}

func nullableString(ns sql.NullString) string {
	if !ns.Valid {
		return "<NULL>"
	}
	return ns.String
}

func stateStrings() []string {
	out := make([]string, 0, len(state.AllEndpointStates))
	for _, s := range state.AllEndpointStates {
		out = append(out, string(s))
	}
	return out
}
