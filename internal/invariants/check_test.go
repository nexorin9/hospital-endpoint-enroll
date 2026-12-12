package invariants

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
	_ "modernc.org/sqlite"
)

func newInvariantDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "invariants.db"))
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	if err := storage.Migrate(context.Background(), db); err != nil {
		t.Fatalf("storage.Migrate: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// endpointID 生成 64 位十六进制的确定性 endpoint_id。
func endpointID(n int) string {
	return hex.EncodeToString([]byte(fmt.Sprintf("endpoint-%04d", n)))
}

func insertEndpoint(t *testing.T, db *sql.DB, id string, version int, currentState string) {
	t.Helper()
	_, err := db.Exec(`INSERT INTO endpoint_registry
		(endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
		 endpoint_config_version, config_schema_version, current_state,
		 bastion_account, bastion_ref, mdm_ref)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		id, "serial-"+id[:8], "asset-"+id[:8], "self_service", `{}`,
		version, "1.0.0", currentState, "ops-account", "pending://bastion", "pending://mdm")
	if err != nil {
		t.Fatalf("insert endpoint %s: %v", id, err)
	}
}

func nullable(v *string) any {
	if v == nil {
		return nil
	}
	return *v
}

// insertEvent 直接写事件表。check.go 的 ① 不变量就是要检查 prev_yaml 是否被
// 改写，所以测试必须能绕过 appender 直接落一条「坏链」数据；event 表禁止 UPDATE
// 的触发器不影响 INSERT。
func insertEvent(t *testing.T, db *sql.DB, endpointID string,
	prev *string, next, operator, stateAfter string, ackAt, appliedAt *string) int64 {
	t.Helper()
	res, err := db.Exec(`INSERT INTO endpoint_config_event
		(endpoint_id, prev_yaml, next_yaml, operator, requires_v, ack_at, applied_at, state_after)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		endpointID, nullable(prev), next, operator, "1.0.0",
		nullable(ackAt), nullable(appliedAt), stateAfter)
	if err != nil {
		t.Fatalf("insert event for %s: %v", endpointID, err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("LastInsertId: %v", err)
	}
	return id
}

func findRule(vs []Violation, rule string) []Violation {
	var out []Violation
	for _, v := range vs {
		if v.Rule == rule {
			out = append(out, v)
		}
	}
	return out
}

func requireOne(t *testing.T, vs []Violation, rule, terminalID string, eventID int64) Violation {
	t.Helper()
	got := findRule(vs, rule)
	if len(got) != 1 {
		t.Fatalf("violations for rule %s = %d (%+v), want 1", rule, len(got), got)
	}
	v := got[0]
	if v.TerminalID != terminalID {
		t.Errorf("terminal_id = %q, want %q", v.TerminalID, terminalID)
	}
	if v.EventID != eventID {
		t.Errorf("event_id = %d, want %d", v.EventID, eventID)
	}
	return v
}

// ① 改写链中事件：第二条事件的 prev_yaml 与上一条 next_yaml 不一致。
func TestInvariantEventChainTampered(t *testing.T) {
	db := newInvariantDB(t)
	id := endpointID(1)
	insertEndpoint(t, db, id, 2, "connected")
	insertEvent(t, db, id, nil, "yaml-v1", "system:auto_enroll", "pending", nil, nil)
	tamperedPrev := "yaml-TAMPERED"
	second := insertEvent(t, db, id, &tamperedPrev, "yaml-v2", "system:auto_enroll", "connected", nil, nil)

	vs, err := Check(db)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	v := requireOne(t, vs, RuleEventChainImmutable, id, second)
	if v.Expected != "yaml-v1" || v.Actual != "yaml-TAMPERED" {
		t.Errorf("chain violation expected/actual = %q/%q, want yaml-v1/yaml-TAMPERED", v.Expected, v.Actual)
	}
}

// ② 状态漂移：registry 说 checking，最后一条事件说 pending，且没有心跳可解释。
func TestInvariantStateDrift(t *testing.T) {
	db := newInvariantDB(t)
	id := endpointID(2)
	insertEndpoint(t, db, id, 1, "checking")
	last := insertEvent(t, db, id, nil, "yaml-v1", "system:auto_enroll", "pending", nil, nil)

	vs, err := Check(db)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	v := requireOne(t, vs, RuleStateConsistency, id, last)
	if v.Expected != "pending" || v.Actual != "checking" {
		t.Errorf("state violation expected/actual = %q/%q, want pending/checking", v.Expected, v.Actual)
	}
}

// connected→checking 的心跳推进不写配置事件，合法，不应被 ② 误报。
func TestInvariantHeartbeatCheckingIsNotDrift(t *testing.T) {
	db := newInvariantDB(t)
	id := endpointID(21)
	insertEndpoint(t, db, id, 2, "checking")
	apply := "2024-01-01T00:00:00.000Z"
	insertEvent(t, db, id, nil, "yaml-v1", "system:auto_enroll", "connected", nil, &apply)
	_, err := db.Exec(`INSERT INTO heartbeat_log (endpoint_id, received_at, bastion_status)
		VALUES (?, ?, 'unreachable')`, id, "2024-01-01T00:31:00.000Z")
	if err != nil {
		t.Fatalf("insert heartbeat: %v", err)
	}

	vs, err := Check(db)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if got := findRule(vs, RuleStateConsistency); len(got) != 0 {
		t.Fatalf("heartbeat-driven checking reported as drift: %+v", got)
	}
}

// ③ 版本回退：链里已有两次自动接入，registry 版本却退回 1。
func TestInvariantVersionRollback(t *testing.T) {
	db := newInvariantDB(t)
	id := endpointID(3)
	insertEndpoint(t, db, id, 1, "connected")
	insertEvent(t, db, id, nil, "yaml-v1", "system:auto_enroll", "pending", nil, nil)
	last := insertEvent(t, db, id, ptr("yaml-v1"), "yaml-v2", "system:auto_enroll", "connected", nil, nil)

	vs, err := Check(db)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	v := requireOne(t, vs, RuleVersionMonotonic, id, last)
	if v.Expected != ">= 2" || v.Actual != "1" {
		t.Errorf("version violation expected/actual = %q/%q, want '>= 2'/1", v.Expected, v.Actual)
	}
}

// ④ 伪造非法跃迁：pending → disconnected 不在状态机矩阵内。
func TestInvariantIllegalTransition(t *testing.T) {
	db := newInvariantDB(t)
	id := endpointID(4)
	insertEndpoint(t, db, id, 2, "disconnected")
	insertEvent(t, db, id, nil, "yaml-v1", "system:auto_enroll", "pending", nil, nil)
	illegal := insertEvent(t, db, id, ptr("yaml-v1"), "yaml-v2", "ops-alice", "disconnected", nil, nil)

	vs, err := Check(db)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	v := requireOne(t, vs, RuleTransitionLegal, id, illegal)
	if v.Actual != "pending->disconnected" {
		t.Errorf("transition violation actual = %q, want pending->disconnected", v.Actual)
	}
}

// ④b 非法 state_after 枚举值也必须被 ④ 检出。schema 的 CHECK 约束在库层挡住
// 非法枚举，测试用 PRAGMA ignore_check_constraints 临时绕过以制造脏数据。
func TestInvariantInvalidStateAfter(t *testing.T) {
	db := newInvariantDB(t)
	if _, err := db.Exec(`PRAGMA ignore_check_constraints = ON`); err != nil {
		t.Fatalf("pragma on: %v", err)
	}
	defer func() { _, _ = db.Exec(`PRAGMA ignore_check_constraints = OFF`) }()

	id := endpointID(41)
	insertEndpoint(t, db, id, 1, "pending")
	bad := insertEvent(t, db, id, nil, "yaml-v1", "system:auto_enroll", "bogus_state", nil, nil)

	vs, err := Check(db)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	v := requireOne(t, vs, RuleTransitionLegal, id, bad)
	if v.Actual != "bogus_state" {
		t.Errorf("invalid enum violation actual = %q, want bogus_state", v.Actual)
	}
}

// ⑤ ack_at 晚于 applied_at。
func TestInvariantAckAfterApply(t *testing.T) {
	db := newInvariantDB(t)
	id := endpointID(5)
	insertEndpoint(t, db, id, 1, "pending")
	ack := "2024-01-02T00:00:00.000Z"
	applied := "2024-01-01T00:00:00.000Z"
	eventID := insertEvent(t, db, id, nil, "yaml-v1", "ops-alice", "pending", &ack, &applied)

	vs, err := Check(db)
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	v := requireOne(t, vs, RuleAckBeforeApply, id, eventID)
	if v.Expected != "ack_at <= applied_at" {
		t.Errorf("ack violation expected = %q, want ack_at <= applied_at", v.Expected)
	}
}

func TestInvariantsEmptyDB(t *testing.T) {
	db := newInvariantDB(t)
	vs, stats, err := CheckWithStats(context.Background(), db)
	if err != nil {
		t.Fatalf("CheckWithStats: %v", err)
	}
	if len(vs) != 0 {
		t.Fatalf("empty DB produced %d violations: %+v", len(vs), vs)
	}
	t.Logf("empty DB: endpoints=%d events=%d heartbeats=%d", stats.Endpoints, stats.Events, stats.Heartbeats)
}

func TestInvariantsSingleEndpoint(t *testing.T) {
	db := newInvariantDB(t)
	id := endpointID(6)
	insertEndpoint(t, db, id, 1, "pending")
	insertEvent(t, db, id, nil, "yaml-v1", "system:auto_enroll", "pending", nil, nil)

	vs, stats, err := CheckWithStats(context.Background(), db)
	if err != nil {
		t.Fatalf("CheckWithStats: %v", err)
	}
	if len(vs) != 0 {
		t.Fatalf("clean single endpoint produced %d violations: %+v", len(vs), vs)
	}
	t.Logf("single endpoint: endpoints=%d events=%d heartbeats=%d", stats.Endpoints, stats.Events, stats.Heartbeats)
}

// 50 台规模：每台 2 条事件（初次接入 + 重接），链与版本一致，必须零违规。
func TestInvariantsScale50Endpoints(t *testing.T) {
	db := newInvariantDB(t)
	for i := 0; i < 50; i++ {
		id := endpointID(100 + i)
		insertEndpoint(t, db, id, 2, "connected")
		insertEvent(t, db, id, nil, "yaml-v1", "system:auto_enroll", "pending", nil, nil)
		insertEvent(t, db, id, ptr("yaml-v1"), "yaml-v2", "system:auto_enroll", "connected", nil, nil)
	}

	vs, stats, err := CheckWithStats(context.Background(), db)
	if err != nil {
		t.Fatalf("CheckWithStats: %v", err)
	}
	if len(vs) != 0 {
		t.Fatalf("50 clean endpoints produced %d violations (first: %+v)", len(vs), vs[0])
	}
	if stats.Endpoints != 50 || stats.Events != 100 {
		t.Errorf("stats = %+v, want endpoints=50 events=100", stats)
	}
	t.Logf("scale-50: endpoints=%d events=%d heartbeats=%d, 0 violations", stats.Endpoints, stats.Events, stats.Heartbeats)
}

func ptr(s string) *string { return &s }
