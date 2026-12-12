package state

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// newReplayTestDB 给回放测试搭隔离的、已 migrate 的 SQLite 文件库。
func newReplayTestDB(t *testing.T) *sql.DB {
	t.Helper()
	t.Setenv("DB_PATH", filepath.Join(t.TempDir(), "replay.db"))
	ctx := context.Background()
	store, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store.DB()
}

// seedReplayEndpoint 直接插一行 endpoint_registry，供回放链引用。
func seedReplayEndpoint(t *testing.T, db *sql.DB, id string, state EndpointState, version int) {
	t.Helper()
	_, err := db.Exec(`INSERT INTO endpoint_registry (
		endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
		endpoint_config_version, config_schema_version, current_state,
		bastion_account, bastion_ref, mdm_ref
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		id, "SN-REPLAY-001", "AN-REPLAY-001", "self_service", `{"config":{}}`,
		version, "1.0.0", string(state), "hash-prefix", "https://bastion.invalid", "mdm-ref")
	if err != nil {
		t.Fatalf("seedReplayEndpoint: %v", err)
	}
}

// insertConfigEvent 直接写一条 append-only 配置事件（测试里绕过 requires_v
// 校验，专门构造回放链）。appliedAt 为空字符串时写 NULL。
func insertConfigEvent(t *testing.T, db *sql.DB, endpointID, stateAfter, appliedAt string) int64 {
	t.Helper()
	var applied any
	if appliedAt != "" {
		applied = appliedAt
	}
	res, err := db.Exec(`INSERT INTO endpoint_config_event
		(endpoint_id, next_yaml, operator, requires_v, state_after, applied_at)
		VALUES (?, ?, ?, ?, ?, ?)`,
		endpointID, `{"config":"`+stateAfter+`"}`, "system:test", "1.0.0", stateAfter, applied)
	if err != nil {
		t.Fatalf("insertConfigEvent(%s): %v", stateAfter, err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("LastInsertId: %v", err)
	}
	return id
}

func insertHeartbeat(t *testing.T, db *sql.DB, endpointID, receivedAt string) {
	t.Helper()
	_, err := db.Exec(`INSERT INTO heartbeat_log (endpoint_id, received_at, bastion_status)
		VALUES (?, ?, 'reachable')`, endpointID, receivedAt)
	if err != nil {
		t.Fatalf("insertHeartbeat: %v", err)
	}
}

func countDrift(t *testing.T, db *sql.DB, endpointID string) int {
	t.Helper()
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM drift_event WHERE endpoint_id = ?`, endpointID).Scan(&n); err != nil {
		t.Fatalf("countDrift: %v", err)
	}
	return n
}

func readDriftDetail(t *testing.T, db *sql.DB, endpointID string) DriftDetail {
	t.Helper()
	var blob string
	if err := db.QueryRow(`SELECT detail_json FROM drift_event WHERE endpoint_id = ?
		ORDER BY id DESC LIMIT 1`, endpointID).Scan(&blob); err != nil {
		t.Fatalf("read drift detail: %v", err)
	}
	detail, err := ParseDriftDetail(blob)
	if err != nil {
		t.Fatalf("ParseDriftDetail(%q): %v", blob, err)
	}
	return detail
}

// TestReplayRebuildsState 验证从 config_event 链按 event_id 顺序取 state_after
// 能重建 current_state，lastEventID 指向最后一个事件；并验证最后一条事件之后
// 到达的心跳按恢复路径把 checking 推到 connected。
func TestReplayRebuildsState(t *testing.T) {
	ctx := context.Background()
	db := newReplayTestDB(t)
	id := strings.Repeat("d4", 32)
	seedReplayEndpoint(t, db, id, StateChecking, 1)

	insertConfigEvent(t, db, id, string(StatePending), "2026-01-01T00:00:00.000Z")
	insertConfigEvent(t, db, id, string(StateConnected), "2026-01-01T00:01:00.000Z")
	lastID := insertConfigEvent(t, db, id, string(StateChecking), "2026-01-01T00:02:00.000Z")

	replayed, reason, lastEventID, err := Replay(ctx, db, id)
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if replayed != StateChecking {
		t.Fatalf("replayed state = %q, want checking", replayed)
	}
	if reason != "" {
		t.Fatalf("drift reason = %q, want empty (registry matches)", reason)
	}
	if lastEventID != lastID {
		t.Fatalf("lastEventID = %d, want %d", lastEventID, lastID)
	}
	if got := countDrift(t, db, id); got != 0 {
		t.Fatalf("drift_event rows = %d, want 0", got)
	}

	// 一条晚于最后配置事件的心跳把 checking 恢复到 connected；同步 registry
	// 后再次 Replay 仍应一致。
	insertHeartbeat(t, db, id, "2026-01-01T00:03:00.000Z")
	if _, err := db.Exec(`UPDATE endpoint_registry SET current_state = ? WHERE endpoint_id = ?`,
		string(StateConnected), id); err != nil {
		t.Fatalf("align registry: %v", err)
	}
	replayed, reason, _, err = Replay(ctx, db, id)
	if err != nil {
		t.Fatalf("Replay after heartbeat: %v", err)
	}
	if replayed != StateConnected {
		t.Fatalf("replayed state after recovery heartbeat = %q, want connected", replayed)
	}
	if reason != "" {
		t.Fatalf("drift reason after heartbeat = %q, want empty", reason)
	}
}

// TestDriftDetectedAfterManualTamper 验证人为 UPDATE current_state 制造漂移后
// Replay 能检出：返回漂移原因、写一行 drift_event（expected/actual/last_event_id），
// 且绝不自动改 registry。
func TestDriftDetectedAfterManualTamper(t *testing.T) {
	ctx := context.Background()
	db := newReplayTestDB(t)
	id := strings.Repeat("e5", 32)
	seedReplayEndpoint(t, db, id, StateConnected, 1)

	insertConfigEvent(t, db, id, string(StatePending), "2026-02-01T00:00:00.000Z")
	lastID := insertConfigEvent(t, db, id, string(StateConnected), "2026-02-01T00:01:00.000Z")

	// 现场故障注入：绕过正规守卫直接把 current_state 改成 disconnected。
	if _, err := db.Exec(`UPDATE endpoint_registry SET current_state = ? WHERE endpoint_id = ?`,
		string(StateDisconnected), id); err != nil {
		t.Fatalf("tamper registry: %v", err)
	}

	replayed, reason, lastEventID, err := Replay(ctx, db, id)
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if replayed != StateConnected {
		t.Fatalf("replayed state = %q, want connected", replayed)
	}
	if reason == "" {
		t.Fatal("drift reason is empty, want a non-empty mismatch description")
	}
	if !strings.Contains(reason, "disconnected") || !strings.Contains(reason, "connected") {
		t.Fatalf("drift reason = %q, want it to mention both actual and expected", reason)
	}
	if lastEventID != lastID {
		t.Fatalf("lastEventID = %d, want %d", lastEventID, lastID)
	}

	if got := countDrift(t, db, id); got != 1 {
		t.Fatalf("drift_event rows = %d, want 1", got)
	}
	detail := readDriftDetail(t, db, id)
	if detail.Expected != string(StateConnected) || detail.Actual != string(StateDisconnected) {
		t.Fatalf("drift detail = (expected=%q, actual=%q), want (connected, disconnected)",
			detail.Expected, detail.Actual)
	}
	if detail.LastEventID != lastID {
		t.Fatalf("drift detail last_event_id = %d, want %d", detail.LastEventID, lastID)
	}
	if detail.Repaired {
		t.Fatal("Replay must NOT set repaired=true")
	}

	// Replay 是只读修正的：registry 仍是被篡改后的 disconnected。
	var actual string
	if err := db.QueryRow(`SELECT current_state FROM endpoint_registry WHERE endpoint_id = ?`, id).Scan(&actual); err != nil {
		t.Fatalf("read registry: %v", err)
	}
	if actual != string(StateDisconnected) {
		t.Fatalf("Replay auto-corrected registry to %q, want untouched disconnected", actual)
	}
}

// TestRepairRequiresExplicitFlag 验证只有显式调用 Repair 才写回，且写回前
// 二次确认：Replay 本身只记漂移；Repair 把 registry 改回回放态并追加修复审计；
// 再次 Repair（已无漂移）不再写回也不再追加 drift_event。
func TestRepairRequiresExplicitFlag(t *testing.T) {
	ctx := context.Background()
	db := newReplayTestDB(t)
	id := strings.Repeat("f6", 32)
	seedReplayEndpoint(t, db, id, StateConnected, 1)
	insertConfigEvent(t, db, id, string(StatePending), "2026-03-01T00:00:00.000Z")
	insertConfigEvent(t, db, id, string(StateConnected), "2026-03-01T00:01:00.000Z")
	if _, err := db.Exec(`UPDATE endpoint_registry SET current_state = ? WHERE endpoint_id = ?`,
		string(StateDisconnected), id); err != nil {
		t.Fatalf("tamper registry: %v", err)
	}

	// 只跑 Replay：漂移被记录，但 registry 不变。
	replayed, reason, _, err := Replay(ctx, db, id)
	if err != nil || replayed != StateConnected || reason == "" {
		t.Fatalf("Replay = (%q, %q, %v), want (connected, non-empty, nil)", replayed, reason, err)
	}
	var actual string
	if err := db.QueryRow(`SELECT current_state FROM endpoint_registry WHERE endpoint_id = ?`, id).Scan(&actual); err != nil {
		t.Fatalf("read registry: %v", err)
	}
	if actual != string(StateDisconnected) {
		t.Fatalf("registry after Replay = %q, want disconnected (Replay must not repair)", actual)
	}
	if got := countDrift(t, db, id); got != 1 {
		t.Fatalf("drift rows after Replay = %d, want 1", got)
	}

	// 显式 Repair 才写回。
	repaired, err := Repair(ctx, db, id)
	if err != nil {
		t.Fatalf("Repair: %v", err)
	}
	if repaired != StateConnected {
		t.Fatalf("Repair returned %q, want connected", repaired)
	}
	if err := db.QueryRow(`SELECT current_state FROM endpoint_registry WHERE endpoint_id = ?`, id).Scan(&actual); err != nil {
		t.Fatalf("read registry after Repair: %v", err)
	}
	if actual != string(StateConnected) {
		t.Fatalf("registry after Repair = %q, want connected", actual)
	}
	if got := countDrift(t, db, id); got != 2 {
		t.Fatalf("drift rows after Repair = %d, want 2 (drift + repair audit)", got)
	}
	if detail := readDriftDetail(t, db, id); !detail.Repaired {
		t.Fatal("latest drift detail must be marked repaired=true")
	}

	// 再跑一次 Repair：已经一致，既不变状态也不新增 drift_event。
	repaired, err = Repair(ctx, db, id)
	if err != nil {
		t.Fatalf("second Repair: %v", err)
	}
	if repaired != StateConnected {
		t.Fatalf("second Repair returned %q, want connected", repaired)
	}
	if got := countDrift(t, db, id); got != 2 {
		t.Fatalf("drift rows after second Repair = %d, want 2 (no-op)", got)
	}
}
