// Package heartbeat — integration_test.go
//
// §3 integration tests: heartbeat.Log end-to-end, driven by a fake
// clock so the 30-minute and 2-hour watcher SLA boundaries can be
// crossed without a real-time sleep.
//
// The five tests cover, in order:
//
//   - TestIntegrationLog30sConnected: a heartbeat 30 seconds after
//     the last_seen_at is appended to the DB and to the current
//     month's archive; the endpoint stays in "connected" because
//     the 30-minute watcher SLA has not been crossed.
//   - TestIntegrationLog15minStillConnected: same shape, 15
//     minutes stale; the watcher still leaves the endpoint in
//     "connected".
//   - TestIntegrationLog45minPromotesToChecking: at 45 minutes
//     stale, the watcher's tickOnce (called by the test directly)
//     promotes the endpoint to "checking" and a heartbeat_log
//     row with bastion_status='unreachable' lands in the DB.
//   - TestIntegrationLog2h10minPromotesToDisconnected: at 2 hours
//     10 minutes stale, the watcher's tickOnce promotes the
//     endpoint to "disconnected" and fires ITSM. The
//     AppendHeartbeat call from the test still lands in the DB
//     (the listener does not gate on state — only the watcher
//     promotes); the archive file gets its line too.
//   - TestIntegrationLogArchiveRotationAcrossMonth: a fake-clock
//     step across the month boundary opens a new
//     "heartbeat-archive/2026-11.jsonl" file; the previous
//     "heartbeat-archive/2026-10.jsonl" file is not truncated and
//     retains its bytes (size grows monotonically).
//
// We reuse the patterns from listener_test.go and watcher_test.go:
// t.Setenv hermetic env, t.TempDir + storage.NewStore, the watcher
// harness's fakeClock. The archive directory is t.TempDir() so the
// JSONL files are per-test and torn down automatically.
package heartbeat

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// integrationHarness bundles the seams the §3 tests share: a fresh
// per-test temp DB, a fresh per-test archive directory, a fake clock
// at a deterministic start instant, and the watcher's harness so a
// test can drive a watcher tick in addition to the listener's
// AppendHeartbeat.
type integrationHarness struct {
	Store      *storage.Store
	ArchiveDir string
	Clock      *fakeClock
	Watcher    *Watcher
	Emitter    *fakeEmitter
	ITSM       *fakeITSM
	Log        *Log
}

// newIntegrationHarness wires the four dependencies: hermetic DB,
// hermetic archive dir, fake clock at 2026-10-15T12:00:00Z, and a
// watcher harness sharing the same clock so the watcher's tickOnce
// sees the same instant the test's AppendHeartbeat does.
func newIntegrationHarness(t *testing.T) *integrationHarness {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "heartbeat-integration.db")
	archiveDir := filepath.Join(dir, "heartbeat-archive")
	t.Setenv("DB_PATH", dbPath)
	store, err := storage.NewStore(context.Background())
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	clk := newFakeClock(time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC))
	itsm := &fakeITSM{}
	em := &fakeEmitter{}

	st, err := NewSQLStateTrans(store.DB(), store.DB(), itsm, "system:heartbeat_watcher", clk)
	if err != nil {
		t.Fatalf("NewSQLStateTrans: %v", err)
	}
	w, err := StartWatcher(store.DB(), st, em, itsm, clk)
	if err != nil {
		t.Fatalf("StartWatcher: %v", err)
	}

	logW, err := NewLog(store.DB(), LogConfig{ArchiveDir: archiveDir})
	if err != nil {
		t.Fatalf("NewLog: %v", err)
	}
	// Use the test's fake clock so the archive filename
	// (YYYY-MM.jsonl) is deterministic.
	logW.WithClock(clk.Now)

	return &integrationHarness{
		Store:      store,
		ArchiveDir: archiveDir,
		Clock:      clk,
		Watcher:    w,
		Emitter:    em,
		ITSM:       itsm,
		Log:        logW,
	}
}

// seedIntegrationEndpoint inserts one endpoint_registry row in the
// supplied state with a supplied last_seen_at. The 12-column
// INSERT matches the schema in schema.sql (mirror of
// seedWatcherEndpoint from watcher_test.go, kept in this file so
// the integration tests do not depend on watcher_test.go's helpers
// being part of the same test binary in future refactors).
func seedIntegrationEndpoint(t *testing.T, store *storage.Store, id, st string, lastSeen time.Time) {
	t.Helper()
	const q = `INSERT INTO endpoint_registry
        (endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
         endpoint_config_version, config_schema_version, current_state,
         bastion_account, bastion_ref, mdm_ref, last_seen_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	_, err := store.DB().ExecContext(context.Background(), q,
		id,
		"SN-"+id,
		"A-"+id,
		"self_service",
		"{}",
		1,
		"1.4.0",
		st,
		"bastion_int",
		"bastion_ref_int",
		"mdm_ref_int",
		lastSeen,
	)
	if err != nil {
		t.Fatalf("seed integration endpoint %q: %v", id, err)
	}
}

// countHeartbeatLogAll returns the total heartbeat_log row count
// for an endpoint (across all bastion_status values). Used to
// assert AppendHeartbeat wrote exactly one row.
func countHeartbeatLogAll(t *testing.T, store *storage.Store, endpointID string) int {
	t.Helper()
	var n int
	row := store.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM heartbeat_log WHERE endpoint_id = ?`, endpointID)
	if err := row.Scan(&n); err != nil {
		t.Fatalf("count heartbeat_log: %v", err)
	}
	return n
}

// TestIntegrationLog30sConnected covers the "no SLA breach yet"
// path: an endpoint whose last_seen_at is 30 seconds in the past
// stays in "connected" after a watch tick; AppendHeartbeat writes
// one DB row and one JSONL archive line; the watcher's
// promote-to-checking logic does not fire.
func TestIntegrationLog30sConnected(t *testing.T) {
	h := newIntegrationHarness(t)
	id := "ep-int-30s"
	start := h.Clock.Now()
	// Last seen 30 seconds ago — well inside the 30-minute
	// window, watcher must not promote.
	lastSeen := start.Add(-30 * time.Second)
	seedIntegrationEndpoint(t, h.Store, id, "connected", lastSeen)

	rtt := 142
	if err := h.Log.AppendHeartbeat(context.Background(), id, &rtt, "sha256:digest30s", "reachable"); err != nil {
		t.Fatalf("AppendHeartbeat: %v", err)
	}

	if got := countHeartbeatLogAll(t, h.Store, id); got != 1 {
		t.Fatalf("heartbeat_log rows = %d, want 1", got)
	}
	if st := readCurrentState(t, h.Store, id); st != "connected" {
		t.Fatalf("current_state = %q, want connected (30s must not breach)", st)
	}

	// Watcher tick must not promote.
	promoted, err := h.Watcher.TickOnce(context.Background())
	if err != nil {
		t.Fatalf("TickOnce: %v", err)
	}
	if promoted != 0 {
		t.Fatalf("TickOnce promoted = %d, want 0 (30s stale is below 30min)", promoted)
	}
	if st := readCurrentState(t, h.Store, id); st != "connected" {
		t.Fatalf("current_state after tick = %q, want connected", st)
	}

	// Archive file exists for the current month (2026-10) and
	// has exactly one line.
	path := filepath.Join(h.ArchiveDir, "2026-10.jsonl")
	lines, err := readArchiveLines(path)
	if err != nil {
		t.Fatalf("readArchiveLines %s: %v", path, err)
	}
	if len(lines) != 1 {
		t.Fatalf("archive lines = %d, want 1", len(lines))
	}
	var row map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &row); err != nil {
		t.Fatalf("unmarshal archive line: %v", err)
	}
	if row["endpoint_id"] != id {
		t.Fatalf("archive endpoint_id = %v, want %q", row["endpoint_id"], id)
	}
	if row["bastion_status"] != "reachable" {
		t.Fatalf("archive bastion_status = %v, want reachable", row["bastion_status"])
	}
	if row["archive_month"] != "2026-10" {
		t.Fatalf("archive archive_month = %v, want 2026-10", row["archive_month"])
	}
}

// TestIntegrationLog15minStillConnected covers the
// still-within-SLA path: 15 minutes stale, the watcher leaves the
// endpoint in "connected" and AppendHeartbeat still writes
// exactly one DB row.
func TestIntegrationLog15minStillConnected(t *testing.T) {
	h := newIntegrationHarness(t)
	id := "ep-int-15m"
	lastSeen := h.Clock.Now().Add(-15 * time.Minute)
	seedIntegrationEndpoint(t, h.Store, id, "connected", lastSeen)

	rtt := 87
	if err := h.Log.AppendHeartbeat(context.Background(), id, &rtt, "sha256:digest15m", "unknown"); err != nil {
		t.Fatalf("AppendHeartbeat: %v", err)
	}

	if got := countHeartbeatLogAll(t, h.Store, id); got != 1 {
		t.Fatalf("heartbeat_log rows = %d, want 1", got)
	}
	promoted, err := h.Watcher.TickOnce(context.Background())
	if err != nil {
		t.Fatalf("TickOnce: %v", err)
	}
	if promoted != 0 {
		t.Fatalf("TickOnce promoted = %d, want 0 (15min stale is below 30min)", promoted)
	}
	if st := readCurrentState(t, h.Store, id); st != "connected" {
		t.Fatalf("current_state = %q, want connected (15min must not breach)", st)
	}
}

// TestIntegrationLog45minPromotesToChecking covers the 30-minute
// SLA breach: 45 minutes stale, the watcher's tickOnce promotes
// the endpoint to "checking" and writes a heartbeat_log row with
// bastion_status='unreachable'. The test's prior AppendHeartbeat
// call (in "reachable" state) remains in the DB — the watcher's
// row is in addition.
func TestIntegrationLog45minPromotesToChecking(t *testing.T) {
	h := newIntegrationHarness(t)
	id := "ep-int-45m"
	lastSeen := h.Clock.Now().Add(-45 * time.Minute)
	seedIntegrationEndpoint(t, h.Store, id, "connected", lastSeen)

	rtt := 250
	if err := h.Log.AppendHeartbeat(context.Background(), id, &rtt, "sha256:digest45m", "reachable"); err != nil {
		t.Fatalf("AppendHeartbeat: %v", err)
	}

	promoted, err := h.Watcher.TickOnce(context.Background())
	if err != nil {
		t.Fatalf("TickOnce: %v", err)
	}
	if promoted != 1 {
		t.Fatalf("TickOnce promoted = %d, want 1 (45min stale crosses 30min SLA)", promoted)
	}
	if st := readCurrentState(t, h.Store, id); st != "checking" {
		t.Fatalf("current_state = %q, want checking", st)
	}

	// DB now has two heartbeat_log rows: the listener's
	// "reachable" and the watcher's "unreachable".
	if got := countHeartbeatLogAll(t, h.Store, id); got != 2 {
		t.Fatalf("heartbeat_log rows = %d, want 2 (listener + watcher)", got)
	}
	// Specifically: one row per bastion_status.
	var reachableN, unreachableN int
	row := h.Store.DB().QueryRowContext(context.Background(),
		`SELECT
            SUM(CASE WHEN bastion_status='reachable' THEN 1 ELSE 0 END),
            SUM(CASE WHEN bastion_status='unreachable' THEN 1 ELSE 0 END)
         FROM heartbeat_log WHERE endpoint_id = ?`, id)
	if err := row.Scan(&reachableN, &unreachableN); err != nil {
		t.Fatalf("scan per-bastion: %v", err)
	}
	if reachableN != 1 || unreachableN != 1 {
		t.Fatalf("bastion breakdown reachable=%d unreachable=%d, want 1+1", reachableN, unreachableN)
	}

	// Archive file: 1 reachable line from the listener (the
	// watcher's unreachable row is written via SQLStateTrans,
	// NOT via Log.AppendHeartbeat — we keep the test honest
	// about that separation).
	lines, err := readArchiveLines(filepath.Join(h.ArchiveDir, "2026-10.jsonl"))
	if err != nil {
		t.Fatalf("readArchiveLines: %v", err)
	}
	if len(lines) != 1 {
		t.Fatalf("archive lines = %d, want 1 (watcher path is DB-only, not Log)", len(lines))
	}
}

// TestIntegrationLog2h10minPromotesToDisconnected covers the
// 2-hour SLA breach: starting from "checking" (a watcher-driven
// promotion in the same test), 2 hours 10 minutes of further
// staleness causes the next tick to promote to "disconnected",
// fire ITSM, and emit state_disconnected. The test's earlier
// AppendHeartbeat stays in the DB; the watcher's 2h path does
// NOT write a heartbeat_log row (per watcher.go: only the 30-min
// path writes a row).
func TestIntegrationLog2h10minPromotesToDisconnected(t *testing.T) {
	h := newIntegrationHarness(t)
	id := "ep-int-2h10m"
	start := h.Clock.Now()
	lastSeen := start.Add(-2*time.Hour - 10*time.Minute)
	seedIntegrationEndpoint(t, h.Store, id, "checking", lastSeen)

	rtt := 0
	if err := h.Log.AppendHeartbeat(context.Background(), id, &rtt, "sha256:digest2h10m", "auth_denied"); err != nil {
		t.Fatalf("AppendHeartbeat: %v", err)
	}

	promoted, err := h.Watcher.TickOnce(context.Background())
	if err != nil {
		t.Fatalf("TickOnce: %v", err)
	}
	if promoted != 1 {
		t.Fatalf("TickOnce promoted = %d, want 1 (2h10m crosses 2h SLA from checking)", promoted)
	}
	if st := readCurrentState(t, h.Store, id); st != "disconnected" {
		t.Fatalf("current_state = %q, want disconnected", st)
	}

	// DB: 1 row from the listener (auth_denied) — the
	// watcher's 2h path does NOT insert a heartbeat_log row.
	if got := countHeartbeatLogAll(t, h.Store, id); got != 1 {
		t.Fatalf("heartbeat_log rows = %d, want 1 (2h watcher path does not insert)", got)
	}

	// ITSM fired exactly once.
	if calls := h.ITSM.Calls(); len(calls) != 1 {
		t.Fatalf("ITSM calls = %d, want 1", len(calls))
	}
	// SSE emitted state_disconnected.
	var found bool
	for _, ev := range h.Emitter.Events() {
		if ev.Event == "state_disconnected" {
			found = true
		}
	}
	if !found {
		t.Fatal("no state_disconnected SSE event")
	}

	// Archive: 1 line for the auth_denied listener row.
	lines, err := readArchiveLines(filepath.Join(h.ArchiveDir, "2026-10.jsonl"))
	if err != nil {
		t.Fatalf("readArchiveLines: %v", err)
	}
	if len(lines) != 1 {
		t.Fatalf("archive lines = %d, want 1", len(lines))
	}
	var row map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &row); err != nil {
		t.Fatalf("unmarshal archive line: %v", err)
	}
	if row["bastion_status"] != "auth_denied" {
		t.Fatalf("archive bastion_status = %v, want auth_denied", row["bastion_status"])
	}
}

// TestIntegrationLogArchiveRotationAcrossMonth exercises the
// monthly archive rotation. The fake clock starts at 2026-10-15,
// the test AppendHeartbeats one row (lands in 2026-10.jsonl),
// advances the clock to 2026-11-02T08:00:00Z, and AppendHeartbeats
// again. The writer must open 2026-11.jsonl for the new row and
// leave 2026-10.jsonl intact (append-only contract: the file size
// must not change after the second write).
func TestIntegrationLogArchiveRotationAcrossMonth(t *testing.T) {
	h := newIntegrationHarness(t)
	id := "ep-int-rotate"
	// heartbeat_log.endpoint_id has a FK to endpoint_registry. Unlike the
	// other integration tests this one ticks neither the listener nor the
	// watcher, so seed the registry row explicitly before appending.
	seedIntegrationEndpoint(t, h.Store, id, "connected", h.Clock.Now().Add(-30*time.Second))

	rtt := 50
	if err := h.Log.AppendHeartbeat(context.Background(), id, &rtt, "sha256:digestOct", "reachable"); err != nil {
		t.Fatalf("AppendHeartbeat (Oct): %v", err)
	}
	octPath := filepath.Join(h.ArchiveDir, "2026-10.jsonl")
	octBefore, err := os.Stat(octPath)
	if err != nil {
		t.Fatalf("stat octPath before: %v", err)
	}

	// Step the clock across the month boundary.
	h.Clock.SetNow(time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC))

	rtt2 := 73
	if err := h.Log.AppendHeartbeat(context.Background(), id, &rtt2, "sha256:digestNov", "unknown"); err != nil {
		t.Fatalf("AppendHeartbeat (Nov): %v", err)
	}
	octAfter, err := os.Stat(octPath)
	if err != nil {
		t.Fatalf("stat octPath after: %v", err)
	}
	if octAfter.Size() != octBefore.Size() {
		t.Fatalf("oct file size changed: before=%d after=%d (append-only violated)",
			octBefore.Size(), octAfter.Size())
	}

	// The Nov file must exist with exactly one line.
	novPath := filepath.Join(h.ArchiveDir, "2026-11.jsonl")
	lines, err := readArchiveLines(novPath)
	if err != nil {
		t.Fatalf("readArchiveLines nov: %v", err)
	}
	if len(lines) != 1 {
		t.Fatalf("nov archive lines = %d, want 1", len(lines))
	}
	var row map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &row); err != nil {
		t.Fatalf("unmarshal nov line: %v", err)
	}
	if row["archive_month"] != "2026-11" {
		t.Fatalf("archive archive_month = %v, want 2026-11", row["archive_month"])
	}
	if row["bastion_status"] != "unknown" {
		t.Fatalf("archive bastion_status = %v, want unknown", row["bastion_status"])
	}
	if row["endpoint_id"] != id {
		t.Fatalf("archive endpoint_id = %v, want %q", row["endpoint_id"], id)
	}

	// The Oct file must STILL have its original line (not
	// truncated, not duplicated). Re-read it.
	octLines, err := readArchiveLines(octPath)
	if err != nil {
		t.Fatalf("readArchiveLines oct: %v", err)
	}
	if len(octLines) != 1 {
		t.Fatalf("oct archive lines = %d, want 1 (append-only)", len(octLines))
	}
	var octRow map[string]any
	if err := json.Unmarshal([]byte(octLines[0]), &octRow); err != nil {
		t.Fatalf("unmarshal oct line: %v", err)
	}
	if octRow["archive_month"] != "2026-10" {
		t.Fatalf("oct row archive_month = %v, want 2026-10", octRow["archive_month"])
	}
	if octRow["bastion_status"] != "reachable" {
		t.Fatalf("oct row bastion_status = %v, want reachable", octRow["bastion_status"])
	}
}
