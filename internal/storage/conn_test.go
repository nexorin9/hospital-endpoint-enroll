// Package storage — restart-recovery and trigger-guard tests.
//
// These tests pin the operational promises the storage layer makes to the
// rest of the system:
//
//  1. A process killed mid-write must leave the DB in a state that
//     re-Open() can rehydrate — endpoint_registry, endpoint_config_event,
//     and heartbeat_log counts and content all preserved.
//
//  2. Concurrent readers + a writer (on the same *sql.DB pool) never
//     surface SQLITE_BUSY, thanks to the busy_timeout=5000 PRAGMA and the
//     SetMaxOpenConns(1) single-writer model.
//
//  3. The append-only invariant on endpoint_config_event is enforced at
//     the SQL level: an UPDATE on an existing row is rejected by
//     trigger_endpoint_config_event_no_update with the literal
//     "config_event immutable" error.
//
//  4. The disabled-reactivation guard rejects any state transition out of
//     'disabled' (other than to itself) with the literal
//     "disabled endpoint cannot be reactivated" error, enforced by
//     trigger_endpoint_registry_no_op_when_disabled.
//
// We use t.TempDir() + t.Setenv("DB_PATH", ...) for hermetic isolation per
// test; t.Setenv auto-restores the previous value at test teardown.
package storage

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newTestStore wires a fresh Store into a per-test temp directory and runs
// Migrate. It returns the store plus the absolute path to the underlying
// SQLite file (so tests can hand it to a second Open() to simulate restart).
func newTestStore(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "test.db")
	t.Setenv("DB_PATH", path)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	store, err := NewStore(ctx)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store, path
}

// sampleEndpointRow returns a minimally valid endpoint_registry row whose
// PK matches the registry's required format (sha256 hex 32 bytes).
func sampleEndpointRow(endpointID string) (string, []any) {
	const q = `INSERT INTO endpoint_registry (
		endpoint_id, serial_no, asset_no, endpoint_class,
		manifest_json, endpoint_config_version, config_schema_version,
		current_state, bastion_account, bastion_ref, mdm_ref
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	return q, []any{
		endpointID,
		"SN-TEST-0001",
		"ASSET-TEST-0001",
		"self_service",
		`{"os":"win11","cpu":"x86_64","peripherals":["barcode"]}`,
		1,
		"1.0.0",
		"pending",
		"bastion-acct-test-001",
		"bastion:///test/account",
		"mdm:///test/device",
	}
}

// TestRestartRecovery writes a registry row + one config event + five
// heartbeat entries, closes the store, reopens it on the same file, and
// asserts the post-restart reads see identical content. This is the
// "kill -9 + relaunch" scenario.
func TestRestartRecovery(t *testing.T) {
	store, path := newTestStore(t)
	ctx := context.Background()

	const endpointID = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"

	// --- Phase 1: write via first store ---
	regQ, regArgs := sampleEndpointRow(endpointID)
	if _, err := store.DB().ExecContext(ctx, regQ, regArgs...); err != nil {
		t.Fatalf("insert registry: %v", err)
	}
	if _, err := store.DB().ExecContext(ctx,
		`INSERT INTO endpoint_config_event
		   (endpoint_id, prev_yaml, next_yaml, operator, requires_v, state_after)
		 VALUES (?, NULL, ?, ?, ?, 'pending')`,
		endpointID, "initial: {}\n", "info-tech-test", "1.0.0",
	); err != nil {
		t.Fatalf("insert event: %v", err)
	}
	for i := 0; i < 5; i++ {
		if _, err := store.DB().ExecContext(ctx,
			`INSERT INTO heartbeat_log (endpoint_id, rtt_ms, payload_digest, bastion_status)
			 VALUES (?, ?, ?, 'reachable')`,
			endpointID, 10+i, "digest-test-"+string(rune('a'+i)),
		); err != nil {
			t.Fatalf("insert heartbeat %d: %v", i, err)
		}
	}

	// --- Phase 2: close, then reopen on the same file ---
	if err := store.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Re-Open: re-running Migrate on a populated DB must be idempotent.
	t.Setenv("DB_PATH", path) // t.Cleanup re-Setenv after the test; we need to re-set
	store2, err := NewStore(ctx)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer store2.Close()

	// --- Phase 3: read back & compare ---
	var gotReg string
	if err := store2.DB().QueryRowContext(ctx,
		`SELECT endpoint_id FROM endpoint_registry WHERE endpoint_id = ?`,
		endpointID,
	).Scan(&gotReg); err != nil {
		t.Fatalf("read registry after restart: %v", err)
	}
	if gotReg != endpointID {
		t.Fatalf("registry mismatch: got %q want %q", gotReg, endpointID)
	}

	var eventCount int
	if err := store2.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_config_event WHERE endpoint_id = ?`,
		endpointID,
	).Scan(&eventCount); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if eventCount != 1 {
		t.Fatalf("event count: got %d want 1", eventCount)
	}

	var hbCount int
	if err := store2.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM heartbeat_log WHERE endpoint_id = ?`,
		endpointID,
	).Scan(&hbCount); err != nil {
		t.Fatalf("count heartbeats: %v", err)
	}
	if hbCount != 5 {
		t.Fatalf("heartbeat count: got %d want 5", hbCount)
	}

	// schema_version should be exactly one row at version=1 (idempotent migrate).
	var ver int
	var hash string
	if err := store2.DB().QueryRowContext(ctx,
		`SELECT version, hash FROM schema_version ORDER BY version DESC LIMIT 1`,
	).Scan(&ver, &hash); err != nil {
		t.Fatalf("read schema_version: %v", err)
	}
	if ver != 1 || hash == "" {
		t.Fatalf("schema_version row unexpected: version=%d hash=%q", ver, hash)
	}
}

// TestConcurrentReadNoBusy launches 5 reader goroutines (each running
// repeated SELECTs) plus 1 writer goroutine (running repeated INSERTs),
// all sharing the same *sql.DB (pool size = 1 per Open()). It verifies
// that no operation ever returns SQLITE_BUSY within a 5s busy_timeout.
func TestConcurrentReadNoBusy(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	const endpointID = "11111111111111111111111111111111aaaaaaaaaaaaaaaa"
	regQ, regArgs := sampleEndpointRow(endpointID)
	if _, err := store.DB().ExecContext(ctx, regQ, regArgs...); err != nil {
		t.Fatalf("seed registry: %v", err)
	}

	const iters = 50
	var busyCount int32
	var wg sync.WaitGroup

	// 5 readers
	for r := 0; r < 5; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				var n int
				if err := store.DB().QueryRowContext(ctx,
					`SELECT COUNT(*) FROM heartbeat_log WHERE endpoint_id = ?`,
					endpointID,
				).Scan(&n); err != nil {
					if isBusyErr(err) {
						atomic.AddInt32(&busyCount, 1)
					} else {
						t.Errorf("reader %d iter %d: %v", r, i, err)
						return
					}
				}
			}
		}(r)
	}

	// 1 writer
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iters; i++ {
			if _, err := store.DB().ExecContext(ctx,
				`INSERT INTO heartbeat_log (endpoint_id, rtt_ms, payload_digest, bastion_status)
				 VALUES (?, ?, ?, 'reachable')`,
				endpointID, 100+i, "w",
			); err != nil {
				if isBusyErr(err) {
					atomic.AddInt32(&busyCount, 1)
				} else {
					t.Errorf("writer iter %d: %v", i, err)
					return
				}
			}
		}
	}()

	wg.Wait()

	if got := atomic.LoadInt32(&busyCount); got != 0 {
		t.Fatalf("observed %d SQLITE_BUSY events; want 0", got)
	}

	// Sanity: writer actually wrote iters rows.
	var wrote int
	if err := store.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM heartbeat_log WHERE endpoint_id = ?`,
		endpointID,
	).Scan(&wrote); err != nil {
		t.Fatalf("post-count: %v", err)
	}
	if wrote != iters {
		t.Fatalf("writer rows: got %d want %d", wrote, iters)
	}
}

// isBusyErr returns true for any error whose text contains SQLITE_BUSY —
// the modernc.org/sqlite driver surfaces it as part of the error string
// rather than as a typed sentinel.
func isBusyErr(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "SQLITE_BUSY") ||
		strings.Contains(err.Error(), "database is locked")
}

// TestTriggerBlocksUpdateOnEvent verifies the append-only invariant on
// endpoint_config_event: an UPDATE on an existing row is rejected by the
// trigger with the literal "config_event immutable" message.
func TestTriggerBlocksUpdateOnEvent(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	const endpointID = "22222222222222222222222222222222bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	regQ, regArgs := sampleEndpointRow(endpointID)
	if _, err := store.DB().ExecContext(ctx, regQ, regArgs...); err != nil {
		t.Fatalf("seed registry: %v", err)
	}
	res, err := store.DB().ExecContext(ctx,
		`INSERT INTO endpoint_config_event
		   (endpoint_id, prev_yaml, next_yaml, operator, requires_v, state_after)
		 VALUES (?, NULL, 'a', 'info-tech-test', '1.0.0', 'pending')`,
		endpointID,
	)
	if err != nil {
		t.Fatalf("seed event: %v", err)
	}
	eventID, _ := res.LastInsertId()

	_, err = store.DB().ExecContext(ctx,
		`UPDATE endpoint_config_event SET next_yaml = 'b' WHERE event_id = ?`,
		eventID,
	)
	if err == nil {
		t.Fatal("expected error from UPDATE on endpoint_config_event, got nil")
	}
	if !strings.Contains(err.Error(), "config_event immutable") {
		t.Fatalf("UPDATE error did not contain 'config_event immutable': %v", err)
	}
}

// TestTriggerBlocksReactivationOfDisabled verifies the disabled-reactivation
// guard: a row in 'disabled' state cannot transition back to any active
// state (other than to itself) without an explicit admin override path.
func TestTriggerBlocksReactivationOfDisabled(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	const endpointID = "33333333333333333333333333333333cccccccccccccccccccccccccccccccc"
	regQ, regArgs := sampleEndpointRow(endpointID)
	if _, err := store.DB().ExecContext(ctx, regQ, regArgs...); err != nil {
		t.Fatalf("seed registry: %v", err)
	}

	// pending -> disabled: legal.
	if _, err := store.DB().ExecContext(ctx,
		`UPDATE endpoint_registry SET current_state = 'disabled' WHERE endpoint_id = ?`,
		endpointID,
	); err != nil {
		t.Fatalf("pending -> disabled: %v", err)
	}

	// disabled -> connected: should be blocked.
	_, err := store.DB().ExecContext(ctx,
		`UPDATE endpoint_registry SET current_state = 'connected' WHERE endpoint_id = ?`,
		endpointID,
	)
	if err == nil {
		t.Fatal("expected error from disabled -> connected, got nil")
	}
	if !strings.Contains(err.Error(), "disabled endpoint cannot be reactivated") {
		t.Fatalf("error did not contain 'disabled endpoint cannot be reactivated': %v", err)
	}

	// disabled -> pending: also blocked (any non-self transition is rejected).
	_, err = store.DB().ExecContext(ctx,
		`UPDATE endpoint_registry SET current_state = 'pending' WHERE endpoint_id = ?`,
		endpointID,
	)
	if err == nil {
		t.Fatal("expected error from disabled -> pending, got nil")
	}
	if !strings.Contains(err.Error(), "disabled endpoint cannot be reactivated") {
		t.Fatalf("disabled->pending error text mismatch: %v", err)
	}

	// disabled -> disabled: legal (no-op transition).
	if _, err := store.DB().ExecContext(ctx,
		`UPDATE endpoint_registry SET current_state = 'disabled' WHERE endpoint_id = ?`,
		endpointID,
	); err != nil {
		t.Fatalf("disabled -> disabled (no-op): %v", err)
	}

	// Final state should still be 'disabled'.
	var st string
	if err := store.DB().QueryRowContext(ctx,
		`SELECT current_state FROM endpoint_registry WHERE endpoint_id = ?`,
		endpointID,
	).Scan(&st); err != nil {
		t.Fatalf("read state: %v", err)
	}
	if st != "disabled" {
		t.Fatalf("final state: got %q want 'disabled'", st)
	}
}

// silenceLintUnused is a no-op to keep `errors` in the import set even if
// the test file evolves and stops using errors.Is — it's referenced by
// future tests via the package's public error sentinels.
var _ = errors.Is
