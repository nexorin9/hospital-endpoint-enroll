// Package bench contains scale-replay benchmarks (T27) for the three hot
// read paths the control plane runs most often:
//
//  1. historical enumeration (panel history / doctor replay),
//  2. heartbeat timeout scan (watcher sweep),
//  3. full drift detection (config-event chain walk).
//
// Each benchmark seeds a small but non-trivial dataset and each wants a
// generous <200ms wall-clock budget for its plain-Go sibling test, so a
// regression from an index disappearing or an N+1 query slipping in is
// caught without making the suite flaky on a slow CI machine.
package bench

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/configevent"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

const perfBudget = 200 * time.Millisecond

func setupStore(tb testing.TB) *storage.Store {
	tb.Helper()
	tb.Setenv("DB_PATH", filepath.Join(tb.TempDir(), "bench.db"))
	store, err := storage.NewStore(context.Background())
	if err != nil {
		tb.Fatalf("NewStore: %v", err)
	}
	tb.Cleanup(func() { _ = store.Close() })
	return store
}

func seedEndpoint(tb testing.TB, store *storage.Store, endpointID string) {
	tb.Helper()
	_, err := store.ExecContext(context.Background(), `INSERT INTO endpoint_registry
		(endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
		 endpoint_config_version, config_schema_version, current_state,
		 bastion_account, bastion_ref, mdm_ref)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		endpointID, "SN-"+endpointID, "ZC-"+endpointID, "self_service", "{}",
		1, "1.4.0", "connected", "acct-"+endpointID, "bastion-ref", "mdm-ref")
	if err != nil {
		tb.Fatalf("seed endpoint %s: %v", endpointID, err)
	}
}

func seedHistory(tb testing.TB, store *storage.Store, endpointID string, count int) {
	tb.Helper()
	seedEndpoint(tb, store, endpointID)
	previous := ""
	for i := 0; i < count; i++ {
		next := fmt.Sprintf("manifest: v%d", i)
		var prev any
		if i > 0 {
			prev = previous
		}
		_, err := store.ExecContext(context.Background(), `INSERT INTO endpoint_config_event
			(endpoint_id, prev_yaml, next_yaml, operator, requires_v, state_after)
			VALUES (?, ?, ?, ?, ?, ?)`,
			endpointID, prev, next, "system:auto_enroll", "1.4.0", "connected")
		if err != nil {
			tb.Fatalf("seed event %d: %v", i, err)
		}
		previous = next
	}
}

func seedHeartbeats(tb testing.TB, store *storage.Store, endpointID string, count int) {
	tb.Helper()
	seedEndpoint(tb, store, endpointID)
	for i := 0; i < count; i++ {
		_, err := store.ExecContext(context.Background(), `INSERT INTO heartbeat_log
			(endpoint_id, received_at, rtt_ms, payload_digest, bastion_status)
			VALUES (?, ?, ?, ?, ?)`,
			endpointID, fmt.Sprintf("2025-12-%02dT00:00:00.000Z", 1+i%28), 12, "digest", "reachable")
		if err != nil {
			tb.Fatalf("seed heartbeat %d: %v", i, err)
		}
	}
}

// --- Benchmark 1: historical reverse enumeration -------------------------

func BenchmarkHistoricalEnumeration(b *testing.B) {
	store := setupStore(b)
	seedHistory(b, store, "ep-history", 200)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		events, err := configevent.ListByEndpoint(ctx, store, "ep-history", 100)
		if err != nil {
			b.Fatal(err)
		}
		if len(events) != 100 {
			b.Fatalf("expected 100 events, got %d", len(events))
		}
	}
}

func TestHistoricalEnumerationWithinBudget(t *testing.T) {
	store := setupStore(t)
	seedHistory(t, store, "ep-history", 100)
	ctx := context.Background()
	start := time.Now()
	for i := 0; i < 50; i++ {
		events, err := configevent.ListByEndpoint(ctx, store, "ep-history", 100)
		if err != nil || len(events) != 100 {
			t.Fatalf("iteration %d: events=%d err=%v", i, len(events), err)
		}
	}
	if elapsed := time.Since(start); elapsed > perfBudget {
		t.Fatalf("historical enumeration too slow: %v > %v", elapsed, perfBudget)
	}
}

// --- Benchmark 2: heartbeat timeout scan ---------------------------------

const heartbeatScanSQL = `SELECT id, endpoint_id, received_at FROM heartbeat_log
	WHERE received_at < ? ORDER BY received_at DESC`

func scanTimeouts(tb testing.TB, store *storage.Store, cutoff string) int {
	tb.Helper()
	rows, err := store.QueryContext(context.Background(), heartbeatScanSQL, cutoff)
	if err != nil {
		tb.Fatal(err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var id int64
		var endpointID, receivedAt string
		if err := rows.Scan(&id, &endpointID, &receivedAt); err != nil {
			tb.Fatal(err)
		}
		count++
	}
	return count
}

func BenchmarkHeartbeatTimeoutScan(b *testing.B) {
	store := setupStore(b)
	seedHeartbeats(b, store, "ep-heartbeat", 300)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if n := scanTimeouts(b, store, "2026-01-01T00:00:00.000Z"); n == 0 {
			b.Fatal("expected timed-out heartbeats")
		}
	}
}

func TestHeartbeatTimeoutScanWithinBudget(t *testing.T) {
	store := setupStore(t)
	seedHeartbeats(t, store, "ep-heartbeat", 200)
	start := time.Now()
	for i := 0; i < 50; i++ {
		if n := scanTimeouts(t, store, "2026-01-01T00:00:00.000Z"); n == 0 {
			t.Fatal("expected timed-out heartbeats")
		}
	}
	if elapsed := time.Since(start); elapsed > perfBudget {
		t.Fatalf("heartbeat timeout scan too slow: %v > %v", elapsed, perfBudget)
	}
}

// --- Benchmark 3: full drift detection -----------------------------------

const driftScanSQL = `SELECT endpoint_id, event_id, prev_yaml, next_yaml
	FROM endpoint_config_event ORDER BY endpoint_id, event_id`

func scanDrift(tb testing.TB, store *storage.Store) int {
	tb.Helper()
	rows, err := store.QueryContext(context.Background(), driftScanSQL)
	if err != nil {
		tb.Fatal(err)
	}
	defer rows.Close()
	drift := 0
	var lastEndpoint string
	var previousNext string
	for rows.Next() {
		var endpointID, nextYAML string
		var eventID int64
		var prevYAML sql.NullString
		if err := rows.Scan(&endpointID, &eventID, &prevYAML, &nextYAML); err != nil {
			tb.Fatal(err)
		}
		if endpointID != lastEndpoint {
			lastEndpoint = endpointID
			previousNext = ""
		}
		if prevYAML.Valid && prevYAML.String != previousNext {
			drift++
		}
		previousNext = nextYAML
	}
	return drift
}

func BenchmarkDriftDetectionFull(b *testing.B) {
	store := setupStore(b)
	for i := 0; i < 20; i++ {
		seedHistory(b, store, fmt.Sprintf("ep-drift-%02d", i), 5)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = scanDrift(b, store)
	}
}

func TestDriftDetectionFullWithinBudget(t *testing.T) {
	store := setupStore(t)
	for i := 0; i < 10; i++ {
		seedHistory(t, store, fmt.Sprintf("ep-drift-%02d", i), 5)
	}
	start := time.Now()
	for i := 0; i < 50; i++ {
		if drift := scanDrift(t, store); drift != 0 {
			t.Fatalf("seeded chain is clean, unexpected drift=%d", drift)
		}
	}
	if elapsed := time.Since(start); elapsed > perfBudget {
		t.Fatalf("full drift detection too slow: %v > %v", elapsed, perfBudget)
	}
}
