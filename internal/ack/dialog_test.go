package ack

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	// Pure-Go SQLite driver so the tests run on any host without a
	// CGO toolchain. The import path matches the rest of the repo
	// (internal/storage/migrate.go uses the same driver).
	_ "modernc.org/sqlite"
)

// schemaSQL is the subset of internal/storage/schema.sql that the
// ack package needs. Mirrored here so the tests are self-contained —
// no fixture files, no testdata directory, no init() that depends on
// working directory. The order of CREATE statements matches the
// canonical schema in schema.sql.
const schemaSQL = `
CREATE TABLE schema_version (
    version     INTEGER PRIMARY KEY,
    hash        TEXT    NOT NULL,
    applied_at  DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE TABLE endpoint_registry (
    endpoint_id            TEXT    PRIMARY KEY,
    serial_no              TEXT    NOT NULL,
    asset_no               TEXT    NOT NULL,
    endpoint_class         TEXT    NOT NULL
                            CHECK (endpoint_class IN ('self_service','checkup','print','iot')),
    manifest_json          TEXT    NOT NULL,
    endpoint_config_version INTEGER NOT NULL,
    config_schema_version  TEXT    NOT NULL,
    current_state          TEXT    NOT NULL
                            CHECK (current_state IN ('pending','connected','checking','disconnected','disabled')),
    bastion_account        TEXT    NOT NULL,
    bastion_ref            TEXT    NOT NULL,
    mdm_ref                TEXT    NOT NULL,
    last_seen_at           DATETIME,
    created_at             DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    updated_at             DATETIME NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    ack_at                 DATETIME,
    operator               TEXT,
    UNIQUE(endpoint_id, endpoint_config_version)
);

CREATE TABLE endpoint_config_event (
    event_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    endpoint_id   TEXT    NOT NULL
                          REFERENCES endpoint_registry(endpoint_id),
    prev_yaml     TEXT,
    next_yaml     TEXT    NOT NULL,
    operator      TEXT    NOT NULL,
    requires_v    TEXT    NOT NULL,
    ack_at        DATETIME,
    applied_at    DATETIME,
    state_after   TEXT    NOT NULL
                          CHECK (state_after IN ('pending','connected','checking','disconnected','disabled'))
);
`

// newTestDB opens a fresh in-memory SQLite, applies the schema, and
// seeds a single endpoint row in pending state. Each test gets its own
// DB so they can run in parallel without contention.
//
// We deliberately do NOT use the production schema.sql path: the ack
// tests are about the ack_at write semantics, not the full migration
// chain. The schema above is a strict subset.
func newTestDB(t *testing.T, endpointID string) *sql.DB {
	t.Helper()
	// File-backed temp DB so multiple goroutines can share one
	// connection; in-memory ":memory:" is per-connection in SQLite
	// and breaks parallel tests. Filename is unique per test.
	tmp := filepath.Join(t.TempDir(), "ack-test.db")
	dsn := "file:" + tmp + "?cache=shared&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if _, err := db.Exec(schemaSQL); err != nil {
		t.Fatalf("apply schema: %v", err)
	}
	_, err = db.Exec(
		`INSERT INTO endpoint_registry
		   (endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
		    endpoint_config_version, config_schema_version, current_state,
		    bastion_account, bastion_ref, mdm_ref)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		endpointID,
		"SN-"+endpointID,
		"A-"+endpointID,
		"self_service",
		`{}`,
		1,
		"1.4.0",
		"pending",
		"bastion_test",
		"bastion_ref_test",
		"mdm_ref_test",
	)
	if err != nil {
		t.Fatalf("seed endpoint: %v", err)
	}
	return db
}

// TestDialogContainsThreeRules asserts the rendered HTML contains
// each of the three rule keywords verbatim. This is the panel's
// copy-level contract — the keywords are what the panel and the
// audit log search on, so a typo or rewrite would silently break
// the "operator confirmed they read it" trail.
func TestDialogContainsThreeRules(t *testing.T) {
	html, err := RenderDialogHTML("ep-test-rules")
	if err != nil {
		t.Fatalf("RenderDialogHTML: %v", err)
	}
	for _, kw := range ThreeRuleKeywords {
		if !strings.Contains(html, kw) {
			t.Errorf("dialog HTML missing rule keyword %q", kw)
		}
	}
	// Sanity: the form posts to a path the handler will route.
	if !strings.Contains(html, "/ack") {
		t.Errorf("dialog HTML missing ack form action path")
	}
	// Sanity: endpoint_id is embedded in the form.
	if !strings.Contains(html, "ep-test-rules") {
		t.Errorf("dialog HTML missing endpoint_id value")
	}
}

// TestAckWriteTimestamp asserts the first HandleAck call writes a
// non-zero ack_at, the operator name is stored, and the returned
// AckResult reflects the write.
func TestAckWriteTimestamp(t *testing.T) {
	db := newTestDB(t, "ep-ack-write")
	ctx := context.Background()

	before := time.Now().UTC().Add(-time.Second) // tolerate clock skew
	res, err := HandleAck(ctx, db, "ep-ack-write", "info-tech-alice")
	if err != nil {
		t.Fatalf("HandleAck: %v", err)
	}
	if res.AlreadyAcked {
		t.Errorf("first ack should not be AlreadyAcked")
	}
	if res.Operator != "info-tech-alice" {
		t.Errorf("operator: got %q, want %q", res.Operator, "info-tech-alice")
	}
	if res.AckedAt.IsZero() {
		t.Errorf("acked_at should be non-zero")
	}
	if res.AckedAt.Before(before) {
		t.Errorf("acked_at %v before test start %v", res.AckedAt, before)
	}

	// Read back from the DB and confirm the row was stamped.
	var ackAt sql.NullString
	var op string
	if err := db.QueryRowContext(ctx,
		"SELECT ack_at, operator FROM endpoint_registry WHERE endpoint_id = ?",
		"ep-ack-write",
	).Scan(&ackAt, &op); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if !ackAt.Valid {
		t.Errorf("ack_at column is NULL after HandleAck")
	}
	if op != "info-tech-alice" {
		t.Errorf("DB operator: got %q, want %q", op, "info-tech-alice")
	}
}

// TestAckIdempotent asserts repeated HandleAck calls do not rewrite
// the original timestamp and do not raise an error. The panel calls
// HandleAck on every "I confirm" click; a double-click must be a
// no-op, not a stamp-on-stamp.
//
// We fire 5 calls in a row with a small sleep so the wall clock
// advances; if the WHERE clause did not gate on ack_at IS NULL,
// the later calls would overwrite the first timestamp.
func TestAckIdempotent(t *testing.T) {
	db := newTestDB(t, "ep-ack-idem")
	ctx := context.Background()

	first, err := HandleAck(ctx, db, "ep-ack-idem", "info-tech-alice")
	if err != nil {
		t.Fatalf("first HandleAck: %v", err)
	}
	firstStamp := first.AckedAt

	// Sleep 50ms so a buggy implementation that always stamps
	// "now" would have a measurably different value.
	time.Sleep(50 * time.Millisecond)

	for i := 0; i < 5; i++ {
		res, err := HandleAck(ctx, db, "ep-ack-idem", "info-tech-bob")
		if err != nil {
			t.Fatalf("retry #%d: %v", i+1, err)
		}
		if !res.AlreadyAcked {
			t.Errorf("retry #%d: expected AlreadyAcked=true, got false", i+1)
		}
		// The original timestamp must survive every retry.
		if !res.AckedAt.Equal(firstStamp) {
			t.Errorf("retry #%d: ack_at drifted: got %v, want %v",
				i+1, res.AckedAt, firstStamp)
		}
		// The original operator must survive every retry. A buggy
		// implementation that overwrote operator= would lose the
		// audit trail of who acked first.
		if res.Operator != "info-tech-alice" {
			t.Errorf("retry #%d: operator drifted: got %q, want %q",
				i+1, res.Operator, "info-tech-alice")
		}
	}

	// Read back once more to confirm exactly one row in the audit
	// trail. The schema has no separate audit table for ack — the
	// ack_at column is the trail — so "exactly one stamp" means
	// ack_at is non-null exactly once (which is tautological) and
	// the stored value matches the first call's stamp.
	var ackAt sql.NullString
	if err := db.QueryRowContext(ctx,
		"SELECT ack_at FROM endpoint_registry WHERE endpoint_id = ?",
		"ep-ack-idem",
	).Scan(&ackAt); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if !ackAt.Valid {
		t.Fatalf("ack_at NULL after 6 calls")
	}
	parsed, err := time.Parse(time.RFC3339Nano, ackAt.String)
	if err != nil {
		t.Fatalf("parse ack_at: %v", err)
	}
	if !parsed.Equal(firstStamp) {
		t.Errorf("DB ack_at drifted: got %v, want %v", parsed, firstStamp)
	}
}

// TestAckEndpointNotFound asserts HandleAck returns
// ErrEndpointNotFound when the endpoint_id has no row.
func TestAckEndpointNotFound(t *testing.T) {
	db := newTestDB(t, "ep-exists")
	_, err := HandleAck(context.Background(), db, "ep-does-not-exist", "info-tech-alice")
	if !errors.Is(err, ErrEndpointNotFound) {
		t.Errorf("got %v, want ErrEndpointNotFound", err)
	}
}

// TestAckPreFlightGuards asserts the three pre-flight sentinels fire
// before any SQL is issued.
func TestAckPreFlightGuards(t *testing.T) {
	db := newTestDB(t, "ep-preflight")

	// nil store.
	if _, err := HandleAck(context.Background(), nil, "ep-preflight", "info-tech-alice"); !errors.Is(err, ErrStoreMissing) {
		t.Errorf("nil store: got %v, want ErrStoreMissing", err)
	}
	// empty endpoint_id.
	if _, err := HandleAck(context.Background(), db, "   ", "info-tech-alice"); !errors.Is(err, ErrEmptyEndpointID) {
		t.Errorf("empty endpoint_id: got %v, want ErrEmptyEndpointID", err)
	}
	// empty operator.
	if _, err := HandleAck(context.Background(), db, "ep-preflight", ""); !errors.Is(err, ErrEmptyOperator) {
		t.Errorf("empty operator: got %v, want ErrEmptyOperator", err)
	}
}

// TestAckConcurrentRetriesAreSafe asserts that even with multiple
// goroutines hitting HandleAck at the same instant, exactly one
// stamp is written and the others all see AlreadyAcked=true. SQLite
// serializes writes within a single connection, so this is
// essentially verifying the WHERE clause guards against the race.
func TestAckConcurrentRetriesAreSafe(t *testing.T) {
	db := newTestDB(t, "ep-ack-concurrent")
	ctx := context.Background()

	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstStamps []time.Time
	var alreadyCount int
	var errs []error

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			res, err := HandleAck(ctx, db, "ep-ack-concurrent", "info-tech-c")
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			firstStamps = append(firstStamps, res.AckedAt)
			if res.AlreadyAcked {
				alreadyCount++
			}
		}(i)
	}
	wg.Wait()

	if len(errs) != 0 {
		t.Fatalf("concurrent HandleAck errors: %v", errs)
	}
	// Exactly one call wins the race; the other 9 see AlreadyAcked.
	if alreadyCount != 9 {
		t.Errorf("AlreadyAcked count: got %d, want 9", alreadyCount)
	}
	// All 10 calls must report the same AckedAt (the one winner's
	// timestamp). If they differ the WHERE clause is broken.
	canonical := firstStamps[0]
	for i, ts := range firstStamps {
		if !ts.Equal(canonical) {
			t.Errorf("stamps differ: call #%d got %v, call #0 got %v", i, ts, canonical)
		}
	}
}
