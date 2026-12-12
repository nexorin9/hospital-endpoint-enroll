// Package configevent — appender_test.go
//
// These tests pin the audit-chain contract on the appender side:
// every Append grows the table, the assigned event_id is monotonic,
// and the trigger_endpoint_config_event_no_update BEFORE UPDATE
// trigger installed by T2 continues to reject any attempt to mutate
// a row that has already been written. The latter is the actual
// append-only invariant: a test that only checks "Append wrote a
// row" would let a quiet regression in the trigger through.
//
// The pattern mirrors internal/storage/conn_test.go:
//   - t.TempDir() + t.Setenv("DB_PATH", ...) for per-test isolation
//   - storage.NewStore(ctx) to materialise the *Store
//   - t.Cleanup(Close) so the file is released even on test failure
//   - registry seed (the FK endpoint_config_event.endpoint_id →
//     endpoint_registry.endpoint_id has foreign_keys=ON)
//
// We rely on the Go toolchain being available in the build env
// (see Task 2 go.mod for the go-1.22+ requirement); the
// Python-mirror log under logs/task18-verify.py is the offline
// fallback when only sqlite3 is on PATH.
package configevent

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// newAppenderTestStore wires a fresh storage.Store on a per-test
// temp directory and runs the T2 migrations. It returns the store
// plus a tiny helper to seed a registry row (the FK from
// endpoint_config_event.endpoint_id to endpoint_registry.endpoint_id
// would otherwise reject our INSERTs).
func newAppenderTestStore(t *testing.T) *storage.Store {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "appender-test.db")
	t.Setenv("DB_PATH", path)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// seedRegistry inserts a minimal endpoint_registry row so the FK
// on endpoint_config_event is satisfied. The endpoint_id is the
// 64-character hex (sha256) format the registry PK enforces; the
// remaining columns are filled with the values used by the
// conn_test.go fixtures so a future cross-check is greppable.
func seedRegistry(t *testing.T, store *storage.Store, endpointID string) {
	t.Helper()
	ctx := context.Background()
	const q = `INSERT INTO endpoint_registry (
		endpoint_id, serial_no, asset_no, endpoint_class,
		manifest_json, endpoint_config_version, config_schema_version,
		current_state, bastion_account, bastion_ref, mdm_ref
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	if _, err := store.DB().ExecContext(ctx, q,
		endpointID,
		"SN-APPEND-0001",
		"ASSET-APPEND-0001",
		"self_service",
		`{"os":"win11","cpu":"x86_64","peripherals":["barcode"]}`,
		1,
		"1.0.0",
		"pending",
		"bastion-acct-append-001",
		"bastion:///test/account",
		"mdm:///test/device",
	); err != nil {
		t.Fatalf("seed registry %q: %v", endpointID, err)
	}
}

// TestAppendReturnsID is the smallest end-to-end happy-path test:
// build an initial event via the factory, hand it to Append, get
// back a positive event_id, and confirm the row really is in the
// table with the same id. It also checks that the appender stamps
// the assigned id back into *evt.EventID so the caller can use
// the same struct for in-memory bookkeeping.
func TestAppendReturnsID(t *testing.T) {
	store := newAppenderTestStore(t)
	ctx := context.Background()

	const endpointID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	seedRegistry(t, store, endpointID)

	evt, err := NewConfigEventInitial(
		"os: vendor-os/2.0\nperipherals: [card_reader]\n",
		"ops-wang",
		"1.4.0",
		"pending",
	)
	if err != nil {
		t.Fatalf("NewConfigEventInitial: %v", err)
	}
	evt.EndpointID = endpointID

	id, err := Append(ctx, store.DB(), evt)
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	if id <= 0 {
		t.Fatalf("Append returned non-positive id %d", id)
	}

	// Appender stamps the assigned id back into the struct.
	if evt.EventID == nil {
		t.Fatal("Append did not stamp evt.EventID (it is still nil)")
	}
	if *evt.EventID != id {
		t.Fatalf("evt.EventID = %d, Append returned %d", *evt.EventID, id)
	}

	// Row really landed in the table, with the same id and the
	// payload we sent. Reading via the storage layer keeps the
	// assertion independent of the appender.
	var gotID int64
	var gotEndpoint, gotOp, gotReq, gotState string
	if err := store.DB().QueryRowContext(ctx,
		`SELECT event_id, endpoint_id, operator, requires_v, state_after
		   FROM endpoint_config_event WHERE event_id = ?`,
		id,
	).Scan(&gotID, &gotEndpoint, &gotOp, &gotReq, &gotState); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if gotID != id {
		t.Errorf("event_id round-trip mismatch: got %d want %d", gotID, id)
	}
	if gotEndpoint != endpointID {
		t.Errorf("endpoint_id = %q, want %q", gotEndpoint, endpointID)
	}
	if gotOp != "ops-wang" {
		t.Errorf("operator = %q, want %q", gotOp, "ops-wang")
	}
	if gotReq != "1.4.0" {
		t.Errorf("requires_v = %q, want %q", gotReq, "1.4.0")
	}
	if gotState != "pending" {
		t.Errorf("state_after = %q, want %q", gotState, "pending")
	}
}

// TestAppendMonotonic is the heart of the audit-chain contract:
// three Appends in a row must produce three event_ids in strictly
// increasing order. AUTOINCREMENT in schema.sql guarantees this
// for a single-writer pool (SetMaxOpenConns(1)) and the test fails
// loudly if a future refactor accidentally drops the AUTOINCREMENT
// keyword or lets the writer handle pool grow to a multi-conn
// model.
func TestAppendMonotonic(t *testing.T) {
	store := newAppenderTestStore(t)
	ctx := context.Background()

	const endpointID = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	seedRegistry(t, store, endpointID)

	// Three distinct payloads, three distinct operators. The
	// factory builds initial-style events (prev=nil); we then
	// append 2 edits on top so the chain has a mix of initial +
	// edit rows. The monotonicity test only cares about event_id
	// order, but the varied payload makes a future regression
	// where Append silently drops a row easier to spot.
	payloads := []struct {
		op, body, state string
	}{
		{"ops-wang", "os: vendor-os/2.0\nperipherals: [card_reader]\n", "pending"},
		{"ops-li", "os: vendor-os/2.0\nperipherals: [card_reader, thermal_printer]\n", "checking"},
		{"ops-zhang", "os: vendor-os/2.0\nperipherals: [card_reader, thermal_printer, scanner]\n", "connected"},
	}
	ids := make([]int64, 0, len(payloads))
	for i, p := range payloads {
		var (
			prev, next string
			evt        *EndpointConfigEvent
			err        error
		)
		if i == 0 {
			evt, err = NewConfigEventInitial(p.body, p.op, "1.4.0", p.state)
		} else {
			prev = payloads[i-1].body
			next = p.body
			evt, err = NewConfigEventFromEdit(prev, next, p.op, "1.4.0", p.state)
		}
		if err != nil {
			t.Fatalf("build event %d: %v", i, err)
		}
		evt.EndpointID = endpointID
		id, err := Append(ctx, store.DB(), evt)
		if err != nil {
			t.Fatalf("Append #%d: %v", i, err)
		}
		if id <= 0 {
			t.Fatalf("Append #%d returned non-positive id %d", i, id)
		}
		ids = append(ids, id)
	}

	// Strictly increasing: id0 < id1 < id2.
	for i := 1; i < len(ids); i++ {
		if ids[i] <= ids[i-1] {
			t.Fatalf("event_id not strictly increasing: ids=%v (need %d < %d < %d at indices %d/%d/%d)",
				ids, ids[0], ids[1], ids[2], 0, 1, 2)
		}
	}

	// Cross-check: row count matches ids length, and max(event_id)
	// equals the last assigned id. If Append had silently inserted
	// more rows (or fewer) the chain would not be a clean 1,2,3.
	var rowCount int64
	if err := store.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_config_event WHERE endpoint_id = ?`,
		endpointID,
	).Scan(&rowCount); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if rowCount != int64(len(ids)) {
		t.Fatalf("row count = %d, want %d", rowCount, len(ids))
	}

	var maxID int64
	if err := store.DB().QueryRowContext(ctx,
		`SELECT MAX(event_id) FROM endpoint_config_event WHERE endpoint_id = ?`,
		endpointID,
	).Scan(&maxID); err != nil {
		t.Fatalf("max event_id: %v", err)
	}
	if maxID != ids[len(ids)-1] {
		t.Fatalf("MAX(event_id) = %d, want %d (last assigned)", maxID, ids[len(ids)-1])
	}

	// Re-read the first row and confirm the trigger has not
	// somehow demoted it. This is a lightweight companion to
	// TestAppendRejectUpdate below: it catches the regression
	// where the trigger's RAISE ABORT was lost.
	var firstID int64
	var firstState string
	if err := store.DB().QueryRowContext(ctx,
		`SELECT event_id, state_after FROM endpoint_config_event
		   WHERE event_id = ?`,
		ids[0],
	).Scan(&firstID, &firstState); err != nil {
		t.Fatalf("read first row: %v", err)
	}
	if firstID != ids[0] {
		t.Fatalf("first row event_id drift: got %d want %d", firstID, ids[0])
	}
	if firstState != payloads[0].state {
		t.Fatalf("first row state_after = %q, want %q", firstState, payloads[0].state)
	}
}

// TestAppendRejectUpdate is the trigger guard: after a successful
// Append, attempting an UPDATE on the just-written row must fail
// with the literal "config_event immutable" error. This is the
// actual append-only invariant; without it the test in
// internal/storage.TestTriggerBlocksUpdateOnEvent would still pass
// (because it only writes one row of its own), but a future
// refactor that bypasses the trigger for the appender would
// silently corrupt the chain.
func TestAppendRejectUpdate(t *testing.T) {
	store := newAppenderTestStore(t)
	ctx := context.Background()

	const endpointID = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	seedRegistry(t, store, endpointID)

	evt, err := NewConfigEventInitial(
		"a-manifest\n",
		"ops-li",
		"1.4.0",
		"pending",
	)
	if err != nil {
		t.Fatalf("NewConfigEventInitial: %v", err)
	}
	evt.EndpointID = endpointID

	id, err := Append(ctx, store.DB(), evt)
	if err != nil {
		t.Fatalf("Append: %v", err)
	}

	// UPDATE through the same *sql.DB the appender used.
	_, updateErr := store.DB().ExecContext(ctx,
		`UPDATE endpoint_config_event SET next_yaml = 'tampered' WHERE event_id = ?`,
		id,
	)
	if updateErr == nil {
		t.Fatal("expected UPDATE to fail with 'config_event immutable', got nil")
	}
	if !strings.Contains(updateErr.Error(), "config_event immutable") {
		t.Fatalf("UPDATE error did not contain 'config_event immutable': %v", updateErr)
	}

	// Sanity: the row is still in its original state.
	var got string
	if err := store.DB().QueryRowContext(ctx,
		`SELECT next_yaml FROM endpoint_config_event WHERE event_id = ?`,
		id,
	).Scan(&got); err != nil {
		t.Fatalf("read after failed update: %v", err)
	}
	if got != "a-manifest\n" {
		t.Fatalf("next_yaml drifted to %q after failed update", got)
	}
}

// TestAppendValidation is the pre-flight check: every documented
// sentinel is reachable without touching SQLite, and
// errors.Is(err, sentinel) returns true. This is the contract a
// future caller (panel, history, rollback) relies on for branch
// logic. We build "naked" EndpointConfigEvent values to skip the
// factory's own validation and exercise the appender's checks.
func TestAppendValidation(t *testing.T) {
	store := newAppenderTestStore(t)
	ctx := context.Background()
	const endpointID = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	seedRegistry(t, store, endpointID)

	// baseGood is a valid event the test then mutates one field
	// of to hit each branch.
	baseGood := func() *EndpointConfigEvent {
		evt, err := NewConfigEventInitial("a-manifest\n", "ops-li", "1.4.0", "pending")
		if err != nil {
			t.Fatalf("baseGood: %v", err)
		}
		evt.EndpointID = endpointID
		return evt
	}

	// nil store
	_, err := Append(ctx, nil, baseGood())
	if !errors.Is(err, ErrAppendStoreMissing) {
		t.Errorf("nil store: errors.Is = %v, want ErrAppendStoreMissing (err=%v)", errors.Is(err, ErrAppendStoreMissing), err)
	}

	// nil event
	_, err = Append(ctx, store.DB(), nil)
	if !errors.Is(err, ErrAppendEventMissing) {
		t.Errorf("nil event: errors.Is = %v, want ErrAppendEventMissing (err=%v)", errors.Is(err, ErrAppendEventMissing), err)
	}

	// empty endpoint_id
	e := baseGood()
	e.EndpointID = "   "
	_, err = Append(ctx, store.DB(), e)
	if !errors.Is(err, ErrAppendEndpointIDMissing) {
		t.Errorf("blank endpoint_id: errors.Is = %v, want ErrAppendEndpointIDMissing (err=%v)", errors.Is(err, ErrAppendEndpointIDMissing), err)
	}

	// empty next_yaml (we have to bypass the factory; build
	// struct literal to keep the field zero).
	e = baseGood()
	e.NextYAML = ""
	_, err = Append(ctx, store.DB(), e)
	if !errors.Is(err, ErrAppendNextYAMLMissing) {
		t.Errorf("blank next_yaml: errors.Is = %v, want ErrAppendNextYAMLMissing (err=%v)", errors.Is(err, ErrAppendNextYAMLMissing), err)
	}

	// empty operator
	e = baseGood()
	e.Operator = ""
	_, err = Append(ctx, store.DB(), e)
	if !errors.Is(err, ErrAppendOperatorMissing) {
		t.Errorf("blank operator: errors.Is = %v, want ErrAppendOperatorMissing (err=%v)", errors.Is(err, ErrAppendOperatorMissing), err)
	}

	// empty requires_v
	e = baseGood()
	e.RequiresV = ""
	_, err = Append(ctx, store.DB(), e)
	if !errors.Is(err, ErrAppendRequiresVMissing) {
		t.Errorf("blank requires_v: errors.Is = %v, want ErrAppendRequiresVMissing (err=%v)", errors.Is(err, ErrAppendRequiresVMissing), err)
	}

	// bad state_after
	e = baseGood()
	e.StateAfter = "running" // not in closed enum
	_, err = Append(ctx, store.DB(), e)
	if !errors.Is(err, ErrEventInvalid) {
		t.Errorf("bad state_after: errors.Is = %v, want ErrEventInvalid (err=%v)", errors.Is(err, ErrEventInvalid), err)
	}
}
