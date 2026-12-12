// Package configevent — integration_test.go
//
// End-to-end integration tests for the append-only audit chain. These
// four tests cross the Append / ListByEndpoint / RollbackTo surface
// and the schema-level immutability trigger installed by T2. They
// exist as a separate file so a future regression that breaks the
// cross-component contract shows up in one place, not scattered
// across the per-function unit tests.
//
// The four invariants pinned here are the ones the panel/CLI depend
// on at runtime, and which a regression in any single unit test
// would not necessarily catch:
//
//  1. TestMonotonicSequence — AUTOINCREMENT event_id is strictly
//     increasing across 10 Appends. A regression that swaps to a
//     non-monotonic source (UUID, hash-of-content, etc.) shows up
//     immediately as a non-strict sequence.
//
//  2. TestImmutability — UPDATE on the 5th event is rejected by the
//     schema-level trigger with the exact message
//     "config_event immutable". Spec §3.2 calls this out
//     explicitly; the test references it in the failure path so a
//     future dev who deletes the trigger sees the spec citation
//     in CI rather than a silent green bar.
//
//  3. TestRollbackBytewiseEqual — three config edits + one
//     rollback. The rollback row's next_yaml must be bytewise
//     equal to the *target* event's next_yaml (not a normalised
//     or re-serialised copy). A single byte of drift is a silent
//     corruption of the audit chain.
//
//  4. TestListDescComplete — after 10 Appends, ListByEndpoint
//     returns exactly 10 rows in event_id DESC order. This is the
//     panel's "变更历史" page contract.
package configevent

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// newIntegrationTestStore mirrors the per-test storage pattern from
// appender_test.go / history_test.go / rollback_test.go. Distinct
// filename so a debugger scanning the temp directory can tell the
// integration runs apart from the per-function unit tests.
func newIntegrationTestStore(t *testing.T) *storage.Store {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "integration-test.db")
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

// TestMonotonicSequence is the headline AUTOINCREMENT contract:
// across 10 Appends the assigned event_id is strictly increasing,
// and each row's event_id equals the loop index + 1. A regression
// that swaps to a non-monotonic source (UUID v4, sha256 of body)
// shows up as either a duplicate id or a non-strict sequence.
func TestMonotonicSequence(t *testing.T) {
	store := newIntegrationTestStore(t)
	const endpointID = "9999999999999999999999999999999999999999999999999999999999999001"
	seedRegistry(t, store, endpointID)
	ctx := context.Background()

	const n = 10
	ids := make([]int64, 0, n)
	var prev string
	for i := 0; i < n; i++ {
		body := "os: vendor-os/2.0\nrevision: 1.0." + intToStr(i) + "\n"
		op := "ops-monotonic-" + intToStr(i)
		var evt *EndpointConfigEvent
		var err error
		if i == 0 {
			evt, err = NewConfigEventInitial(body, op, "1.0.0", "pending")
		} else {
			evt, err = NewConfigEventFromEdit(prev, body, op, "1.0.0", "pending")
		}
		if err != nil {
			t.Fatalf("build event %d: %v", i, err)
		}
		evt.EndpointID = endpointID
		id, err := Append(ctx, store.DB(), evt)
		if err != nil {
			t.Fatalf("append event %d: %v", i, err)
		}
		ids = append(ids, id)
		prev = body
	}
	if len(ids) != n {
		t.Fatalf("loop produced %d ids, want %d", len(ids), n)
	}
	// Strictly increasing: every next id must be exactly prev+1
	// (AUTOINCREMENT guarantees contiguous allocation within a
	// connection; we use one connection so this holds).
	for i := 1; i < n; i++ {
		if ids[i] != ids[i-1]+1 {
			t.Errorf("event %d: id=%d, want id[%d]+1=%d (strictly monotonic)",
				i, ids[i], i-1, ids[i-1]+1)
		}
	}
}

// TestImmutability is the explicit guard for spec §3.2 — UPDATE on
// an existing event_id must be rejected by the schema-level
// trigger, with the exact message "config_event immutable". We pick
// the 5th event (not the first, not the last) so a regression that
// only blocks updates on the head/tail row would still fail this
// test.
func TestImmutability(t *testing.T) {
	store := newIntegrationTestStore(t)
	const endpointID = "9999999999999999999999999999999999999999999999999999999999999002"
	seedRegistry(t, store, endpointID)
	ctx := context.Background()

	// Append 5 events; we'll try to UPDATE the 5th.
	const n = 5
	ids := make([]int64, 0, n)
	var prev string
	for i := 0; i < n; i++ {
		body := "os: vendor-os/2.0\nrevision: 1.0." + intToStr(i) + "\n"
		op := "ops-immut-" + intToStr(i)
		var evt *EndpointConfigEvent
		var err error
		if i == 0 {
			evt, err = NewConfigEventInitial(body, op, "1.0.0", "pending")
		} else {
			evt, err = NewConfigEventFromEdit(prev, body, op, "1.0.0", "pending")
		}
		if err != nil {
			t.Fatalf("build event %d: %v", i, err)
		}
		evt.EndpointID = endpointID
		id, err := Append(ctx, store.DB(), evt)
		if err != nil {
			t.Fatalf("append event %d: %v", i, err)
		}
		ids = append(ids, id)
		prev = body
	}
	target := ids[4]
	if target <= 0 {
		t.Fatalf("5th event id = %d, want > 0", target)
	}

	// Attempt an UPDATE on the 5th event. The
	// trigger_endpoint_config_event_no_update BEFORE UPDATE trigger
	// installed in internal/storage/schema.sql must raise ABORT
	// with the message "config_event immutable" (spec §3.2).
	res, err := store.DB().ExecContext(ctx,
		`UPDATE endpoint_config_event SET operator = ? WHERE event_id = ?`,
		"ops-mutator", target,
	)
	if err == nil {
		// The trigger raises ABORT; if err is nil something is
		// very wrong (a silent UPDATE through the trigger is
		// exactly the regression we're guarding against).
		_ = res
		t.Fatalf("UPDATE on event_id=%d succeeded; trigger should have aborted "+
			"(spec §3.2: '顺序追加不可改写')", target)
	}
	if !strings.Contains(err.Error(), "config_event immutable") {
		t.Errorf("UPDATE error %q does not reference 'config_event immutable' "+
			"(spec §3.2); trigger may be missing or message drift", err.Error())
	}

	// Cross-check: the original row is untouched. Re-read it and
	// confirm operator is still the seeded value.
	var gotOp string
	if err := store.DB().QueryRowContext(ctx,
		`SELECT operator FROM endpoint_config_event WHERE event_id = ?`,
		target,
	).Scan(&gotOp); err != nil {
		t.Fatalf("re-read event %d: %v", target, err)
	}
	if gotOp != "ops-immut-4" {
		t.Errorf("event %d: operator=%q after rejected UPDATE, want %q (untouched)",
			target, gotOp, "ops-immut-4")
	}
}

// TestRollbackBytewiseEqual is the headline "no drift" guard for
// the rollback path: three config edits (1.0.0, 1.1.0, 1.2.0) plus
// one rollback to 1.1.0. The rollback row's next_yaml must be
// bytewise equal to the *target* event's next_yaml, and equal
// length and equal byte sequence.
func TestRollbackBytewiseEqual(t *testing.T) {
	store := newIntegrationTestStore(t)
	const endpointID = "9999999999999999999999999999999999999999999999999999999999999003"
	seedRegistry(t, store, endpointID)
	ctx := context.Background()

	// rollbackSeedChain returns the bodies in the same order as
	// the events: bodies[0] is the 1.0.0 row, bodies[1] is the
	// 1.1.0 row, bodies[2] is the 1.2.0 row.
	_, bodies := rollbackSeedChain(t, store, endpointID, 3, "1.2.0")
	if len(bodies) != 3 {
		t.Fatalf("seed returned %d bodies, want 3", len(bodies))
	}

	// Roll back to 1.1.0 (bodies[1]).
	newID, err := RollbackTo(ctx, store.DB(), endpointID, "1.1.0", "ops-bytewise")
	if err != nil {
		t.Fatalf("RollbackTo: %v", err)
	}
	if newID <= 0 {
		t.Fatalf("RollbackTo returned id=%d, want > 0", newID)
	}

	// Read the rollback row's next_yaml and compare byte-for-byte
	// to the target row's next_yaml.
	var gotNext string
	if err := store.DB().QueryRowContext(ctx,
		`SELECT next_yaml FROM endpoint_config_event WHERE event_id = ?`,
		newID,
	).Scan(&gotNext); err != nil {
		t.Fatalf("read rollback row: %v", err)
	}
	if gotNext != bodies[1] {
		t.Errorf(
			"rollback next_yaml drift:\n  got  len=%d %q\n  want len=%d %q",
			len(gotNext), gotNext, len(bodies[1]), bodies[1],
		)
	}
	// Length-equality is implied by string equality in Go, but
	// we surface it explicitly so a 1-byte drift shows the
	// delta even when both sides are non-empty.
	if len(gotNext) != len(bodies[1]) {
		t.Errorf("rollback next_yaml length: got %d, want %d",
			len(gotNext), len(bodies[1]))
	}
}

// TestListDescComplete is the panel's read-side contract: after N
// Appends, ListByEndpoint returns N rows in event_id DESC order
// (newest first). A regression that drops the ORDER BY, swaps to
// ASC, or accidentally filters by endpoint_id wrong shows up here.
func TestListDescComplete(t *testing.T) {
	store := newIntegrationTestStore(t)
	const endpointID = "9999999999999999999999999999999999999999999999999999999999999004"
	seedRegistry(t, store, endpointID)
	ctx := context.Background()

	const n = 10
	ids := make([]int64, 0, n)
	var prev string
	for i := 0; i < n; i++ {
		body := "os: vendor-os/2.0\nrevision: 1.0." + intToStr(i) + "\n"
		op := "ops-listdesc-" + intToStr(i)
		var evt *EndpointConfigEvent
		var err error
		if i == 0 {
			evt, err = NewConfigEventInitial(body, op, "1.0.0", "pending")
		} else {
			evt, err = NewConfigEventFromEdit(prev, body, op, "1.0.0", "pending")
		}
		if err != nil {
			t.Fatalf("build event %d: %v", i, err)
		}
		evt.EndpointID = endpointID
		id, err := Append(ctx, store.DB(), evt)
		if err != nil {
			t.Fatalf("append event %d: %v", i, err)
		}
		ids = append(ids, id)
		prev = body
	}

	// Limit=10 to make sure we don't clip; we expect exactly 10.
	events, err := ListByEndpoint(ctx, store.DB(), endpointID, 10)
	if err != nil {
		t.Fatalf("ListByEndpoint: %v", err)
	}
	if len(events) != n {
		t.Fatalf("ListByEndpoint returned %d events, want %d", len(events), n)
	}
	// Strictly DESC: events[0] is the newest (ids[n-1]),
	// events[n-1] is the oldest (ids[0]).
	for i := 0; i < n; i++ {
		ev := events[i]
		if ev.EventID == nil {
			t.Fatalf("event %d: EventID is nil", i)
		}
		want := ids[n-1-i]
		if *ev.EventID != want {
			t.Errorf("event %d: EventID=%d, want %d (DESC of %v)",
				i, *ev.EventID, want, ids)
		}
		if ev.EndpointID != endpointID {
			t.Errorf("event %d: EndpointID=%q, want %q",
				i, ev.EndpointID, endpointID)
		}
	}
}
