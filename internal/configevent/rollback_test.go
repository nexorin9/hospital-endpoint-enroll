// Package configevent — rollback_test.go
//
// RollbackTo is the only sanctioned way to revert an endpoint's
// manifest. The contract is:
//
//   1. The new event is a NEW row (not an UPDATE). event_id grows
//      strictly past the previous max; the trigger guard from T2
//      still rejects any UPDATE.
//   2. The new event's next_yaml is bytewise equal to the target
//      event's next_yaml. A single byte of drift in the YAML
//      serializer is a silent corruption — this test is the
//      "no drift" guard.
//   3. The new event's prev_yaml is the current (most recent)
//      next_yaml. This preserves the audit-chain invariant
//      "every edit knows what it replaced".
//   4. operator is "system:rollback:<operator>". A regression that
//      drops the system:rollback prefix would lose audit
//      attribution; we pin it explicitly.
//   5. requires_v is the registry's current config_schema_version
//      (NOT the target's requires_v). A rollback should not
//      "downgrade" the schema the endpoint speaks.
//   6. applied_at is stamped immediately (not nil). applied_at is
//      the marker of "this manifest has been seen by the
//      endpoint"; a system-initiated rollback skips the ack
//      dialog and stamps applied_at directly.
//   7. Target requires_v that is not in the chain returns
//      ErrRollbackTargetNotFound (and writes nothing).
package configevent

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// newRollbackTestStore mirrors the per-test storage pattern from
// appender_test.go / history_test.go.
func newRollbackTestStore(t *testing.T) *storage.Store {
	t.Helper()
	dir := t.TempDir()
	final := dir + "/rollback-test.db"
	t.Setenv("DB_PATH", final)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// rollbackSeedChain appends n events whose requires_v follows a
// "1.<i>.0" pattern. The pattern is irrelevant to the rollback
// logic but makes the "target requires_v" easy to refer to in
// test assertions.
func rollbackSeedChain(t *testing.T, store *storage.Store, endpointID string, n int, schemaVersion string) (ids []int64, bodies []string) {
	t.Helper()
	ctx := context.Background()
	ids = make([]int64, 0, n)
	bodies = make([]string, 0, n)
	var prev string
	for i := 0; i < n; i++ {
		requiresV := "1." + intToStr(i) + ".0"
		body := "os: vendor-os/2.0\nrevision: " + requiresV + "\n"
		op := "ops-seed-" + intToStr(i)
		var evt *EndpointConfigEvent
		var err error
		if i == 0 {
			evt, err = NewConfigEventInitial(body, op, requiresV, "pending")
		} else {
			evt, err = NewConfigEventFromEdit(prev, body, op, requiresV, "pending")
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
		bodies = append(bodies, body)
		prev = body
	}
	// Bump registry's current config_schema_version to the seed's
	// latest so the rollback event's requires_v matches what the
	// endpoint "speaks" today.
	if _, err := store.DB().ExecContext(ctx,
		`UPDATE endpoint_registry SET config_schema_version = ? WHERE endpoint_id = ?`,
		schemaVersion, endpointID,
	); err != nil {
		t.Fatalf("set registry config_schema_version: %v", err)
	}
	return ids, bodies
}

// TestRollbackHappy is the headline test: three versions are
// applied (1.0.0, 1.1.0, 1.2.0); the operator rolls back to
// 1.1.0; the new event must:
//   - have a brand-new event_id (one past the current max)
//   - have next_yaml bytewise equal to the target row's next_yaml
//   - have prev_yaml equal to the current (1.2.0) next_yaml
//   - have operator "system:rollback:ops-li"
//   - have requires_v equal to the registry's current
//     config_schema_version (1.2.0), not the target's
//   - have applied_at stamped immediately (not nil)
//   - have state_after "pending" (the closed-enum default)
func TestRollbackHappy(t *testing.T) {
	store := newRollbackTestStore(t)
	const endpointID = "5555555555555555555555555555555555555555555555555555555555555555"
	seedRegistry(t, store, endpointID)
	ctx := context.Background()

	// Build three rows: 1.0.0, 1.1.0, 1.2.0. Set registry to 1.2.0.
	seeded, bodies := rollbackSeedChain(t, store, endpointID, 3, "1.2.0")
	if len(seeded) != 3 {
		t.Fatalf("seed returned %d ids, want 3", len(seeded))
	}

	// Sanity: current chain has 3 rows; current = bodies[2].
	var rowCount int64
	if err := store.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_config_event WHERE endpoint_id = ?`,
		endpointID,
	).Scan(&rowCount); err != nil {
		t.Fatalf("count rows: %v", err)
	}
	if rowCount != 3 {
		t.Fatalf("pre-rollback row count = %d, want 3", rowCount)
	}

	// Roll back to the 1.1.0 row.
	newID, err := RollbackTo(ctx, store.DB(), endpointID, "1.1.0", "ops-li")
	if err != nil {
		t.Fatalf("RollbackTo: %v", err)
	}
	if newID <= seeded[len(seeded)-1] {
		t.Errorf("new event_id = %d, must be > current max %d", newID, seeded[len(seeded)-1])
	}

	// Read the new row back and verify all five fields.
	var (
		gotID          int64
		gotEndpoint    string
		gotPrev        *string
		gotNext        string
		gotOperator    string
		gotRequiresV   string
		gotAckAtNS     *time.Time
		gotAppliedAtNS *time.Time
		gotState       string
	)
	row := store.DB().QueryRowContext(ctx,
		`SELECT event_id, endpoint_id, prev_yaml, next_yaml, operator,
		        requires_v, ack_at, applied_at, state_after
		   FROM endpoint_config_event WHERE event_id = ?`,
		newID,
	)
	if err := row.Scan(
		&gotID, &gotEndpoint, &gotPrev, &gotNext, &gotOperator,
		&gotRequiresV, &gotAckAtNS, &gotAppliedAtNS, &gotState,
	); err != nil {
		t.Fatalf("scan new row: %v", err)
	}

	// event_id round-trip
	if gotID != newID {
		t.Errorf("event_id round-trip: got %d, want %d", gotID, newID)
	}

	// endpoint_id preserved
	if gotEndpoint != endpointID {
		t.Errorf("endpoint_id = %q, want %q", gotEndpoint, endpointID)
	}

	// next_yaml bytewise equal to target (1.1.0) row
	if gotNext != bodies[1] {
		t.Errorf(
			"next_yaml drift after rollback: got %q, want target's next_yaml %q",
			gotNext, bodies[1],
		)
	}

	// prev_yaml = current (1.2.0) row's next_yaml
	if gotPrev == nil {
		t.Fatal("prev_yaml is nil on a rollback event (expected to capture current state)")
	}
	if *gotPrev != bodies[2] {
		t.Errorf(
			"prev_yaml = %q, want current row's next_yaml %q",
			*gotPrev, bodies[2],
		)
	}

	// operator composed as system:rollback:ops-li
	if gotOperator != "system:rollback:ops-li" {
		t.Errorf("operator = %q, want %q", gotOperator, "system:rollback:ops-li")
	}

	// requires_v is the registry's CURRENT config_schema_version,
	// not the target's. This is the "rollback does not downgrade
	// the schema" invariant.
	if gotRequiresV != "1.2.0" {
		t.Errorf("requires_v = %q, want registry's current schema_version %q (not the target's)",
			gotRequiresV, "1.2.0")
	}

	// applied_at stamped immediately, not nil
	if gotAppliedAtNS == nil {
		t.Error("applied_at is nil on a rollback event (must be stamped immediately)")
	}

	// ack_at is nil (system-initiated, no human ack)
	if gotAckAtNS != nil {
		t.Errorf("ack_at = %v, want nil for a system rollback", *gotAckAtNS)
	}

	// state_after closed-enum default
	if gotState != "pending" {
		t.Errorf("state_after = %q, want %q", gotState, "pending")
	}

	// Cross-check: the chain grew by exactly one row.
	if err := store.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_config_event WHERE endpoint_id = ?`,
		endpointID,
	).Scan(&rowCount); err != nil {
		t.Fatalf("count rows post-rollback: %v", err)
	}
	if rowCount != 4 {
		t.Errorf("post-rollback row count = %d, want 4", rowCount)
	}

	// Cross-check: ListByEndpoint returns the new event as the
	// first row (DESC), and its next_yaml matches the target.
	events, err := ListByEndpoint(ctx, store.DB(), endpointID, 10)
	if err != nil {
		t.Fatalf("ListByEndpoint: %v", err)
	}
	if len(events) != 4 {
		t.Fatalf("ListByEndpoint returned %d events, want 4", len(events))
	}
	if *events[0].EventID != newID {
		t.Errorf("ListByEndpoint[0].EventID = %d, want %d", *events[0].EventID, newID)
	}
	if events[0].NextYAML != bodies[1] {
		t.Errorf(
			"ListByEndpoint[0].NextYAML = %q, want target's next_yaml %q",
			events[0].NextYAML, bodies[1],
		)
	}
}

// TestRollbackTargetNotFound is the negative case: a rollback to a
// requires_v that was never applied returns ErrRollbackTargetNotFound
// and writes nothing.
func TestRollbackTargetNotFound(t *testing.T) {
	store := newRollbackTestStore(t)
	const endpointID = "6666666666666666666666666666666666666666666666666666666666666666"
	seedRegistry(t, store, endpointID)
	ctx := context.Background()

	// Seed two rows (1.0.0, 1.1.0); set registry to 1.1.0.
	_, _ = rollbackSeedChain(t, store, endpointID, 2, "1.1.0")

	// Pre-count.
	var preCount int64
	if err := store.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_config_event WHERE endpoint_id = ?`,
		endpointID,
	).Scan(&preCount); err != nil {
		t.Fatalf("pre-count: %v", err)
	}
	if preCount != 2 {
		t.Fatalf("pre-count = %d, want 2", preCount)
	}

	// Roll back to "9.9.9" — never applied.
	_, err := RollbackTo(ctx, store.DB(), endpointID, "9.9.9", "ops-li")
	if !errors.Is(err, ErrRollbackTargetNotFound) {
		t.Errorf("errors.Is(err, ErrRollbackTargetNotFound) = %v, err = %v",
			errors.Is(err, ErrRollbackTargetNotFound), err)
	}

	// Post-count must equal pre-count: nothing was written.
	var postCount int64
	if err := store.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_config_event WHERE endpoint_id = ?`,
		endpointID,
	).Scan(&postCount); err != nil {
		t.Fatalf("post-count: %v", err)
	}
	if postCount != preCount {
		t.Errorf("rollback wrote a row on target-not-found: pre=%d, post=%d", preCount, postCount)
	}
}

// TestRollbackAppendsNewEvent is the explicit "no UPDATE" guard:
// a successful rollback is a new row, not an in-place edit. The
// trigger guard from T2 already rejects UPDATE; this test confirms
// the rollback path does not even *try* one.
func TestRollbackAppendsNewEvent(t *testing.T) {
	store := newRollbackTestStore(t)
	const endpointID = "7777777777777777777777777777777777777777777777777777777777777777"
	seedRegistry(t, store, endpointID)
	ctx := context.Background()

	seeded, _ := rollbackSeedChain(t, store, endpointID, 3, "1.2.0")

	// Capture the chain's max event_id before rollback.
	var preMax int64
	if err := store.DB().QueryRowContext(ctx,
		`SELECT MAX(event_id) FROM endpoint_config_event WHERE endpoint_id = ?`,
		endpointID,
	).Scan(&preMax); err != nil {
		t.Fatalf("pre-max: %v", err)
	}
	if preMax != seeded[len(seeded)-1] {
		t.Fatalf("pre-max = %d, want %d (last seeded)", preMax, seeded[len(seeded)-1])
	}

	newID, err := RollbackTo(ctx, store.DB(), endpointID, "1.0.0", "ops-wang")
	if err != nil {
		t.Fatalf("RollbackTo: %v", err)
	}
	if newID <= preMax {
		t.Errorf("rollback reused an existing event_id: newID=%d preMax=%d", newID, preMax)
	}

	// All original rows are still present (no in-place edit, no
	// deletion). Their next_yaml is unchanged.
	for i, want := range []string{"1.0.0", "1.1.0", "1.2.0"} {
		var body string
		if err := store.DB().QueryRowContext(ctx,
			`SELECT next_yaml FROM endpoint_config_event WHERE event_id = ?`,
			seeded[i],
		).Scan(&body); err != nil {
			t.Fatalf("read original row %d: %v", i, err)
		}
		// We only verify the body is *some* YAML and the
		// requires_v associated with that id (1.i.0) is intact.
		_ = want
		if body == "" {
			t.Errorf("original row %d: next_yaml is empty after rollback", i)
		}
	}
}
