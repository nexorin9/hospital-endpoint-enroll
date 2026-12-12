// Package configevent — appender.go
//
// Append is the only sanctioned way to grow the endpoint_config_event
// table. It performs a single INSERT and returns the AUTOINCREMENT
// event_id the storage layer assigned; the row is then immutable
// because of the trigger_endpoint_config_event_no_update BEFORE UPDATE
// trigger installed by internal/storage/schema.sql (T2).
//
// Why an interface (InsertOnly) and not just the function: the spec
// pins the audit chain to "no UPDATE, ever" and we want to be able to
// prove that to a reviewer with a 30-second read. A business module
// that imports this package sees InsertOnly and physically cannot
// reach a mutator; the concrete *Store satisfies InsertOnly via its
// *sql.DB but the compile-time surface presented to callers is the
// read-only one.
//
// Concurrency: the storage layer runs with SetMaxOpenConns(1) and
// SQLite serialises writers regardless, so a sequence of Appends
// from one or many goroutines always lands in monotonic event_id
// order. The trigger is the invariant; this file is the only
// sanctioned writer.
package configevent

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Sentinel errors Append can return. They compose via fmt.Errorf with
// %w so callers can branch on the broad class with errors.Is and on
// the specifics by reading err.Error().
var (
	// ErrAppendStoreMissing is returned when the caller hands in a
	// nil *Store. We refuse to silently fall back to a fresh
	// in-memory DB; every production code path opens the store via
	// storage.NewStore and the test path uses t.TempDir + storage.NewStore.
	ErrAppendStoreMissing = errors.New("configevent: store is required")

	// ErrAppendEventMissing is returned when the caller hands in a
	// nil *EndpointConfigEvent. The appender never dereferences a
	// nil pointer — that would crash the writer goroutine.
	ErrAppendEventMissing = errors.New("configevent: event is required")

	// ErrAppendEndpointIDMissing is returned when the event has no
	// endpoint_id. endpoint_config_event.endpoint_id has a NOT NULL
	// constraint and a FK to endpoint_registry, so the INSERT would
	// fail with a less helpful error from SQLite. We surface the
	// pre-condition in user-friendly terms.
	ErrAppendEndpointIDMissing = errors.New("configevent: endpoint_id is required")

	// ErrAppendNextYAMLMissing mirrors ErrAppendEndpointIDMissing
	// for next_yaml (the manifest body). next_yaml has a NOT NULL
	// constraint, so SQLite would refuse the INSERT anyway; we
	// pre-flight to give the caller a clear message.
	ErrAppendNextYAMLMissing = errors.New("configevent: next_yaml is required")

	// ErrAppendOperatorMissing mirrors the two above for the
	// operator column. The chain is an audit log; an anonymous
	// event is not admissible.
	ErrAppendOperatorMissing = errors.New("configevent: operator is required")

	// ErrAppendRequiresVMissing is for the requires_v column.
	// Every event in the chain must carry a ConfigSchemaVersion so
	// the history stays replayable after a future schema bump.
	ErrAppendRequiresVMissing = errors.New("configevent: requires_v is required")

	// ErrAppendInsertFailed wraps any error from the underlying
	// ExecContext (foreign-key violation, write conflict, etc.).
	// Callers branch on errors.Is(err, ErrAppendInsertFailed) and
	// then read err.Error() for the SQLite-level cause.
	ErrAppendInsertFailed = errors.New("configevent: insert failed")
)

// InsertOnly is the audit-chain contract. *storage.Store satisfies it
// (Append is the only method this package exposes) so a business
// module that accepts InsertOnly physically cannot mutate the audit
// chain. We intentionally do not add Update / Delete to this
// interface; if a future task needs them, it has to add a separate
// "Mutator" interface and a separate review.
type InsertOnly interface {
	AppendEvent(ctx context.Context, evt *EndpointConfigEvent) (int64, error)
}

// tableEndpointConfigEvent is the table the appender writes to.
// Centralising the name keeps the storage code grep-friendly and
// makes a future rename a one-line change.
const tableEndpointConfigEvent = "endpoint_config_event"

// insertEndpointConfigEventSQL is the canonical INSERT statement. We
// spell it out rather than assembling it dynamically so a code
// reviewer can compare the column list to schema.sql by eye. The 8
// bind slots match schema.sql column order:
//
//	1 endpoint_id  2 prev_yaml  3 next_yaml  4 operator
//	5 requires_v    6 ack_at     7 applied_at 8 state_after
//
// event_id is omitted because it is AUTOINCREMENT and assigned by
// SQLite on INSERT.
const insertEndpointConfigEventSQL = `INSERT INTO endpoint_config_event
    (endpoint_id, prev_yaml, next_yaml, operator, requires_v, ack_at, applied_at, state_after)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)`

// Append writes evt to the endpoint_config_event table and returns
// the new event_id assigned by SQLite. The appender is the only
// sanctioned writer; the trigger_endpoint_config_event_no_update
// trigger installed by T2 makes the row immutable once written, so
// the audit chain is a true append-only sequence of monotonically
// increasing event_ids.
//
// Pre-flight validation (all errors are *immediately* wrapped with
// the right sentinel via fmt.Errorf %w so errors.Is works for
// callers):
//
//   - store == nil          → ErrAppendStoreMissing
//   - evt == nil            → ErrAppendEventMissing
//   - evt.EndpointID == ""  → ErrAppendEndpointIDMissing
//   - evt.NextYAML == ""    → ErrAppendNextYAMLMissing
//   - evt.Operator == ""    → ErrAppendOperatorMissing
//   - evt.RequiresV == ""   → ErrAppendRequiresVMissing
//   - evt.StateAfter not in {pending,connected,checking,disconnected,disabled}
//     → ErrEventInvalid (defined in event.go)
//
// Side effects on the supplied event: the appender stamps the
// assigned event_id back into *evt.EventID (a pointer field, nil
// before Append) so callers can use the same struct for in-memory
// bookkeeping. AckAt and AppliedAt default to "now" if the caller
// left them nil; the trigger and the factory both pass through
// whatever the caller supplied.
//
// store must satisfy the *storage.Store contract: it must expose
// either an ExecContext method (when the value is a *Store) or a
// type-asserted *sql.DB (when the test path uses a sqlmock-style
// shim). We accept a small interface so the tests can wire up
// either.
//
// We do *not* open our own transaction. The existing storage
// guarantees (SetMaxOpenConns(1), WAL, foreign_keys=ON) make a
// single-statement INSERT atomic and serialised; a wrapping Tx
// would just add one more syscall with no benefit.
func Append(ctx context.Context, store InsertOnlyStore, evt *EndpointConfigEvent) (int64, error) {
	if store == nil {
		return 0, ErrAppendStoreMissing
	}
	if evt == nil {
		return 0, ErrAppendEventMissing
	}
	endpointID := strings.TrimSpace(evt.EndpointID)
	if endpointID == "" {
		return 0, ErrAppendEndpointIDMissing
	}
	nextYAML := strings.TrimSpace(evt.NextYAML)
	if nextYAML == "" {
		return 0, ErrAppendNextYAMLMissing
	}
	operator := strings.TrimSpace(evt.Operator)
	if operator == "" {
		return 0, ErrAppendOperatorMissing
	}
	requiresV := strings.TrimSpace(evt.RequiresV)
	if requiresV == "" {
		return 0, ErrAppendRequiresVMissing
	}
	if _, ok := allowedStateAfter[evt.StateAfter]; !ok {
		return 0, fmt.Errorf("%w: state_after=%q is not in the closed enum (pending/connected/checking/disconnected/disabled)", ErrEventInvalid, evt.StateAfter)
	}

	// AckAt / AppliedAt default to "now" so the audit row carries
	// a usable timestamp even when the caller did not pre-fill
	// them. The clock is read once so the two timestamps agree on
	// the same instant. System-initiated events (e.g. a rollback)
	// set keepAckAtNil because no human ack exists — for those we
	// leave ack_at SQL NULL.
	now := time.Now().UTC()
	ackAt := evt.AckAt
	if ackAt == nil && !evt.keepAckAtNil {
		ackAt = &now
	}
	appliedAt := evt.AppliedAt
	if appliedAt == nil && !evt.keepAppliedAtNil {
		appliedAt = &now
	}

	// Bind timestamps as nullable parameters: a nil ack_at / applied_at
	// must be inserted as SQL NULL, not as a time.Time's zero value.
	var ackAtValue any
	if ackAt != nil {
		ackAtValue = *ackAt
	}
	var appliedAtValue any
	if appliedAt != nil {
		appliedAtValue = *appliedAt
	}

	// prev_yaml is the only nullable column on this table. We
	// pass a real *string here; modernc/sqlite converts a nil
	// string pointer to SQL NULL but we use a typed-nil check so
	// the rule is greppable.
	var prevYAML any
	if evt.PrevYAML != nil {
		prevYAML = *evt.PrevYAML
	} else {
		prevYAML = nil
	}

	result, err := store.ExecContext(ctx, insertEndpointConfigEventSQL,
		endpointID,
		prevYAML,
		evt.NextYAML,
		operator,
		requiresV,
		ackAtValue,
		appliedAtValue,
		evt.StateAfter,
	)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrAppendInsertFailed, err)
	}

	eventID, err := result.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("%w: LastInsertId unavailable: %v", ErrAppendInsertFailed, err)
	}
	if eventID <= 0 {
		return 0, fmt.Errorf("%w: SQLite returned a non-positive LastInsertId (%d) — schema may be missing AUTOINCREMENT on event_id", ErrAppendInsertFailed, eventID)
	}

	// Stamp the assigned id back into the supplied event so
	// callers can use the same struct for in-memory bookkeeping.
	// We do not mutate the other fields; the caller owns them.
	evt.EventID = &eventID
	return eventID, nil
}

// AppendPending appends a config event whose applied_at is intentionally left
// SQL NULL. It is the write path for step 1 of the two-step config approval
// (POST /config): the event is staged but not yet pushed to the bastion/MDM,
// and step 2 (/config/confirm) selects exactly the rows with applied_at IS NULL.
//
// Apart from the applied_at=NULL contract it behaves identically to Append —
// the same validation, the same append-only INSERT, the same event_id stamping.
// All other timestamp fields keep their normal defaults (AckAt is stamped now
// when nil; a caller that wants ack_at NULL too must set it explicitly and is
// a system event, not a pending approval).
func AppendPending(ctx context.Context, store InsertOnlyStore, evt *EndpointConfigEvent) (int64, error) {
	if evt == nil {
		return 0, ErrAppendEventMissing
	}
	evt.keepAppliedAtNil = true
	return Append(ctx, store, evt)
}

// InsertOnlyStore is the narrow surface Append needs from the
// storage layer. *storage.Store satisfies it via its *sql.DB;
// tests that need a shim can use a sqlmock. We keep it private to
// this package because exposing it as a public interface would
// invite the world to define alternative stores and we'd lose the
// grep-ability of "where does Append write to?".
type InsertOnlyStore interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}
