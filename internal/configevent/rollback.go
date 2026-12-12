// Package configevent — rollback.go
//
// RollbackTo is the "go back to a known-good version" entry point.
// It is the only sanctioned way to revert an endpoint's manifest
// without manually editing the chain.
//
// The function is *append-only*: it never UPDATEs an existing
// endpoint_config_event row. Instead it:
//
//  1. Looks up the target event (endpoint_id, requires_v=target)
//     and captures its next_yaml as the *next* state of the
//     rollback event.
//  2. Looks up the current (most recent) next_yaml for endpoint_id
//     and uses it as the *prev* state of the rollback event.
//  3. Looks up the registry's current config_schema_version (so the
//     new event's requires_v matches the schema the endpoint
//     currently speaks, not the schema the target spoke — a v1.0.0
//     target row does not "downgrade" the live config schema).
//  4. Appends a single new event with operator "system:rollback"
//     (or "system:rollback:<operator>" when the caller passes one)
//     and applied_at = now. The row is immutable the moment the
//     appender returns; the chain gains a new tail entry that
//     documents the revert.
//
// The trigger_endpoint_config_event_no_update guard installed by
// T2 is the audit-chain invariant — RollbackTo is the only path
// that can materially change what an endpoint *will run*, and it
// does so by adding a row, never by editing one.
package configevent

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// SystemRollbackOperator is the literal operator string stamped on
// every rollback event. The same value is also the prefix for
// operator-tagged rollback events (see RollbackTo for the exact
// composition). Constants over magic strings keep the audit log
// greppable.
const SystemRollbackOperator = "system:rollback"

// Sentinel errors RollbackTo can return. They compose via
// fmt.Errorf with %w so callers can branch on the broad class with
// errors.Is and on the specifics by reading err.Error().
var (
	// ErrRollbackStoreMissing is returned when the caller hands in
	// a nil store. Same rationale as the appender / history
	// sentinels.
	ErrRollbackStoreMissing = errors.New("configevent: rollback: store is required")

	// ErrRollbackEndpointIDMissing is returned when endpoint_id is
	// blank. The SQL queries have no useful default; we prefer a
	// loud failure to silent mismatch.
	ErrRollbackEndpointIDMissing = errors.New("configevent: rollback: endpoint_id is required")

	// ErrRollbackTargetRequiresVMissing is returned when the
	// caller did not specify which version to roll back to.
	ErrRollbackTargetRequiresVMissing = errors.New("configevent: rollback: target requires_v is required")

	// ErrRollbackOperatorMissing is returned when the caller did
	// not supply a triggering operator (for audit). The function
	// will still stamp "system:rollback" on the row, but we
	// require the human attribution to be explicit.
	ErrRollbackOperatorMissing = errors.New("configevent: rollback: operator is required")

	// ErrRollbackTargetNotFound is returned when no event exists
	// for (endpoint_id, target requires_v). The caller asked for a
	// version that was never applied to this endpoint.
	ErrRollbackTargetNotFound = errors.New("configevent: rollback: target requires_v not found in chain")

	// ErrRollbackSourceMissing is returned when the endpoint has
	// no events at all (cannot roll back from nothing). This is a
	// distinct error from ErrRollbackTargetNotFound so the panel
	// can show two different messages.
	ErrRollbackSourceMissing = errors.New("configevent: rollback: no prior event to rollback from")

	// ErrRollbackRequiresVMissing is returned when the registry
	// row has no config_schema_version (shouldn't happen for a
	// properly enrolled endpoint, but we surface it explicitly).
	ErrRollbackRequiresVMissing = errors.New("configevent: rollback: endpoint has no config_schema_version")

	// ErrRollbackAppendFailed wraps any error from the underlying
	// Append call. Callers branch on errors.Is(err,
	// ErrRollbackAppendFailed) and read err.Error() for the
	// SQLite-level cause.
	ErrRollbackAppendFailed = errors.New("configevent: rollback: append failed")
)

// RollbackStore is the read+write surface RollbackTo needs. It is
// the union of HistoryStore and InsertOnlyStore (defined in
// appender.go) — QueryContext + QueryRowContext for the lookup
// phase, ExecContext for the append phase. *sql.DB, *sql.Tx and
// *storage.Store all satisfy it.
type RollbackStore interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// rollbackLookupTargetSQL finds the most recent event whose
// requires_v matches the target. We order by event_id DESC and take
// 1 row, so a chain that has the same requires_v applied multiple
// times (e.g. a re-deploy) rolls back to the latest one.
const rollbackLookupTargetSQL = `SELECT next_yaml FROM endpoint_config_event
    WHERE endpoint_id = ? AND requires_v = ?
    ORDER BY event_id DESC
    LIMIT 1`

// rollbackLookupCurrentSQL finds the most recent event regardless of
// requires_v. Its next_yaml is what the endpoint is *currently*
// running, so it becomes the prev_yaml of the rollback event.
const rollbackLookupCurrentSQL = `SELECT next_yaml FROM endpoint_config_event
    WHERE endpoint_id = ?
    ORDER BY event_id DESC
    LIMIT 1`

// rollbackLookupSchemaVersionSQL fetches the registry's
// config_schema_version, which we stamp as the rollback event's
// requires_v. We deliberately do NOT use the target row's
// requires_v here: a rollback to an old target should not
// "downgrade" the schema the endpoint currently speaks.
const rollbackLookupSchemaVersionSQL = `SELECT config_schema_version FROM endpoint_registry
    WHERE endpoint_id = ?`

// RollbackTo appends a new endpoint_config_event row that reverts
// endpointID to the next_yaml of the event whose requires_v equals
// targetRequiresV. It returns the new event_id.
//
// Pre-flight validation:
//
//	store == nil            → ErrRollbackStoreMissing
//	endpointID blank        → ErrRollbackEndpointIDMissing
//	targetRequiresV blank   → ErrRollbackTargetRequiresVMissing
//	operator blank          → ErrRollbackOperatorMissing
//
// Lookup-phase errors:
//
//	no row for (endpoint_id, targetRequiresV) → ErrRollbackTargetNotFound
//	no rows at all for endpoint_id             → ErrRollbackSourceMissing
//	no registry row for endpoint_id            → ErrRollbackRequiresVMissing
//
// Append-phase errors (from the appender) are wrapped with
// ErrRollbackAppendFailed so the caller can branch on it
// separately from the pre-flight sentinels.
//
// The new event's operator is composed as
// "system:rollback:<operator>" (e.g. "system:rollback:ops-li") so the
// audit chain still shows the human trigger next to the system
// attribution. The ApplyAt timestamp is stamped as time.Now().UTC();
// AckAt is left nil because no human ack is involved in a
// system-initiated rollback.
func RollbackTo(ctx context.Context, store RollbackStore, endpointID, targetRequiresV, operator string) (int64, error) {
	if store == nil {
		return 0, ErrRollbackStoreMissing
	}
	endpointID = strings.TrimSpace(endpointID)
	if endpointID == "" {
		return 0, ErrRollbackEndpointIDMissing
	}
	targetRequiresV = strings.TrimSpace(targetRequiresV)
	if targetRequiresV == "" {
		return 0, ErrRollbackTargetRequiresVMissing
	}
	operator = strings.TrimSpace(operator)
	if operator == "" {
		return 0, ErrRollbackOperatorMissing
	}

	// 1. Find the target row's next_yaml.
	var targetNextYAML string
	if err := store.QueryRowContext(ctx, rollbackLookupTargetSQL, endpointID, targetRequiresV).Scan(&targetNextYAML); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, fmt.Errorf("%w: endpoint_id=%q target requires_v=%q", ErrRollbackTargetNotFound, endpointID, targetRequiresV)
		}
		return 0, fmt.Errorf("%w: target lookup: %v", ErrRollbackAppendFailed, err)
	}

	// 2. Find the most recent event's next_yaml (the "current" we
	//    are rolling back from). If the chain is empty, the
	//    endpoint has no events at all and rollback is undefined.
	var currentNextYAML string
	if err := store.QueryRowContext(ctx, rollbackLookupCurrentSQL, endpointID).Scan(&currentNextYAML); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, fmt.Errorf("%w: endpoint_id=%q has no events", ErrRollbackSourceMissing, endpointID)
		}
		return 0, fmt.Errorf("%w: current lookup: %v", ErrRollbackAppendFailed, err)
	}

	// 3. Find the registry's current config_schema_version; this
	//    is what the rollback event's requires_v should be.
	var schemaVersion string
	if err := store.QueryRowContext(ctx, rollbackLookupSchemaVersionSQL, endpointID).Scan(&schemaVersion); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, fmt.Errorf("%w: endpoint_id=%q has no registry row", ErrRollbackRequiresVMissing, endpointID)
		}
		return 0, fmt.Errorf("%w: schema_version lookup: %v", ErrRollbackAppendFailed, err)
	}

	// 4. Compose the audit row. operator is fixed to
	//    "system:rollback:<operator>" so the chain still shows
	//    the human trigger. The appender's pre-flight rejects
	//    state_after outside the closed enum; "pending" is the
	//    safe default for a rollback because the new manifest
	//    will be re-applied to the endpoint and the watcher /
	//    heartbeat paths will promote it to "connected" once
	//    the first heartbeat lands.
	now := time.Now().UTC()
	rollbackOperator := SystemRollbackOperator + ":" + operator
	prev := currentNextYAML
	evt, err := NewConfigEventFromEdit(
		prev,           // prev = current
		targetNextYAML, // next = target's historic next_yaml
		rollbackOperator,
		schemaVersion,
		DefaultInitialStateAfter,
	)
	if err != nil {
		return 0, fmt.Errorf("%w: build event: %v", ErrRollbackAppendFailed, err)
	}
	evt.EndpointID = endpointID
	// Rollback is system-initiated; the new event is already
	// "applied" the moment it lands in the chain. Stamping
	// AppliedAt now keeps the audit row consistent.
	evt.AppliedAt = &now
	// AckAt stays nil: no human ack is involved in a system
	// rollback. Tell the appender not to auto-stamp it with "now"
	// so ack_at is written as SQL NULL.
	evt.keepAckAtNil = true

	// 5. Append. The appender will stamp EventID and return it.
	newID, err := Append(ctx, store, evt)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrRollbackAppendFailed, err)
	}
	return newID, nil
}
