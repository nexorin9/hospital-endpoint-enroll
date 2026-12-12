// Package configevent — history.go
//
// ListByEndpoint is the read side of the audit chain. The appender
// (T18) is the only sanctioned writer; this file materialises the
// "what happened to this endpoint, most-recent first" view that the
// panel, the rollback workflow, and the E2E scripts all depend on.
//
// The query is intentionally simple — SELECT 9 columns from
// endpoint_config_event WHERE endpoint_id=? ORDER BY event_id DESC
// LIMIT ? — and mirrors the index already installed by
// internal/storage/schema.sql:
//
//	CREATE INDEX config_event_endpoint
//	    ON endpoint_config_event(endpoint_id, event_id DESC)
//
// so even at audit-chain length O(thousands) per endpoint the planner
// can satisfy this query from the index without scanning the table.
// The LIMIT is applied at the SQL level (not in Go) so a future
// pagination cursor can be added without changing the function
// signature.
//
// We expose a small HistoryStore interface (just QueryContext +
// QueryRowContext) so the test path can hand in a sqlmock-style
// shim. *sql.DB and *sql.Tx both satisfy it.
package configevent

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// Sentinel errors ListByEndpoint can return. They compose via
// fmt.Errorf with %w so callers can branch on the broad class with
// errors.Is and on the specifics by reading err.Error().
var (
	// ErrHistoryStoreMissing is returned when the caller hands in a
	// nil store. We refuse to silently fall back to a fresh
	// in-memory DB; every production path opens the store via
	// storage.NewStore and the test path uses t.TempDir +
	// storage.NewStore.
	ErrHistoryStoreMissing = errors.New("configevent: history: store is required")

	// ErrHistoryEndpointIDMissing is returned when the endpoint_id
	// is blank. The SQL query has no useful default; an empty
	// endpoint_id would silently match all rows (if NULL) or
	// nothing (if "") and we prefer a loud failure.
	ErrHistoryEndpointIDMissing = errors.New("configevent: history: endpoint_id is required")

	// ErrHistoryLimitInvalid is returned when limit is non-positive.
	// The SQL contract is "LIMIT N" with N≥1; passing 0 or a
	// negative number is almost certainly a caller bug.
	ErrHistoryLimitInvalid = errors.New("configevent: history: limit must be > 0")

	// ErrHistoryQueryFailed wraps any error from QueryContext
	// (schema drift, driver failure, etc.). Callers branch on
	// errors.Is(err, ErrHistoryQueryFailed) and then read err.Error()
	// for the SQLite-level cause.
	ErrHistoryQueryFailed = errors.New("configevent: history: query failed")
)

// HistoryStore is the narrow read surface ListByEndpoint needs.
// *sql.DB, *sql.Tx and the in-process *storage.Store all satisfy
// it. We keep it public so test code can hand in a shim that records
// the SQL it was called with.
type HistoryStore interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// listByEndpointSQL is the canonical SELECT statement. We spell it
// out rather than building it dynamically so a code reviewer can
// compare the column list to schema.sql by eye. The 9 selected
// columns match EndpointConfigEvent (event.go) field-for-field; the
// ORDER BY event_id DESC matches the index order, and the LIMIT is
// applied at the SQL level.
const listByEndpointSQL = `SELECT event_id, endpoint_id, prev_yaml, next_yaml,
        operator, requires_v, ack_at, applied_at, state_after
    FROM endpoint_config_event
    WHERE endpoint_id = ?
    ORDER BY event_id DESC
    LIMIT ?`

// ListByEndpoint returns up to `limit` most-recent events for
// endpointID, ordered by event_id descending (newest first). It
// never returns nil; an endpoint with no events gets an empty slice
// and a nil error. Each returned EndpointConfigEvent has its
// EventID field populated (the auto-increment primary key from the
// table), so callers can use the value directly without a
// round-trip.
//
// Pre-flight validation:
//
//	store == nil         → ErrHistoryStoreMissing
//	endpointID blank     → ErrHistoryEndpointIDMissing
//	limit <= 0           → ErrHistoryLimitInvalid
//
// The query is parameterised; we do not interpolate caller values
// into the SQL string. time.Time columns (ack_at, applied_at) are
// scanned into *time.Time pointers, matching the on-disk nullability
// (NULL → nil pointer). prev_yaml is a nullable TEXT, scanned via
// sql.NullString and translated to *string for the struct field.
func ListByEndpoint(ctx context.Context, store HistoryStore, endpointID string, limit int) ([]EndpointConfigEvent, error) {
	if store == nil {
		return nil, ErrHistoryStoreMissing
	}
	endpointID = strings.TrimSpace(endpointID)
	if endpointID == "" {
		return nil, ErrHistoryEndpointIDMissing
	}
	if limit <= 0 {
		return nil, ErrHistoryLimitInvalid
	}

	rows, err := store.QueryContext(ctx, listByEndpointSQL, endpointID, limit)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrHistoryQueryFailed, err)
	}
	defer rows.Close()

	// Pre-allocate with a small cap; the SQL LIMIT bounds the actual
	// size so we never grow past that.
	events := make([]EndpointConfigEvent, 0, limit)
	for rows.Next() {
		var (
			evt         EndpointConfigEvent
			eventID     int64
			prevYAMLNS  sql.NullString
			ackAtNS     sql.NullTime
			appliedAtNS sql.NullTime
		)
		if err := rows.Scan(
			&eventID,
			&evt.EndpointID,
			&prevYAMLNS,
			&evt.NextYAML,
			&evt.Operator,
			&evt.RequiresV,
			&ackAtNS,
			&appliedAtNS,
			&evt.StateAfter,
		); err != nil {
			return nil, fmt.Errorf("%w: scan: %v", ErrHistoryQueryFailed, err)
		}
		evt.EventID = &eventID
		if prevYAMLNS.Valid {
			s := prevYAMLNS.String
			evt.PrevYAML = &s
		} else {
			evt.PrevYAML = nil
		}
		if ackAtNS.Valid {
			t := ackAtNS.Time
			evt.AckAt = &t
		}
		if appliedAtNS.Valid {
			t := appliedAtNS.Time
			evt.AppliedAt = &t
		}
		events = append(events, evt)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: rows: %v", ErrHistoryQueryFailed, err)
	}
	return events, nil
}
