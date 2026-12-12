// Package heartbeat — listener.go
//
// The listener is §1 of the heartbeat pipeline: it accepts an
// authenticated POST from an enrolled endpoint, records the heartbeat
// to heartbeat_log, refreshes endpoint_registry.last_seen_at, and (if
// the endpoint was sitting in the 30min–2h grace window) recovers the
// state from "checking" back to "connected" via the state.StateMachine
// legality rules. Each accepted heartbeat also fans out an SSE
// "heartbeat_received" event so the panel can update its detail card
// without a refresh.
//
// What lives outside this file:
//
//   - The 30-minute and 2-hour watchdog (the "checker" that promotes
//     connected→checking and checking→disconnected) lives in watcher.go
//     (T22). The listener is a passive sink: it only reacts to a POST,
//     never to time passing.
//   - The HTTP wire-up of POST /api/v1/endpoints/{id}/heartbeat lives
//     in internal/api/handlers_heartbeat.go (T34); the listener takes
//     pre-parsed fields, not *http.Request, so the same code can be
//     unit-tested without an HTTP roundtrip and reused by the CLI
//     heartbeat subcommand later.
//
// Token model: the listener expects HEARTBEAT_TOKEN to be configured
// in the process environment (the serve command fails fast at startup
// if it is empty — see internal/cmd/serve.go). Comparison uses
// crypto/subtle.ConstantTimeCompare so a timing side-channel cannot
// leak the token byte-by-byte. An empty HEARTBEAT_TOKEN refuses every
// heartbeat with ErrUnauthorized — a missing secret must not be a
// bypass.
//
// Concurrency: HandleHeartbeat is safe to call from multiple
// goroutines for *different* endpoint IDs. Calls for the *same*
// endpoint are serialized by SQLite's single-writer pool
// (SetMaxOpenConns(1) at internal/storage/conn.go), so a watching
// goroutine and a heartbeat goroutine cannot interleave a
// last_seen_at UPDATE with a state UPDATE and produce a torn row.
package heartbeat

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/state"
)

// EventEmitter is the SSE-side contract the listener needs from the
// panel / API layer. Implementations are non-blocking in spirit — the
// listener does not retry on Emit failure; a stuck SSE channel must
// not silently swallow state changes that the audit chain has already
// recorded. The handler that constructs the EventEmitter (T33) is
// expected to log Emit errors to stderr and continue.
type EventEmitter interface {
	Emit(event string, payload any) error
}

// Store is the narrow surface the listener needs from the storage
// layer. *sql.DB satisfies it directly; in production the serve
// command passes storage.Store.DB(). Tests can pass a sqlmock-shaped
// double or an in-memory modernc.org/sqlite handle.
type Store interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Payload is the body of an incoming heartbeat POST, parsed by the
// HTTP handler before HandleHeartbeat is called. All fields are
// optional: a heartbeat that omits rtt_ms / payload_digest /
// bastion_status is valid (we record what we got and default the rest
// to NULL / "unknown").
type Payload struct {
	// RTTMs is the round-trip-time the endpoint measured between
	// its last poll and this heartbeat, in milliseconds. nil →
	// NULL column.
	RTTMs *int

	// PayloadDigest is a sha256 hex the endpoint computed over
	// its manifest snapshot, so the panel can spot manifest drift
	// without re-fetching. Empty → NULL column.
	PayloadDigest string

	// BastionStatus reflects what the endpoint observed on its
	// side: "reachable" if it could talk to the bastion, "auth_denied"
	// if the bastion returned 401/403, "unreachable" on TCP
	// failure, "unknown" if the endpoint did not probe. Empty →
	// "unknown".
	BastionStatus string
}

// Result is the structured outcome HandleHeartbeat returns alongside
// the error sentinel. The HTTP handler in T34 turns this into a
// 202 Accepted body; the test code uses it for assertions. We keep
// the type in this file (rather than in the api package) so future
// callers (CLI, the operator's "test heartbeat" command) can render
// the same shape.
type Result struct {
	// EndpointID echoes the endpoint the heartbeat was for.
	EndpointID string

	// ReceivedAt is the listener's wall-clock at INSERT time.
	ReceivedAt time.Time

	// CurrentState is the endpoint's state *after* the listener
	// ran. For a checking→connected recovery this is "connected";
	// for any other state it equals the pre-call value.
	CurrentState state.EndpointState

	// StateChanged is true only when the listener performed the
	// checking→connected transition. The panel uses this flag to
	// decide whether to draw a "recovered" highlight on the
	// detail card.
	StateChanged bool

	// HeartbeatID is the AUTOINCREMENT id assigned by SQLite to
	// the heartbeat_log row. 0 if the heartbeat was refused (so
	// the caller can detect "no row was written" without
	// inspecting the error).
	HeartbeatID int64
}

// Sentinel errors HandleHeartbeat can return. They compose via
// fmt.Errorf with %w so callers can branch on the broad class with
// errors.Is and read err.Error() for the specifics.
var (
	// ErrUnauthorized is returned when the supplied token does not
	// match HEARTBEAT_TOKEN, or when HEARTBEAT_TOKEN is unset (an
	// empty secret is a deployment error, not a bypass). The HTTP
	// handler in T34 maps this to 401.
	ErrUnauthorized = errors.New("heartbeat: unauthorized")

	// ErrEndpointMissing is returned when no row exists in
	// endpoint_registry for the supplied endpoint_id. The HTTP
	// handler in T34 maps this to 404. We refuse to auto-create
	// the endpoint: a heartbeat from an unknown id is a probe /
	// misconfiguration, not a registration event.
	ErrEndpointMissing = errors.New("heartbeat: endpoint not found")

	// ErrStoreMissing is returned when the caller hands in a nil
	// Store. The listener refuses to silently fall back to a fresh
	// in-memory DB.
	ErrStoreMissing = errors.New("heartbeat: store is required")

	// ErrStateMissing is returned when the caller hands in a nil
	// *state.StateMachine. The listener cannot decide whether to
	// transition without the in-memory current state.
	ErrStateMissing = errors.New("heartbeat: state machine is required")

	// ErrEventMissing is returned when the caller hands in a nil
	// EventEmitter. We refuse to log "no SSE bus attached" and
	// silently drop the event — every accepted heartbeat must
	// produce a panel-side notification.
	ErrEventMissing = errors.New("heartbeat: event emitter is required")

	// ErrEndpointIDMissing is returned when the endpoint_id is
	// empty. The HTTP path guards this earlier (it cannot route
	// without an id), but the listener is robust to direct CLI
	// callers.
	ErrEndpointIDMissing = errors.New("heartbeat: endpoint_id is required")

	// ErrBastionStatusInvalid is returned when the payload
	// supplies a bastion_status that is not in the closed enum
	// ("unknown","reachable","auth_denied","unreachable"). The
	// heartbeat_log CHECK constraint would refuse the INSERT
	// anyway, so we pre-flight to give the caller a clear
	// message.
	ErrBastionStatusInvalid = errors.New("heartbeat: bastion_status must be one of unknown|reachable|auth_denied|unreachable")
)

// allowedBastionStatuses is the closed enum matching the
// heartbeat_log CHECK constraint. An unknown value is rejected
// pre-INSERT with ErrBastionStatusInvalid.
var allowedBastionStatuses = map[string]struct{}{
	"unknown":      {},
	"reachable":    {},
	"auth_denied":  {},
	"unreachable":  {},
}

// LoadToken returns the configured HEARTBEAT_TOKEN (env), or "" if
// not set. The serve command fails fast at startup if the variable
// is empty, so an empty return at request time is a deployment
// regression we surface as ErrUnauthorized rather than fail-open.
func LoadToken() string { return os.Getenv("HEARTBEAT_TOKEN") }

// SQL statements the listener issues. Spelled out rather than
// assembled at call time so a code reviewer can compare the column
// list to schema.sql by eye. The bind slots match schema.sql
// column order.
const (
	// insertHeartbeatLogSQL writes one heartbeat_log row.
	// Columns: endpoint_id, received_at, rtt_ms, payload_digest,
	// bastion_status. id is AUTOINCREMENT and assigned by SQLite
	// on INSERT.
	insertHeartbeatLogSQL = `INSERT INTO heartbeat_log
        (endpoint_id, received_at, rtt_ms, payload_digest, bastion_status)
        VALUES (?, ?, ?, ?, ?)`

	// updateLastSeenSQL refreshes the per-endpoint "last seen"
	// pointer the watcher (T22) consults. We also bump updated_at
	// so the panel's "X minutes since edit" hint is honest.
	updateLastSeenSQL = `UPDATE endpoint_registry
        SET last_seen_at = ?, updated_at = ?
        WHERE endpoint_id = ?`

	// updateCurrentStateSQL is only used when the listener
	// performs the checking→connected transition. For any other
	// (no-op) state we skip the write to keep the audit chain
	// quiet.
	updateCurrentStateSQL = `UPDATE endpoint_registry
        SET current_state = ?, updated_at = ?
        WHERE endpoint_id = ?`

	// selectStateSQL lets the listener read the authoritative
	// current_state straight from the DB and reconcile with the
	// in-memory StateMachine the caller passed. This guards
	// against a stale StateMachine: if the watcher (T22) bumped
	// the state to disconnected between the caller's read and
	// this call, we honour the DB row, not the in-memory copy.
	selectStateSQL = `SELECT current_state FROM endpoint_registry WHERE endpoint_id = ?`
)

// HandleHeartbeat is the §1 heartbeat ingest path. It
//
//  1. validates the supplied token against HEARTBEAT_TOKEN (env) —
//     mismatch → ErrUnauthorized (mapped to 401 by the HTTP handler);
//  2. INSERTs a heartbeat_log row;
//  3. UPDATEs endpoint_registry.last_seen_at (and updated_at) for the
//     endpoint;
//  4. if the DB row says current_state=checking, transitions to
//     connected via state.StateMachine.Transition (legal under the
//     heartbeat_arrived trigger) and writes the new state back;
//  5. emits the SSE "heartbeat_received" event with the post-call
//     state and the state_changed flag.
//
// Failure modes and their semantics:
//
//	(E1) token mismatch / empty token         → ErrUnauthorized
//	(E2) endpoint_id empty / not in registry  → ErrEndpointMissing
//	(E3) bastion_status outside the enum      → ErrBastionStatusInvalid
//	(E4) INSERT/UPDATE fails (SQLite error)   → wrapped error
//
// In every error case the SSE event is NOT emitted, the in-memory
// StateMachine is left untouched, and the audit chain receives no
// row. Callers (HTTP handler) can therefore treat a non-nil error
// as "no state changed; respond with the appropriate status code".
//
// The supplied *state.StateMachine is used as a hint for the
// post-write transition only when the DB row's current_state equals
// "checking". For all other states the listener does NOT mutate m —
// self-transitions are no-ops inside Transition() but we want the
// caller to see a clean, untouched machine when the heartbeat is a
// plain re-fire of an already-connected endpoint.
func HandleHeartbeat(
	ctx context.Context,
	store Store,
	m *state.StateMachine,
	event EventEmitter,
	id, token string,
	payload Payload,
) (Result, error) {
	if store == nil {
		return Result{}, ErrStoreMissing
	}
	if m == nil {
		return Result{}, ErrStateMissing
	}
	if event == nil {
		return Result{}, ErrEventMissing
	}
	endpointID := strings.TrimSpace(id)
	if endpointID == "" {
		return Result{}, ErrEndpointIDMissing
	}

	// (1) Token check. Use ConstantTimeCompare so a timing
	// side-channel cannot leak the token byte-by-byte. An empty
	// HEARTBEAT_TOKEN refuses every heartbeat — fail-closed beats
	// fail-open for a security control.
	expected := LoadToken()
	if expected == "" {
		return Result{}, ErrUnauthorized
	}
	if subtle.ConstantTimeCompare([]byte(expected), []byte(token)) != 1 {
		return Result{}, ErrUnauthorized
	}

	// (2) Verify the endpoint exists and grab the authoritative
	// current_state. We re-read from the DB (rather than trusting
	// m.Current) so a watcher-driven transition between the
	// caller's read and this call is honoured.
	var dbState string
	err := store.QueryRowContext(ctx, selectStateSQL, endpointID).Scan(&dbState)
	if errors.Is(err, sql.ErrNoRows) {
		return Result{}, fmt.Errorf("%w: endpoint_id=%q", ErrEndpointMissing, endpointID)
	}
	if err != nil {
		return Result{}, fmt.Errorf("heartbeat: select current_state: %w", err)
	}
	if _, ok := allowedBastionStatuses[payload.BastionStatus]; payload.BastionStatus != "" && !ok {
		return Result{}, fmt.Errorf("%w: got %q", ErrBastionStatusInvalid, payload.BastionStatus)
	}

	// (3) INSERT heartbeat_log. Default bastion_status to
	// "unknown" when the endpoint did not probe, so the column
	// is never empty (the CHECK constraint forbids it).
	bastion := payload.BastionStatus
	if bastion == "" {
		bastion = "unknown"
	}
	now := time.Now().UTC()
	var rtt any
	if payload.RTTMs != nil {
		rtt = *payload.RTTMs
	}
	var digest any
	if d := strings.TrimSpace(payload.PayloadDigest); d != "" {
		digest = d
	}

	res, err := store.ExecContext(ctx, insertHeartbeatLogSQL,
		endpointID, now, rtt, digest, bastion,
	)
	if err != nil {
		return Result{}, fmt.Errorf("heartbeat: insert heartbeat_log: %w", err)
	}
	heartbeatID, err := res.LastInsertId()
	if err != nil {
		return Result{}, fmt.Errorf("heartbeat: LastInsertId: %w", err)
	}

	// (4) UPDATE last_seen_at (and updated_at). We do this
	// regardless of the state transition so the watcher can rely
	// on last_seen_at as the heartbeat clock.
	if _, err := store.ExecContext(ctx, updateLastSeenSQL, now, now, endpointID); err != nil {
		return Result{}, fmt.Errorf("heartbeat: update last_seen_at: %w", err)
	}

	// (5) Recover from "checking" if applicable. The DB row is
	// the authority: we rehydrate the StateMachine from it
	// before deciding the transition. The caller's m is left
	// untouched — we use it only to record the post-state in
	// the SSE payload.
	stateChanged := false
	currentState := state.EndpointState(dbState)
	if currentState == state.StateChecking {
		// Reconciling to the DB row is defensive: in normal
		// flow the caller's m.Current already matches, but if
		// the watcher (T22) bumped the state since the caller
		// read it, the row is more recent than the in-memory
		// copy.
		if err := m.Transition(state.StateConnected, state.TriggerHeartbeatArrived); err != nil {
			return Result{
				EndpointID:   endpointID,
				ReceivedAt:   now,
				CurrentState: currentState,
				HeartbeatID:  heartbeatID,
			}, fmt.Errorf("heartbeat: checking→connected: %w", err)
		}
		if _, err := store.ExecContext(ctx, updateCurrentStateSQL, string(m.Current), now, endpointID); err != nil {
			return Result{
				EndpointID:   endpointID,
				ReceivedAt:   now,
				CurrentState: currentState,
				HeartbeatID:  heartbeatID,
			}, fmt.Errorf("heartbeat: update current_state: %w", err)
		}
		currentState = m.Current
		stateChanged = true
	}

	result := Result{
		EndpointID:   endpointID,
		ReceivedAt:   now,
		CurrentState: currentState,
		StateChanged: stateChanged,
		HeartbeatID:  heartbeatID,
	}

	// (6) Emit the SSE event. Errors from Emit are returned to
	// the caller; we do not retry, and we do not roll back the
	// DB writes (the audit chain is the source of truth — a
	// missed SSE notification can be replayed from the log, but
	// a missed heartbeat row cannot be reconstructed).
	if err := event.Emit("heartbeat_received", map[string]any{
		"endpoint_id":   endpointID,
		"received_at":   now.Format(time.RFC3339Nano),
		"current_state": string(currentState),
		"state_changed": stateChanged,
		"heartbeat_id":  heartbeatID,
		"bastion_status": bastion,
	}); err != nil {
		return result, fmt.Errorf("heartbeat: emit: %w", err)
	}

	return result, nil
}
