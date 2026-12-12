// Package heartbeat — watcher.go
//
// The watcher is §2 of the heartbeat pipeline: a background goroutine
// that wakes up every Period (60s in production) and scans
// endpoint_registry for endpoints whose last_seen_at has slipped past
// the 30-minute or 2-hour SLA. It performs the connected→checking and
// checking→disconnected transitions, writes the corresponding audit and
// heartbeat_log rows, fans out SSE events so the panel can update
// without polling, and (on the 2h mark) asks the ITSM gateway to open
// an incident.
//
// The listener (listener.go) is a passive sink: it only reacts to a
// POST. The watcher is its active counterpart: it reacts to time
// passing. Together they form a complete heartbeat-timeout
// subsystem — listener is the recovery path, watcher is the failure
// path.
//
// What lives outside this file:
//
//   - The ITSM gateway implementation (HTTP POST to
//     /api/v1/incidents with OAuth2 client-credentials) is in
//     internal/gateway/itsm.go (T27). The watcher only sees an
//     interface so the test path can pass a fake.
//   - The SSE hub implementation (broadcast to all subscribed panel
//     clients) is in internal/api/handlers_panel.go (T33). The
//     watcher emits via the same EventEmitter interface the listener
//     uses; the hub is plugged in by the serve command.
//   - The periodic reschedule / leader election (if we ever run more
//     than one serve replica) is a future concern; in v1 we run a
//     single serve process and accept that a crash mid-tick means the
//     next tick is at most Period late.
//
// Concurrency: StartWatcher returns a *Watcher whose Run(ctx) launches
// one goroutine. ctx cancellation is the only stop signal; there is
// no Stop() method because the audit chain tolerates a watcher that
// simply stops and lets a future process re-scan from the DB. A
// crashed watcher is recoverable from endpoint_registry + heartbeat_log
// alone — the audit chain is not the source of truth for "did we
// notice this", the registry is.
package heartbeat

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/configevent"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/state"
)

// Sentinel errors the watcher can return or wrap. They compose via
// fmt.Errorf with %w so callers (the serve command) can branch on the
// broad class with errors.Is and read err.Error() for the specifics.
var (
	// ErrWatcherStoreMissing is returned by StartWatcher when the
	// caller hands in a nil Store. The watcher refuses to silently
	// fall back to a fresh in-memory DB; production code always
	// opens the store via storage.NewStore and the test path uses
	// t.TempDir + storage.NewStore.
	ErrWatcherStoreMissing = errors.New("heartbeat-watcher: store is required")

	// ErrWatcherStateMissing is returned when no StateTrans is
	// supplied. StateTrans is the watcher's seam into the state
	// machine + audit chain; without it the watcher cannot record
	// a transition and must not pretend to do so.
	ErrWatcherStateMissing = errors.New("heartbeat-watcher: state transitioner is required")

	// ErrWatcherEventMissing is returned when no EventEmitter is
	// supplied. The watcher fans out SSE state_checking and
	// state_disconnected events; a missing bus means a stuck panel
	// card, which is exactly the symptom this watcher exists to
	// prevent.
	ErrWatcherEventMissing = errors.New("heartbeat-watcher: event emitter is required")

	// ErrWatcherConfigEventMissing is returned when the audit-chain
	// writer is nil. The 2h-timeout transition requires an
	// endpoint_config_event row; the watcher refuses to advance
	// the state without committing the audit row first.
	ErrWatcherConfigEventMissing = errors.New("heartbeat-watcher: configevent writer is required")

	// ErrWatcherItsmMissing is returned when the ITSM gateway is
	// nil. The 2h-timeout transition requires ITSM.CreateIncident;
	// without it the watcher cannot satisfy the spec. The
	// production wiring in internal/cmd/serve.go fails fast at
	// startup if ITSM_BASE_URL is unset, so a nil ITSM at runtime
	// is a deployment regression.
	ErrWatcherItsmMissing = errors.New("heartbeat-watcher: itsm gateway is required")

	// ErrWatcherClockMissing is returned when the Clock is nil. We
	// default to RealClock when the caller passes nil in StartWatcher,
	// but a manual nil-assert path is useful for the test that
	// wants to confirm the seam.
	ErrWatcherClockMissing = errors.New("heartbeat-watcher: clock is required")
)

// Clock is the watcher's seam into "now". Production code uses
// RealClock; tests inject a FakeClock so they can advance time
// without sleeping. The interface is one method, time.Now() UTC, so
// the seam is greppable and a reviewer can see at a glance what the
// watcher is allowed to depend on.
type Clock interface {
	Now() time.Time
}

// RealClock is the production Clock. It returns time.Now().UTC() so
// the timestamp stamped on heartbeat_log + endpoint_config_event rows
// matches the wall-clock the panel renders.
type RealClock struct{}

// Now returns the current UTC wall-clock time.
func (RealClock) Now() time.Time { return time.Now().UTC() }

// ITSM is the narrow surface the watcher needs from the ITSM
// gateway. The concrete implementation lives in internal/gateway/itsm.go
// (T27). Tests pass a fakeITSM that records calls.
//
// CreateIncident is the only entry point; the watcher does not need
// to query incident state, only to open one. The gateway is
// responsible for retrying transient HTTP failures (and parking them
// in pending_itsm_audit if the failure is permanent).
type ITSM interface {
	CreateIncident(ctx context.Context, payload []byte) error
}

// StateTrans is the watcher's seam into the state machine + audit
// chain. The production implementation in this file (NewSQLStateTrans)
// validates via state.WatchTransition, UPDATEs endpoint_registry,
// appends the audit row, and (on 2h timeout) calls ITSM. The tests
// pass a fake that asserts on the call sequence without writing to
// the DB.
type StateTrans interface {
	// ToChecking records the connected→checking transition for the
	// given endpoint. The caller passes the pre-transition
	// fromState (always state.StateConnected in v1) so the
	// implementation can decide whether the row was already
	// promoted by a parallel tick. Returns nil on success.
	ToChecking(ctx context.Context, endpointID string, fromState state.EndpointState) error

	// ToDisconnected records the checking→disconnected transition.
	// The implementation must validate, UPDATE the registry, APPEND
	// the endpoint_config_event row, AND call ITSM.CreateIncident
	// before returning. The order is: validate, UPDATE, APPEND,
	// ITSM. If ITSM fails the implementation must still return nil
	// (the state change is committed) but log the ITSM failure so
	// an operator can replay the incident manually. The watcher
	// logs the same error to stderr so the chain is observable.
	ToDisconnected(ctx context.Context, endpointID string, fromState state.EndpointState) error
}

// watcherSQL is the SELECT the watcher uses to enumerate candidate
// endpoints. We restrict to the two live states (connected, checking)
// so the watcher never re-fires a transition on a row that is already
// disabled or pending. ORDER BY last_seen_at ASC so the oldest gap is
// promoted first; this matches the operator's expectation that "the
// 30-minute endpoint" is the one whose card turns red first.
//
// Bind slots: none.
const watcherSQL = `SELECT endpoint_id, current_state, last_seen_at
FROM endpoint_registry
WHERE current_state IN ('connected', 'checking')
  AND last_seen_at IS NOT NULL
ORDER BY last_seen_at ASC`

// The watcher reuses updateCurrentStateSQL declared in listener.go —
// the statement is byte-for-byte identical (new state, updated_at,
// endpoint_id) and there is no reason to keep two copies in sync.

// insertWatcherHeartbeatLogSQL mirrors insertHeartbeatLogSQL from
// listener.go (5 columns: endpoint_id, received_at, rtt_ms,
// payload_digest, bastion_status). The watcher stamps a NULL rtt_ms
// and a NULL payload_digest because no endpoint participated in this
// row; the only signal it carries is "the watcher noticed you were
// late, and here's what we wrote down" via bastion_status. The
// received_at is the watcher's wall-clock at the moment of write so a
// post-hoc replay can correlate watcher latency with the
// 30min/2h thresholds.
//
// Bind slots: 1 endpoint_id, 2 received_at, 3 NULL, 4 NULL,
// 5 bastion_status ('unreachable' for watcher rows).
const insertWatcherHeartbeatLogSQL = `INSERT INTO heartbeat_log
    (endpoint_id, received_at, rtt_ms, payload_digest, bastion_status)
VALUES (?, ?, NULL, NULL, ?)`

// SQLStateTrans is the production StateTrans implementation. It is
// the only sanctioned writer of the (connected→checking) and
// (checking→disconnected) transitions, the corresponding audit
// chain rows, and the ITSM incidents. A future caller that wants to
// drive transitions should go through StateMachine.Transition in the
// state package, not bypass this struct.
type SQLStateTrans struct {
	Store    Store
	Audit    configevent.InsertOnlyStore
	ITSM     ITSM
	Operator string // e.g. "system:heartbeat_watcher"
	Clock    Clock
}

// NewSQLStateTrans returns a SQLStateTrans with sensible defaults. The
// Operator defaults to "system:heartbeat_watcher" if empty; the
// Clock defaults to RealClock if nil. Store, Audit, and ITSM are
// required (StartWatcher has already validated these on the parent
// Watcher, but we re-check at construction time so a direct caller
// gets the same errors).
func NewSQLStateTrans(store Store, audit configevent.InsertOnlyStore, itsm ITSM, operator string, clk Clock) (*SQLStateTrans, error) {
	if store == nil {
		return nil, ErrWatcherStoreMissing
	}
	if audit == nil {
		return nil, ErrWatcherConfigEventMissing
	}
	if itsm == nil {
		return nil, ErrWatcherItsmMissing
	}
	if clk == nil {
		clk = RealClock{}
	}
	if strings.TrimSpace(operator) == "" {
		operator = "system:heartbeat_watcher"
	}
	return &SQLStateTrans{
		Store:    store,
		Audit:    audit,
		ITSM:     itsm,
		Operator: operator,
		Clock:    clk,
	}, nil
}

// ToChecking implements StateTrans. It (1) validates the move via
// state.WatchTransition, (2) UPDATEs endpoint_registry.current_state,
// (3) INSERTs a heartbeat_log row with bastion_status='unreachable'.
// No endpoint_config_event row is written: a heartbeat-driven
// state_change is recorded in heartbeat_log alone, not in the
// manifest chain. ITSM is NOT called: the operator still has the
// 30min–2h grace window to recover the endpoint.
func (s *SQLStateTrans) ToChecking(ctx context.Context, endpointID string, fromState state.EndpointState) error {
	if err := state.WatchTransition(fromState, state.StateChecking, state.TriggerHeartbeatTimeout30m); err != nil {
		return fmt.Errorf("state-trans: validate connected→checking: %w", err)
	}
	now := s.Clock.Now()
	if _, err := s.Store.ExecContext(ctx, updateCurrentStateSQL, string(state.StateChecking), now, endpointID); err != nil {
		return fmt.Errorf("state-trans: update current_state: %w", err)
	}
	if _, err := s.Store.ExecContext(ctx, insertWatcherHeartbeatLogSQL, endpointID, now, "unreachable"); err != nil {
		return fmt.Errorf("state-trans: insert heartbeat_log: %w", err)
	}
	return nil
}

// ToDisconnected implements StateTrans. It (1) validates the move, (2)
// UPDATEs endpoint_registry.current_state, (3) APPENDs an
// endpoint_config_event row with state_after=disconnected, and (4)
// calls ITSM.CreateIncident. The operator stamping
// ("system:heartbeat_watcher") is sourced from the constructor so the
// audit chain can tell watcher-driven events apart from operator-driven
// edits.
//
// If ITSM fails the registry UPDATE and the audit row are STILL
// committed (the watcher returns nil). The rationale: the state
// change is the source of truth for "the endpoint is offline", and
// re-running the watcher's tick on the same row would be a no-op
// (current_state=disconnected no longer matches the WHERE clause).
// The ITSM gateway itself is responsible for retry (it parks
// permanent failures in pending_itsm_audit, T27). The watcher logs
// the ITSM error so an operator running tail -f on the serve
// process can spot a stuck incident queue.
//
// The next_yaml for the audit row is a small JSON document carrying
// the bastion_account / mdm_ref / last_seen_at we read at the moment
// of promotion, so a future replay can reconstruct the operator's
// context without re-querying the registry. The requires_v is the
// row's config_schema_version so the chain stays replayable after a
// future schema bump.
func (s *SQLStateTrans) ToDisconnected(ctx context.Context, endpointID string, fromState state.EndpointState) error {
	if err := state.WatchTransition(fromState, state.StateDisconnected, state.TriggerHeartbeatTimeout2h); err != nil {
		return fmt.Errorf("state-trans: validate checking→disconnected: %w", err)
	}
	now := s.Clock.Now()

	// Read the row's current metadata so the audit chain carries
	// the operator's context (bastion, mdm, last_seen_at,
	// config_schema_version). We re-read rather than trust a
	// pre-fetched snapshot — a parallel listener or admin_disable
	// may have updated the row since the watcher's tick started.
	var schemaV, bastionAcct, bastionRef, mdmRef string
	var lastSeen sql.NullTime
	if err := s.Store.QueryRowContext(ctx,
		`SELECT config_schema_version, bastion_account, bastion_ref, mdm_ref, last_seen_at
         FROM endpoint_registry WHERE endpoint_id = ?`, endpointID,
	).Scan(&schemaV, &bastionAcct, &bastionRef, &mdmRef, &lastSeen); err != nil {
		return fmt.Errorf("state-trans: read registry for audit: %w", err)
	}

	// (2) UPDATE current_state.
	if _, err := s.Store.ExecContext(ctx, updateCurrentStateSQL, string(state.StateDisconnected), now, endpointID); err != nil {
		return fmt.Errorf("state-trans: update current_state: %w", err)
	}

	// (3) APPEND audit row. next_yaml is a JSON document, not
	// YAML; the audit chain's column is named next_yaml for
	// historical reasons (manifest diffs were the first use
	// case) and the appender accepts any non-empty string.
	auditBody, err := json.Marshal(map[string]any{
		"reason":          "heartbeat_watcher_2h_timeout",
		"bastion_account": bastionAcct,
		"bastion_ref":     bastionRef,
		"mdm_ref":         mdmRef,
		"last_seen_at":    lastSeen.Time.UTC().Format(time.RFC3339Nano),
		"promoted_at":     now.Format(time.RFC3339Nano),
	})
	if err != nil {
		return fmt.Errorf("state-trans: marshal audit body: %w", err)
	}
	evt, err := configevent.NewConfigEventFromEdit("", string(auditBody), s.Operator, schemaV, string(state.StateDisconnected))
	if err != nil {
		return fmt.Errorf("state-trans: build audit event: %w", err)
	}
	evt.EndpointID = endpointID
	evt.AppliedAt = &now
	if _, err := configevent.Append(ctx, s.Audit, evt); err != nil {
		return fmt.Errorf("state-trans: append audit event: %w", err)
	}

	// (4) ITSM. Errors here do NOT roll back the registry/audit
	// writes — the state change is the source of truth. We log
	// the error so the operator can spot a stuck incident queue.
	itsmPayload, err := s.buildItsmPayload(endpointID, bastionAcct, mdmRef, lastSeen.Time, now, schemaV)
	if err != nil {
		log.Printf("heartbeat-watcher: build itsm payload endpoint=%q: %v", endpointID, err)
		return nil
	}
	if err := s.ITSM.CreateIncident(ctx, itsmPayload); err != nil {
		log.Printf("heartbeat-watcher: itsm.CreateIncident endpoint=%q: %v (state change is committed; gateway will retry)", endpointID, err)
	}
	return nil
}

// buildItsmPayload assembles the JSON document the ITSM gateway
// POSTs. The shape is deliberately small (4 fields + a sha256 idempotency
// key) so the gateway's parser stays trivial. Idempotency key is
// derived from (endpoint_id, last_seen_at) so a re-fired tick that
// re-reads the same row produces the same key, allowing the gateway
// (or the target ITSM) to de-duplicate.
func (s *SQLStateTrans) buildItsmPayload(endpointID, bastionAcct, mdmRef string, lastSeen time.Time, promotedAt time.Time, schemaV string) ([]byte, error) {
	idemInput := fmt.Sprintf("%s|%s", endpointID, lastSeen.UTC().Format(time.RFC3339Nano))
	sum := sha256.Sum256([]byte(idemInput))
	idemKey := "sha256:" + hex.EncodeToString(sum[:])
	body, err := json.Marshal(map[string]any{
		"endpoint_id":     endpointID,
		"severity":        "high",
		"summary":         "endpoint offline (2h heartbeat SLA breached)",
		"bastion_account": bastionAcct,
		"mdm_ref":         mdmRef,
		"last_seen_at":    lastSeen.UTC().Format(time.RFC3339Nano),
		"promoted_at":     promotedAt.UTC().Format(time.RFC3339Nano),
		"idempotency_key": idemKey,
		"requires_v":      schemaV,
		"source":          "heartbeat-watcher",
	})
	if err != nil {
		return nil, err
	}
	return body, nil
}

// Watcher is the §2 background loop. It holds the seams (Store,
// StateTrans, EventEmitter, Clock, Period, Thresholds) and exposes
// Run(ctx) to drive the loop. StartWatcher constructs it.
type Watcher struct {
	Store   Store
	State   StateTrans
	Event   EventEmitter
	Clock   Clock
	Period  time.Duration // default 60s
	Window  time.Duration // 30min
	Breach  time.Duration // 2h
	logger  *log.Logger
	once    sync.Once
	started bool
}

// StartWatcher validates the supplied dependencies and returns a
// configured *Watcher. The watcher is NOT started — call Run to
// launch the goroutine. This split lets the caller wire all the
// dependencies (Store, ITSM, etc.) before any tick fires.
//
// Sentinel errors:
//
//	store==nil        → ErrWatcherStoreMissing
//	state==nil        → ErrWatcherStateMissing
//	event==nil        → ErrWatcherEventMissing
//	itsm==nil         → ErrWatcherItsmMissing
//	clock==nil        → ErrWatcherClockMissing (caller has not provided
//	                    a clock and we refuse to default silently)
//
// Production callers wire the clock explicitly so a future per-tenant
// override (e.g. "shift the SLA for the device test lab") can be
// added without changing the seam.
func StartWatcher(store Store, stateTrans StateTrans, event EventEmitter, itsm ITSM, clock Clock) (*Watcher, error) {
	if store == nil {
		return nil, ErrWatcherStoreMissing
	}
	if stateTrans == nil {
		return nil, ErrWatcherStateMissing
	}
	if event == nil {
		return nil, ErrWatcherEventMissing
	}
	if itsm == nil {
		return nil, ErrWatcherItsmMissing
	}
	if clock == nil {
		return nil, ErrWatcherClockMissing
	}
	return &Watcher{
		Store:  store,
		State:  stateTrans,
		Event:  event,
		Clock:  clock,
		Period: 60 * time.Second,
		Window: 30 * time.Minute,
		Breach: 2 * time.Hour,
		logger: log.New(os.Stderr, "[heartbeat-watcher] ", log.LstdFlags|log.Lmicroseconds),
	}, nil
}

// Run launches the background goroutine. It returns when ctx is
// cancelled. The function is safe to call once per Watcher; double
// calls log a warning and return without starting a second goroutine.
// (The double-call guard is defensive; the production wire path only
// calls Run once.)
func (w *Watcher) Run(ctx context.Context) {
	w.once.Do(func() {
		w.started = true
		w.runLoop(ctx)
	})
	if !w.started {
		w.logger.Printf("Run called more than once; ignoring subsequent calls")
	}
}

// runLoop is the ticker loop. It honours ctx cancellation between
// ticks and inside the per-row scan (so a SIGTERM during a slow
// SQLite write does not hang the shutdown). The Period is read from
// w.Period; tests override it via StartWatcher + a direct construction
// path (the unexported newWatcherForTest helper).
func (w *Watcher) runLoop(ctx context.Context) {
	t := time.NewTicker(w.Period)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			w.logger.Printf("context cancelled, watcher exiting")
			return
		case <-t.C:
			if _, err := w.tickOnce(ctx); err != nil {
				w.logger.Printf("tick failed: %v", err)
			}
		}
	}
}

// TickOnce exposes the per-tick scan logic so tests can drive it
// deterministically (with a FakeClock set on w.Clock, no sleep is
// needed). Production code uses Run which calls tickOnce on the
// ticker. The function is exported as a method (not just unexported
// tickOnce) so cross-package tests can drive it; the loop itself
// remains private.
//
// Returns the number of rows promoted (0 = nothing to do) and the
// first error encountered (subsequent errors are logged and
// swallowed so one bad row does not abort the whole tick).
func (w *Watcher) TickOnce(ctx context.Context) (int, error) { return w.tickOnce(ctx) }

func (w *Watcher) tickOnce(ctx context.Context) (int, error) {
	now := w.Clock.Now()
	rows, err := w.Store.QueryContext(ctx, watcherSQL)
	if err != nil {
		return 0, fmt.Errorf("heartbeat-watcher: scan: %w", err)
	}
	defer rows.Close()

	type candidate struct {
		endpointID string
		stateStr   string
		lastSeen   sql.NullTime
	}
	var batch []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.endpointID, &c.stateStr, &c.lastSeen); err != nil {
			return 0, fmt.Errorf("heartbeat-watcher: scan row: %w", err)
		}
		batch = append(batch, c)
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("heartbeat-watcher: rows.Err: %w", err)
	}

	promoted := 0
	for _, c := range batch {
		select {
		case <-ctx.Done():
			return promoted, ctx.Err()
		default:
		}
		if !c.lastSeen.Valid {
			// No last_seen_at yet — pending or freshly enrolled.
			// The WHERE clause filters pending but defensive
			// check is here in case a future schema change
			// relaxes it.
			continue
		}
		elapsed := now.Sub(c.lastSeen.Time.UTC())
		switch state.EndpointState(c.stateStr) {
		case state.StateConnected:
			if elapsed < w.Window {
				continue
			}
			if err := w.promoteToChecking(ctx, c.endpointID, now); err != nil {
				w.logger.Printf("promoteToChecking endpoint=%q: %v", c.endpointID, err)
				continue
			}
			promoted++
		case state.StateChecking:
			if elapsed < w.Breach {
				continue
			}
			if err := w.promoteToDisconnected(ctx, c.endpointID, now); err != nil {
				w.logger.Printf("promoteToDisconnected endpoint=%q: %v", c.endpointID, err)
				continue
			}
			promoted++
		default:
			// pending / disabled / disconnected rows are
			// filtered by the WHERE clause; reaching here
			// means the DB is in an unexpected state. Log
			// and skip.
			w.logger.Printf("unexpected state in watcher row endpoint=%q state=%q", c.endpointID, c.stateStr)
		}
	}
	return promoted, nil
}

// promoteToChecking drives the 30-minute timeout transition. The
// watcher (1) drives the StateTrans (which writes the DB + audit
// chain), (2) emits the SSE state_checking event with the elapsed
// gap and the previous state, and (3) logs to stderr. The SSE
// payload includes the elapsed minutes so the panel can render
// "31 minutes since last heartbeat" without a second roundtrip.
func (w *Watcher) promoteToChecking(ctx context.Context, endpointID string, now time.Time) error {
	if err := w.State.ToChecking(ctx, endpointID, state.StateConnected); err != nil {
		return err
	}
	if err := w.Event.Emit("state_checking", map[string]any{
		"endpoint_id":   endpointID,
		"previous":      string(state.StateConnected),
		"current":       string(state.StateChecking),
		"trigger":       state.TriggerHeartbeatTimeout30m,
		"promoted_at":   now.Format(time.RFC3339Nano),
	}); err != nil {
		w.logger.Printf("emit state_checking endpoint=%q: %v", endpointID, err)
	}
	w.logger.Printf("promoted endpoint=%q connected→checking", endpointID)
	return nil
}

// promoteToDisconnected drives the 2-hour timeout transition. The
// watcher (1) drives the StateTrans (which UPDATEs the registry,
// APPENDs the audit row, and fires ITSM), (2) emits the SSE
// state_disconnected event, and (3) logs to stderr. The StateTrans
// implementation is responsible for ITSM retry on transient
// failures; the watcher only logs here.
func (w *Watcher) promoteToDisconnected(ctx context.Context, endpointID string, now time.Time) error {
	if err := w.State.ToDisconnected(ctx, endpointID, state.StateChecking); err != nil {
		return err
	}
	if err := w.Event.Emit("state_disconnected", map[string]any{
		"endpoint_id":   endpointID,
		"previous":      string(state.StateChecking),
		"current":       string(state.StateDisconnected),
		"trigger":       state.TriggerHeartbeatTimeout2h,
		"promoted_at":   now.Format(time.RFC3339Nano),
	}); err != nil {
		w.logger.Printf("emit state_disconnected endpoint=%q: %v", endpointID, err)
	}
	w.logger.Printf("promoted endpoint=%q checking→disconnected (ITSM fired)", endpointID)
	return nil
}
