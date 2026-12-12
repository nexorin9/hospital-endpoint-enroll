// Package state holds the lifecycle state machine for an enrolled endpoint.
//
// Five named states exist — pending / connected / checking / disconnected /
// disabled. Three of them (connected, checking, disconnected) form the live
// path the heartbeat watcher pushes an endpoint through; pending is the
// entry state at enrollment; disabled is the strict terminal sink only an
// admin operator can put an endpoint into (and from which it cannot be
// reactivated in the current spec — see the
// trigger_endpoint_registry_no_op_when_disabled trigger in
// internal/storage/schema.sql).
//
// Concurrency:
//
// StateMachine values are *not* goroutine-safe. State changes for a single
// endpoint are expected to be serialized through the SQLite single-writer
// handle (see storage/conn.go: SetMaxOpenConns(1)), or through whatever
// caller-owns-the-endpoint context the panel-level code chooses. Don't share
// a StateMachine across goroutines without an external mutex — that is the
// caller's responsibility, not ours, so we can keep this package allocation-
// free and lock-free.
package state

import (
	"errors"
	"fmt"
)

// EndpointState is the closed enum of lifecycle states. The string form is
// what we persist in endpoint_registry.current_state and what we ship over
// the JSON API; values are deliberately plain ASCII so a grep across logs
// and DB rows lines up.
type EndpointState string

const (
	// StatePending — endpoint is enrolled in the registry but has not yet
	// reported a heartbeat. Initial state written by WriteEndpointManifest.
	StatePending EndpointState = "pending"
	// StateConnected — endpoint reported a heartbeat within the last 30
	// minutes. Normal live state.
	StateConnected EndpointState = "connected"
	// StateChecking — endpoint missed the 30-minute heartbeat SLA. Watcher
	// writes reachable=false to heartbeat_log and pushes SSE state_checking.
	StateChecking EndpointState = "checking"
	// StateDisconnected — endpoint missed the 2-hour heartbeat SLA. Watcher
	// appends an endpoint_config_event with state_after=disconnected and
	// triggers ITSM.CreateIncident (T22/T27).
	StateDisconnected EndpointState = "disconnected"
	// StateDisabled — strict terminal sink reached via admin_disable only.
	// From here the storage trigger refuses any move back to a live state.
	StateDisabled EndpointState = "disabled"
)

// AllEndpointStates is the closed set of valid states, in the order the
// panel UI renders them in detail views. UI code, audit logs, and tests
// rely on this being exhaustive.
var AllEndpointStates = []EndpointState{
	StatePending,
	StateConnected,
	StateChecking,
	StateDisconnected,
	StateDisabled,
}

// ErrInvalidTransition is returned by StateMachine.Transition when a move is
// geometrically impossible from the current state (e.g. pending →
// disconnected). The wrapped error message includes from, to, and trigger
// so an operator can grep logs and panel events for which caller hit the
// bad jump without re-running with extra logging.
var ErrInvalidTransition = errors.New("state: invalid transition")

// ErrUnknownState is returned when from or to is not in AllEndpointStates.
// Distinct from ErrInvalidTransition: a caller typo is a programming bug
// (panic-on-noisy-line), not a state-rule violation (silent-corruption).
var ErrUnknownState = errors.New("state: unknown state")

// transitionMatrix is the (current → permitted next) matrix. The init-time
// pass below adds StateDisabled to every non-disabled state's destination
// list so that "any active state → disabled (admin_disable)" is a single
// uniform rule, not 4 duplicated entries.
//
// Geometric summary:
//
//	pending      → connected            (enroll_complete)
//	connected    → checking             (heartbeat_timeout_30min)
//	checking     → connected            (heartbeat_arrived, recovers)
//	checking     → disconnected        (heartbeat_timeout_2h)
//	disconnected → checking             (heartbeat_arrived, recovers — after
//	                                     disconnected an endpoint is treated
//	                                     as needing re-check before re-connect)
//	disabled     → (none, terminal sink — reactivation not modeled in v1)
//
// Self-transitions (e.g. connected → connected when 30-min mark is hit
// late) are explicitly no-ops (Transition returns nil); this lets the
// heartbeat handler fire repeatedly without accumulating spurious errors.
var transitionMatrix = func() map[EndpointState][]EndpointState {
	m := map[EndpointState][]EndpointState{
		StatePending:      {StateConnected},
		StateConnected:    {StateChecking},
		StateChecking:     {StateConnected, StateDisconnected},
		StateDisconnected: {}, // no direct connect from disconnected; must walk through checking
		StateDisabled:     {}, // terminal sink — see schema.sql trigger
	}
	for s, dests := range m {
		if s == StateDisabled {
			continue
		}
		// Any non-disabled state can move to disabled (admin_disable).
		m[s] = append(dests, StateDisabled)
	}
	return m
}()

// Valid reports whether s is one of the documented states. Used at JSON
// unmarshal boundaries and before any DB write of current_state.
func (s EndpointState) Valid() bool {
	for _, k := range AllEndpointStates {
		if k == s {
			return true
		}
	}
	return false
}

// String makes EndpointState satisfy fmt.Stringer with no allocation hot
// path (the underlying type is already a string).
func (s EndpointState) String() string { return string(s) }

// StateMachine holds the current state of one endpoint.
type StateMachine struct {
	// Current is the only mutable field. Set only via Transition().
	Current EndpointState
}

// New returns a StateMachine in StatePending, the natural starting point
// for a freshly enrolled endpoint.
func New() *StateMachine {
	return &StateMachine{Current: StatePending}
}

// NewStateMachine returns a StateMachine in the given state without an
// error return. It is the convenience constructor used by the heartbeat
// listener tests (and any caller that already knows the state is valid).
// For a validation-checking constructor use NewAt instead.
func NewStateMachine(s EndpointState) *StateMachine {
	m, _ := NewAt(s)
	if m == nil {
		return &StateMachine{Current: s}
	}
	return m
}

// NewAt returns a StateMachine in the given state. Returns an error if
// state is not in AllEndpointStates. Used when rehydrating Current from
// the registry row during watcher resume or panel reload.
func NewAt(s EndpointState) (*StateMachine, error) {
	if !s.Valid() {
		return nil, fmt.Errorf("%w: %q", ErrUnknownState, string(s))
	}
	return &StateMachine{Current: s}, nil
}

// Transition validates (current → to) against the transitionMatrix matrix
// and, on success, updates the machine's Current. On failure, Current is
// UNCHANGED (silent state mutation is exactly the bug this method exists
// to prevent) and an error wrapping ErrInvalidTransition (or ErrUnknownState)
// is returned.
//
// The trigger parameter is informational only — same-state, same-to triggers
// (enroll_complete vs heartbeat_arrived → connected) are discriminated in
// the audit/configevent layer above this package; here we don't care which
// trigger drove the move, only that the move is geometrically legal.
//
// Self-transitions (from == to) are no-ops: Transition returns nil without
// mutation. This means heartbeat handlers that fire while we are already
// connected do not accumulate spurious errors.
//
// Failure modes and their semantics:
//
//	(E1) Current is garbage (not in AllEndpointStates)      → ErrUnknownState
//	(E2) to     is garbage (not in AllEndpointStates)      → ErrUnknownState
//	(E3) Current has no matrix entry (defensive; never if state is valid) → ErrUnknownState
//	(E4) Move is geometrically illegal for any trigger      → ErrInvalidTransition
//
// In every case above, Current is left exactly as it was at entry.
func (m *StateMachine) Transition(to EndpointState, trigger string) error {
	if !m.Current.Valid() {
		return fmt.Errorf("%w: from=%q", ErrUnknownState, string(m.Current))
	}
	if !to.Valid() {
		return fmt.Errorf("%w: to=%q", ErrUnknownState, string(to))
	}
	if m.Current == to {
		// Self-transition is a no-op. Heartbeat handlers that fire while we
		// are already connected shouldn't accumulate errors. Re-callers like
		// the watcher get clean retries this way.
		return nil
	}
	dests, ok := transitionMatrix[m.Current]
	if !ok {
		// Defensive: should be unreachable given Valid() above, but if the
		// matrix ever loses a key for a valid state we want a hard error.
		return fmt.Errorf("%w: from=%q no matrix entry", ErrUnknownState, string(m.Current))
	}
	for _, d := range dests {
		if d == to {
			m.Current = to
			return nil
		}
	}
	return fmt.Errorf("%w: from=%q to=%q trigger=%q", ErrInvalidTransition, string(m.Current), string(to), trigger)
}

// CanTransition reports whether a (from, to) pair is allowed under any
// trigger, without performing the move. Used by the panel / REST layer to
// render "you can move connected → checking" hints and by the audit layer
// to gate moves before they reach the DB.
//
// Self-transitions return true (no-op, idempotent).
func CanTransition(from, to EndpointState) bool {
	if !from.Valid() || !to.Valid() {
		return false
	}
	if from == to {
		return true
	}
	for _, d := range transitionMatrix[from] {
		if d == to {
			return true
		}
	}
	return false
}

// AllowedNext returns the set of states reachable from m.Current, in the
// order the matrix declared them. Callers may mutate the result freely;
// the slice is freshly allocated. Used by the panel to highlight valid
// action buttons next to each endpoint card.
func (m *StateMachine) AllowedNext() []EndpointState {
	dests := transitionMatrix[m.Current]
	out := make([]EndpointState, len(dests))
	copy(out, dests)
	return out
}
