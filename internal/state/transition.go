package state

import (
	"fmt"
	"sort"
)

// EndpointStateTransition is one row of the (from, to, trigger) legality
// matrix. The matrix is what makes the heartbeat watcher's job deterministic:
// given the (current state, proposed destination, observed trigger) triple,
// we can answer in O(matrix size) whether the move is allowed, and emit
// the human-readable Reason when it is. This is the second half of the
// state-machine module — §1 (the StateMachine type and the (current → to)
// matrix) lives in machine.go; this file is §2 (the (from, to, trigger)
// legality table and the WatchTransition validator).
//
// We deliberately use a *list* of triples rather than a
// map[from]map[to][]string so that a future reader can grep the
// canonical transition list in source order without iterating a nested
// map. The legal set is small (8 rows) and read-mostly; O(n) lookup is
// fine.
type EndpointStateTransition struct {
	// From is the state the endpoint is leaving. Must be in AllEndpointStates.
	From EndpointState
	// To is the state the endpoint is moving to. Must be in AllEndpointStates
	// (or equal to From for the self-transition no-op handled in
	// WatchTransition before the matrix is consulted).
	To EndpointState
	// Trigger is the named causal event that drove the move. The full
	// trigger vocabulary is enumerated in the AllTriggers slice; any
	// string outside that vocabulary is rejected with ErrInvalidTransition
	// so a typo in a caller (e.g. "heartbeat_arrvied") is caught loudly
	// rather than silently failing later.
	Trigger string
	// Reason is a one- or two-sentence comment that ends up in the panel
	// event log and the audit chain. It must answer: what business
	// condition caused this move, and who is the actor (admin / watcher /
	// endpoint itself).
	Reason string
}

// Centralized trigger vocabulary. Six named strings, exhaustive. Any caller
// that wants to invoke a transition must use one of these — there is no
// free-form trigger string, and WatchTransition refuses unknown triggers
// so a misspelling surfaces as a loud error instead of being silently
// logged in the audit chain.
//
// Mapping to business events:
//
//	enroll_complete        — enrollment handshake finished (manifest +
//	                         first heartbeat handshake ack); emitted by
//	                         gateway.Bamboo in internal/gateway/bamboo.go
//	heartbeat_timeout_30m  — heartbeat watcher in internal/heartbeat/watcher.go
//	                         fires after 30 minutes without an
//	                         authenticated POST /heartbeat
//	heartbeat_timeout_2h   — same watcher fires again at the 2-hour mark;
//	                         also the cue for ITSM incident creation
//	heartbeat_arrived      — a fresh heartbeat landed in the 30min–2h
//	                         grace window; resolves the checking state
//	                         (and only the checking state — once the
//	                         endpoint is disconnected the watcher
//	                         refuses to auto-recover and the operator
//	                         must intervene)
//	admin_disable          — operator pressed the disable button in the
//	                         panel; arrives through internal/gateway/mdm.go
//	admin_reactivate       — operator pressed reactivate. Documented as a
//	                         trigger, but v1 model has disabled as a
//	                         strict terminal sink — the trigger is
//	                         accepted by WatchTransition only to be
//	                         refused with ErrInvalidTransition, which
//	                         surfaces the terminal-sink policy to the
//	                         audit chain (a v2 design could allow
//	                         admin_reactivate; until then, any use of
//	                         this trigger is operator action that needs
//	                         to be recorded and rejected).
const (
	TriggerEnrollComplete      = "enroll_complete"
	TriggerHeartbeatTimeout30m = "heartbeat_timeout_30min"
	TriggerHeartbeatTimeout2h  = "heartbeat_timeout_2h"
	TriggerHeartbeatArrived    = "heartbeat_arrived"
	TriggerAdminDisable        = "admin_disable"
	TriggerAdminReactivate     = "admin_reactivate"
)

// AllTriggers is the closed set of valid trigger strings, in the order
// they appear in the source (enrollment first, timeouts in increasing
// severity, then admin). Used by panel code that wants to render a
// dropdown and by tests that want to enumerate "every known trigger".
var AllTriggers = []string{
	TriggerEnrollComplete,
	TriggerHeartbeatTimeout30m,
	TriggerHeartbeatTimeout2h,
	TriggerHeartbeatArrived,
	TriggerAdminDisable,
	TriggerAdminReactivate,
}

// allowedTransitions is the canonical (from, to, trigger) legality table.
// Read in order: each row documents one legal move and the reason it is
// legal. Together with the (current → to) matrix in machine.go, this is
// the full state-machine contract for v1.
//
// The 8 rows break down as:
//
//	4 domain moves    (enroll + 2 timeouts + heartbeat_arrived)
//	4 admin_disable  (one per non-disabled source state)
//	0 admin_reactivate (terminal-sink policy — see note on the const)
//
// Note on row ordering: the 4 admin_disable rows are kept in the same
// order the source states appear in AllEndpointStates so an operator
// looking at the audit log can scan top-to-bottom and find a row
// quickly. Domain moves (enroll / heartbeat) are listed first because
// they are the more common path; admin paths come last because they
// represent operator action, not watcher action.
var allowedTransitions = []EndpointStateTransition{
	// --- domain moves (heartbeat watcher / gateway driver) -----------------

	// pending → connected:
	// Emitted by internal/gateway/bamboo.go when the enrollment handshake
	// completes: the endpoint sent its first signed manifest, the panel
	// acknowledged with a write to endpoint_registry.current_state, and
	// the first authenticated POST /heartbeat was received within the
	// enrollment grace window. This is the only way to leave the pending
	// state in v1.
	{
		From:    StatePending,
		To:      StateConnected,
		Trigger: TriggerEnrollComplete,
		Reason:  "Enrollment handshake completed: manifest accepted, first heartbeat received within grace window. Emitted by internal/gateway/bamboo.go after endpoint_registry.current_state is committed.",
	},

	// connected → checking:
	// Emitted by the heartbeat watcher (internal/heartbeat/watcher.go)
	// on the 30-minute mark since the last successful heartbeat. The
	// watcher writes reachable=false to heartbeat_log and pushes an
	// SSE state_checking event to the panel. The endpoint is not yet
	// considered failed — there is a 2-hour grace window before we
	// admit it's offline.
	{
		From:    StateConnected,
		To:      StateChecking,
		Trigger: TriggerHeartbeatTimeout30m,
		Reason:  "30-minute heartbeat SLA missed. Emitted by internal/heartbeat/watcher.go on the 30-minute mark; pushes SSE state_checking and starts the 2-hour grace timer.",
	},

	// checking → connected (recovery):
	// Emitted by the heartbeat watcher when a heartbeat arrives while
	// the endpoint is still inside the 30min–2h grace window. This is
	// the recovery path; the audit log will show one checking state
	// followed by a connected state on the same endpoint.
	{
		From:    StateChecking,
		To:      StateConnected,
		Trigger: TriggerHeartbeatArrived,
		Reason:  "Heartbeat arrived within the 30min–2h grace window. Emitted by internal/heartbeat/watcher.go; resolves checking back to connected without operator action.",
	},

	// checking → disconnected:
	// Emitted by the heartbeat watcher on the 2-hour mark. After this
	// move the watcher (a) appends an endpoint_config_event row with
	// state_after=disconnected, and (b) calls internal/gateway/itsm.go
	// to create an incident. The endpoint cannot auto-recover from
	// disconnected via heartbeat_arrived — that would skip the audit
	// trail for the breach.
	{
		From:    StateChecking,
		To:      StateDisconnected,
		Trigger: TriggerHeartbeatTimeout2h,
		Reason:  "2-hour heartbeat SLA breached. Emitted by internal/heartbeat/watcher.go; appends endpoint_config_event and triggers internal/gateway/itsm.go to open an incident.",
	},

	// --- admin_disable (panel / MDM-driven) --------------------------------

	{
		From:    StatePending,
		To:      StateDisabled,
		Trigger: TriggerAdminDisable,
		Reason:  "Operator disabled an endpoint that had not yet reported its first heartbeat. Emitted by internal/gateway/mdm.go when the disable button is pressed from the panel.",
	},
	{
		From:    StateConnected,
		To:      StateDisabled,
		Trigger: TriggerAdminDisable,
		Reason:  "Operator disabled a live endpoint. Emitted by internal/gateway/mdm.go; any in-flight heartbeats are rejected with 410 Gone until the endpoint is re-enrolled.",
	},
	{
		From:    StateChecking,
		To:      StateDisabled,
		Trigger: TriggerAdminDisable,
		Reason:  "Operator disabled an endpoint that was in the 30min–2h grace window. The pending ITSM incident is annotated with the operator's reason and the state_change row in endpoint_config_event is committed before the incident is sent.",
	},
	{
		From:    StateDisconnected,
		To:      StateDisabled,
		Trigger: TriggerAdminDisable,
		Reason:  "Operator disabled an endpoint that was already offline. The pre-existing incident (if any) is closed with the operator's reason; the state_change row is committed in the same SQLite transaction.",
	},

	// --- admin_reactivate --------------------------------------------------
	// INTENTIONALLY EMPTY. The trigger name is registered in AllTriggers
	// so the panel / API can offer a "Reactivate" button, but the move
	// from disabled to any non-disabled state is rejected with
	// ErrInvalidTransition by WatchTransition. To re-enable a disabled
	// endpoint, the operator must re-enroll (which creates a new
	// endpoint_registry row, with a new enrollment_id and a fresh
	// audit chain).
	//
	// If a future v2 design wants to allow in-place reactivation, add
	// the (disabled → pending) row here AND adjust the SQLite trigger
	// in internal/storage/schema.sql that currently refuses any move
	// out of disabled.
}

// WatchTransition validates the (from, to, trigger) triple against the
// allowedTransitions table. It is the "watcher-side" validator (as
// opposed to StateMachine.Transition which is the "owned-instance"
// mutator): the heartbeat watcher, the panel action handler, and the
// MDM gateway driver all call WatchTransition BEFORE they attempt to
// mutate the in-memory StateMachine or the SQLite endpoint_registry
// row, so an illegal move is rejected with an error rather than
// corrupting audit state.
//
// Failure modes and their semantics:
//
//	(E1) from is not in AllEndpointStates         → ErrUnknownState
//	(E2) to   is not in AllEndpointStates         → ErrUnknownState
//	(E3) from == to (self-transition)             → nil  (no-op; matches
//	                                                  StateMachine.Transition)
//	(E4) trigger is not in AllTriggers             → ErrInvalidTransition
//	                                                  (treated as a
//	                                                  programming bug —
//	                                                  typos in caller
//	                                                  must be loud)
//	(E5) (from, to, trigger) is not in the table  → ErrInvalidTransition
//
// In every error case the caller is expected to leave both the
// in-memory StateMachine and the SQLite row untouched; WatchTransition
// never mutates state.
func WatchTransition(from, to EndpointState, trigger string) error {
	if !from.Valid() {
		return fmt.Errorf("%w: from=%q", ErrUnknownState, string(from))
	}
	if !to.Valid() {
		return fmt.Errorf("%w: to=%q", ErrUnknownState, string(to))
	}
	if from == to {
		// Self-transition is a no-op. We refuse to consult the matrix
		// here because the matrix intentionally has no (from=X, to=X)
		// rows — silence on a heartbeat that fires while we are already
		// in the target state is part of the contract.
		return nil
	}
	if !isKnownTrigger(trigger) {
		return fmt.Errorf("%w: from=%q to=%q unknown trigger=%q",
			ErrInvalidTransition, string(from), string(to), trigger)
	}
	for _, t := range allowedTransitions {
		if t.From == from && t.To == to && t.Trigger == trigger {
			return nil
		}
	}
	return fmt.Errorf("%w: from=%q to=%q trigger=%q",
		ErrInvalidTransition, string(from), string(to), trigger)
}

// isKnownTrigger is the closed-set check for trigger strings. A typo
// ("heartbeat_arrvied") must be a loud error so it cannot slip into
// the audit chain as a free-form string.
func isKnownTrigger(trigger string) bool {
	for _, k := range AllTriggers {
		if k == trigger {
			return true
		}
	}
	return false
}

// AllowedTransitions returns a *copy* of the canonical (from, to,
// trigger) legality table. The copy is freshly allocated and sorted by
// (From, To, Trigger) in that order; callers may mutate it freely.
// Used by the panel / API to render a "what can this endpoint move to
// next, and via which trigger" hint without needing to walk the
// matrix by hand.
func AllowedTransitions() []EndpointStateTransition {
	out := make([]EndpointStateTransition, len(allowedTransitions))
	copy(out, allowedTransitions)
	sort.Slice(out, func(i, j int) bool {
		if out[i].From != out[j].From {
			return out[i].From < out[j].From
		}
		if out[i].To != out[j].To {
			return out[i].To < out[j].To
		}
		return out[i].Trigger < out[j].Trigger
	})
	return out
}

// TransitionMatrixSummary returns a human-readable rendering of the
// matrix, one row per line, in the format
//
//	pending      → connected     [enroll_complete]
//	connected    → checking      [heartbeat_timeout_30min]
//	...
//
// Used by the operator's `state doctor` CLI and by the bootstrap
// section of the panel "About" page so an admin can see the policy
// at a glance without reading the source.
func TransitionMatrixSummary() string {
	rows := AllowedTransitions()
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, fmt.Sprintf("%-12s → %-13s [%s]  %s",
			string(r.From), string(r.To), r.Trigger, r.Reason))
	}
	// Footer note about the terminal sink.
	out = append(out, "")
	out = append(out, "disabled     → (terminal sink; admin_reactivate is registered but always refused)")
	return joinLines(out)
}

// joinLines is the stdlib-free newline join used by
// TransitionMatrixSummary. Kept tiny so the package can stay free of
// the strings import (the strings import is already used by
// machine_test.go for substring checks; this keeps the import
// dependency of the production code surface narrow).
func joinLines(parts []string) string {
	if len(parts) == 0 {
		return ""
	}
	out := parts[0]
	for i := 1; i < len(parts); i++ {
		out += "\n" + parts[i]
	}
	return out
}
