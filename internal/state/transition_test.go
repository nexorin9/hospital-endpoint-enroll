package state

import (
	"errors"
	"strings"
	"testing"
)

// TestTriggerConstantsExhaustive — the 6 named triggers must all be
// exported as constants. Anything callers write as a literal string
// instead of a constant risks a typo that the matrix will then
// silently accept as "unknown trigger" (it won't — see
// TestUnknownTriggerRejected). Belt and braces: the constants exist.
func TestTriggerConstantsExhaustive(t *testing.T) {
	want := map[string]bool{
		"enroll_complete":         false,
		"heartbeat_timeout_30min": false,
		"heartbeat_timeout_2h":    false,
		"heartbeat_arrived":       false,
		"admin_disable":           false,
		"admin_reactivate":        false,
	}
	all := []string{
		TriggerEnrollComplete,
		TriggerHeartbeatTimeout30m,
		TriggerHeartbeatTimeout2h,
		TriggerHeartbeatArrived,
		TriggerAdminDisable,
		TriggerAdminReactivate,
	}
	for _, k := range all {
		if _, ok := want[k]; !ok {
			t.Errorf("AllTriggers contains unexpected key %q", k)
		}
		want[k] = true
	}
	for k, seen := range want {
		if !seen {
			t.Errorf("AllTriggers missing key %q", k)
		}
	}
	if len(AllTriggers) != 6 {
		t.Errorf("AllTriggers len = %d, want 6", len(AllTriggers))
	}
}

// TestEnrollCompleteLegal — the enrollment happy path. Pending endpoints
// are pushed to connected when the gateway completes the handshake.
func TestEnrollCompleteLegal(t *testing.T) {
	if err := WatchTransition(StatePending, StateConnected, TriggerEnrollComplete); err != nil {
		t.Fatalf("enroll_complete legal path: %v", err)
	}
}

// TestEnrollCompleteIllegal — enroll_complete can only leave pending.
// Using it on a live endpoint must fail.
func TestEnrollCompleteIllegal(t *testing.T) {
	// NOTE: connected → connected is deliberately NOT here. A self-transition
	// is a no-op by contract (see TestWatchSelfTransitionIsNoop /
	// TestConnectedToConnectedIsNoop); WatchTransition returns nil for from==to
	// so a repeated enroll_complete heartbeat does not spam the audit chain.
	for _, from := range []EndpointState{
		StateChecking, StateDisconnected, StateDisabled,
	} {
		err := WatchTransition(from, StateConnected, TriggerEnrollComplete)
		if !errors.Is(err, ErrInvalidTransition) {
			t.Errorf("%q → connected via enroll_complete: err = %v, want ErrInvalidTransition", from, err)
		}
	}
}

// TestHeartbeatTimeout30minLegal — the 30-min SLA miss.
func TestHeartbeatTimeout30minLegal(t *testing.T) {
	if err := WatchTransition(StateConnected, StateChecking, TriggerHeartbeatTimeout30m); err != nil {
		t.Fatalf("heartbeat_timeout_30min legal: %v", err)
	}
}

// TestHeartbeatTimeout30minIllegal — this trigger is only valid on the
// connected → checking edge. Using it on a checking endpoint (the
// 2-hour timer) or a pending endpoint (which has no heartbeats yet)
// must fail.
func TestHeartbeatTimeout30minIllegal(t *testing.T) {
	cases := []struct {
		from EndpointState
		to   EndpointState
	}{
		{StatePending, StateConnected},
		{StateChecking, StateDisconnected}, // this is the 2h trigger, not 30m
		{StatePending, StateChecking},
		{StateConnected, StateDisconnected}, // skip-checking is illegal
		{StateDisconnected, StateDisabled},  // admin territory
	}
	for _, c := range cases {
		err := WatchTransition(c.from, c.to, TriggerHeartbeatTimeout30m)
		if !errors.Is(err, ErrInvalidTransition) {
			t.Errorf("%q → %q via heartbeat_timeout_30min: err = %v, want ErrInvalidTransition",
				c.from, c.to, err)
		}
	}
}

// TestHeartbeatTimeout2hLegal — the 2-hour SLA breach.
func TestHeartbeatTimeout2hLegal(t *testing.T) {
	if err := WatchTransition(StateChecking, StateDisconnected, TriggerHeartbeatTimeout2h); err != nil {
		t.Fatalf("heartbeat_timeout_2h legal: %v", err)
	}
}

// TestHeartbeatTimeout2hIllegal — the 2h trigger fires only on the
// checking → disconnected edge. Cannot move pending or connected
// directly to disconnected via this trigger (or any other).
func TestHeartbeatTimeout2hIllegal(t *testing.T) {
	// NOTE: disconnected → disconnected is a self-transition no-op by contract
	// (see TestWatchSelfTransitionIsNoop), so it is deliberately excluded.
	for _, from := range []EndpointState{
		StatePending, StateConnected, StateDisabled,
	} {
		err := WatchTransition(from, StateDisconnected, TriggerHeartbeatTimeout2h)
		if !errors.Is(err, ErrInvalidTransition) {
			t.Errorf("%q → disconnected via heartbeat_timeout_2h: err = %v, want ErrInvalidTransition",
				from, err)
		}
	}
}

// TestHeartbeatArrivedLegal — the recovery path during the grace
// window. Checking endpoints that send a heartbeat go back to
// connected.
func TestHeartbeatArrivedLegal(t *testing.T) {
	if err := WatchTransition(StateChecking, StateConnected, TriggerHeartbeatArrived); err != nil {
		t.Fatalf("heartbeat_arrived legal (checking→connected): %v", err)
	}
}

// TestHeartbeatArrivedDoesNotRecoverFromDisconnected — once an
// endpoint is disconnected, auto-recovery via heartbeat_arrived is
// explicitly refused. The operator must intervene. This is the
// policy that gives the audit chain a clean breach record.
func TestHeartbeatArrivedDoesNotRecoverFromDisconnected(t *testing.T) {
	err := WatchTransition(StateDisconnected, StateConnected, TriggerHeartbeatArrived)
	if !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("disconnected → connected via heartbeat_arrived: err = %v, want ErrInvalidTransition", err)
	}
	msg := err.Error()
	for _, want := range []string{"disconnected", "connected", "heartbeat_arrived"} {
		if !strings.Contains(msg, want) {
			t.Errorf("err message %q missing substring %q", msg, want)
		}
	}
}

// TestAdminDisableFromEveryActiveState — admin_disable is the only
// path to disabled and works from every non-disabled state. This is
// the operator-driven override.
func TestAdminDisableFromEveryActiveState(t *testing.T) {
	for _, from := range []EndpointState{
		StatePending, StateConnected, StateChecking, StateDisconnected,
	} {
		if err := WatchTransition(from, StateDisabled, TriggerAdminDisable); err != nil {
			t.Errorf("%q → disabled via admin_disable: %v", from, err)
		}
	}
}

// TestAdminDisableRefusedFromDisabled — self-loop is a no-op in
// WatchTransition (matches StateMachine.Transition semantics). The
// from==to branch fires before the matrix is consulted.
func TestAdminDisableRefusedFromDisabled(t *testing.T) {
	if err := WatchTransition(StateDisabled, StateDisabled, TriggerAdminDisable); err != nil {
		t.Errorf("disabled → disabled (self) via admin_disable: want nil, got %v", err)
	}
}

// TestAdminReactivateAlwaysRefused — admin_reactivate is a registered
// trigger (so the panel can offer the button) but every (from, to)
// pair with that trigger must be rejected, because disabled is a
// terminal sink. To re-enable, the operator must re-enroll the
// endpoint (which creates a fresh row).
func TestAdminReactivateAlwaysRefused(t *testing.T) {
	for _, from := range []EndpointState{StateDisabled} {
		for _, to := range []EndpointState{
			StatePending, StateConnected, StateChecking, StateDisconnected,
		} {
			err := WatchTransition(from, to, TriggerAdminReactivate)
			if !errors.Is(err, ErrInvalidTransition) {
				t.Errorf("%q → %q via admin_reactivate: err = %v, want ErrInvalidTransition",
					from, to, err)
			}
		}
	}
}

// TestWatchSelfTransitionIsNoop — both StateMachine.Transition and
// WatchTransition agree that (from == to) is a clean no-op success.
func TestWatchSelfTransitionIsNoop(t *testing.T) {
	for _, s := range AllEndpointStates {
		if err := WatchTransition(s, s, TriggerEnrollComplete); err != nil {
			t.Errorf("self-transition %q → %q: want nil, got %v", s, s, err)
		}
		if err := WatchTransition(s, s, "any-trigger-string"); err != nil {
			t.Errorf("self-transition %q → %q with arbitrary trigger: want nil, got %v", s, s, err)
		}
	}
}

// TestWatchUnknownStateRejected — garbage in / out must surface
// ErrUnknownState (a programming bug), not slip through as
// ErrInvalidTransition (a state-rule violation). The two error
// sentinels mean different things to the audit / alerting layer.
func TestWatchUnknownStateRejected(t *testing.T) {
	bad := EndpointState("nonsense")
	if err := WatchTransition(bad, StateConnected, TriggerEnrollComplete); !errors.Is(err, ErrUnknownState) {
		t.Errorf("garbage from: err = %v, want ErrUnknownState", err)
	}
	if err := WatchTransition(StatePending, bad, TriggerEnrollComplete); !errors.Is(err, ErrUnknownState) {
		t.Errorf("garbage to: err = %v, want ErrUnknownState", err)
	}
}

// TestUnknownTriggerRejected — a misspelled trigger string
// ("heartbeat_arrvied") must be rejected with ErrInvalidTransition,
// not silently pass. This is the typo-safety property the matrix
// exists to enforce.
func TestUnknownTriggerRejected(t *testing.T) {
	typos := []string{
		"heartbeat_arrvied",    // typo
		"HEARTBEAT_ARRIVED",    // wrong case
		"enroll_done",          // not in vocabulary
		"",                     // empty
		"manual",               // no such trigger
		"heartbeat_timeout_30", // missing 'm' / 'min'
	}
	for _, trig := range typos {
		err := WatchTransition(StatePending, StateConnected, trig)
		if !errors.Is(err, ErrInvalidTransition) {
			t.Errorf("unknown trigger %q: err = %v, want ErrInvalidTransition", trig, err)
		}
	}
}

// TestAllowedTransitionsReturnedAndSorted — AllowedTransitions must
// return a copy of the matrix (mutating the result does not affect
// future calls) and the copy must be sorted by (From, To, Trigger)
// in that order, so the panel can render a stable table.
func TestAllowedTransitionsReturnedAndSorted(t *testing.T) {
	a := AllowedTransitions()
	if len(a) != 8 {
		t.Errorf("AllowedTransitions len = %d, want 8 (4 domain + 4 admin_disable)", len(a))
	}
	// Sorted check
	for i := 1; i < len(a); i++ {
		prev, cur := a[i-1], a[i]
		if prev.From > cur.From {
			t.Errorf("AllowedTransitions not sorted: %q > %q at i=%d", prev.From, cur.From, i)
		}
		if prev.From == cur.From && prev.To > cur.To {
			t.Errorf("AllowedTransitions not sorted within From: %q > %q at i=%d", prev.To, cur.To, i)
		}
		if prev.From == cur.From && prev.To == cur.To && prev.Trigger > cur.Trigger {
			t.Errorf("AllowedTransitions not sorted within (From,To): %q > %q at i=%d", prev.Trigger, cur.Trigger, i)
		}
	}
	// No-aliasing check: mutate the returned slice, ensure a fresh call
	// is unaffected.
	a[0].Trigger = "MUTATED"
	b := AllowedTransitions()
	if b[0].Trigger == "MUTATED" {
		t.Errorf("AllowedTransitions leaked mutation across calls")
	}
	// Make sure the second call did not preserve the mutation
	if b[0].Trigger == "MUTATED" || b[0].Trigger == "" {
		t.Errorf("AllowedTransitions second call did not return clean copy: %q", b[0].Trigger)
	}
}

// TestTransitionMatrixSummaryIncludesAllRows — the operator-facing
// summary must mention every (from, to) row at least once. Used by
// the `state doctor` CLI.
func TestTransitionMatrixSummaryIncludesAllRows(t *testing.T) {
	s := TransitionMatrixSummary()
	mustMention := []string{
		"pending",      // source state
		"connected",    // source state
		"checking",     // source state
		"disconnected", // source state
		"disabled",     // terminal sink
		"enroll_complete",
		"heartbeat_timeout_30min",
		"heartbeat_timeout_2h",
		"heartbeat_arrived",
		"admin_disable",
		"admin_reactivate",
		"terminal sink", // footer note
	}
	for _, m := range mustMention {
		if !strings.Contains(s, m) {
			t.Errorf("TransitionMatrixSummary missing substring %q", m)
		}
	}
	// Self-loops must NOT appear in the matrix table (the matrix
	// intentionally has no (from=X, to=X) rows; the footer handles
	// the disabled terminal-sink case).
	if strings.Contains(s, "pending      → pending") {
		t.Errorf("TransitionMatrixSummary should not contain pending→pending row")
	}
}

// TestReasonPopulated — every row in the matrix must have a non-empty
// Reason string. The Reason is what the audit / panel log shows to
// the operator; an empty Reason is a content bug that would force a
// follow-up to the source to understand "why did this move happen".
func TestReasonPopulated(t *testing.T) {
	for _, r := range AllowedTransitions() {
		if r.Reason == "" {
			t.Errorf("transition %q → %q [%s] has empty Reason",
				r.From, r.To, r.Trigger)
		}
		if len(r.Reason) < 20 {
			t.Errorf("transition %q → %q [%s] has suspiciously short Reason: %q",
				r.From, r.To, r.Trigger, r.Reason)
		}
	}
}

// TestMatrixConsistentWithMachineGo — the (from, to) pairs in the
// trigger matrix must agree with the (from → [to]) matrix in
// machine.go. If they ever disagree, the panel will show one
// (from, to) as a legal move while the StateMachine refuses it (or
// vice versa), which would be a release-blocking bug. We check the
// invariant from the Go side: for every row in the matrix,
// CanTransition(row.From, row.To) must be true.
func TestMatrixConsistentWithMachineGo(t *testing.T) {
	for _, r := range AllowedTransitions() {
		if !CanTransition(r.From, r.To) {
			t.Errorf("matrix says %q → %q [%s] is legal, but CanTransition says no",
				r.From, r.To, r.Trigger)
		}
	}
}

// TestIllegalJumpPendingToDisconnected — the spec-required failure
// path. A caller that tries to short-circuit pending → disconnected
// via any trigger must be refused. This protects against bugs in
// the watcher that would skip the live state.
func TestIllegalJumpPendingToDisconnected(t *testing.T) {
	for _, trig := range AllTriggers {
		err := WatchTransition(StatePending, StateDisconnected, trig)
		if !errors.Is(err, ErrInvalidTransition) {
			t.Errorf("pending → disconnected via %q: err = %v, want ErrInvalidTransition", trig, err)
		}
	}
}

// TestConnectedToConnectedIsNoop — heartbeat handlers that fire
// while we are already connected must not accumulate errors. The
// matrix has no (connected → connected) row; the self-transition
// branch in WatchTransition handles it.
func TestConnectedToConnectedIsNoop(t *testing.T) {
	if err := WatchTransition(StateConnected, StateConnected, TriggerHeartbeatArrived); err != nil {
		t.Errorf("connected → connected via heartbeat_arrived: want nil, got %v", err)
	}
	if err := WatchTransition(StateConnected, StateConnected, "any-trigger"); err != nil {
		t.Errorf("connected → connected via any-trigger: want nil, got %v", err)
	}
}
