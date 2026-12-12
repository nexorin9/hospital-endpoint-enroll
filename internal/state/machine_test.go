package state

import (
	"errors"
	"strings"
	"testing"
)

// TestValid covers the closed set of EndpointState values. Anything outside
// the documented 5-state enum is rejected.
func TestValid(t *testing.T) {
	tests := []struct {
		state EndpointState
		want  bool
	}{
		{StatePending, true},
		{StateConnected, true},
		{StateChecking, true},
		{StateDisconnected, true},
		{StateDisabled, true},
		{EndpointState("nonsense"), false},
		{EndpointState(""), false},
		{EndpointState("PENDING"), false}, // case-sensitive on purpose
	}
	for _, tt := range tests {
		if got := tt.state.Valid(); got != tt.want {
			t.Errorf("Valid(%q) = %v, want %v", tt.state, got, tt.want)
		}
	}
}

// TestString confirms fmt.Stringer / DB / JSON all see the same wire form.
func TestString(t *testing.T) {
	if got := StateConnected.String(); got != "connected" {
		t.Fatalf("StateConnected.String() = %q, want %q", got, "connected")
	}
}

// TestAllEndpointStatesLen guards against a future edit silently shrinking
// the enum — every panel / audit / test path depends on these 5.
func TestAllEndpointStatesLen(t *testing.T) {
	if got := len(AllEndpointStates); got != 5 {
		t.Fatalf("AllEndpointStates len = %d, want 5", got)
	}
}

func TestNewDefaultsToPending(t *testing.T) {
	m := New()
	if m.Current != StatePending {
		t.Fatalf("New().Current = %q, want %q", m.Current, StatePending)
	}
}

func TestNewAtValid(t *testing.T) {
	m, err := NewAt(StateConnected)
	if err != nil {
		t.Fatalf("NewAt: %v", err)
	}
	if m.Current != StateConnected {
		t.Fatalf("NewAt.StateConnected.Current = %q, want connected", m.Current)
	}
}

func TestNewAtInvalid(t *testing.T) {
	_, err := NewAt(EndpointState("nope"))
	if !errors.Is(err, ErrUnknownState) {
		t.Fatalf("NewAt bad state err = %v, want ErrUnknownState", err)
	}
}

// TestPendingToConnected — the spec-required happy path. Newly enrolled
// endpoint enrolls and reports its first heartbeat.
func TestPendingToConnected(t *testing.T) {
	m := New() // pending
	if err := m.Transition(StateConnected, "enroll_complete"); err != nil {
		t.Fatalf("pending → connected: %v", err)
	}
	if m.Current != StateConnected {
		t.Fatalf("Current = %q, want connected", m.Current)
	}
}

// TestIllegalTransition — the spec-required failure path. pending →
// disconnected is NOT in the matrix; we must (a) return an error wrapping
// ErrInvalidTransition, (b) include from/to/trigger in the message for
// grep-friendly diagnosis, and (c) leave Current UNCHANGED.
func TestIllegalTransition(t *testing.T) {
	m := New() // pending
	err := m.Transition(StateDisconnected, "rogue")
	if !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("err = %v, want ErrInvalidTransition", err)
	}
	msg := err.Error()
	for _, want := range []string{"pending", "disconnected", "rogue"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error message %q missing substring %q", msg, want)
		}
	}
	if m.Current != StatePending {
		t.Fatalf("Current = %q after illegal transition; want still pending", m.Current)
	}
}

// TestConnectedToChecking — 30-min heartbeat SLA miss.
func TestConnectedToChecking(t *testing.T) {
	m := mustMachine(t, StateConnected)
	if err := m.Transition(StateChecking, "heartbeat_timeout_30min"); err != nil {
		t.Fatalf("connected → checking: %v", err)
	}
	if m.Current != StateChecking {
		t.Fatalf("Current = %q, want checking", m.Current)
	}
}

// TestCheckingToConnected — heartbeat arrived during the checking window.
// Endpoints in the 30min–2h grace period can recover directly.
func TestCheckingToConnected(t *testing.T) {
	m := mustMachine(t, StateChecking)
	if err := m.Transition(StateConnected, "heartbeat_arrived"); err != nil {
		t.Fatalf("checking → connected: %v", err)
	}
	if m.Current != StateConnected {
		t.Fatalf("Current = %q, want connected", m.Current)
	}
}

// TestCheckingToDisconnected — 2-hour heartbeat SLA miss; ITSM incident
// is created above us (T22/T27). State machine just records the move.
func TestCheckingToDisconnected(t *testing.T) {
	m := mustMachine(t, StateChecking)
	if err := m.Transition(StateDisconnected, "heartbeat_timeout_2h"); err != nil {
		t.Fatalf("checking → disconnected: %v", err)
	}
	if m.Current != StateDisconnected {
		t.Fatalf("Current = %q, want disconnected", m.Current)
	}
}

// TestAnyToDisabled — admin_disable is the only path to disabled and
// works from every non-disabled state. Then disabled is a strict terminal
// sink: any move out (including a noop back to disabled) is either a
// successful self-transition or an error.
func TestAnyToDisabled(t *testing.T) {
	for _, start := range []EndpointState{
		StatePending, StateConnected, StateChecking, StateDisconnected,
	} {
		m := mustMachine(t, start)
		if err := m.Transition(StateDisabled, "admin_disable"); err != nil {
			t.Errorf("%q → disabled: %v", start, err)
		}
		if m.Current != StateDisabled {
			t.Errorf("%q → disabled: Current = %q, want disabled", start, m.Current)
		}
	}
}

// TestDisabledIsTerminal — disabled → anything except self is illegal.
func TestDisabledIsTerminal(t *testing.T) {
	m := mustMachine(t, StateDisabled)
	for _, target := range []EndpointState{
		StatePending, StateConnected, StateChecking, StateDisconnected,
	} {
		err := m.Transition(target, "admin_reactivate")
		if !errors.Is(err, ErrInvalidTransition) {
			t.Errorf("disabled → %q: err = %v, want ErrInvalidTransition", target, err)
		}
	}
	if m.Current != StateDisabled {
		t.Fatalf("Current = %q, want disabled", m.Current)
	}
	// self-transition is a no-op success
	if err := m.Transition(StateDisabled, "noop"); err != nil {
		t.Fatalf("disabled → disabled (noop): %v", err)
	}
}

// TestSelfTransitionIsNoop — heartbeat handlers that fire while we are
// already in the same state must not error and must not mutate.
func TestSelfTransitionIsNoop(t *testing.T) {
	for _, s := range []EndpointState{
		StatePending, StateConnected, StateChecking, StateDisconnected, StateDisabled,
	} {
		m := mustMachine(t, s)
		if err := m.Transition(s, "noop"); err != nil {
			t.Errorf("self-transition %q → %q: %v", s, s, err)
		}
		if m.Current != s {
			t.Errorf("self-transition %q: Current = %q, want %q", s, m.Current, s)
		}
	}
}

// TestUnknownStateRejected — garbage in / out must surface ErrUnknownState
// (a programming bug), not slip through as ErrInvalidTransition (a state
// rule violation). Auditing the difference matters: typo callers panic
// loudly under ErrUnknownState but silently log-and-ignore on
// ErrInvalidTransition, so we must NOT lump them together.
func TestUnknownStateRejected(t *testing.T) {
	m := New()
	if err := m.Transition(EndpointState("zzz"), "trig"); !errors.Is(err, ErrUnknownState) {
		t.Errorf("garbage to: err = %v, want ErrUnknownState", err)
	}
	// Poison Current directly to simulate bad deserialization.
	m.Current = EndpointState("abc")
	if err := m.Transition(StateConnected, "trig"); !errors.Is(err, ErrUnknownState) {
		t.Errorf("garbage from: err = %v, want ErrUnknownState", err)
	}
}

// TestCanTransitionReadOnly — CanTransition is the panel / API hint, not
// the actual mover; we use it to render "you can move connected → checking".
func TestCanTransition(t *testing.T) {
	cases := []struct {
		from, to EndpointState
		want     bool
	}{
		// legal
		{StatePending, StateConnected, true},
		{StateConnected, StateChecking, true},
		{StateChecking, StateConnected, true},
		{StateChecking, StateDisconnected, true},
		{StatePending, StateDisabled, true},
		{StateConnected, StateDisabled, true},
		{StateChecking, StateDisabled, true},
		{StateDisconnected, StateDisabled, true},
		// self = noop, returns true
		{StatePending, StatePending, true},
		// illegal
		{StatePending, StateDisconnected, false},
		{StatePending, StateChecking, false},
		{StateConnected, StatePending, false},
		{StateConnected, StateDisconnected, false}, // not directly, must go through checking
		{StateDisabled, StateConnected, false},
		{StateDisabled, StatePending, false},
		// unknown
		{EndpointState("xxx"), StateConnected, false},
		{StateConnected, EndpointState("xxx"), false},
	}
	for _, c := range cases {
		if got := CanTransition(c.from, c.to); got != c.want {
			t.Errorf("CanTransition(%q → %q) = %v, want %v", c.from, c.to, got, c.want)
		}
	}
}

// TestAllowedNext — list of reachable states from each starting state.
func TestAllowedNext(t *testing.T) {
	cases := []struct {
		from EndpointState
		want map[EndpointState]bool
	}{
		{StatePending, map[EndpointState]bool{StateConnected: false, StateDisabled: false}},
		{StateConnected, map[EndpointState]bool{StateChecking: false, StateDisabled: false}},
		{StateChecking, map[EndpointState]bool{StateConnected: false, StateDisconnected: false, StateDisabled: false}},
		{StateDisconnected, map[EndpointState]bool{StateDisabled: false}},
		{StateDisabled, map[EndpointState]bool{}},
	}
	for _, c := range cases {
		m := mustMachine(t, c.from)
		got := m.AllowedNext()
		// Build set from got
		gotSet := map[EndpointState]bool{}
		for _, s := range got {
			gotSet[s] = true
		}
		if len(gotSet) != len(c.want) {
			t.Errorf("AllowedNext(%q) = %v, want %v", c.from, got, c.want)
		}
		for s := range c.want {
			if !gotSet[s] {
				t.Errorf("AllowedNext(%q) missing %q; got %v", c.from, s, got)
			}
		}
	}
}

func mustMachine(t *testing.T, s EndpointState) *StateMachine {
	t.Helper()
	m, err := NewAt(s)
	if err != nil {
		t.Fatalf("mustMachine(%q): %v", s, err)
	}
	return m
}
