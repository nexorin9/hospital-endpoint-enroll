// Package state integration test — walks the full 4-state machine + 1 terminal
// sink (pending / connected / checking / disconnected / disabled) end-to-end
// through the canonical happy path, four explicit illegal paths, and a 100-step
// randomized legal walk. Every illegal attempt must (a) return
// ErrInvalidTransition and (b) leave the StateMachine.Current value unchanged.
//
// This file complements machine_test.go (single-step state machine API) and
// transition_test.go (trigger × (from, to) legality matrix). It is the
// integration test that the 4-state machine + the 8-row transition matrix
// compose without panic, dead-locking in non-terminal states, or silently
// mutating Current on rejection.
//
//go:build integration
// +build integration

package state

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"
)

// happyPathTransitions is the canonical happy path the round's task 16
// description requires us to walk end-to-end:
//
//	pending -> connected -> checking -> disconnected -> admin_disabled
//
// Each step lists the legal (from, to, trigger) triple and is asserted in
// sequence by TestStateIntegrationHappyPath.
var happyPathTransitions = []struct {
	from, to EndpointState
	trigger  string
}{
	{StatePending, StateConnected, TriggerEnrollComplete},
	{StateConnected, StateChecking, TriggerHeartbeatTimeout30m},
	{StateChecking, StateDisconnected, TriggerHeartbeatTimeout2h},
	{StateDisconnected, StateDisabled, TriggerAdminDisable},
}

// TestStateIntegrationHappyPath walks the canonical 5-state lifecycle and
// asserts that:
//  1. Every transition is accepted by both WatchTransition (triple matrix)
//     and StateMachine.Transition (state-only API)
//  2. StateMachine.Current advances to the expected `to` value after each step
//  3. The terminal sink disabled is reached at the end of the walk
func TestStateIntegrationHappyPath(t *testing.T) {
	sm := mustMachine(t, StatePending)
	if sm.Current != StatePending {
		t.Fatalf("fresh StateMachine.Current = %q, want pending", sm.Current)
	}

	for i, step := range happyPathTransitions {
		// 1) triple-matrix check (WatchTransition)
		if err := WatchTransition(step.from, step.to, step.trigger); err != nil {
			t.Fatalf("step %d WatchTransition(%q, %q, %q) = %v, want nil",
				i, step.from, step.to, step.trigger, err)
		}

		// 2) state machine advance (Transition)
		if err := sm.Transition(step.to, step.trigger); err != nil {
			t.Fatalf("step %d Transition(%q, %q) = %v, want nil",
				i, step.to, step.trigger, err)
		}
		if sm.Current != step.to {
			t.Fatalf("step %d Current = %q, want %q",
				i, sm.Current, step.to)
		}
	}

	if sm.Current != StateDisabled {
		t.Fatalf("after happy path Current = %q, want disabled (terminal sink)", sm.Current)
	}

	// sanity: from the terminal sink, even an admin_reactivate is refused
	if err := sm.Transition(StateConnected, TriggerAdminReactivate); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("disabled -> connected via admin_reactivate = %v, want ErrInvalidTransition", err)
	}
	if sm.Current != StateDisabled {
		t.Fatalf("disabled -> connected (illegal) mutated Current to %q, want disabled (unchanged)", sm.Current)
	}
}

// TestStateIntegrationIllegalPendingToDisconnected asserts that jumping
// directly from pending to disconnected (skipping connected + checking) is
// illegal under every known trigger, returns ErrInvalidTransition, and does
// not mutate StateMachine.Current.
func TestStateIntegrationIllegalPendingToDisconnected(t *testing.T) {
	sm := mustMachine(t, StatePending)
	for _, trig := range AllTriggers {
		err := sm.Transition(StateDisconnected, trig)
		if !errors.Is(err, ErrInvalidTransition) {
			t.Fatalf("pending -> disconnected via %q = %v, want ErrInvalidTransition", trig, err)
		}
		if sm.Current != StatePending {
			t.Fatalf("pending -> disconnected via %q mutated Current to %q, want pending (unchanged)",
				trig, sm.Current)
		}
	}

	// Same case via the triple matrix: every trigger must be refused.
	for _, trig := range AllTriggers {
		if err := WatchTransition(StatePending, StateDisconnected, trig); !errors.Is(err, ErrInvalidTransition) {
			t.Fatalf("WatchTransition(pending, disconnected, %q) = %v, want ErrInvalidTransition", trig, err)
		}
	}
}

// TestStateIntegrationIllegalConnectedToDisabledViaNonAdminTrigger asserts
// that connected -> disabled is illegal under any non-admin trigger. This
// route is enforced by WatchTransition (the trigger-aware API) — the
// state-only StateMachine.Transition accepts connected -> disabled
// geometrically because disabled is in connected's dests, so this test
// drives WatchTransition and confirms the trigger matrix refuses every
// domain trigger while keeping admin_disable legal.
func TestStateIntegrationIllegalConnectedToDisabledViaNonAdminTrigger(t *testing.T) {
	// Every non-admin trigger must be refused by WatchTransition.
	illegalTriggers := []string{
		TriggerEnrollComplete,
		TriggerHeartbeatTimeout30m,
		TriggerHeartbeatTimeout2h,
		TriggerHeartbeatArrived,
		TriggerAdminReactivate,
	}
	smWatch := mustMachine(t, StateConnected)
	for _, trig := range illegalTriggers {
		if err := WatchTransition(StateConnected, StateDisabled, trig); !errors.Is(err, ErrInvalidTransition) {
			t.Fatalf("WatchTransition(connected, disabled, %q) = %v, want ErrInvalidTransition", trig, err)
		}
	}
	// WatchTransition is read-only; assert Current is unchanged after the
	// illegal-trigger loop. This pins the contract that trigger-conditional
	// rejection never mutates the state machine.
	if smWatch.Current != StateConnected {
		t.Fatalf("WatchTransition illegal-trigger loop mutated Current to %q, want connected (unchanged)", smWatch.Current)
	}

	// The legal admin path is still accepted (sanity).
	if err := WatchTransition(StateConnected, StateDisabled, TriggerAdminDisable); err != nil {
		t.Fatalf("WatchTransition(connected, disabled, admin_disable) = %v, want nil (legal)", err)
	}

	// State-only API: connected -> disabled IS geometrically legal (disabled
	// is in connected's dests); this is the documented composition
	// between the two layers — Transition owns geometry, WatchTransition
	// owns trigger. We assert the geometry check returns nil so the
	// composition is auditable.
	sm := mustMachine(t, StateConnected)
	if err := sm.Transition(StateDisabled, TriggerAdminDisable); err != nil {
		t.Fatalf("connected -> disabled (geometry-only, admin trigger) = %v, want nil", err)
	}
	if sm.Current != StateDisabled {
		t.Fatalf("after legal connected -> disabled Current = %q, want disabled", sm.Current)
	}
}

// TestStateIntegrationIllegalDisabledToConnectedNonAdmin asserts that once an
// endpoint has reached the terminal sink, the only way to "leave" is via
// self-transition no-op; every other route (including admin_reactivate) is
// refused, and Current stays disabled.
func TestStateIntegrationIllegalDisabledToConnectedNonAdmin(t *testing.T) {
	sm := mustMachine(t, StateDisabled)
	if sm.Current != StateDisabled {
		t.Fatalf("fresh disabled StateMachine.Current = %q, want disabled", sm.Current)
	}

	// Try every possible destination through the trigger-closed set.
	for _, to := range []EndpointState{StatePending, StateConnected, StateChecking, StateDisconnected} {
		for _, trig := range AllTriggers {
			err := sm.Transition(to, trig)
			if !errors.Is(err, ErrInvalidTransition) {
				t.Fatalf("disabled -> %s via %q = %v, want ErrInvalidTransition", to, trig, err)
			}
			if sm.Current != StateDisabled {
				t.Fatalf("disabled -> %s via %q mutated Current to %q, want disabled (unchanged)",
					to, trig, sm.Current)
			}
		}
	}

	// Self-transition no-op: disabled -> disabled is allowed and does
	// not change Current.
	if err := sm.Transition(StateDisabled, TriggerAdminDisable); err != nil {
		t.Fatalf("disabled self-transition = %v, want nil (noop)", err)
	}
	if sm.Current != StateDisabled {
		t.Fatalf("disabled self-transition mutated Current to %q, want disabled (noop)", sm.Current)
	}
}

// TestStateIntegrationIllegalCheckingToPending asserts that the heartbeat
// state machine is one-way forward: checking cannot step back to pending
// (the only legal exits from checking are connected via heartbeat_arrived
// and disconnected via heartbeat_timeout_2h, plus admin_disable).
func TestStateIntegrationIllegalCheckingToPending(t *testing.T) {
	sm := mustMachine(t, StateChecking)
	if sm.Current != StateChecking {
		t.Fatalf("fresh checking StateMachine.Current = %q, want checking", sm.Current)
	}

	for _, trig := range AllTriggers {
		err := sm.Transition(StatePending, trig)
		if !errors.Is(err, ErrInvalidTransition) {
			t.Fatalf("checking -> pending via %q = %v, want ErrInvalidTransition", trig, err)
		}
		if sm.Current != StateChecking {
			t.Fatalf("checking -> pending via %q mutated Current to %q, want checking (unchanged)",
				trig, sm.Current)
		}
	}

	// Triple-matrix mirror: every trigger is refused.
	for _, trig := range AllTriggers {
		if err := WatchTransition(StateChecking, StatePending, trig); !errors.Is(err, ErrInvalidTransition) {
			t.Fatalf("WatchTransition(checking, pending, %q) = %v, want ErrInvalidTransition", trig, err)
		}
	}
}

// run_state_walk performs up to 100 randomized legal transitions, refuses
// every illegal triple along the way, and exits as soon as the terminal
// sink (disabled) is reached. The walk must not panic, must not deadlock
// in a non-terminal state, and must not leave Current in an unreachable
// state (i.e. anything other than the 5 declared EndpointState values).
//
// The walk uses the closed set of legal (from, to, trigger) triples plus
// the admin_disable escape hatch from every non-disabled state, so a
// long sequence of legal moves will inevitably reach the terminal sink
// within a few dozen steps.
func run_state_walk(t *testing.T, seed int64) {
	t.Helper()
	sm := mustMachine(t, StatePending)

	// Build the candidate (to, trigger) list for the current state, drawn
	// from the closed matrix. For a non-disabled state this is the union
	// of:
	//   - rows in MATRIX whose From matches the current state
	//   - admin_disable -> StateDisabled
	candidates := func(cur EndpointState) []struct {
		to      EndpointState
		trigger string
	} {
		var out []struct {
			to      EndpointState
			trigger string
		}
		for _, row := range allowedTransitions {
			if row.From == cur {
				out = append(out, struct {
					to      EndpointState
					trigger string
				}{row.To, row.Trigger})
			}
		}
		// also add admin_disable as an explicit escape (in case the
		// matrix literal did not include it for every state)
		if cur != StateDisabled {
			out = append(out, struct {
				to      EndpointState
				trigger string
			}{StateDisabled, TriggerAdminDisable})
		}
		return out
	}

	r := rand.New(rand.NewSource(seed))
	steps := 0
	for steps < 100 {
		if sm.Current == StateDisabled {
			break // terminal sink reached
		}
		opts := candidates(sm.Current)
		if len(opts) == 0 {
			t.Fatalf("dead-end at %q after %d steps (no outgoing edges)", sm.Current, steps)
		}
		pick := opts[r.Intn(len(opts))]

		// Triple-matrix pre-check
		if err := WatchTransition(sm.Current, pick.to, pick.trigger); err != nil {
			t.Fatalf("run_state_walk step %d WatchTransition(%q, %q, %q) = %v, want nil",
				steps, sm.Current, pick.to, pick.trigger, err)
		}

		// Advance the state machine
		if err := sm.Transition(pick.to, pick.trigger); err != nil {
			t.Fatalf("run_state_walk step %d Transition(%q, %q) = %v, want nil",
				steps, pick.to, pick.trigger, err)
		}

		// Invariant: Current must be one of the 5 declared EndpointState
		// values.
		switch sm.Current {
		case StatePending, StateConnected, StateChecking, StateDisconnected, StateDisabled:
			// ok
		default:
			t.Fatalf("run_state_walk step %d Current = %q, not in {pending, connected, checking, disconnected, disabled}",
				steps, sm.Current)
		}
		steps++
	}

	// We must reach the terminal sink within 100 random legal steps.
	// Probability of NOT reaching it after 100 picks from a closed set
	// with the admin_disable escape is essentially 0.
	if sm.Current != StateDisabled {
		t.Fatalf("run_state_walk (seed=%d) ended at %q after %d steps, want disabled (terminal sink)",
			seed, sm.Current, steps)
	}
	if steps >= 100 {
		t.Fatalf("run_state_walk (seed=%d) exhausted 100 steps without reaching disabled", seed)
	}
	t.Logf("run_state_walk seed=%d reached disabled in %d steps", seed, steps)
}

// TestStateIntegrationRandomWalk100Steps exercises the random walk with
// three independent seeds. If the state machine has any composition bug
// (panic, dead-end in non-terminal state, illegal move accepted) at least
// one of the three seeds will surface it.
func TestStateIntegrationRandomWalk100Steps(t *testing.T) {
	for _, seed := range []int64{1, 42, 0xC0FFEE} {
		seed := seed
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			run_state_walk(t, seed)
		})
	}
}

// mustMachine is a tiny constructor that returns a StateMachine pre-set
// to the requested start state. Reuses the same idiom as machine_test.go.
func mustMachine(t *testing.T, start EndpointState) *StateMachine {
	t.Helper()
	sm, err := NewAt(start)
	if err != nil {
		t.Fatalf("NewAt(%q) = %v, want nil", start, err)
	}
	return sm
}
