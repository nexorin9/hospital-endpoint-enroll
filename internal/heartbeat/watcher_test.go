// Package heartbeat — watcher_test.go
//
// Three tests cover the §2 watcher contract end-to-end:
//
//   - TestWatcherTransitionsToCheckingAt30min: an endpoint whose
//     last_seen_at is 31 minutes stale and whose state is connected
//     is promoted to checking, with one heartbeat_log row
//     (bastion_status='unreachable') and one SSE state_checking
//     event. This is the §2 30-minute SLA boundary.
//   - TestWatcherTransitionsToDisconnectedAt2h: an endpoint whose
//     last_seen_at is 2h 10min stale and whose state is checking is
//     promoted to disconnected, with one endpoint_config_event row
//     (state_after=disconnected, operator=system:heartbeat_watcher)
//     and one ITSM.CreateIncident call. This is the §2 2-hour SLA
//     boundary.
//   - TestWatcherTriggersITSM: same as above but with a mock ITSM
//     that records the payload; we then JSON-decode and assert
//     endpoint_id, last_seen_at, current_state=disconnected,
//     config_schema_version, severity, source, idempotency_key.
//     This is the §2 ITSM integration contract.
//
// Two extra sanity tests:
//
//   - TestWatcherNoTickBelowThreshold: a 5-minute-stale row stays
//     connected (the SLA is 30 minutes, so a tick is a no-op).
//   - TestWatcherStartWatcherValidation: StartWatcher rejects nil
//     store / state / event / itsm / clock with the matching
//     sentinel error.
//
// The pattern mirrors listener_test.go: t.Setenv hermetic env, t.TempDir
// + storage.NewStore, fakeEmitter, and seedEndpoint (with a 12-column
// INSERT) — only the watcher's own seams differ: a FakeClock that
// returns the wall-clock-at-the-moment-of-construction plus a manual
// Advance() method, and a fakeITSM that records CreateIncident calls.
package heartbeat

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/configevent"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/state"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// fakeClock implements the Clock interface. Tests construct it at
// a known starting instant, then call Advance(d) to step the clock
// forward. The watcher's tickOnce reads w.Clock.Now() once per
// tick, so a single Advance is enough to make a stale
// last_seen_at visible to the next tick.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock { return &fakeClock{now: start.UTC()} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func (c *fakeClock) SetNow(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t.UTC()
}

// fakeITSM implements ITSM. Tests inspect Calls to verify the
// watcher fired CreateIncident with the right payload. errOnInc
// is an optional flag to exercise the "ITSM failed but state change
// is committed" path in SQLStateTrans.ToDisconnected.
type fakeITSM struct {
	mu      sync.Mutex
	calls   [][]byte
	errOnInc bool
}

func (f *fakeITSM) CreateIncident(_ context.Context, payload []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	// copy so the test sees the exact bytes the watcher built
	cp := make([]byte, len(payload))
	copy(cp, payload)
	f.calls = append(f.calls, cp)
	if f.errOnInc {
		return errors.New("itsm fail (test)")
	}
	return nil
}

func (f *fakeITSM) Calls() [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]byte, len(f.calls))
	for i, c := range f.calls {
		cp := make([]byte, len(c))
		copy(cp, c)
		out[i] = cp
	}
	return out
}

// watcherTestHarness bundles the seams so each test gets the same
// plumbing with one helper call. The harness is intentionally thin:
// the tests are the spec, the harness is the boilerplate.
type watcherHarness struct {
	Store   *storage.Store
	State   *SQLStateTrans
	Watcher *Watcher
	Emitter *fakeEmitter
	Clock   *fakeClock
	ITSM    *fakeITSM
}

func newWatcherHarness(t *testing.T) *watcherHarness {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "heartbeat-watcher.db")
	t.Setenv("DB_PATH", dbPath)
	store, err := storage.NewStore(context.Background())
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	clk := newFakeClock(time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC))
	itsm := &fakeITSM{}
	em := &fakeEmitter{}

	st, err := NewSQLStateTrans(store.DB(), store.DB(), itsm, "system:heartbeat_watcher", clk)
	if err != nil {
		t.Fatalf("NewSQLStateTrans: %v", err)
	}
	w, err := StartWatcher(store.DB(), st, em, itsm, clk)
	if err != nil {
		t.Fatalf("StartWatcher: %v", err)
	}
	return &watcherHarness{Store: store, State: st, Watcher: w, Emitter: em, Clock: clk, ITSM: itsm}
}

// countHeartbeatLog returns the number of heartbeat_log rows with
// bastion_status='unreachable' for an endpoint. Only the watcher's
// 30-min path writes such a row; the 2-h path records a config_event
// and fires ITSM instead (see README §心跳超时分级).
func countHeartbeatLog(t *testing.T, store *storage.Store, endpointID string) int {
	t.Helper()
	var n int
	row := store.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM heartbeat_log WHERE endpoint_id = ? AND bastion_status = 'unreachable'`,
		endpointID)
	if err := row.Scan(&n); err != nil {
		t.Fatalf("count heartbeat_log: %v", err)
	}
	return n
}

// countConfigEvent returns the number of endpoint_config_event rows
// for an endpoint with a given state_after. The watcher's 2-h path
// writes one such row.
func countConfigEvent(t *testing.T, store *storage.Store, endpointID, stateAfter string) int {
	t.Helper()
	var n int
	row := store.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM endpoint_config_event WHERE endpoint_id = ? AND state_after = ?`,
		endpointID, stateAfter)
	if err := row.Scan(&n); err != nil {
		t.Fatalf("count config_event: %v", err)
	}
	return n
}

// readCurrentState returns the row's current_state column.
func readCurrentState(t *testing.T, store *storage.Store, endpointID string) string {
	t.Helper()
	var st string
	row := store.DB().QueryRowContext(context.Background(),
		`SELECT current_state FROM endpoint_registry WHERE endpoint_id = ?`, endpointID)
	if err := row.Scan(&st); err != nil {
		t.Fatalf("read current_state: %v", err)
	}
	return st
}

// seedWatcherEndpoint inserts one endpoint_registry row in the
// supplied state with a supplied last_seen_at. Mirrors seedEndpoint
// from listener_test.go (12-column INSERT).
func seedWatcherEndpoint(t *testing.T, store *storage.Store, id, st string, lastSeen time.Time) {
	t.Helper()
	const q = `INSERT INTO endpoint_registry
        (endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
         endpoint_config_version, config_schema_version, current_state,
         bastion_account, bastion_ref, mdm_ref, last_seen_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	_, err := store.DB().ExecContext(context.Background(), q,
		id,
		"SN-"+id,
		"A-"+id,
		"self_service",
		"{}",
		1,
		"1.4.0",
		st,
		"bastion_w",
		"bastion_ref_w",
		"mdm_ref_w",
		lastSeen,
	)
	if err != nil {
		t.Fatalf("seed watcher endpoint %q: %v", id, err)
	}
}

// TestWatcherTransitionsToCheckingAt30min: 31 minutes stale,
// state=connected → tick → state=checking, 1 heartbeat_log row,
// 1 SSE state_checking event, 0 endpoint_config_event rows, 0 ITSM
// calls.
func TestWatcherTransitionsToCheckingAt30min(t *testing.T) {
	h := newWatcherHarness(t)
	id := "ep-watch-30m"
	lastSeen := h.Clock.Now().Add(-31 * time.Minute)
	seedWatcherEndpoint(t, h.Store, id, "connected", lastSeen)

	promoted, err := h.Watcher.TickOnce(context.Background())
	if err != nil {
		t.Fatalf("TickOnce: %v", err)
	}
	if promoted != 1 {
		t.Fatalf("promoted = %d, want 1", promoted)
	}

	if got := readCurrentState(t, h.Store, id); got != "checking" {
		t.Fatalf("current_state = %q, want checking", got)
	}
	if n := countHeartbeatLog(t, h.Store, id); n != 1 {
		t.Fatalf("heartbeat_log rows = %d, want 1", n)
	}
	if n := countConfigEvent(t, h.Store, id, "checking"); n != 0 {
		t.Fatalf("endpoint_config_event rows (state_after=checking) = %d, want 0 (30m path is heartbeat_log only)", n)
	}
	if calls := h.ITSM.Calls(); len(calls) != 0 {
		t.Fatalf("ITSM calls = %d, want 0 (30m path does not fire ITSM)", len(calls))
	}

	evs := h.Emitter.Events()
	if len(evs) != 1 {
		t.Fatalf("emitter events = %d, want 1", len(evs))
	}
	if evs[0].Event != "state_checking" {
		t.Fatalf("event = %q, want state_checking", evs[0].Event)
	}
	pl, ok := evs[0].Payload.(map[string]any)
	if !ok {
		t.Fatalf("event payload type = %T, want map[string]any", evs[0].Payload)
	}
	if pl["endpoint_id"] != id {
		t.Fatalf("event payload endpoint_id = %v, want %q", pl["endpoint_id"], id)
	}
	if pl["previous"] != string(state.StateConnected) {
		t.Fatalf("event payload previous = %v, want connected", pl["previous"])
	}
	if pl["current"] != string(state.StateChecking) {
		t.Fatalf("event payload current = %v, want checking", pl["current"])
	}
	if pl["trigger"] != state.TriggerHeartbeatTimeout30m {
		t.Fatalf("event payload trigger = %v, want %q", pl["trigger"], state.TriggerHeartbeatTimeout30m)
	}
}

// TestWatcherTransitionsToDisconnectedAt2h: 2h 10min stale,
// state=checking → tick → state=disconnected, 0 heartbeat_log
// rows (the 2-h path writes a config_event + ITSM instead),
// 1 endpoint_config_event row (state_after=disconnected,
// operator=system:heartbeat_watcher), 1 ITSM.CreateIncident call,
// 1 SSE state_disconnected event.
func TestWatcherTransitionsToDisconnectedAt2h(t *testing.T) {
	h := newWatcherHarness(t)
	id := "ep-watch-2h"
	lastSeen := h.Clock.Now().Add(-2*time.Hour - 10*time.Minute)
	seedWatcherEndpoint(t, h.Store, id, "checking", lastSeen)

	promoted, err := h.Watcher.TickOnce(context.Background())
	if err != nil {
		t.Fatalf("TickOnce: %v", err)
	}
	if promoted != 1 {
		t.Fatalf("promoted = %d, want 1", promoted)
	}

	if got := readCurrentState(t, h.Store, id); got != "disconnected" {
		t.Fatalf("current_state = %q, want disconnected", got)
	}
	if n := countHeartbeatLog(t, h.Store, id); n != 0 {
		t.Fatalf("heartbeat_log rows = %d, want 0 (2-h path writes config_event + ITSM, not heartbeat_log)", n)
	}
	if n := countConfigEvent(t, h.Store, id, "disconnected"); n != 1 {
		t.Fatalf("endpoint_config_event rows (state_after=disconnected) = %d, want 1", n)
	}
	if calls := h.ITSM.Calls(); len(calls) != 1 {
		t.Fatalf("ITSM calls = %d, want 1", len(calls))
	}

	evs := h.Emitter.Events()
	if len(evs) != 1 {
		t.Fatalf("emitter events = %d, want 1", len(evs))
	}
	if evs[0].Event != "state_disconnected" {
		t.Fatalf("event = %q, want state_disconnected", evs[0].Event)
	}
	pl := evs[0].Payload.(map[string]any)
	if pl["previous"] != string(state.StateChecking) {
		t.Fatalf("event payload previous = %v, want checking", pl["previous"])
	}
	if pl["current"] != string(state.StateDisconnected) {
		t.Fatalf("event payload current = %v, want disconnected", pl["current"])
	}
	if pl["trigger"] != state.TriggerHeartbeatTimeout2h {
		t.Fatalf("event payload trigger = %v, want %q", pl["trigger"], state.TriggerHeartbeatTimeout2h)
	}

	// Audit row's operator must be the watcher's system operator.
	row := h.Store.DB().QueryRowContext(context.Background(),
		`SELECT operator FROM endpoint_config_event
         WHERE endpoint_id = ? AND state_after = 'disconnected' ORDER BY event_id DESC LIMIT 1`,
		id)
	var op string
	if err := row.Scan(&op); err != nil {
		t.Fatalf("scan operator: %v", err)
	}
	if op != "system:heartbeat_watcher" {
		t.Fatalf("operator = %q, want system:heartbeat_watcher", op)
	}
}

// TestWatcherTriggersITSM: same as 2h transition but with deeper
// assertions on the ITSM payload shape. The gateway (T27) parses
// this exact shape so a drift here is a deployment regression.
func TestWatcherTriggersITSM(t *testing.T) {
	h := newWatcherHarness(t)
	id := "ep-watch-itsm"
	lastSeen := h.Clock.Now().Add(-2*time.Hour - 5*time.Minute)
	seedWatcherEndpoint(t, h.Store, id, "checking", lastSeen)

	if _, err := h.Watcher.TickOnce(context.Background()); err != nil {
		t.Fatalf("TickOnce: %v", err)
	}

	calls := h.ITSM.Calls()
	if len(calls) != 1 {
		t.Fatalf("ITSM calls = %d, want 1", len(calls))
	}
	var payload map[string]any
	if err := json.Unmarshal(calls[0], &payload); err != nil {
		t.Fatalf("ITSM payload not valid JSON: %v\n  payload: %s", err, string(calls[0]))
	}
	if payload["endpoint_id"] != id {
		t.Fatalf("payload.endpoint_id = %v, want %q", payload["endpoint_id"], id)
	}
	if payload["severity"] != "high" {
		t.Fatalf("payload.severity = %v, want high", payload["severity"])
	}
	if payload["source"] != "heartbeat-watcher" {
		t.Fatalf("payload.source = %v, want heartbeat-watcher", payload["source"])
	}
	if payload["requires_v"] != "1.4.0" {
		t.Fatalf("payload.requires_v = %v, want 1.4.0 (registry's config_schema_version)", payload["requires_v"])
	}
	if payload["bastion_account"] != "bastion_w" {
		t.Fatalf("payload.bastion_account = %v, want bastion_w", payload["bastion_account"])
	}
	if payload["mdm_ref"] != "mdm_ref_w" {
		t.Fatalf("payload.mdm_ref = %v, want mdm_ref_w", payload["mdm_ref"])
	}
	idem, _ := payload["idempotency_key"].(string)
	if !hasPrefix(idem, "sha256:") {
		t.Fatalf("idempotency_key = %q, want sha256: prefix", idem)
	}
	if payload["last_seen_at"] == nil || payload["promoted_at"] == nil {
		t.Fatalf("payload missing last_seen_at / promoted_at: %+v", payload)
	}
}

// TestWatcherNoTickBelowThreshold: a 5-minute-stale row is healthy;
// the watcher's tick is a no-op. Asserts: 0 promotions, 0 SSE
// events, 0 heartbeat_log rows, 0 ITSM calls, current_state still
// "connected".
func TestWatcherNoTickBelowThreshold(t *testing.T) {
	h := newWatcherHarness(t)
	id := "ep-watch-5m"
	lastSeen := h.Clock.Now().Add(-5 * time.Minute)
	seedWatcherEndpoint(t, h.Store, id, "connected", lastSeen)

	promoted, err := h.Watcher.TickOnce(context.Background())
	if err != nil {
		t.Fatalf("TickOnce: %v", err)
	}
	if promoted != 0 {
		t.Fatalf("promoted = %d, want 0 (5m is below 30m threshold)", promoted)
	}
	if got := readCurrentState(t, h.Store, id); got != "connected" {
		t.Fatalf("current_state = %q, want connected (no-op tick)", got)
	}
	if n := countHeartbeatLog(t, h.Store, id); n != 0 {
		t.Fatalf("heartbeat_log rows = %d, want 0 (no transition)", n)
	}
	if n := countConfigEvent(t, h.Store, id, "checking"); n != 0 {
		t.Fatalf("endpoint_config_event rows = %d, want 0", n)
	}
	if calls := h.ITSM.Calls(); len(calls) != 0 {
		t.Fatalf("ITSM calls = %d, want 0 (no transition)", len(calls))
	}
	if len(h.Emitter.Events()) != 0 {
		t.Fatalf("SSE events emitted despite no transition: %d", len(h.Emitter.Events()))
	}
}

// TestWatcherStartWatcherValidation confirms StartWatcher's nil-arg
// guards: each missing dep returns the matching sentinel error.
func TestWatcherStartWatcherValidation(t *testing.T) {
	// storage.NewStore requires DB_PATH even though this test only uses
	// the handle for nil-arg validation — seed a hermetic temp path.
	t.Setenv("DB_PATH", filepath.Join(t.TempDir(), "heartbeat-watcher-validation.db"))
	store, err := storage.NewStore(context.Background())
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	clk := newFakeClock(time.Now().UTC())
	em := &fakeEmitter{}
	itsm := &fakeITSM{}
	st, err := NewSQLStateTrans(store.DB(), store.DB(), itsm, "op", clk)
	if err != nil {
		t.Fatalf("NewSQLStateTrans: %v", err)
	}

	cases := []struct {
		name string
		fn   func() error
		want error
	}{
		{"nil store", func() error {
			_, e := StartWatcher(nil, st, em, itsm, clk)
			return e
		}, ErrWatcherStoreMissing},
		{"nil state", func() error {
			_, e := StartWatcher(store.DB(), nil, em, itsm, clk)
			return e
		}, ErrWatcherStateMissing},
		{"nil event", func() error {
			_, e := StartWatcher(store.DB(), st, nil, itsm, clk)
			return e
		}, ErrWatcherEventMissing},
		{"nil itsm", func() error {
			_, e := StartWatcher(store.DB(), st, em, nil, clk)
			return e
		}, ErrWatcherItsmMissing},
		{"nil clock", func() error {
			_, e := StartWatcher(store.DB(), st, em, itsm, nil)
			return e
		}, ErrWatcherClockMissing},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := c.fn()
			if !errors.Is(got, c.want) {
				t.Fatalf("err = %v, want %v", got, c.want)
			}
		})
	}
}

// TestWatcherIdempotentReTick: a row that has just been promoted
// to checking is no longer in the SELECT filter (we only target
// connected + checking, but the row was promoted in this very
// session). A second tick at the same wall-clock must not
// re-promote (because checking rows are filtered by elapsed < 2h).
// A re-tick after the clock crosses 2h also no-ops (because the
// row's state is now disconnected, filtered out).
func TestWatcherIdempotentReTick(t *testing.T) {
	h := newWatcherHarness(t)
	id := "ep-watch-idem"
	lastSeen := h.Clock.Now().Add(-31 * time.Minute)
	seedWatcherEndpoint(t, h.Store, id, "connected", lastSeen)

	// First tick: connected → checking.
	if p, err := h.Watcher.TickOnce(context.Background()); err != nil || p != 1 {
		t.Fatalf("first tick: p=%d err=%v, want p=1 err=nil", p, err)
	}
	// Second tick at the same wall-clock: row is in "checking"
	// with elapsed ≈ 31m, which is below the 2h breach — no-op.
	if p, err := h.Watcher.TickOnce(context.Background()); err != nil || p != 0 {
		t.Fatalf("second tick (no-op): p=%d err=%v, want p=0 err=nil", p, err)
	}
	if got := readCurrentState(t, h.Store, id); got != "checking" {
		t.Fatalf("current_state after re-tick = %q, want checking (no double-promote)", got)
	}
	if n := countHeartbeatLog(t, h.Store, id); n != 1 {
		t.Fatalf("heartbeat_log rows = %d, want 1 (no double-write)", n)
	}
	if calls := h.ITSM.Calls(); len(calls) != 0 {
		t.Fatalf("ITSM calls = %d, want 0 (30m path is no-op on re-tick)", len(calls))
	}

	// Advance the clock past the 2h breach and re-tick: now
	// promoted to disconnected.
	h.Clock.Advance(90 * time.Minute) // total elapsed ≈ 2h 1m
	if p, err := h.Watcher.TickOnce(context.Background()); err != nil || p != 1 {
		t.Fatalf("third tick: p=%d err=%v, want p=1 err=nil", p, err)
	}
	if got := readCurrentState(t, h.Store, id); got != "disconnected" {
		t.Fatalf("current_state = %q, want disconnected (post 2h breach)", got)
	}
	if n := countConfigEvent(t, h.Store, id, "disconnected"); n != 1 {
		t.Fatalf("endpoint_config_event rows = %d, want 1", n)
	}
	if calls := h.ITSM.Calls(); len(calls) != 1 {
		t.Fatalf("ITSM calls = %d, want 1 (one per 2h breach)", len(calls))
	}
}

// TestWatcherITSMFailureDoesNotRollBack: ITSM.CreateIncident
// returns an error. The state change (UPDATE + APPEND) must still
// be committed; the watcher must log and continue. The next tick
// must NOT re-fire ITSM because the row is now disconnected
// (filtered out by the WHERE clause).
func TestWatcherITSMFailureDoesNotRollBack(t *testing.T) {
	h := newWatcherHarness(t)
	h.ITSM.errOnInc = true
	id := "ep-watch-itsm-fail"
	lastSeen := h.Clock.Now().Add(-2*time.Hour - 15*time.Minute)
	seedWatcherEndpoint(t, h.Store, id, "checking", lastSeen)

	if _, err := h.Watcher.TickOnce(context.Background()); err != nil {
		t.Fatalf("TickOnce returned err: %v (state change must be committed even if ITSM fails)", err)
	}
	if got := readCurrentState(t, h.Store, id); got != "disconnected" {
		t.Fatalf("current_state = %q, want disconnected (ITSM failure must not roll back)", got)
	}
	if n := countConfigEvent(t, h.Store, id, "disconnected"); n != 1 {
		t.Fatalf("endpoint_config_event rows = %d, want 1 (audit row committed)", n)
	}
	if calls := h.ITSM.Calls(); len(calls) != 1 {
		t.Fatalf("ITSM calls = %d, want 1 (one attempt)", len(calls))
	}

	// Re-tick: row is disconnected, filtered out — no second
	// attempt. The gateway (T27) is responsible for ITSM retry
	// via pending_itsm_audit; the watcher must not re-fire.
	if p, err := h.Watcher.TickOnce(context.Background()); err != nil || p != 0 {
		t.Fatalf("re-tick after ITSM failure: p=%d err=%v, want p=0 err=nil", p, err)
	}
	if calls := h.ITSM.Calls(); len(calls) != 1 {
		t.Fatalf("ITSM calls = %d, want 1 (no re-fire; gateway handles retry)", len(calls))
	}
}

// TestWatcherRunLoopStopsOnContextCancel: a short-lived context
// fires one tick (which no-ops) and then cancels. Run must return
// promptly. This is a smoke test for the goroutine plumbing.
func TestWatcherRunLoopStopsOnContextCancel(t *testing.T) {
	h := newWatcherHarness(t)
	// Override Period to a tight 50ms so a smoke tick fires fast.
	h.Watcher.Period = 50 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		h.Watcher.Run(ctx)
		close(done)
	}()
	time.Sleep(150 * time.Millisecond) // allow 2-3 ticks
	cancel()
	select {
	case <-done:
		// Run returned after ctx cancel. Release the pooled SQLite
		// connection explicitly before t.TempDir() cleanup tries to remove
		// the DB file: on Windows an open handle makes RemoveAll fail
		// intermittently (the deferred rows.Close in the last tick may not
		// have returned the connection to the pool yet). Double Close on a
		// database/sql handle is safe.
		_ = h.Store.Close()
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return within 2s of ctx cancel")
	}
}

// hasPrefix is a small helper so the JSON assertion reads cleanly
// without pulling in strings just for one prefix check.
func hasPrefix(s, prefix string) bool {
	if len(s) < len(prefix) {
		return false
	}
	return s[:len(prefix)] == prefix
}

// Compile-time assertions: the harness types must satisfy the
// production interfaces. If a refactor breaks the seam, the test
// file fails to compile rather than the suite passing on a
// silently-broken watcher.
var (
	_ ITSM            = (*fakeITSM)(nil)
	_ EventEmitter    = (*fakeEmitter)(nil)
	_ Clock           = (*fakeClock)(nil)
	_ configevent.InsertOnlyStore = (Store)(nil)
	_ sql.NullTime                 = sql.NullTime{}
)
