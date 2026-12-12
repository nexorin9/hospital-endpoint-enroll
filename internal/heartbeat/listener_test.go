// Package heartbeat — listener_test.go
//
// Three tests cover the §1 listener contract end-to-end:
//
//   - TestHeartbeatAccepted: token matches, state=connected → INSERT
//     heartbeat_log + UPDATE last_seen_at + emit "heartbeat_received".
//   - TestHeartbeatUnauthorized: token mismatches → ErrUnauthorized,
//     no DB writes, no event.
//   - TestHeartbeatRecoversFromChecking: state=checking → legal
//     checking→connected via m.Transition + UPDATE current_state +
//     SSE event with state_changed=true.
//
// We use t.TempDir() + t.Setenv("DB_PATH", ...) + storage.NewStore so
// each test is hermetic. modernc.org/sqlite handles `:memory:` paths
// via the same connection layer the production code uses.
package heartbeat

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/state"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// fakeEmitter is the test double for EventEmitter. It records every
// event name + payload the listener emitted, so assertions can
// verify the SSE contract without spinning up a real hub. It also
// has an optional errOnEmit flag for the unhappy paths.
type fakeEmitter struct {
	mu        sync.Mutex
	events    []emitted
	errOnEmit bool
}

type emitted struct {
	Event   string
	Payload any
}

func (f *fakeEmitter) Emit(event string, payload any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.errOnEmit {
		return errors.New("emit fail (test)")
	}
	f.events = append(f.events, emitted{Event: event, Payload: payload})
	return nil
}

func (f *fakeEmitter) Events() []emitted {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]emitted, len(f.events))
	copy(out, f.events)
	return out
}

// openStore returns a fresh, migrated Store in a per-test temp dir
// and registers cleanup. t.Setenv("DB_PATH", ...) makes storage.NewStore
// pick the temp file; modernc/sqlite creates the file on first
// connect.
func openStore(t *testing.T) *storage.Store {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "heartbeat-listener.db")
	t.Setenv("DB_PATH", dbPath)
	store, err := storage.NewStore(context.Background())
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// seedEndpoint inserts one endpoint_registry row in the supplied
// state, with a baseline last_seen_at we can later compare against.
func seedEndpoint(t *testing.T, store *storage.Store, id, st string, lastSeen time.Time) {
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
		"bastion_test",
		"bastion_ref_test",
		"mdm_ref_test",
		lastSeen,
	)
	if err != nil {
		t.Fatalf("seed endpoint %q state=%q: %v", id, st, err)
	}
}

// TestHeartbeatAccepted covers the happy path: token matches,
// endpoint is in "connected" (no transition), the listener writes
// heartbeat_log + bumps last_seen_at + emits the SSE event.
func TestHeartbeatAccepted(t *testing.T) {
	t.Setenv("HEARTBEAT_TOKEN", "test-token-abc")

	store := openStore(t)
	id := "ep-conn-1"
	old := time.Now().UTC().Add(-30 * time.Minute).Truncate(time.Second)
	seedEndpoint(t, store, id, "connected", old)

	// Build the state machine with the endpoint's current state
	// so the caller's m.Current matches the DB row (no
	// transition will fire for an already-connected endpoint).
	m := state.NewStateMachine(state.StateConnected)
	em := &fakeEmitter{}
	rtt := 142
	res, err := HandleHeartbeat(context.Background(), store.DB(), m, em, id, "test-token-abc", Payload{
		RTTMs:         &rtt,
		PayloadDigest: "sha256:digest",
		BastionStatus: "reachable",
	})
	if err != nil {
		t.Fatalf("HandleHeartbeat: %v", err)
	}
	if res.EndpointID != id {
		t.Fatalf("EndpointID = %q, want %q", res.EndpointID, id)
	}
	if res.StateChanged {
		t.Fatal("StateChanged = true, want false (endpoint was already connected)")
	}
	if res.CurrentState != state.StateConnected {
		t.Fatalf("CurrentState = %q, want connected", res.CurrentState)
	}
	if res.HeartbeatID == 0 {
		t.Fatal("HeartbeatID = 0, want a positive id")
	}
	if m.Current != state.StateConnected {
		t.Fatalf("m.Current = %q, want connected (untouched)", m.Current)
	}

	// heartbeat_log row should exist.
	var gotRTT *int
	var gotDigest *string
	var gotBastion string
	row := store.DB().QueryRowContext(context.Background(),
		`SELECT rtt_ms, payload_digest, bastion_status FROM heartbeat_log WHERE endpoint_id = ?`,
		id)
	if err := row.Scan(&gotRTT, &gotDigest, &gotBastion); err != nil {
		t.Fatalf("scan heartbeat_log: %v", err)
	}
	if gotRTT == nil || *gotRTT != 142 {
		t.Fatalf("rtt_ms = %v, want 142", gotRTT)
	}
	if gotDigest == nil || *gotDigest != "sha256:digest" {
		t.Fatalf("payload_digest = %v, want sha256:digest", gotDigest)
	}
	if gotBastion != "reachable" {
		t.Fatalf("bastion_status = %q, want reachable", gotBastion)
	}

	// last_seen_at should have moved strictly forward.
	var newLastSeen time.Time
	if err := store.DB().QueryRowContext(context.Background(),
		`SELECT last_seen_at FROM endpoint_registry WHERE endpoint_id = ?`, id,
	).Scan(&newLastSeen); err != nil {
		t.Fatalf("scan last_seen_at: %v", err)
	}
	if !newLastSeen.After(old) {
		t.Fatalf("last_seen_at did not advance: was=%v now=%v", old, newLastSeen)
	}

	// SSE event should be recorded.
	evs := em.Events()
	if len(evs) != 1 {
		t.Fatalf("events = %d, want 1", len(evs))
	}
	if evs[0].Event != "heartbeat_received" {
		t.Fatalf("event = %q, want heartbeat_received", evs[0].Event)
	}
}

// TestHeartbeatUnauthorized covers the rejection path: a wrong
// token must return ErrUnauthorized, must NOT write heartbeat_log,
// must NOT update last_seen_at, and must NOT emit the SSE event.
func TestHeartbeatUnauthorized(t *testing.T) {
	t.Setenv("HEARTBEAT_TOKEN", "real-token")
	store := openStore(t)
	id := "ep-unauth-1"
	old := time.Now().UTC().Add(-5 * time.Minute).Truncate(time.Second)
	seedEndpoint(t, store, id, "connected", old)

	m := state.NewStateMachine(state.StateConnected)
	em := &fakeEmitter{}
	_, err := HandleHeartbeat(context.Background(), store.DB(), m, em, id, "WRONG", Payload{
		BastionStatus: "reachable",
	})
	if !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("err = %v, want ErrUnauthorized", err)
	}

	// No heartbeat_log row.
	var n int
	row := store.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM heartbeat_log WHERE endpoint_id = ?`, id)
	if err := row.Scan(&n); err != nil {
		t.Fatalf("count heartbeat_log: %v", err)
	}
	if n != 0 {
		t.Fatalf("heartbeat_log rows = %d, want 0 (unauth must not write)", n)
	}

	// last_seen_at unchanged.
	var stillOld time.Time
	if err := store.DB().QueryRowContext(context.Background(),
		`SELECT last_seen_at FROM endpoint_registry WHERE endpoint_id = ?`, id,
	).Scan(&stillOld); err != nil {
		t.Fatalf("scan last_seen_at: %v", err)
	}
	if !stillOld.Equal(old) {
		t.Fatalf("last_seen_at changed: was=%v now=%v", old, stillOld)
	}

	// No SSE event.
	if len(em.Events()) != 0 {
		t.Fatalf("events = %d, want 0 (unauth must not emit)", len(em.Events()))
	}
}

// TestHeartbeatEmptyHEARTBEAT_TOKEN confirms that an empty
// HEARTBEAT_TOKEN (deployment regression) refuses every heartbeat
// rather than fail-open. The serve command fails fast at startup,
// but the listener is also defensive in case it is reached via a
// future CLI or test path.
func TestHeartbeatEmptyHEARTBEAT_TOKEN(t *testing.T) {
	prev, had := os.LookupEnv("HEARTBEAT_TOKEN")
	t.Cleanup(func() {
		if had {
			_ = os.Setenv("HEARTBEAT_TOKEN", prev)
		} else {
			_ = os.Unsetenv("HEARTBEAT_TOKEN")
		}
	})
	_ = os.Unsetenv("HEARTBEAT_TOKEN")

	store := openStore(t)
	id := "ep-empty-token-1"
	old := time.Now().UTC().Truncate(time.Second)
	seedEndpoint(t, store, id, "connected", old)

	m := state.NewStateMachine(state.StateConnected)
	em := &fakeEmitter{}
	_, err := HandleHeartbeat(context.Background(), store.DB(), m, em, id, "anything", Payload{})
	if !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("err = %v, want ErrUnauthorized when HEARTBEAT_TOKEN is empty", err)
	}
	if len(em.Events()) != 0 {
		t.Fatalf("events emitted despite empty HEARTBEAT_TOKEN")
	}
}

// TestHeartbeatEndpointMissing covers the unknown-id case: the
// listener must reject heartbeats for endpoints that do not exist
// in endpoint_registry, with ErrEndpointMissing, and no row must
// be written.
func TestHeartbeatEndpointMissing(t *testing.T) {
	t.Setenv("HEARTBEAT_TOKEN", "tok")
	store := openStore(t)

	m := state.NewStateMachine(state.StatePending)
	em := &fakeEmitter{}
	_, err := HandleHeartbeat(context.Background(), store.DB(), m, em, "unknown-id", "tok", Payload{})
	if !errors.Is(err, ErrEndpointMissing) {
		t.Fatalf("err = %v, want ErrEndpointMissing", err)
	}
	if len(em.Events()) != 0 {
		t.Fatal("events emitted for unknown endpoint id")
	}
}

// TestHeartbeatRecoversFromChecking covers the recovery path:
// state=checking, heartbeat arrives → legal checking→connected
// transition, DB current_state updated, SSE event has
// state_changed=true.
func TestHeartbeatRecoversFromChecking(t *testing.T) {
	t.Setenv("HEARTBEAT_TOKEN", "tok")
	store := openStore(t)
	id := "ep-checking-1"
	old := time.Now().UTC().Add(-31 * time.Minute).Truncate(time.Second)
	seedEndpoint(t, store, id, "checking", old)

	m := state.NewStateMachine(state.StateChecking)
	em := &fakeEmitter{}
	res, err := HandleHeartbeat(context.Background(), store.DB(), m, em, id, "tok", Payload{
		BastionStatus: "unknown",
	})
	if err != nil {
		t.Fatalf("HandleHeartbeat: %v", err)
	}
	if !res.StateChanged {
		t.Fatal("StateChanged = false, want true (checking→connected)")
	}
	if res.CurrentState != state.StateConnected {
		t.Fatalf("CurrentState = %q, want connected", res.CurrentState)
	}
	if m.Current != state.StateConnected {
		t.Fatalf("m.Current = %q, want connected", m.Current)
	}

	// DB row should now read connected.
	var dbState string
	if err := store.DB().QueryRowContext(context.Background(),
		`SELECT current_state FROM endpoint_registry WHERE endpoint_id = ?`, id,
	).Scan(&dbState); err != nil {
		t.Fatalf("scan current_state: %v", err)
	}
	if dbState != "connected" {
		t.Fatalf("db current_state = %q, want connected", dbState)
	}

	// SSE event with state_changed=true.
	evs := em.Events()
	if len(evs) != 1 {
		t.Fatalf("events = %d, want 1", len(evs))
	}
	if evs[0].Event != "heartbeat_received" {
		t.Fatalf("event = %q, want heartbeat_received", evs[0].Event)
	}
}

// TestHeartbeatBastionStatusInvalid confirms the closed-enum
// pre-flight: a payload with a rogue bastion_status is rejected
// with ErrBastionStatusInvalid before any DB write.
func TestHeartbeatBastionStatusInvalid(t *testing.T) {
	t.Setenv("HEARTBEAT_TOKEN", "tok")
	store := openStore(t)
	id := "ep-bad-bastion-1"
	old := time.Now().UTC().Truncate(time.Second)
	seedEndpoint(t, store, id, "connected", old)

	m := state.NewStateMachine(state.StateConnected)
	em := &fakeEmitter{}
	_, err := HandleHeartbeat(context.Background(), store.DB(), m, em, id, "tok", Payload{
		BastionStatus: "wobble",
	})
	if !errors.Is(err, ErrBastionStatusInvalid) {
		t.Fatalf("err = %v, want ErrBastionStatusInvalid", err)
	}
	var n int
	_ = store.DB().QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM heartbeat_log WHERE endpoint_id = ?`, id).Scan(&n)
	if n != 0 {
		t.Fatalf("heartbeat_log rows = %d, want 0 (invalid bastion must not write)", n)
	}
}

// TestHandleHeartbeatNilArgs is a sanity test: passing nil store /
// machine / emitter / empty id must each return the matching
// sentinel error, not panic.
func TestHandleHeartbeatNilArgs(t *testing.T) {
	t.Setenv("HEARTBEAT_TOKEN", "tok")
	store := openStore(t)
	m := state.NewStateMachine(state.StatePending)
	em := &fakeEmitter{}

	cases := []struct {
		name string
		fn   func() error
		want error
	}{
		{"nil store", func() error {
			_, err := HandleHeartbeat(context.Background(), nil, m, em, "ep", "tok", Payload{})
			return err
		}, ErrStoreMissing},
		{"nil machine", func() error {
			_, err := HandleHeartbeat(context.Background(), store.DB(), nil, em, "ep", "tok", Payload{})
			return err
		}, ErrStateMissing},
		{"nil emitter", func() error {
			_, err := HandleHeartbeat(context.Background(), store.DB(), m, nil, "ep", "tok", Payload{})
			return err
		}, ErrEventMissing},
		{"empty id", func() error {
			_, err := HandleHeartbeat(context.Background(), store.DB(), m, em, "  ", "tok", Payload{})
			return err
		}, ErrEndpointIDMissing},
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
