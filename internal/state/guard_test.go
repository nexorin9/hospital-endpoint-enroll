package state

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

func newGuardTestDB(t *testing.T) *sql.DB {
	t.Helper()
	t.Setenv("DB_PATH", filepath.Join(t.TempDir(), "guard.db"))
	store, err := storage.NewStore(context.Background())
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store.DB()
}

func seedGuardEndpoint(t *testing.T, db *sql.DB, id string, st EndpointState, version int) {
	t.Helper()
	_, err := db.ExecContext(context.Background(), `
		INSERT INTO endpoint_registry(
		    endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
		    endpoint_config_version, config_schema_version, current_state,
		    bastion_account, bastion_ref, mdm_ref)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		id, "SN-"+id, "ZC-"+id, "self_service", `{"origin":"test"}`,
		version, "1.4.0", string(st), "ops-test",
		"pending://bastion", "pending://mdm")
	if err != nil {
		t.Fatalf("seed endpoint: %v", err)
	}
}

func guardReadStateVersion(t *testing.T, db *sql.DB, id string) (EndpointState, int) {
	t.Helper()
	var st string
	var v int
	if err := db.QueryRowContext(context.Background(), `
		SELECT current_state, endpoint_config_version FROM endpoint_registry WHERE endpoint_id = ?`, id).
		Scan(&st, &v); err != nil {
		t.Fatalf("read registry: %v", err)
	}
	return EndpointState(st), v
}

func TestGuardTransitionTableDriven(t *testing.T) {
	cases := []struct {
		name          string
		from          EndpointState // 实际库里状态
		version       int
		expectFrom    EndpointState
		expectVersion int
		to            EndpointState
		wantErr       error
		wantState     EndpointState
		wantVersion   int
		wantAudit     bool
	}{
		{
			name: "legal pending to connected",
			from: StatePending, version: 1,
			expectFrom: StatePending, expectVersion: 1,
			to:        StateConnected,
			wantState: StateConnected, wantVersion: 2,
		},
		{
			name: "legal connected to checking",
			from: StateConnected, version: 4,
			expectFrom: StateConnected, expectVersion: 4,
			to:        StateChecking,
			wantState: StateChecking, wantVersion: 5,
		},
		{
			name: "illegal pending to disconnected leaves state untouched",
			from: StatePending, version: 1,
			expectFrom: StatePending, expectVersion: 1,
			to:        StateDisconnected,
			wantErr:   ErrIllegalTransition,
			wantState: StatePending, wantVersion: 1, wantAudit: true,
		},
		{
			name: "illegal checking to pending leaves state untouched",
			from: StateChecking, version: 2,
			expectFrom: StateChecking, expectVersion: 2,
			to:        StatePending,
			wantErr:   ErrIllegalTransition,
			wantState: StateChecking, wantVersion: 2, wantAudit: true,
		},
		{
			name: "CAS conflict on stale expected state",
			from: StateConnected, version: 2,
			expectFrom: StatePending, expectVersion: 2,
			to:        StateChecking,
			wantErr:   ErrCASConflict,
			wantState: StateConnected, wantVersion: 2,
		},
		{
			name: "CAS conflict on stale expected version",
			from: StatePending, version: 3,
			expectFrom: StatePending, expectVersion: 2,
			to:        StateConnected,
			wantErr:   ErrCASConflict,
			wantState: StatePending, wantVersion: 3,
		},
		{
			name: "unknown destination state",
			from: StatePending, version: 1,
			expectFrom: StatePending, expectVersion: 1,
			to:        EndpointState("running"),
			wantErr:   ErrUnknownState,
			wantState: StatePending, wantVersion: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db := newGuardTestDB(t)
			id := "ep-" + strings.ReplaceAll(tc.name, " ", "-")
			seedGuardEndpoint(t, db, id, tc.from, tc.version)

			g := &Guard{Store: db}
			err := g.Transition(ctx, id, tc.expectFrom, tc.expectVersion, tc.to, "reason-"+tc.name)

			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("Transition returned %v, want nil", err)
				}
			} else if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Transition error = %v, want errors.Is(_, %v)", err, tc.wantErr)
			}

			gotState, gotVersion := guardReadStateVersion(t, db, id)
			if gotState != tc.wantState || gotVersion != tc.wantVersion {
				t.Errorf("registry = (%s,%d), want (%s,%d)", gotState, gotVersion, tc.wantState, tc.wantVersion)
			}

			var auditCount int
			if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM audit_log WHERE endpoint_id = ?`, id).Scan(&auditCount); err != nil {
				t.Fatalf("count audit: %v", err)
			}
			if tc.wantAudit && auditCount == 0 {
				t.Error("illegal transition did not write an audit_log row")
			}
			if !tc.wantAudit && auditCount != 0 {
				t.Errorf("unexpected audit_log rows: %d", auditCount)
			}
			if tc.wantAudit {
				var detail string
				if err := db.QueryRowContext(ctx, `SELECT detail_json FROM audit_log WHERE endpoint_id = ? LIMIT 1`, id).Scan(&detail); err != nil {
					t.Fatalf("read audit detail: %v", err)
				}
				if !strings.Contains(detail, "reason-"+tc.name) || !strings.Contains(detail, "illegal_transition") {
					t.Errorf("audit detail %q missing reason/action", detail)
				}
			}
		})
	}
}

func TestGuardTransitionSelfTransitionIsNoOp(t *testing.T) {
	ctx := context.Background()
	db := newGuardTestDB(t)
	seedGuardEndpoint(t, db, "ep-self", StateConnected, 7)
	g := &Guard{Store: db}

	if err := g.Transition(ctx, "ep-self", StateConnected, 7, StateConnected, "duplicate heartbeat"); err != nil {
		t.Fatalf("self-transition = %v, want nil", err)
	}
	st, v := guardReadStateVersion(t, db, "ep-self")
	if st != StateConnected || v != 7 {
		t.Fatalf("self-transition mutated registry to (%s,%d), want (connected,7)", st, v)
	}
	if err := g.Transition(ctx, "ep-self", StateConnected, 6, StateConnected, "stale"); !errors.Is(err, ErrCASConflict) {
		t.Fatalf("stale self-transition = %v, want ErrCASConflict", err)
	}
}

func TestGuardTransitionWorksWithStoreWithoutBeginTx(t *testing.T) {
	// storage.Store 不实现 BeginTx，Guard 应退化为单条原子 UPDATE。
	ctx := context.Background()
	t.Setenv("DB_PATH", filepath.Join(t.TempDir(), "guard-store.db"))
	store, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	defer store.Close()
	seedGuardEndpoint(t, store.DB(), "ep-store", StatePending, 1)

	g := &Guard{Store: store}
	if err := g.Transition(ctx, "ep-store", StatePending, 1, StateConnected, "handshake"); err != nil {
		t.Fatalf("Transition via storage.Store: %v", err)
	}
	st, v := guardReadStateVersion(t, store.DB(), "ep-store")
	if st != StateConnected || v != 2 {
		t.Fatalf("registry = (%s,%d), want (connected,2)", st, v)
	}
}

func TestGuardThrottleWindowAndPendingFlush(t *testing.T) {
	ctx := context.Background()
	db := newGuardTestDB(t)
	g := &Guard{Store: db}
	window := 5 * time.Minute

	// 首次写入放行，并建立时间基线。
	write, err := g.Throttle(ctx, "ep-throttle", window, StateConnected)
	if err != nil || !write {
		t.Fatalf("first Throttle = (%v,%v), want (true,nil)", write, err)
	}
	var last string
	var pending sql.NullString
	var flush int
	read := func() {
		t.Helper()
		if err := db.QueryRowContext(ctx, `
			SELECT last_write_at, pending_state, pending_flush
			FROM state_write_throttle WHERE endpoint_id = ?`, "ep-throttle").Scan(&last, &pending, &flush); err != nil {
			t.Fatalf("read throttle row: %v", err)
		}
	}
	read()
	if last == "" || pending.Valid || flush != 0 {
		t.Fatalf("first row = (last=%q pending=%v flush=%d), want clean baseline", last, pending, flush)
	}

	// 窗口内再次回写被节流，并登记待写状态。
	write, err = g.Throttle(ctx, "ep-throttle", window, StateChecking)
	if err != nil || write {
		t.Fatalf("second Throttle = (%v,%v), want (false,nil)", write, err)
	}
	read()
	if !pending.Valid || pending.String != string(StateChecking) || flush != 1 {
		t.Fatalf("throttled row = (pending=%v flush=%d), want (checking,1)", pending, flush)
	}
	if !parseDBTimeMust(last).After(time.Now().Add(-time.Minute)) {
		t.Fatal("throttled row moved last_write_at forward; pending window must keep original baseline")
	}

	// 把时间基线挪到窗口之外，下一次应放行并清空 pending。
	if _, err := db.ExecContext(ctx, `
		UPDATE state_write_throttle SET last_write_at = ? WHERE endpoint_id = ?`,
		time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), "ep-throttle"); err != nil {
		t.Fatalf("age throttle row: %v", err)
	}
	write, err = g.Throttle(ctx, "ep-throttle", window, StateDisconnected)
	if err != nil || !write {
		t.Fatalf("after-window Throttle = (%v,%v), want (true,nil)", write, err)
	}
	read()
	if pending.Valid || flush != 0 {
		t.Fatalf("after-window row = (pending=%v flush=%d), want cleared", pending, flush)
	}

	// 不同 endpoint 的窗口互不影响。
	if write, err := g.Throttle(ctx, "ep-other", window, StateConnected); err != nil || !write {
		t.Fatalf("other endpoint first Throttle = (%v,%v), want (true,nil)", write, err)
	}
}

func TestGuardThrottleTableDrivenEdgeCases(t *testing.T) {
	cases := []struct {
		name      string
		endpoint  string
		interval  time.Duration
		state     EndpointState
		wantErr   error
		wantText  string
		wantWrite bool
	}{
		{"no throttle", "ep-zero", 0, StatePending, nil, "", true},
		{"negative interval", "ep-neg", -time.Second, StatePending, nil, "", true},
		{"bad state", "ep-bad", time.Minute, EndpointState("running"), ErrUnknownState, "", false},
		{"empty endpoint", "", time.Minute, StatePending, nil, "endpoint_id", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := newGuardTestDB(t)
			g := &Guard{Store: db}
			write, err := g.Throttle(context.Background(), tc.endpoint, tc.interval, tc.state)
			if tc.wantErr == nil && tc.wantText == "" {
				if err != nil || write != tc.wantWrite {
					t.Fatalf("Throttle = (%v,%v), want (%v,nil)", write, err, tc.wantWrite)
				}
				return
			}
			if err == nil {
				t.Fatalf("Throttle = (%v,nil), want error", write)
			}
			if tc.wantText != "" {
				if !strings.Contains(err.Error(), tc.wantText) {
					t.Errorf("error %q missing %q context", err, tc.wantText)
				}
			} else if !errors.Is(err, tc.wantErr) {
				t.Errorf("error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func parseDBTimeMust(raw string) time.Time {
	t, ok := parseDBTime(raw)
	if !ok {
		panic("unparseable DB time: " + raw)
	}
	return t
}

// ---- T19 proof tests (team-lead required names) -------------------------

// TestGuardCASSingleWinner: 10 goroutines share one (state, version) snapshot;
// exactly one CAS can win.
func TestGuardCASSingleWinner(t *testing.T) {
	ctx := context.Background()
	db := newGuardTestDB(t)
	id := "ep-cas-single-winner"
	seedGuardEndpoint(t, db, id, StatePending, 1)
	g := &Guard{Store: db}

	const n = 10
	results := make(chan error, n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		go func() {
			<-start
			results <- g.Transition(ctx, id, StatePending, 1, StateConnected, "concurrent enroll")
		}()
	}
	close(start)

	wins := 0
	for i := 0; i < n; i++ {
		err := <-results
		switch {
		case err == nil:
			wins++
		case errors.Is(err, ErrCASConflict):
			// expected losing CAS
		default:
			t.Fatalf("unexpected CAS error: %v", err)
		}
	}
	if wins != 1 {
		t.Fatalf("CAS winners = %d, want exactly 1", wins)
	}
	st, v := guardReadStateVersion(t, db, id)
	if st != StateConnected || v != 2 {
		t.Fatalf("registry after concurrent CAS = (%s,%d), want (connected,2)", st, v)
	}
}

// TestIllegalTransitionAudited: pending -> disconnected is refused, audited
// with the structured fields, and leaves current_state untouched.
// TestGuardIllegalTransitionAudited is an alias so the illegal-audit case is
// also picked up by -run 'Guard|...' filters while keeping the required name
// TestIllegalTransitionAudited below.
func TestGuardIllegalTransitionAudited(t *testing.T) {
	TestIllegalTransitionAudited(t)
}

func TestIllegalTransitionAudited(t *testing.T) {
	ctx := context.Background()
	db := newGuardTestDB(t)
	id := "ep-illegal-audited"
	seedGuardEndpoint(t, db, id, StatePending, 7)
	g := &Guard{Store: db}

	err := g.Transition(ctx, id, StatePending, 7, StateDisconnected, "illegal jump")
	if !errors.Is(err, ErrIllegalTransition) {
		t.Fatalf("pending -> disconnected = %v, want ErrIllegalTransition", err)
	}
	st, v := guardReadStateVersion(t, db, id)
	if st != StatePending || v != 7 {
		t.Fatalf("illegal attempt mutated registry to (%s,%d)", st, v)
	}

	var blob string
	if err := db.QueryRowContext(ctx, `SELECT detail_json FROM audit_log
		WHERE endpoint_id = ? AND action = 'illegal_transition'`, id).Scan(&blob); err != nil {
		t.Fatalf("read audit row: %v", err)
	}
	for _, key := range []string{"who", "attempted_from", "attempted_to", "allowed_set"} {
		if !strings.Contains(blob, key) {
			t.Errorf("audit detail %q missing field %q", blob, key)
		}
	}
	if !strings.Contains(blob, "disconnected") || !strings.Contains(blob, "connected") {
		t.Errorf("audit detail %q missing attempted/allowed states", blob)
	}
}

// TestWriteThrottleCoalesces: within one window, repeated heartbeat-driven
// write-back requests only produce a single real state transition.
func TestWriteThrottleCoalesces(t *testing.T) {
	ctx := context.Background()
	db := newGuardTestDB(t)
	id := "ep-throttle-coalesces"
	seedGuardEndpoint(t, db, id, StatePending, 1)
	g := &Guard{Store: db}

	window := 200 * time.Millisecond
	write, err := g.Throttle(ctx, id, window, StateConnected)
	if err != nil || !write {
		t.Fatalf("first Throttle = (%v,%v), want (true,nil)", write, err)
	}
	if err := g.Transition(ctx, id, StatePending, 1, StateConnected, "heartbeat#1"); err != nil {
		t.Fatalf("first Transition: %v", err)
	}
	for i := 2; i <= 6; i++ {
		write, err := g.Throttle(ctx, id, window, StateConnected)
		if err != nil || write {
			t.Fatalf("Throttle #%d = (%v,%v), want (false,nil)", i, write, err)
		}
	}

	st, v := guardReadStateVersion(t, db, id)
	if st != StateConnected || v != 2 {
		t.Fatalf("registry after coalesced heartbeats = (%s,%d), want (connected,2)", st, v)
	}
	var flush int
	if err := db.QueryRowContext(ctx, `SELECT pending_flush FROM state_write_throttle WHERE endpoint_id = ?`, id).Scan(&flush); err != nil {
		t.Fatalf("read throttle row: %v", err)
	}
	if flush != 1 {
		t.Fatalf("pending_flush = %d, want 1", flush)
	}

	time.Sleep(window + 20*time.Millisecond)
	write, err = g.Throttle(ctx, id, window, StateConnected)
	if err != nil || !write {
		t.Fatalf("Throttle after window = (%v,%v), want (true,nil)", write, err)
	}
	// Throttle only authorizes a write; the state is already at target, so a
	// self-transition is a no-op and must not bump the version.
	if err := g.Transition(ctx, id, StateConnected, 2, StateConnected, "flush"); err != nil {
		t.Fatalf("flush self-transition: %v", err)
	}
	st, v = guardReadStateVersion(t, db, id)
	if st != StateConnected || v != 2 {
		t.Fatalf("registry after flush = (%s,%d), want (connected,2)", st, v)
	}
}
