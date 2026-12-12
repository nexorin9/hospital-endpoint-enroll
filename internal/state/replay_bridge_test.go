package state

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

func TestReplayStateAndDetectDrift(t *testing.T) {
	ctx := context.Background()
	db := newGuardTestDB(t)
	id := "ep-replay-bridge"
	seedGuardEndpoint(t, db, id, StateConnected, 1)

	// 与事件链一致：无漂移。
	if _, err := db.ExecContext(ctx, `
		INSERT INTO endpoint_config_event(endpoint_id, next_yaml, operator, requires_v, state_after)
		VALUES (?, ?, ?, ?, ?)`,
		id, "os: test", "system:auto_enroll", "1.4.0", string(StateConnected)); err != nil {
		t.Fatalf("seed config event: %v", err)
	}
	r, err := ReplayState(ctx, db, id)
	if err != nil {
		t.Fatalf("ReplayState consistent: %v", err)
	}
	if r.Drift || r.Reason != "" || r.State != StateConnected || r.LastEventID == 0 {
		t.Fatalf("consistent replay = %+v, want no drift / connected / event id > 0", r)
	}
	if drift, err := DetectDrift(ctx, db, id); err != nil || drift {
		t.Fatalf("DetectDrift consistent = (%v,%v), want (false,nil)", drift, err)
	}

	// 手工篡改 registry：检出漂移并写一行 drift_event。
	if _, err := db.ExecContext(ctx, `
		UPDATE endpoint_registry SET current_state = ? WHERE endpoint_id = ?`,
		string(StateChecking), id); err != nil {
		t.Fatalf("tamper registry: %v", err)
	}
	r, err = ReplayState(ctx, db, id)
	if err != nil {
		t.Fatalf("ReplayState drift: %v", err)
	}
	if !r.Drift || r.State != StateConnected || !strings.Contains(r.Reason, "checking") {
		t.Fatalf("drift replay = %+v, want drift=true connected with reason", r)
	}
	if drift, err := DetectDrift(ctx, db, id); err != nil || !drift {
		t.Fatalf("DetectDrift after tamper = (%v,%v), want (true,nil)", drift, err)
	}
	var n int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM drift_event WHERE endpoint_id = ?`, id).Scan(&n); err != nil {
		t.Fatalf("count drift events: %v", err)
	}
	if n < 1 {
		t.Errorf("drift_event rows = %d, want >= 1", n)
	}
}

func TestReplayStateHeartbeatRecoveryPath(t *testing.T) {
	ctx := context.Background()
	db := newGuardTestDB(t)
	id := "ep-replay-hb"
	seedGuardEndpoint(t, db, id, StateConnected, 1)

	if _, err := db.ExecContext(ctx, `
		INSERT INTO endpoint_config_event(endpoint_id, next_yaml, operator, requires_v, state_after)
		VALUES (?, ?, ?, ?, ?)`, id, "os: test", "sys", "1.4.0", string(StateDisconnected)); err != nil {
		t.Fatalf("seed event: %v", err)
	}
	// 两心跳把 disconnected 推到 connected，与 registry 一致。
	for i := 0; i < 2; i++ {
		if _, err := db.ExecContext(ctx, `
			INSERT INTO heartbeat_log(endpoint_id, received_at) VALUES (?, ?)`,
			id, time.Now().UTC().Add(time.Duration(i)*time.Second).Format(time.RFC3339Nano)); err != nil {
			t.Fatalf("seed heartbeat: %v", err)
		}
	}
	r, err := ReplayState(ctx, db, id)
	if err != nil {
		t.Fatalf("ReplayState: %v", err)
	}
	if r.State != StateConnected || r.Drift {
		t.Fatalf("replay after heartbeats = %+v, want connected without drift", r)
	}
}

func TestReplayStateAcceptsStoreAndReportsErrors(t *testing.T) {
	ctx := context.Background()
	t.Setenv("DB_PATH", filepath.Join(t.TempDir(), "replay-bridge.db"))
	store, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	defer store.Close()
	seedGuardEndpoint(t, store.DB(), "ep-via-store", StatePending, 1)

	r, err := ReplayState(ctx, store, "ep-via-store")
	if err != nil {
		t.Fatalf("ReplayState via storage.Store: %v", err)
	}
	if r.Drift || r.State != StatePending {
		t.Fatalf("replay via store = %+v, want no drift/pending", r)
	}

	if _, err := ReplayState(ctx, store, "ep-missing"); err == nil {
		t.Error("ReplayState on unregistered endpoint should fail")
	}
	if _, err := ReplayState(ctx, nil, "ep-via-store"); err == nil {
		t.Error("ReplayState with nil db should fail")
	}
	if drift, err := DetectDrift(ctx, store, "ep-missing"); err == nil || drift {
		t.Errorf("DetectDrift on unregistered endpoint = (%v,%v), want error", drift, err)
	}
}
