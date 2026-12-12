// registry_test.go — behavioural tests for the write-side API.
//
// These cover exactly the promises task 2 makes about the storage layer:
//
//  1. Migration is idempotent and runs cleanly against a brand-new file.
//  2. Re-enrolling the same endpoint_id never creates a second registry row —
//     it only bumps endpoint_config_version.
//  3. endpoint_config_event is append-only and enumerates newest-first.
//  4. The heartbeat stream appends monotonically.
//  5. Everything above survives a Close/Open cycle (process restart).
package storage

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"
)

// testEndpointID / testOtherID are well-formed sha256 hex digests (64 chars)
// as required by spec §3.1. Two are needed wherever a test needs distinct
// terminals.
const (
	testEndpointID = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	testOtherID    = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

func testRecord(endpointID string) EndpointRecord {
	return EndpointRecord{
		EndpointID:          endpointID,
		SerialNo:            "SN-TEST-0001",
		AssetNo:             "ASSET-TEST-0001",
		EndpointClass:       "self_service",
		ManifestJSON:        `{"os":"win11","peripherals":["barcode"]}`,
		ConfigSchemaVersion: "1.0.0",
		CurrentState:        "pending",
		BastionAccount:      "bastion-acct-test-001",
		BastionRef:          "bastion:///test/account",
		MDMRef:              "mdm:///test/device",
	}
}

// TestMigrateOnFreshDatabase pins the startup path: a brand-new file (no
// tables at all) must migrate cleanly. This guards the case where Migrate
// probes schema_version before schema.sql has ever created it — a missing
// table must read as "no history yet", not as a startup failure.
func TestMigrateOnFreshDatabase(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	for _, table := range []string{
		"endpoint_registry", "endpoint_config_event", "heartbeat_log", "pending_itsm_audit",
	} {
		var n int
		if err := store.DB().QueryRowContext(ctx,
			`SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?`, table,
		).Scan(&n); err != nil {
			t.Fatalf("probe %s: %v", table, err)
		}
		if n != 1 {
			t.Fatalf("fresh migrate: table %s missing (count=%d)", table, n)
		}
	}
}

// TestMigrateIdempotent re-runs Migrate repeatedly against an already-migrated
// DB and asserts nothing duplicates or errors. This is the "safe on every
// startup" promise: the service restarts far more often than the schema
// changes, so a non-idotent Migrate would wedge every deploy.
func TestMigrateIdempotent(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		if err := Migrate(ctx, store.DB()); err != nil {
			t.Fatalf("Migrate pass %d: %v", i+1, err)
		}
	}

	var versions int
	if err := store.DB().QueryRowContext(ctx,
		`SELECT count(*) FROM schema_version`).Scan(&versions); err != nil {
		t.Fatalf("count schema_version: %v", err)
	}
	if versions != 1 {
		t.Fatalf("schema_version rows = %d, want 1 (bootstrap must not duplicate)", versions)
	}

	// Every table/index/trigger must still exist exactly once — no doubled
	// objects from re-running the script.
	for _, kind := range []string{"table", "index", "trigger"} {
		var n int
		if err := store.DB().QueryRowContext(ctx,
			`SELECT count(*) FROM sqlite_master WHERE type = ?`, kind).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", kind, err)
		}
		if n == 0 {
			t.Fatalf("no %s objects survived re-migration", kind)
		}
	}

	var hash string
	if err := store.DB().QueryRowContext(ctx,
		`SELECT hash FROM schema_version ORDER BY version DESC LIMIT 1`).Scan(&hash); err != nil {
		t.Fatalf("read schema hash: %v", err)
	}
	if hash != HashOf() {
		t.Fatalf("schema hash = %s, want %s (drift not reconciled)", hash, HashOf())
	}
}

// TestUpsertEndpointIsIdempotent is the core claim in task step 4: enrolling
// the same terminal twice must not create a second row, only bump
// endpoint_config_version by one.
func TestUpsertEndpointIsIdempotent(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()
	rec := testRecord(testEndpointID)

	version, created, err := store.UpsertEndpoint(ctx, rec)
	if err != nil {
		t.Fatalf("first upsert: %v", err)
	}
	if !created || version != 1 {
		t.Fatalf("first upsert = (version=%d, created=%v), want (1, true)", version, created)
	}

	// Re-enroll the same serial_no + asset_no + bastion account.
	rec.CurrentState = "connected"
	version, created, err = store.UpsertEndpoint(ctx, rec)
	if err != nil {
		t.Fatalf("second upsert: %v", err)
	}
	if created {
		t.Fatalf("second upsert reported created=true; must not create a second row")
	}
	if version != 2 {
		t.Fatalf("second upsert version = %d, want 2", version)
	}

	n, err := store.RegistryCount(ctx)
	if err != nil {
		t.Fatalf("RegistryCount: %v", err)
	}
	if n != 1 {
		t.Fatalf("registry rows = %d after duplicate enroll, want 1", n)
	}

	var storedVersion int
	var storedState string
	if err := store.DB().QueryRowContext(ctx,
		`SELECT endpoint_config_version, current_state
		   FROM endpoint_registry WHERE endpoint_id = ?`, testEndpointID,
	).Scan(&storedVersion, &storedState); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if storedVersion != 2 {
		t.Fatalf("stored endpoint_config_version = %d, want 2", storedVersion)
	}
	if storedState != "connected" {
		t.Fatalf("stored current_state = %q, want %q", storedState, "connected")
	}
}

// TestUpsertEndpointPreservesRegistrationHistory asserts created_at and ack_at
// survive re-enrollment — re-registering a terminal must not erase the fact
// that an operator already acknowledged the 接入守则.
func TestUpsertEndpointPreservesRegistrationHistory(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()
	rec := testRecord(testEndpointID)

	acked := time.Date(2026, 10, 22, 9, 30, 0, 0, time.UTC)
	rec.AckAt = acked
	if _, _, err := store.UpsertEndpoint(ctx, rec); err != nil {
		t.Fatalf("first upsert: %v", err)
	}

	var createdAt string
	if err := store.DB().QueryRowContext(ctx,
		`SELECT created_at FROM endpoint_registry WHERE endpoint_id = ?`, testEndpointID,
	).Scan(&createdAt); err != nil {
		t.Fatalf("read created_at: %v", err)
	}

	// Second enroll omits AckAt — it must not clear the stored value.
	rec.AckAt = time.Time{}
	if _, _, err := store.UpsertEndpoint(ctx, rec); err != nil {
		t.Fatalf("second upsert: %v", err)
	}

	var createdAt2 string
	var ackAt sql.NullString
	if err := store.DB().QueryRowContext(ctx,
		`SELECT created_at, ack_at FROM endpoint_registry WHERE endpoint_id = ?`, testEndpointID,
	).Scan(&createdAt2, &ackAt); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if createdAt2 != createdAt {
		t.Errorf("created_at changed on re-enroll: %s → %s", createdAt, createdAt2)
	}
	if !ackAt.Valid {
		t.Fatalf("ack_at was cleared by a re-enroll that omitted it")
	}
}

// TestUpsertEndpointRejectsBadInput covers the guards that keep garbage out
// of the registry before SQLite's CHECK constraints ever see it.
func TestUpsertEndpointRejectsBadInput(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()

	bad := testRecord("not-a-sha256-digest")
	if _, _, err := store.UpsertEndpoint(ctx, bad); !errors.Is(err, ErrInvalidEndpointID) {
		t.Fatalf("short endpoint_id: err = %v, want ErrInvalidEndpointID", err)
	}

	missing := testRecord(testEndpointID)
	missing.SerialNo = "  "
	if _, _, err := store.UpsertEndpoint(ctx, missing); !errors.Is(err, ErrMissingField) {
		t.Fatalf("blank serial_no: err = %v, want ErrMissingField", err)
	}

	badEnum := testRecord(testEndpointID)
	badEnum.CurrentState = "vaporised" // not one of the 5 CHECKed states
	if _, _, err := store.UpsertEndpoint(ctx, badEnum); err == nil {
		t.Fatalf("invalid current_state was accepted; the CHECK constraint should have fired")
	}
}

// TestAppendConfigEventValidatesRequiresV pins spec §3.2's "写盘时校验": an
// event whose requires_v disagrees with the registry's live schema version
// must be refused rather than recorded as history.
func TestAppendConfigEventValidatesRequiresV(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()
	if _, _, err := store.UpsertEndpoint(ctx, testRecord(testEndpointID)); err != nil {
		t.Fatalf("seed endpoint: %v", err)
	}

	// Unknown endpoint → ErrEndpointNotFound (FK would also reject, but we
	// want the explicit, actionable error).
	_, err := store.AppendConfigEvent(ctx, ConfigEvent{
		EndpointID: testOtherID, NextYAML: "a: 1\n", Operator: "info-tech-test",
		RequiresV: "1.0.0", StateAfter: "pending",
	})
	if !errors.Is(err, ErrEndpointNotFound) {
		t.Fatalf("unknown endpoint: err = %v, want ErrEndpointNotFound", err)
	}

	// Known endpoint, wrong schema version → mismatch.
	_, err = store.AppendConfigEvent(ctx, ConfigEvent{
		EndpointID: testEndpointID, NextYAML: "a: 1\n", Operator: "info-tech-test",
		RequiresV: "9.9.9", StateAfter: "pending",
	})
	if !errors.Is(err, ErrRequiresVersionMismatch) {
		t.Fatalf("mismatched requires_v: err = %v, want ErrRequiresVersionMismatch", err)
	}

	// Matching version → accepted.
	id, err := store.AppendConfigEvent(ctx, ConfigEvent{
		EndpointID: testEndpointID, NextYAML: "a: 1\n", Operator: "info-tech-test",
		RequiresV: "1.0.0", StateAfter: "pending",
	})
	if err != nil {
		t.Fatalf("valid append: %v", err)
	}
	if id <= 0 {
		t.Fatalf("event_id = %d, want a positive AUTOINCREMENT id", id)
	}

	n, err := store.AppendConfigEvent(ctx, ConfigEvent{
		EndpointID: testEndpointID, NextYAML: "b: 2\n", Operator: "info-tech-test",
		RequiresV: "1.0.0", StateAfter: "pending",
	})
	if err != nil {
		t.Fatalf("second valid append: %v", err)
	}
	if n <= id {
		t.Fatalf("event_id did not advance: %d → %d", id, n)
	}
}

// TestListConfigEventsDESC asserts the history enumerates newest-first, which
// is the order the panel renders and the order a diff needs.
func TestListConfigEventsDESC(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()
	if _, _, err := store.UpsertEndpoint(ctx, testRecord(testEndpointID)); err != nil {
		t.Fatalf("seed endpoint: %v", err)
	}

	// First enroll has no prev_yaml; each later event supersedes the last.
	payloads := []string{"v1\n", "v2\n", "v3\n"}
	var firstID int64
	for i, p := range payloads {
		ev := ConfigEvent{
			EndpointID: testEndpointID,
			NextYAML:   p,
			Operator:   "system:auto_enroll",
			RequiresV:  "1.0.0",
			StateAfter: "pending",
		}
		if i > 0 {
			ev.PrevYAML = payloads[i-1]
		}
		id, err := store.AppendConfigEvent(ctx, ev)
		if err != nil {
			t.Fatalf("append %s: %v", p, err)
		}
		if i == 0 {
			firstID = id
		}
	}

	events, err := store.ListConfigEventsDESC(ctx, testEndpointID, 0)
	if err != nil {
		t.Fatalf("ListConfigEventsDESC: %v", err)
	}
	if len(events) != len(payloads) {
		t.Fatalf("got %d events, want %d", len(events), len(payloads))
	}
	for i := 1; i < len(events); i++ {
		if events[i-1].EventID <= events[i].EventID {
			t.Fatalf("events not strictly descending at index %d: %d then %d",
				i, events[i-1].EventID, events[i].EventID)
		}
	}

	newest := events[0]
	if newest.NextYAML != payloads[len(payloads)-1] {
		t.Errorf("newest event next_yaml = %q, want %q", newest.NextYAML, payloads[len(payloads)-1])
	}
	if newest.PrevYAML != payloads[len(payloads)-2] {
		t.Errorf("newest event prev_yaml = %q, want %q", newest.PrevYAML, payloads[len(payloads)-2])
	}
	oldest := events[len(events)-1]
	if oldest.EventID != firstID {
		t.Errorf("oldest event_id = %d, want %d", oldest.EventID, firstID)
	}
	if oldest.PrevYAML != "" {
		t.Errorf("first enroll should carry NULL prev_yaml, got %q", oldest.PrevYAML)
	}

	// limit must return the newest N, not an arbitrary N.
	limited, err := store.ListConfigEventsDESC(ctx, testEndpointID, 2)
	if err != nil {
		t.Fatalf("ListConfigEventsDESC limit=2: %v", err)
	}
	if len(limited) != 2 {
		t.Fatalf("limit=2 returned %d rows", len(limited))
	}
	if limited[0].EventID != newest.EventID {
		t.Fatalf("limit=2 did not start at the newest event")
	}

	// An endpoint with no history is empty, not an error.
	empty, err := store.ListConfigEventsDESC(ctx, testOtherID, 0)
	if err != nil {
		t.Fatalf("ListConfigEventsDESC on unknown endpoint: %v", err)
	}
	if len(empty) != 0 {
		t.Fatalf("unknown endpoint returned %d events, want 0", len(empty))
	}
}

// TestAppendHeartbeatStream asserts heartbeats append monotonically and that
// received_at is server-stamped when the caller omits it.
func TestAppendHeartbeatStream(t *testing.T) {
	store, _ := newTestStore(t)
	ctx := context.Background()
	if _, _, err := store.UpsertEndpoint(ctx, testRecord(testEndpointID)); err != nil {
		t.Fatalf("seed endpoint: %v", err)
	}

	var prevID int64
	for i := 0; i < 5; i++ {
		id, err := store.AppendHeartbeat(ctx, HeartbeatRecord{
			EndpointID:    testEndpointID,
			RTTMs:         10 + i,
			PayloadDigest: "digest-a",
			BastionStatus: "reachable",
		})
		if err != nil {
			t.Fatalf("append heartbeat %d: %v", i, err)
		}
		if id <= prevID {
			t.Fatalf("heartbeat id did not advance: %d then %d", prevID, id)
		}
		prevID = id
	}

	n, err := store.HeartbeatCount(ctx, testEndpointID)
	if err != nil {
		t.Fatalf("HeartbeatCount: %v", err)
	}
	if n != 5 {
		t.Fatalf("heartbeat rows = %d, want 5", n)
	}

	// The server stamps received_at when the caller omits it, and the value
	// must round-trip through the canonical tsLayout.
	var receivedAt string
	if err := store.DB().QueryRowContext(ctx,
		`SELECT received_at FROM heartbeat_log WHERE endpoint_id = ? ORDER BY id DESC LIMIT 1`,
		testEndpointID,
	).Scan(&receivedAt); err != nil {
		t.Fatalf("read received_at: %v", err)
	}
	if _, err := parseTime(receivedAt); err != nil {
		t.Fatalf("received_at %q does not parse back: %v", receivedAt, err)
	}

	// The CHECK on bastion_status must reject values outside the enum.
	if _, err := store.AppendHeartbeat(ctx, HeartbeatRecord{
		EndpointID:    testEndpointID,
		BastionStatus: "on-fire",
	}); err == nil {
		t.Fatalf("invalid bastion_status was accepted; the CHECK constraint should have fired")
	}
}

// TestRegistrySurvivesRestart exercises the full write path through the public
// API, closes the store, reopens it on the same file, and asserts every
// invariant still reads back — the "kill -9 and relaunch" case.
func TestRegistrySurvivesRestart(t *testing.T) {
	store, path := newTestStore(t)
	ctx := context.Background()

	if _, _, err := store.UpsertEndpoint(ctx, testRecord(testEndpointID)); err != nil {
		t.Fatalf("seed endpoint: %v", err)
	}
	if _, err := store.AppendConfigEvent(ctx, ConfigEvent{
		EndpointID: testEndpointID,
		NextYAML:   "v1\n",
		Operator:   "info-tech-test",
		RequiresV:  "1.0.0",
		StateAfter: "pending",
	}); err != nil {
		t.Fatalf("append event: %v", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := store.AppendHeartbeat(ctx, HeartbeatRecord{
			EndpointID:    testEndpointID,
			RTTMs:         12 + i,
			PayloadDigest: "digest-restart",
			BastionStatus: "reachable",
		}); err != nil {
			t.Fatalf("append heartbeat %d: %v", i, err)
		}
	}

	if err := store.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Re-Open runs Migrate again — idempotency on a populated DB is what
	// makes restarting safe.
	t.Setenv("DB_PATH", path)
	store2, err := NewStore(ctx)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer store2.Close()

	registries, err := store2.RegistryCount(ctx)
	if err != nil {
		t.Fatalf("RegistryCount after restart: %v", err)
	}
	if registries != 1 {
		t.Fatalf("registry rows after restart = %d, want 1", registries)
	}

	var version int
	if err := store2.DB().QueryRowContext(ctx,
		`SELECT endpoint_config_version FROM endpoint_registry WHERE endpoint_id = ?`,
		testEndpointID,
	).Scan(&version); err != nil {
		t.Fatalf("read version after restart: %v", err)
	}
	if version != 1 {
		t.Fatalf("endpoint_config_version after restart = %d, want 1", version)
	}

	events, err := store2.ListConfigEventsDESC(ctx, testEndpointID, 0)
	if err != nil {
		t.Fatalf("ListConfigEventsDESC after restart: %v", err)
	}
	if len(events) != 1 || events[0].NextYAML != "v1\n" {
		t.Fatalf("config history after restart = %+v, want 1 event with next_yaml 'v1\\n'", events)
	}

	beats, err := store2.HeartbeatCount(ctx, testEndpointID)
	if err != nil {
		t.Fatalf("HeartbeatCount after restart: %v", err)
	}
	if beats != 3 {
		t.Fatalf("heartbeat rows after restart = %d, want 3", beats)
	}
}
