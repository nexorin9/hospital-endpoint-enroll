// End-to-end smoke test for the 5-stage enrollment pipeline.
//
// This test lives under cmd/agent/internal/ so its package is
// importable only from cmd/agent and below — it is a black-box
// integration test from main's perspective, but a white-box check
// from Enroll's perspective (we reach into pipeline via its public
// surface and verify both the controller's side effects and the
// callback contract).
//
// What the test pins:
//
//  1. EndToEndEnroll: drives one Enroll() call with a sample
//     (serial, asset) pair, captures every fn status callback into
//     a slice, and asserts:
//     - fn was called exactly 5 times;
//     - the 5 calls are in the canonical order the panel renders;
//     - endpoint_registry has exactly 1 row for the computed
//     endpoint_id, with serial_no/asset_no/endpoint_class/
//     state=pending correct;
//     - endpoint_config_event has exactly 1 row, with prev_yaml
//     NULL and operator=system:auto_enroll and state_after=pending.
//  2. EndToEndEnrollFailsBeforeWrite: a manifest lookup that returns
//     an error should leave the DB untouched (no rows in either
//     table). This is the "no half-written enrollment" guarantee.
//  3. EndToEndEnrollFingerprintMiss: an unknown (serial, asset) pair
//     should bubble up ErrFingerprintUnreachable and not write any
//     rows.
//
// The tests run against an isolated DB_PATH under t.TempDir() so they
// do not interfere with each other or with a real daemon.
package cli_smoke

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/pipeline"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

const (
	smokeSerial       = "SER-SMOKE-001"
	smokeAsset        = "ASSET-SMOKE-001"
	smokeBastionAcct  = "ep-smoke-001"
	smokeClass        = "self_service"
	smokeOperator     = "system:auto_enroll"
	smokeInitialState = "pending"
)

// newSmokeStore opens a fresh store inside t.TempDir() and registers
// a t.Cleanup to close it. Pattern matches the helper in
// internal/pipeline/write_test.go so the two suites can be reasoned
// about together.
func newSmokeStore(t *testing.T) *storage.Store {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("DB_PATH", filepath.Join(dir, "smoke.db"))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	store, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// captureStatuses returns a fn-shaped status callback that appends
// every label to a slice. Tests inspect the slice to verify the
// controller's 5-call contract.
func captureStatuses() (func(string), *[]string) {
	var got []string
	return func(step string) { got = append(got, step) }, &got
}

// expectedStatuses is the canonical 5-step order the panel renders.
// Pinning it as a package-level var (not a literal in each test)
// means a future stage addition only needs to be reflected in one
// place, and the test will fail loudly if the order drifts.
var expectedStatuses = []string{
	pipeline.StatusReadingFingerprint,
	pipeline.StatusManifestInferred,
	pipeline.StatusClassified,
	pipeline.StatusTransformed,
	pipeline.StatusRegistered,
}

func TestEndToEndEnroll(t *testing.T) {
	store := newSmokeStore(t)
	ctx := context.Background()

	// Wire the manifest seam so we don't depend on the default
	// (which is fine for dev, but the smoke test wants to be
	// explicit about which payload crosses the seam).
	prevLookup := pipeline.SetManifestLookup(pipeline.DefaultManifestLookup)
	t.Cleanup(func() { pipeline.SetManifestLookup(prevLookup) })

	fn, got := captureStatuses()

	id, err := pipeline.Enroll(
		ctx,
		smokeSerial,
		smokeAsset,
		pipeline.PipelineOptions{Requires: ""}, // dev: no version gate
		store,
		nil, // use real WriteEndpointManifest
		fn,
	)
	if err != nil {
		t.Fatalf("Enroll: %v", err)
	}

	// --- fn callback contract ---------------------------------------
	if len(*got) != 5 {
		t.Fatalf("fn called %d times, want 5: %v", len(*got), *got)
	}
	if !reflect.DeepEqual(*got, expectedStatuses) {
		t.Errorf("fn call order: got %v want %v", *got, expectedStatuses)
	}

	// --- endpoint_id contract ---------------------------------------
	// sha256(SE R-SMOKE-001 + NUL + ASSET-SMOKE-001 + NUL +
	// ep-smoke-001) → 64 hex chars. We don't pin the exact digest
	// here (write_test.go already pins EndpointIdFromFingerprint);
	// we just sanity-check the shape and that Enroll returned a
	// non-empty value.
	if len(id) != 64 {
		t.Errorf("endpoint_id should be 64 hex chars, got len=%d id=%q", len(id), id)
	}

	// --- endpoint_registry row --------------------------------------
	readDB := store.DB()
	if readDB == nil {
		t.Fatal("store.DB() returned nil")
	}
	var (
		gotSerial  string
		gotAsset   string
		gotClass   string
		gotState   string
		gotVersion int
	)
	row := readDB.QueryRowContext(ctx,
		`SELECT serial_no, asset_no, endpoint_class, current_state, endpoint_config_version
		   FROM endpoint_registry
		  WHERE endpoint_id = ?`, id)
	if err := row.Scan(&gotSerial, &gotAsset, &gotClass, &gotState, &gotVersion); err != nil {
		t.Fatalf("scan endpoint_registry: %v", err)
	}
	if gotSerial != smokeSerial {
		t.Errorf("registry.serial_no: got %q want %q", gotSerial, smokeSerial)
	}
	if gotAsset != smokeAsset {
		t.Errorf("registry.asset_no: got %q want %q", gotAsset, smokeAsset)
	}
	if gotClass != smokeClass {
		t.Errorf("registry.endpoint_class: got %q want %q", gotClass, smokeClass)
	}
	if gotState != smokeInitialState {
		t.Errorf("registry.current_state: got %q want %q", gotState, smokeInitialState)
	}
	if gotVersion != 1 {
		t.Errorf("registry.endpoint_config_version: got %d want 1", gotVersion)
	}

	// --- endpoint_config_event row -----------------------------------
	var (
		gotEventID  int64
		gotPrevYaml *string // NULL check
		gotOperator string
		gotStateAf  string
	)
	row = readDB.QueryRowContext(ctx,
		`SELECT event_id, prev_yaml, operator, state_after
		   FROM endpoint_config_event
		  WHERE endpoint_id = ?`, id)
	if err := row.Scan(&gotEventID, &gotPrevYaml, &gotOperator, &gotStateAf); err != nil {
		t.Fatalf("scan endpoint_config_event: %v", err)
	}
	if gotEventID <= 0 {
		t.Errorf("event.event_id should be positive, got %d", gotEventID)
	}
	if gotPrevYaml != nil {
		t.Errorf("event.prev_yaml: must be NULL on first event, got %q", *gotPrevYaml)
	}
	if gotOperator != smokeOperator {
		t.Errorf("event.operator: got %q want %q", gotOperator, smokeOperator)
	}
	if gotStateAf != smokeInitialState {
		t.Errorf("event.state_after: got %q want %q", gotStateAf, smokeInitialState)
	}
}

// TestEndToEndEnrollFailsBeforeWrite pins the "no half-written
// enrollment" guarantee at the controller level: a manifest lookup
// failure must stop the pipeline before stage 5 and leave the DB
// untouched. Without this pin, a future refactor could quietly
// start committing partial state.
func TestEndToEndEnrollFailsBeforeWrite(t *testing.T) {
	store := newSmokeStore(t)
	ctx := context.Background()

	// Substitute a manifest seam that always errors. The error
	// string is something the operator can grep; we keep it
	// distinguishable from a "real" transient.
	bastionDown := errors.New("bastion: connection refused (smoke test)")
	prevLookup := pipeline.SetManifestLookup(func(ctx context.Context, serialNo, assetNo string) ([]byte, error) {
		return nil, bastionDown
	})
	t.Cleanup(func() { pipeline.SetManifestLookup(prevLookup) })

	fn, got := captureStatuses()

	_, err := pipeline.Enroll(
		ctx,
		smokeSerial,
		smokeAsset,
		pipeline.PipelineOptions{Requires: ""},
		store,
		nil,
		fn,
	)
	if err == nil {
		t.Fatal("Enroll should have returned an error when manifest lookup fails")
	}
	if !errors.Is(err, pipeline.ErrEnrollManifestUnavailable) {
		t.Errorf("expected ErrEnrollManifestUnavailable, got %v", err)
	}

	// fn was called twice (fingerprint, then attempted manifest),
	// not 5 times — the pipeline stopped at stage 2.
	if len(*got) != 2 {
		t.Errorf("fn should be called 2 times (fingerprint + manifest_inferred), got %d: %v", len(*got), *got)
	}
	if (*got)[0] != pipeline.StatusReadingFingerprint {
		t.Errorf("first fn call should be reading_fingerprint, got %q", (*got)[0])
	}
	if (*got)[1] != pipeline.StatusManifestInferred {
		t.Errorf("second fn call should be manifest_inferred, got %q", (*got)[1])
	}

	// Both tables must be empty — no half-written enrollment.
	readDB := store.DB()
	var regCount, eventCount int
	if err := readDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_registry`).Scan(&regCount); err != nil {
		t.Fatalf("count registry: %v", err)
	}
	if regCount != 0 {
		t.Errorf("endpoint_registry should be empty after lookup failure, got %d rows", regCount)
	}
	if err := readDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_config_event`).Scan(&eventCount); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if eventCount != 0 {
		t.Errorf("endpoint_config_event should be empty after lookup failure, got %d rows", eventCount)
	}
}

// TestEndToEndEnrollFingerprintMiss pins the stage-1 failure path.
// An unknown (serial, asset) pair should bubble up
// ErrFingerprintUnreachable, fire exactly 1 fn call (no manifest,
// classify, transform, write), and not write any rows.
func TestEndToEndEnrollFingerprintMiss(t *testing.T) {
	store := newSmokeStore(t)
	ctx := context.Background()

	// Restore default manifest lookup (other tests may have
	// substituted a failing one; we don't care here because
	// the fingerprint stage runs first).
	prevLookup := pipeline.SetManifestLookup(pipeline.DefaultManifestLookup)
	t.Cleanup(func() { pipeline.SetManifestLookup(prevLookup) })

	fn, got := captureStatuses()

	_, err := pipeline.Enroll(
		ctx,
		"DOES-NOT-EXIST-001",
		"ASSET-NX-001",
		pipeline.PipelineOptions{Requires: ""},
		store,
		nil,
		fn,
	)
	if err == nil {
		t.Fatal("Enroll should have returned an error when fingerprint lookup fails")
	}
	if !errors.Is(err, pipeline.ErrFingerprintUnreachable) {
		t.Errorf("expected ErrFingerprintUnreachable, got %v", err)
	}

	if len(*got) != 1 {
		t.Errorf("fn should be called exactly once (fingerprint), got %d: %v", len(*got), *got)
	}
	if len(*got) >= 1 && (*got)[0] != pipeline.StatusReadingFingerprint {
		t.Errorf("first fn call should be reading_fingerprint, got %q", (*got)[0])
	}

	readDB := store.DB()
	var regCount, eventCount int
	if err := readDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_registry`).Scan(&regCount); err != nil {
		t.Fatalf("count registry: %v", err)
	}
	if regCount != 0 {
		t.Errorf("endpoint_registry should be empty after fingerprint miss, got %d rows", regCount)
	}
	if err := readDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_config_event`).Scan(&eventCount); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if eventCount != 0 {
		t.Errorf("endpoint_config_event should be empty after fingerprint miss, got %d rows", eventCount)
	}
}
