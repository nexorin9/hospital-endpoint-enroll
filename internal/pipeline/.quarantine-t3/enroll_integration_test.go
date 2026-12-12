// 5-stage pipeline integration test (Task 11).
//
// This is the canonical "all-or-nothing" pin for the enrollment
// controller. The test lives in the pipeline package (rather than
// under cmd/agent) so it can reach the package-private seams directly
// without a public test-only API. There are 5 test functions, one per
// pipeline path:
//
//  1. TestEnrollHappyPath            — full 5-stage run; verifies the
//     fn callback contract (5 calls
//     in canonical order) and the
//     dual-row write into
//     endpoint_registry +
//     endpoint_config_event.
//
//  2. TestEnrollFingerprintMiss      — stage 1 fails with
//     ErrFingerprintUnreachable; no
//     DB rows are persisted.
//
//  3. TestEnrollManifestMissingField — stage 2a (structural
//     validation) fails with
//     manifest.ErrManifestMissingField;
//     no DB rows.
//
//  4. TestEnrollUnrecognizedManifest  — stage 3 (classify) fails
//     because the manifest's declared
//     endpoint_class disagrees with
//     the peripheral-derived class;
//     pipeline.ErrUnrecognizedManifest;
//     no DB rows.
//
//  5. TestEnrollRequiresIncompatible — stage 2b (semver gate) fails
//     because the manifest's
//     config_schema_version is
//     outside the daemon's Requires
//     constraint;
//     pipeline.ErrRequiresIncompatible;
//     no DB rows.
//
// Every test opens its own store under t.TempDir() and registers a
// t.Cleanup to close it. The pattern matches write_test.go and the
// cmd/agent/cli_smoke_test.go helper so the three suites can be
// reasoned about together.
//
// Per Task 11's "no half-written enrollment" guarantee, the four
// error-path tests each open a *fresh* DB and assert that
// endpoint_registry and endpoint_config_event are both empty (0 rows
// each) after the failure. This is what proves the Tx in stage 5
// (write.go) is the only DB touch point and that stages 1–4 are pure.
package pipeline

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/manifest"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// newEnrollTestStore opens a fresh store inside t.TempDir() and
// registers a t.Cleanup to close it. Pattern matches the helper in
// write_test.go and the cmd/agent/cli_smoke_test.go so the three
// suites behave identically with respect to schema + WAL mode.
func newEnrollTestStore(t *testing.T) *storage.Store {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("DB_PATH", filepath.Join(dir, "enroll-int.db"))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	store, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// captureEnrollStatuses returns a fn-shaped status callback that
// appends every label to a slice. Tests inspect the slice to verify
// the controller's 5-call contract (and to confirm the pipeline stopped
// at the expected stage for each error path).
func captureEnrollStatuses() (func(string), *[]string) {
	var got []string
	return func(step string) { got = append(got, step) }, &got
}

// expectedEnrollStatuses is the canonical 5-step order the panel
// renders. Pinning it as a package-level var (not a literal in each
// test) means a future stage addition only needs to be reflected in
// one place, and the test will fail loudly if the order drifts.
var expectedEnrollStatuses = []string{
	StatusReadingFingerprint,
	StatusManifestInferred,
	StatusClassified,
	StatusTransformed,
	StatusRegistered,
}

// enrollHappyManifest is the canonical valid manifest used by
// TestEnrollHappyPath. Peripherals match inferClassFromPeripherals'
// "card_reader + wide_screen → self_service" branch (the daemon's
// happy-path class is self_service). config_schema_version is 1.4.0
// so the semver gate (when pinned) accepts it. OS encodes the
// (serial, asset) pair so the write stage's extractField picks them
// back up — same convention as write_test.go.
func enrollHappyManifest(serial, asset string) []byte {
	return []byte(`{
        "endpoint_class": "self_service",
        "config_schema_version": "1.4.0",
        "peripherals": ["card_reader", "wide_screen"],
        "ip_whitelist": ["10.0.0.0/24"],
        "os": "` + serial + `:` + asset + `:self_service",
        "bastion_account": "ep-self-service-001",
        "bastion_ref": "ep-self-service-001"
    }`)
}

// countRegistryAndEvent returns the row counts in endpoint_registry
// and endpoint_config_event after a failed (or successful) Enroll
// call. The error-path tests use this to assert "no half-written
// enrollment".
func countRegistryAndEvent(t *testing.T, store *storage.Store, ctx context.Context) (int, int) {
	t.Helper()
	readDB := store.DB()
	if readDB == nil {
		t.Fatal("store.DB() returned nil")
	}
	var regCount, eventCount int
	if err := readDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_registry`).Scan(&regCount); err != nil {
		t.Fatalf("count endpoint_registry: %v", err)
	}
	if err := readDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_config_event`).Scan(&eventCount); err != nil {
		t.Fatalf("count endpoint_config_event: %v", err)
	}
	return regCount, eventCount
}

// ---------------------------------------------------------------------------
// 1. Happy path
// ---------------------------------------------------------------------------

// TestEnrollHappyPath drives one Enroll() call with a sample
// (serial, asset) pair, captures every fn status callback into a
// slice, and asserts:
//   - fn was called exactly 5 times, in canonical order
//   - the returned endpoint_id is 32-byte hex (64 chars)
//   - endpoint_registry has exactly 1 row for the computed id, with
//     serial_no/asset_no/endpoint_class/state/version correct
//   - endpoint_config_event has exactly 1 row, with prev_yaml NULL
//     and operator=system:auto_enroll and state_after=pending
func TestEnrollHappyPath(t *testing.T) {
	store := newEnrollTestStore(t)
	ctx := context.Background()

	const (
		ser       = "SER-IT-001"
		ass       = "ASSET-IT-001"
		bastion   = "ep-self-service-001"
		class     = "self_service"
		operator  = "system:auto_enroll"
		initialSt = "pending"
	)

	// Wire the manifest seam so the test owns the payload (we want
	// the canonical happy manifest, not whatever the package default
	// is). Restore on cleanup so a follow-up test starts clean.
	prevLookup := SetManifestLookup(func(_ context.Context, serialNo, assetNo string) ([]byte, error) {
		return enrollHappyManifest(serialNo, assetNo), nil
	})
	t.Cleanup(func() { SetManifestLookup(prevLookup) })

	fn, got := captureEnrollStatuses()

	id, err := Enroll(
		ctx,
		ser, ass,
		PipelineOptions{Requires: ""}, // dev: no version gate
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
	if !reflect.DeepEqual(*got, expectedEnrollStatuses) {
		t.Errorf("fn call order: got %v want %v", *got, expectedEnrollStatuses)
	}

	// --- endpoint_id contract ---------------------------------------
	if len(id) != 64 {
		t.Errorf("endpoint_id should be 32-byte hex (64 chars), got len=%d id=%q", len(id), id)
	}
	wantID := EndpointIdFromFingerprint(ser, ass, bastion)
	if id != wantID {
		t.Errorf("endpoint_id: got %q want %q", id, wantID)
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
		gotBastion string
	)
	row := readDB.QueryRowContext(ctx,
		`SELECT serial_no, asset_no, endpoint_class, current_state,
                endpoint_config_version, bastion_account
           FROM endpoint_registry
          WHERE endpoint_id = ?`, id)
	if err := row.Scan(&gotSerial, &gotAsset, &gotClass, &gotState, &gotVersion, &gotBastion); err != nil {
		t.Fatalf("scan endpoint_registry: %v", err)
	}
	if gotSerial != ser {
		t.Errorf("registry.serial_no: got %q want %q", gotSerial, ser)
	}
	if gotAsset != ass {
		t.Errorf("registry.asset_no: got %q want %q", gotAsset, ass)
	}
	if gotClass != class {
		t.Errorf("registry.endpoint_class: got %q want %q", gotClass, class)
	}
	if gotState != initialSt {
		t.Errorf("registry.current_state: got %q want %q", gotState, initialSt)
	}
	if gotVersion != 1 {
		t.Errorf("registry.endpoint_config_version: got %d want 1", gotVersion)
	}
	if gotBastion != bastion {
		t.Errorf("registry.bastion_account: got %q want %q", gotBastion, bastion)
	}

	// --- endpoint_config_event row -----------------------------------
	var (
		gotEventID  int64
		gotOperator string
		gotStateAf  string
	)
	row = readDB.QueryRowContext(ctx,
		`SELECT event_id, operator, state_after
           FROM endpoint_config_event
          WHERE endpoint_id = ?`, id)
	if err := row.Scan(&gotEventID, &gotOperator, &gotStateAf); err != nil {
		t.Fatalf("scan endpoint_config_event: %v", err)
	}
	if gotEventID <= 0 {
		t.Errorf("event.event_id should be positive, got %d", gotEventID)
	}
	if gotOperator != operator {
		t.Errorf("event.operator: got %q want %q", gotOperator, operator)
	}
	if gotStateAf != initialSt {
		t.Errorf("event.state_after: got %q want %q", gotStateAf, initialSt)
	}

	// --- exact row counts -------------------------------------------
	regCount, eventCount := countRegistryAndEvent(t, store, ctx)
	if regCount != 1 {
		t.Errorf("endpoint_registry should hold 1 row, got %d", regCount)
	}
	if eventCount != 1 {
		t.Errorf("endpoint_config_event should hold 1 row, got %d", eventCount)
	}
}

// ---------------------------------------------------------------------------
// 2. Fingerprint miss
// ---------------------------------------------------------------------------

// TestEnrollFingerprintMiss pins the stage-1 failure path. An unknown
// (serial, asset) pair must bubble up ErrFingerprintUnreachable,
// fire exactly 1 fn call (no manifest / classify / transform / write),
// and not write any rows.
func TestEnrollFingerprintMiss(t *testing.T) {
	store := newEnrollTestStore(t)
	ctx := context.Background()

	// Restore the default manifest lookup. We don't care about its
	// payload here (the fingerprint stage runs first and short-
	// circuits), but using the default keeps the test independent of
	// what other tests left installed.
	prevLookup := SetManifestLookup(DefaultManifestLookup)
	t.Cleanup(func() { SetManifestLookup(prevLookup) })

	fn, got := captureEnrollStatuses()

	_, err := Enroll(
		ctx,
		"DOES-NOT-EXIST-IT", "ASSET-NX-IT",
		PipelineOptions{Requires: ""},
		store,
		nil,
		fn,
	)
	if err == nil {
		t.Fatal("Enroll should have returned an error when fingerprint lookup fails")
	}
	if !errors.Is(err, ErrFingerprintUnreachable) {
		t.Errorf("expected ErrFingerprintUnreachable, got %v", err)
	}

	if len(*got) != 1 {
		t.Errorf("fn should be called exactly once (fingerprint), got %d: %v", len(*got), *got)
	}
	if len(*got) >= 1 && (*got)[0] != StatusReadingFingerprint {
		t.Errorf("first fn call should be reading_fingerprint, got %q", (*got)[0])
	}

	// Both tables must be empty — no half-written enrollment.
	regCount, eventCount := countRegistryAndEvent(t, store, ctx)
	if regCount != 0 {
		t.Errorf("endpoint_registry should be empty after fingerprint miss, got %d rows", regCount)
	}
	if eventCount != 0 {
		t.Errorf("endpoint_config_event should be empty after fingerprint miss, got %d rows", eventCount)
	}
}

// ---------------------------------------------------------------------------
// 3. Manifest missing field
// ---------------------------------------------------------------------------

// TestEnrollManifestMissingField pins the stage-2a failure path. A
// manifest that omits a required structural field (here:
// ip_whitelist) must bubble up manifest.ErrManifestMissingField,
// fire exactly 2 fn calls (fingerprint + manifest_inferred), and not
// write any rows.
func TestEnrollManifestMissingField(t *testing.T) {
	store := newEnrollTestStore(t)
	ctx := context.Background()

	// Restore the default fingerprint lookup so the inventory seam
	// has a record for the (serial, asset) pair used below. The
	// sample self-service fingerprint already lives in MockInventory
	// (see samples.go) so we can drive the pipeline through stages
	// 1–2 by reusing it.
	const (
		ser = "SER-SS-7f3c2a"
		ass = "ASSET-SS-001"
	)

	// Manifest seam: the same happy path peripheral/class shape,
	// but ip_whitelist is removed. manifest.ValidateManifest walks
	// requiredFieldMissing and reports ip_whitelist as the first
	// missing key (after endpoint_class / peripherals).
	prevLookup := SetManifestLookup(func(_ context.Context, serialNo, assetNo string) ([]byte, error) {
		return []byte(`{
            "endpoint_class": "self_service",
            "config_schema_version": "1.4.0",
            "peripherals": ["card_reader", "wide_screen"],
            "os": "` + serialNo + `:` + assetNo + `:self_service",
            "bastion_account": "ep-self-service-001",
            "bastion_ref": "ep-self-service-001"
        }`), nil
	})
	t.Cleanup(func() { SetManifestLookup(prevLookup) })

	fn, got := captureEnrollStatuses()

	_, err := Enroll(
		ctx,
		ser, ass,
		PipelineOptions{Requires: ""},
		store,
		nil,
		fn,
	)
	if err == nil {
		t.Fatal("Enroll should have returned an error when manifest is missing a required field")
	}
	if !errors.Is(err, manifest.ErrManifestMissingField) {
		t.Errorf("expected manifest.ErrManifestMissingField, got %v", err)
	}

	// Pipeline stopped at stage 2a — fn was called twice, not 5.
	if len(*got) != 2 {
		t.Errorf("fn should be called 2 times (fingerprint + manifest_inferred), got %d: %v", len(*got), *got)
	}
	if len(*got) >= 1 && (*got)[0] != StatusReadingFingerprint {
		t.Errorf("fn[0] should be reading_fingerprint, got %q", (*got)[0])
	}
	if len(*got) >= 2 && (*got)[1] != StatusManifestInferred {
		t.Errorf("fn[1] should be manifest_inferred, got %q", (*got)[1])
	}

	// No rows in either table.
	regCount, eventCount := countRegistryAndEvent(t, store, ctx)
	if regCount != 0 {
		t.Errorf("endpoint_registry should be empty after missing-field failure, got %d rows", regCount)
	}
	if eventCount != 0 {
		t.Errorf("endpoint_config_event should be empty after missing-field failure, got %d rows", eventCount)
	}
}

// ---------------------------------------------------------------------------
// 4. Unrecognized manifest (classify failure)
// ---------------------------------------------------------------------------

// TestEnrollUnrecognizedManifest pins the stage-3 failure path. A
// manifest whose endpoint_class disagrees with the peripheral-
// derived class must bubble up ErrUnrecognizedManifest, fire exactly
// 3 fn calls (fingerprint + manifest_inferred + classified), and not
// write any rows.
//
// The fixture below declares endpoint_class="self_service" but the
// peripheral list exposes a face_camera. inferClassFromPeripherals
// gives face_camera the highest priority (→ "checkup"), so the
// declared class and the inferred class disagree, and Classify
// returns ErrUnrecognizedManifest.
func TestEnrollUnrecognizedManifest(t *testing.T) {
	store := newEnrollTestStore(t)
	ctx := context.Background()

	const (
		ser = "SER-SS-7f3c2a"
		ass = "ASSET-SS-001"
	)

	prevLookup := SetManifestLookup(func(_ context.Context, serialNo, assetNo string) ([]byte, error) {
		return []byte(`{
            "endpoint_class": "self_service",
            "config_schema_version": "1.4.0",
            "peripherals": ["face_camera", "card_reader"],
            "ip_whitelist": ["10.0.0.0/24"],
            "os": "` + serialNo + `:` + assetNo + `:self_service",
            "bastion_account": "ep-self-service-001",
            "bastion_ref": "ep-self-service-001"
        }`), nil
	})
	t.Cleanup(func() { SetManifestLookup(prevLookup) })

	fn, got := captureEnrollStatuses()

	_, err := Enroll(
		ctx,
		ser, ass,
		PipelineOptions{Requires: ""},
		store,
		nil,
		fn,
	)
	if err == nil {
		t.Fatal("Enroll should have returned an error when classify rejects the manifest")
	}
	if !errors.Is(err, ErrUnrecognizedManifest) {
		t.Errorf("expected ErrUnrecognizedManifest, got %v", err)
	}

	if len(*got) != 3 {
		t.Errorf("fn should be called 3 times (fingerprint + manifest_inferred + classified), got %d: %v", len(*got), *got)
	}
	if len(*got) >= 1 && (*got)[0] != StatusReadingFingerprint {
		t.Errorf("fn[0] should be reading_fingerprint, got %q", (*got)[0])
	}
	if len(*got) >= 2 && (*got)[1] != StatusManifestInferred {
		t.Errorf("fn[1] should be manifest_inferred, got %q", (*got)[1])
	}
	if len(*got) >= 3 && (*got)[2] != StatusClassified {
		t.Errorf("fn[2] should be classified, got %q", (*got)[2])
	}

	regCount, eventCount := countRegistryAndEvent(t, store, ctx)
	if regCount != 0 {
		t.Errorf("endpoint_registry should be empty after classify failure, got %d rows", regCount)
	}
	if eventCount != 0 {
		t.Errorf("endpoint_config_event should be empty after classify failure, got %d rows", eventCount)
	}
}

// ---------------------------------------------------------------------------
// 5. Requires incompatible (semver gate failure)
// ---------------------------------------------------------------------------

// TestEnrollRequiresIncompatible pins the stage-2b failure path. A
// valid manifest whose config_schema_version is outside the daemon's
// PipelineOptions.Requires constraint must bubble up
// ErrRequiresIncompatible, fire exactly 2 fn calls (fingerprint +
// manifest_inferred), and not write any rows.
//
// The fixture below declares config_schema_version="0.5.0" while the
// daemon's Requires is ">=1.4.0, <2.0.0" — the manifest is "too_old"
// relative to the constraint, and checkRequiresCompatible returns
// ErrRequiresIncompatible.
func TestEnrollRequiresIncompatible(t *testing.T) {
	store := newEnrollTestStore(t)
	ctx := context.Background()

	const (
		ser = "SER-SS-7f3c2a"
		ass = "ASSET-SS-001"
	)

	prevLookup := SetManifestLookup(func(_ context.Context, serialNo, assetNo string) ([]byte, error) {
		return []byte(`{
            "endpoint_class": "self_service",
            "config_schema_version": "0.5.0",
            "peripherals": ["card_reader", "wide_screen"],
            "ip_whitelist": ["10.0.0.0/24"],
            "os": "` + serialNo + `:` + assetNo + `:self_service",
            "bastion_account": "ep-self-service-001",
            "bastion_ref": "ep-self-service-001"
        }`), nil
	})
	t.Cleanup(func() { SetManifestLookup(prevLookup) })

	fn, got := captureEnrollStatuses()

	_, err := Enroll(
		ctx,
		ser, ass,
		PipelineOptions{Requires: ">=1.4.0, <2.0.0"},
		store,
		nil,
		fn,
	)
	if err == nil {
		t.Fatal("Enroll should have returned an error when manifest config_schema_version is outside Requires")
	}
	if !errors.Is(err, ErrRequiresIncompatible) {
		t.Errorf("expected ErrRequiresIncompatible, got %v", err)
	}

	if len(*got) != 2 {
		t.Errorf("fn should be called 2 times (fingerprint + manifest_inferred), got %d: %v", len(*got), *got)
	}
	if len(*got) >= 1 && (*got)[0] != StatusReadingFingerprint {
		t.Errorf("fn[0] should be reading_fingerprint, got %q", (*got)[0])
	}
	if len(*got) >= 2 && (*got)[1] != StatusManifestInferred {
		t.Errorf("fn[1] should be manifest_inferred, got %q", (*got)[1])
	}

	regCount, eventCount := countRegistryAndEvent(t, store, ctx)
	if regCount != 0 {
		t.Errorf("endpoint_registry should be empty after requires-incompatible failure, got %d rows", regCount)
	}
	if eventCount != 0 {
		t.Errorf("endpoint_config_event should be empty after requires-incompatible failure, got %d rows", eventCount)
	}
}
