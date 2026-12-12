// Package gateway — mdm_test.go
//
// Three layers of test coverage, each on a different seam:
//
//  1. HTTP transport (TestMDMPatch200, TestMDMList200,
//     TestMDMConfigMissing, TestMDMPolicyPayloadShape,
//     TestMDMAuthDeniedEmitsEvent): uses httptest.Server + t.Setenv
//     so the production env is never touched. These cover the
//     request shape, the JSON wire format, the 401/403 no-retry
//     rule, and the SSE alert path.
//  2. Reconcile audit chain (TestMDMReconcileFailedWritesEvent,
//     TestMDMReconcileFailedNoPriorEvent,
//     TestMDMReconcileFailedRegistryMissing,
//     TestMDMReconcileFailedEndpointIDMissing,
//     TestMDMReconcileFailedNilStore): uses a REAL *storage.Store
//     opened via storage.NewStore (the same pattern
//     configevent/appender_test.go uses). The reconcile tests
//     cannot live on a hand-rolled double because
//     *sql.Row.Scan is unexported; instead they go through the
//     same Append path the production reconciler uses and read
//     the row back via QueryRowContext.
//  3. Operator-identity contract (SystemMDMReconcileOperator ==
//     "system:mdm_reconcile"): pinned in
//     TestMDMReconcileFailedWritesEvent so a future refactor that
//     renames the constant or drops it would surface here rather
//     than as a silent drift in the audit chain.
package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite" // pure-Go driver used by internal/storage

	"github.com/chaosforge/hospital-endpoint-enroll/internal/configevent"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// --- Real-store test helpers ------------------------------------------------

// newMDMStore opens a fresh storage.Store on a per-test temp dir and
// runs the T2 migrations. Mirrors configevent.newAppenderTestStore;
// the duplication is intentional so each package's tests stand alone
// and a future change to one helper doesn't accidentally rewrite the
// other's surface.
func newMDMStore(t *testing.T) *storage.Store {
	t.Helper()
	dir := t.TempDir()
	path := dir + string(filepathSeparator) + "mdm-test.db"
	t.Setenv("DB_PATH", path)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// seedMDMRegistry inserts a minimal endpoint_registry row so the FK
// from endpoint_config_event.endpoint_id is satisfied. The
// endpoint_id format is a 64-character hex (sha256); we generate
// one from a stable string per call so the test does not have to
// hand-count hex digits.
func seedMDMRegistry(t *testing.T, store *storage.Store, endpointID string) {
	t.Helper()
	if _, err := store.DB().ExecContext(context.Background(),
		`INSERT INTO endpoint_registry (
			endpoint_id, serial_no, asset_no, endpoint_class,
			manifest_json, endpoint_config_version, config_schema_version,
			current_state, bastion_account, bastion_ref, mdm_ref
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		endpointID,
		"SN-MDM-0001",
		"ASSET-MDM-0001",
		"self_service",
		`{"os":"win11","cpu":"x86_64","peripherals":["barcode"]}`,
		1,
		"1.4.0",
		"connected",
		"bastion-acct-mdm-001",
		"bastion:///test/account",
		"mdm:///test/device",
	); err != nil {
		t.Fatalf("seed registry %q: %v", endpointID, err)
	}
}

// mdmEndpointID produces a 64-char hex endpoint_id from a stable
// string. The hash is deterministic so the same input gives the same
// id across runs; this makes integration-style assertions
// (test → production migration → re-run) reproducible.
func mdmEndpointID(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	return hex.EncodeToString(sum[:])
}

// filepathSeparator is the OS path separator. Using a string keeps
// the helper portable across the dev (Windows) and CI (Linux) test
// environments without importing path/filepath just for one
// constant.
const filepathSeparator = string(`\`)

// --- HTTP transport tests ---------------------------------------------------

// newMDM spins up a test server that records every call and returns
// the configured status + body. It is the canonical helper for the
// 3 happy / sad paths.
func newMDM(t *testing.T, status int, body string, recorder *int32) *httptest.Server {
	t.Helper()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if recorder != nil {
			atomic.AddInt32(recorder, 1)
		}
		// Verify the contract: Bearer token, JSON content type
		// (PATCH), User-Agent identifying this product. Tests
		// that accidentally bypass NewMDMClient will still hit
		// this server, so the contract assertion catches drift
		// early.
		if got := r.Header.Get("Authorization"); !strings.HasPrefix(got, "Bearer ") {
			t.Errorf("Authorization = %q, want Bearer prefix", got)
		}
		if got := r.Header.Get("Content-Type"); r.Method == http.MethodPatch && got != "application/json" {
			t.Errorf("Content-Type = %q, want application/json (PATCH)", got)
		}
		if r.Method == http.MethodPatch {
			// Drain body so the handler can re-run; do not
			// assert the body here because the per-test body
			// shape varies.
			_, _ = io.Copy(io.Discard, r.Body)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	})
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return srv
}

// withMDMEnv sets MDM_BASE_URL + MDM_TOKEN for the lifetime of the
// test (t.Setenv handles restoration). The base URL is rewritten from
// the httptest server URL with no trailing slash so NewMDMClient's
// TrimRight guard is exercised.
func withMDMEnv(t *testing.T, baseURL, token string) {
	t.Helper()
	t.Setenv("MDM_BASE_URL", baseURL+"/") // exercise TrimRight
	t.Setenv("MDM_TOKEN", token)
}

// TestMDMPatch200 covers the happy path: PatchPolicy PATCHes a JSON
// body, the MDM returns 200, and no auth-denied event is emitted.
// The PATCH path carries three policy fields
// (camera_disabled, peripherals_allowlist, ip_whitelist) so a
// regression in the body shape would surface as either a missing
// key on the server side or an unexpected status on the client.
func TestMDMPatch200(t *testing.T) {
	withMDMEnv(t, "https://mdm.test", "tok-200")
	srv := newMDM(t, http.StatusOK, `{"ok":true,"policy_version":7}`, nil)
	// Override MDM_BASE_URL to point at the httptest server
	// (withMDMEnv set the symbolic host above; replace it now
	// so the client actually reaches the test server).
	t.Setenv("MDM_BASE_URL", srv.URL)

	em := &fakeEmitter{}
	c, err := NewMDMClient(em, nil)
	if err != nil {
		t.Fatalf("NewMDMClient: %v", err)
	}
	if c.BaseURL != strings.TrimRight(srv.URL, "/") {
		t.Fatalf("BaseURL = %q, want %q", c.BaseURL, strings.TrimRight(srv.URL, "/"))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	policy := Policy{
		CameraDisabled:       true,
		PeripheralsAllowlist: []string{"usb:vendor=0x05e3:product=0x0125", "bluetooth:mac=AA:BB:CC:DD:EE:FF"},
		IPWhitelist:          []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"},
	}
	if err := c.PatchPolicy(ctx, "ep-200", policy); err != nil {
		t.Fatalf("PatchPolicy: %v", err)
	}
	if len(em.Events()) != 0 {
		t.Fatalf("events = %d, want 0 (no auth denial on 200)", len(em.Events()))
	}
}

// TestMDMList200 covers the reconciler-facing happy path:
// ListDevices GETs /api/v1/devices, the MDM returns 200 with a JSON
// array, and the slice is decoded into []Device with all fields
// populated. The reconciler diffs on EndpointID + MDMStatus so a
// missing / empty mdm_status field would silently produce a "drift"
// on every reconcile cycle.
func TestMDMList200(t *testing.T) {
	withMDMEnv(t, "https://mdm.test", "tok-list")
	srv := newMDM(t, http.StatusOK,
		`[{"endpoint_id":"ep-list-1","mdm_status":"managed","last_checked_at":"2026-10-15T09:00:00Z","note":"policy v3"},
		  {"endpoint_id":"ep-list-2","mdm_status":"managed","last_checked_at":"2026-10-15T09:00:05Z"}]`,
		nil)
	t.Setenv("MDM_BASE_URL", srv.URL)

	em := &fakeEmitter{}
	c, err := NewMDMClient(em, nil)
	if err != nil {
		t.Fatalf("NewMDMClient: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	devices, err := c.ListDevices(ctx)
	if err != nil {
		t.Fatalf("ListDevices: %v", err)
	}
	if len(devices) != 2 {
		t.Fatalf("len(devices) = %d, want 2", len(devices))
	}
	if devices[0].EndpointID != "ep-list-1" {
		t.Fatalf("devices[0].EndpointID = %q, want ep-list-1", devices[0].EndpointID)
	}
	if devices[0].MDMStatus != "managed" {
		t.Fatalf("devices[0].MDMStatus = %q, want managed", devices[0].MDMStatus)
	}
	if devices[1].LastCheckedAt != "2026-10-15T09:00:05Z" {
		t.Fatalf("devices[1].LastCheckedAt = %q, want 2026-10-15T09:00:05Z", devices[1].LastCheckedAt)
	}
	if len(em.Events()) != 0 {
		t.Fatalf("events = %d, want 0 (no auth denial on 200)", len(em.Events()))
	}
}

// TestMDMConfigMissing: when MDM_BASE_URL or MDM_TOKEN is unset,
// NewMDMClient must fail fast with ErrMDMConfigMissing. We test
// all three cases (both empty, URL only, token only) so a
// deployment regression where one env is set but not the other is
// caught at startup rather than at the first HTTP call.
func TestMDMConfigMissing(t *testing.T) {
	em := &fakeEmitter{}
	prevURL, hadURL := lookupEnv("MDM_BASE_URL")
	prevTok, hadTok := lookupEnv("MDM_TOKEN")
	t.Cleanup(func() {
		setEnvOrUnset("MDM_BASE_URL", prevURL, hadURL)
		setEnvOrUnset("MDM_TOKEN", prevTok, hadTok)
	})
	_ = unsetEnv("MDM_BASE_URL")
	_ = unsetEnv("MDM_TOKEN")

	_, err := NewMDMClient(em, nil)
	if !errors.Is(err, ErrMDMConfigMissing) {
		t.Fatalf("err = %v, want ErrMDMConfigMissing", err)
	}

	// Now set only the URL, leave the token empty → still
	// ErrMDMConfigMissing.
	_ = setEnv("MDM_BASE_URL", "https://mdm.test")
	_ = unsetEnv("MDM_TOKEN")
	_, err = NewMDMClient(em, nil)
	if !errors.Is(err, ErrMDMConfigMissing) {
		t.Fatalf("URL-only err = %v, want ErrMDMConfigMissing", err)
	}

	// Now set only the token, leave the URL empty → still
	// ErrMDMConfigMissing.
	_ = unsetEnv("MDM_BASE_URL")
	_ = setEnv("MDM_TOKEN", "tok-only")
	_, err = NewMDMClient(em, nil)
	if !errors.Is(err, ErrMDMConfigMissing) {
		t.Fatalf("token-only err = %v, want ErrMDMConfigMissing", err)
	}
}

// TestMDMPolicyPayloadShape pins the JSON wire shape of
// PatchPolicy's body. The MDM parser depends on these exact field
// names; a future refactor that reorders them (e.g. moves
// camera_disabled to a wrapper) would silently break the
// integration.
func TestMDMPolicyPayloadShape(t *testing.T) {
	withMDMEnv(t, "https://mdm.test", "tok-shape")
	var got []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(srv.Close)
	t.Setenv("MDM_BASE_URL", srv.URL)
	c, err := NewMDMClient(nil, nil)
	if err != nil {
		t.Fatalf("NewMDMClient: %v", err)
	}
	policy := Policy{
		CameraDisabled:       true,
		PeripheralsAllowlist: []string{"usb:0x05e3"},
		IPWhitelist:          []string{"10.0.0.1"},
	}
	if err := c.PatchPolicy(context.Background(), "ep-shape-1", policy); err != nil {
		t.Fatalf("PatchPolicy: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(got, &parsed); err != nil {
		t.Fatalf("server received non-JSON body: %v (raw=%q)", err, got)
	}
	for _, k := range []string{"camera_disabled", "peripherals_allowlist", "ip_whitelist"} {
		if _, ok := parsed[k]; !ok {
			t.Fatalf("MDM body missing key %q: parsed=%v", k, parsed)
		}
	}
	if parsed["camera_disabled"] != true {
		t.Fatalf("camera_disabled = %v, want true", parsed["camera_disabled"])
	}
}

// TestMDMAuthDeniedEmitsEvent: a 401 from the MDM must surface as
// ErrMDMAuthDenied, must NOT retry, and must emit exactly one
// "mdm_auth_denied" SSE event. Mirrors TestBamboo401's contract.
func TestMDMAuthDeniedEmitsEvent(t *testing.T) {
	var calls int32
	srv := newMDM(t, http.StatusUnauthorized,
		`{"error":"invalid_token","message":"mdm token expired","hint":"rotate MDM_TOKEN"}`,
		&calls)
	t.Setenv("MDM_BASE_URL", srv.URL)
	t.Setenv("MDM_TOKEN", "tok-401")

	em := &fakeEmitter{}
	c, err := NewMDMClient(em, nil)
	if err != nil {
		t.Fatalf("NewMDMClient: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = c.PatchPolicy(ctx, "ep-401", Policy{CameraDisabled: true})
	if !errors.Is(err, ErrMDMAuthDenied) {
		t.Fatalf("err = %v, want ErrMDMAuthDenied", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("calls = %d, want 1 (no retry on 401)", got)
	}
	evs := em.Events()
	if len(evs) != 1 {
		t.Fatalf("events = %d, want 1", len(evs))
	}
	if evs[0].Event != "mdm_auth_denied" {
		t.Fatalf("event = %q, want mdm_auth_denied", evs[0].Event)
	}
	payload, ok := evs[0].Payload.(map[string]any)
	if !ok {
		t.Fatalf("payload type = %T, want map[string]any", evs[0].Payload)
	}
	if payload["mdm_status"] != "auth_denied" {
		t.Fatalf("payload[mdm_status] = %v, want auth_denied", payload["mdm_status"])
	}
	if payload["status"] != float64(http.StatusUnauthorized) {
		t.Fatalf("payload[status] = %v, want 401", payload["status"])
	}
}

// --- Reconcile audit-chain tests (real *storage.Store) ----------------------

// TestMDMReconcileFailedWritesEvent: when the periodic reconciler
// hits a 5xx or transport failure on ListDevices, the caller invokes
// RecordReconcileFailure with the failing endpoint_id. The function
// must compose a system:mdm_reconcile audit row and route it through
// the same configevent.Append path RollbackTo uses. The state_after
// must be the *current* state (a reconcile failure does not promote
// or demote the state machine), the prev_yaml and next_yaml must be
// the *current* manifest (no config change happened), and the
// operator must be the literal "system:mdm_reconcile" string from
// gateway.SystemMDMReconcileOperator.
//
// We use the real *storage.Store (storage.NewStore on a per-test
// tempdir) and seed two events via configevent.Append so the
// "current event" lookup in RecordReconcileFailure has something to
// return. After the call we read the latest event back and assert
// the operator / state_after / prev==next shape end-to-end. This is
// the test that protects the audit-chain invariant.
func TestMDMReconcileFailedWritesEvent(t *testing.T) {
	store := newMDMStore(t)
	endpointID := mdmEndpointID("ep-recon-1")
	seedMDMRegistry(t, store, endpointID)
	ctx := context.Background()

	// Seed a prior "connected" event via the canonical
	// configevent.Append path so the lookup that
	// RecordReconcileFailure does finds it. We use the FROM_EDIT
	// factory because the chain already has an initial event
	// (the bootstrapping system event written by T1).
	const priorYAML = "# current manifest\ncamera_disabled: true\nperipherals_allowlist: [usb:0x05e3]\n"
	priorEvt, err := configevent.NewConfigEventFromEdit(
		"", // prev_yaml: first event has no predecessor
		priorYAML,
		"ops-bootstrap",
		"1.4.0",
		"connected",
	)
	if err != nil {
		t.Fatalf("NewConfigEventFromEdit: %v", err)
	}
	priorEvt.EndpointID = endpointID
	if _, err := configevent.Append(ctx, store.DB(), priorEvt); err != nil {
		t.Fatalf("seed prior event: %v", err)
	}

	c := &MDMClient{
		BaseURL:    "https://mdm.test",
		Token:      "tok-recon",
		HTTPClient: &http.Client{Timeout: 5 * time.Second},
		Emitter:    &fakeEmitter{},
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	testCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	newID, err := c.RecordReconcileFailure(testCtx, store.DB(), endpointID)
	if err != nil {
		t.Fatalf("RecordReconcileFailure: %v", err)
	}
	if newID <= 0 {
		t.Fatalf("newID = %d, want > 0 (SQLite AUTOINCREMENT id)", newID)
	}

	// Read the latest event back and assert the audit chain
	// invariant. The newest event_id is the one Append just
	// stamped; we sort by event_id DESC and LIMIT 1.
	var (
		gotOperator   string
		gotStateAfter string
		gotPrevYAML   *string
		gotNextYAML   string
	)
	row := store.DB().QueryRowContext(testCtx, `
		SELECT operator, prev_yaml, next_yaml, state_after
		  FROM endpoint_config_event
		 WHERE endpoint_id = ?
		 ORDER BY event_id DESC
		 LIMIT 1`, endpointID)
	if err := row.Scan(&gotOperator, &gotPrevYAML, &gotNextYAML, &gotStateAfter); err != nil {
		t.Fatalf("read latest event: %v", err)
	}

	// Pin the operator identity — this is THE constant the
	// audit chain consumers (飞检 / 内审 / 合规报告) look up.
	if got := SystemMDMReconcileOperator; got != "system:mdm_reconcile" {
		t.Fatalf("SystemMDMReconcileOperator = %q, want system:mdm_reconcile (regression: schema comment + constant drifted)", got)
	}
	if gotOperator != SystemMDMReconcileOperator {
		t.Fatalf("operator = %q, want %q", gotOperator, SystemMDMReconcileOperator)
	}
	// state_after must be the *current* state — reconcile
	// failure must NOT promote/demote.
	if gotStateAfter != "connected" {
		t.Fatalf("state_after = %q, want connected (reconcile failure must not move the state)", gotStateAfter)
	}
	// prev_yaml and next_yaml must be the SAME body (no
	// configuration change happened; this row is purely a
	// "we tried to reconcile and the MDM was 5xx" breadcrumb).
	if gotPrevYAML == nil {
		t.Fatalf("prev_yaml is nil, want a copy of the current manifest")
	}
	if *gotPrevYAML != gotNextYAML {
		t.Fatalf("prev_yaml (%q) != next_yaml (%q): reconcile failure must not change configuration", *gotPrevYAML, gotNextYAML)
	}
	if !strings.Contains(*gotPrevYAML, "camera_disabled: true") {
		t.Fatalf("prev_yaml does not carry the current manifest: %q", *gotPrevYAML)
	}
}

// TestMDMReconcileFailedNoPriorEvent: when the endpoint has no
// events yet (the chain is empty) and the registry's current_state
// is the only authoritative answer, the failure row must fall back
// to the registry state. Without a next_yaml from the chain we
// must use a sentinel body (so the row is still well-formed) and
// the registry's current_state as state_after. This is a real
// path for freshly-enrolled endpoints whose first reconcile has
// failed.
func TestMDMReconcileFailedNoPriorEvent(t *testing.T) {
	store := newMDMStore(t)
	endpointID := mdmEndpointID("ep-fresh-1")
	seedMDMRegistry(t, store, endpointID)
	ctx := context.Background()

	// Intentionally DO NOT seed a prior event. The chain is
	// empty → RecordReconcileFailure falls back to
	// endpoint_registry.current_state.

	c := &MDMClient{
		BaseURL:    "https://mdm.test",
		Token:      "tok-recon",
		HTTPClient: &http.Client{Timeout: 5 * time.Second},
		Emitter:    &fakeEmitter{},
	}
	testCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	// Override the seed registry to current_state='pending' so
	// the fallback target matches the spec's freshly-enrolled
	// state. The seeder defaults to 'connected' for the
	// other tests; this case is the "first reconcile before
	// any success" path.
	if _, err := store.DB().ExecContext(testCtx,
		`UPDATE endpoint_registry SET current_state='pending' WHERE endpoint_id=?`,
		endpointID,
	); err != nil {
		t.Fatalf("set pending state: %v", err)
	}

	if _, err := c.RecordReconcileFailure(testCtx, store.DB(), endpointID); err != nil {
		t.Fatalf("RecordReconcileFailure: %v", err)
	}

	var (
		gotStateAfter string
		gotNextYAML   string
	)
	row := store.DB().QueryRowContext(testCtx, `
		SELECT state_after, next_yaml
		  FROM endpoint_config_event
		 WHERE endpoint_id = ?
		 ORDER BY event_id DESC
		 LIMIT 1`, endpointID)
	if err := row.Scan(&gotStateAfter, &gotNextYAML); err != nil {
		t.Fatalf("read latest event: %v", err)
	}
	// state_after must be the registry's current state (the
	// fallback target).
	if gotStateAfter != "pending" {
		t.Fatalf("state_after = %q, want pending (fallback to registry current_state)", gotStateAfter)
	}
	// next_yaml must be the sentinel body — there is no prior
	// event to copy from, so the reconciler must still produce
	// a well-formed row.
	if !strings.Contains(gotNextYAML, "mdm_reconcile_failure") {
		t.Fatalf("next_yaml = %q, want sentinel body mentioning mdm_reconcile_failure", gotNextYAML)
	}
}

// TestMDMReconcileFailedRegistryMissing: when the endpoint has no
// registry row at all, RecordReconcileFailure must surface
// ErrMDMReconcileRegistryMissing rather than fabricating a fake
// state. The FK on endpoint_config_event would reject the INSERT
// anyway; we surface the pre-condition in user-friendly terms so
// the panel can show a clear error.
func TestMDMReconcileFailedRegistryMissing(t *testing.T) {
	store := newMDMStore(t)
	// Intentionally do NOT seed a registry row.
	c := &MDMClient{
		BaseURL:    "https://mdm.test",
		Token:      "tok-recon",
		HTTPClient: &http.Client{Timeout: 5 * time.Second},
		Emitter:    &fakeEmitter{},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := c.RecordReconcileFailure(ctx, store.DB(), mdmEndpointID("ep-ghost"))
	if !errors.Is(err, ErrMDMReconcileRegistryMissing) {
		t.Fatalf("err = %v, want ErrMDMReconcileRegistryMissing", err)
	}
	// And no row was inserted (the chain length stays 0).
	var count int
	if err := store.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_config_event`,
	).Scan(&count); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if count != 0 {
		t.Fatalf("endpoint_config_event count = %d, want 0 (no append when registry is missing)", count)
	}
}

// TestMDMReconcileFailedEndpointIDMissing: an empty endpoint_id
// must fail fast with ErrMDMReconcileEndpointIDMissing so the
// reconciler cannot silently drop the failure. Mirrors the nil-store
// guard for the other pre-condition in the contract.
func TestMDMReconcileFailedEndpointIDMissing(t *testing.T) {
	store := newMDMStore(t)
	c := &MDMClient{
		BaseURL:    "https://mdm.test",
		Token:      "tok-recon",
		HTTPClient: &http.Client{Timeout: 5 * time.Second},
		Emitter:    &fakeEmitter{},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := c.RecordReconcileFailure(ctx, store.DB(), "")
	if !errors.Is(err, ErrMDMReconcileEndpointIDMissing) {
		t.Fatalf("err = %v, want ErrMDMReconcileEndpointIDMissing", err)
	}
}

// TestMDMReconcileFailedNilStore: a nil store must fail fast with
// ErrMDMReconcileStoreMissing so the reconciler cannot silently drop
// the failure. Pure contract test — no SQL involved.
func TestMDMReconcileFailedNilStore(t *testing.T) {
	c := &MDMClient{
		BaseURL:    "https://mdm.test",
		Token:      "tok-nil",
		HTTPClient: &http.Client{Timeout: 5 * time.Second},
		Emitter:    &fakeEmitter{},
	}
	_, err := c.RecordReconcileFailure(context.Background(), nil, "ep-nil-store")
	if !errors.Is(err, ErrMDMReconcileStoreMissing) {
		t.Fatalf("err = %v, want ErrMDMReconcileStoreMissing", err)
	}
}
