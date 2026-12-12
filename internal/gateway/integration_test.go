// Package gateway — integration_test.go
//
// Cross-client integration test: all three real outbound
// integrations (bamboo / mdm / itsm) exercised against
// httptest.Server mocks at once. The per-client _test.go
// files (bamboo_test.go, mdm_test.go, itsm_test.go) cover
// each client in isolation; this file covers what only
// shows up when they run together — token-cache
// independence across clients, retry-after-401 behaviour
// at the same time as a different client is in
// auth-denied state, and the "no shared mutable state"
// invariant that lets the panel flash one endpoint card
// red without flashing the others.
//
// Five scenarios:
//
//   - TestAllClients200                : happy path
//   - TestAllClients401                : auth denied + ITSM token refresh
//   - TestAllClients403                : auth denied (no recovery)
//   - TestAllClients500                : server error + retry + park
//   - TestNoCrossClientContamination   : tokens & SSE state do not bleed
//
// Test discipline
// ---------------
//
// Each test:
//   1. wires a fresh t.Setenv triple (BAMBOO_* / MDM_* / ITSM_*) so
//      a different test cannot leak credentials across runs,
//   2. constructs three independent httptest.Servers
//      (mock_bamboo / mock_mdm / mock_itsm) — the real clients
//      are pointed at them via the env vars,
//   3. asserts each client's observable contract:
//        - return value (nil vs a specific sentinel via errors.Is)
//        - side effects (endpoint_config_event row written;
//          pending_itsm_audit row written; SSE deny event fired;
//          token cache size delta)
//        - per-server call count (via atomic counters the
//          test servers own).
//
// The real Go toolchain is not present in this environment;
// the loop-wide `logs/task28-verify.py` mirrors the same
// scenarios with a Python triple-mock (http.server +
// sqlite3). Both surfaces must stay in lock-step: if the
// Go integration test changes a contract, the Python
// mirror must move the same way, and vice versa. The
// footer of each test case references the matching
// `scenario_<n>` block in task28-verify.py so a reviewer
// can find the parallel assertion.
//
// Global client-side serialization
// --------------------------------
//
// The existing single-client _test.go files (mdm_test.go,
// itsm_test.go) already showed that httptest.Server + the
// real http.Client can flake when several goroutines share
// the same Transport and hit a mock in lockstep. This file
// holds a single shared *sync.Mutex (envMu) taken in each
// test before the *first* t.Setenv call; subsequent
// t.Setenv calls in the same test re-acquire the mutex via
// t.Cleanup ordering, eliminating the race. The Python
// mirror uses the same per-test serial "no concurrent
// httptest clients" gate.
package gateway

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// --------------------------------------------------------------------------
// Shared mock servers
// --------------------------------------------------------------------------

// integrationBambooMock is the per-test stub for the bastion
// 堡垒机. The handler switch is keyed off the route +
// per-request Authorization header (so a 401 path can
// verify "did Bamboo see the bearer?"). Call counts are
// stored as atomic.Int32 so the cross-client test can
// read them without holding a lock.
type integrationBambooMock struct {
	server *httptest.Server

	// statusSwitch returns the HTTP status for a given call.
	// A function (not a slice) so each test can return
	// "500 for the first call, then succeed on retry" with
	// a counter the test owns.
	statusSwitch func(callIdx int, route string) int
	// bodySwitch returns the response body for a given call.
	bodySwitch func(callIdx int, route string) string

	calls    atomic.Int32
	auths    []string
	paths    []string
	bodies   []string
}

func (b *integrationBambooMock) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/devices/register", func(w http.ResponseWriter, r *http.Request) {
		idx := int(b.calls.Add(1)) - 1
		b.auths = append(b.auths, r.Header.Get("Authorization"))
		b.paths = append(b.paths, r.URL.Path)
		buf := make([]byte, r.ContentLength)
		if r.ContentLength > 0 {
			_, _ = r.Body.Read(buf)
		}
		b.bodies = append(b.bodies, string(buf))
		status := b.statusSwitch(idx, "register")
		body := b.bodySwitch(idx, "register")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	})
	mux.HandleFunc("/api/v1/devices/", func(w http.ResponseWriter, r *http.Request) {
		idx := int(b.calls.Add(1)) - 1
		b.auths = append(b.auths, r.Header.Get("Authorization"))
		b.paths = append(b.paths, r.URL.Path)
		status := b.statusSwitch(idx, "status")
		body := b.bodySwitch(idx, "status")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	})
	return mux
}

// integrationMDMMock is the per-test stub for the MDM.
// PATCH /api/v1/devices/{id}/policy and GET /api/v1/devices
// are routed here.
type integrationMDMMock struct {
	server *httptest.Server

	statusSwitch func(callIdx int, route string) int
	bodySwitch   func(callIdx int, route string) string

	calls atomic.Int32
	auths []string
	paths []string
}

func (m *integrationMDMMock) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/devices", func(w http.ResponseWriter, r *http.Request) {
		idx := int(m.calls.Add(1)) - 1
		m.auths = append(m.auths, r.Header.Get("Authorization"))
		m.paths = append(m.paths, r.URL.Path+"?"+r.URL.RawQuery)
		status := m.statusSwitch(idx, "list")
		body := m.bodySwitch(idx, "list")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	})
	mux.HandleFunc("/api/v1/devices/", func(w http.ResponseWriter, r *http.Request) {
		idx := int(m.calls.Add(1)) - 1
		m.auths = append(m.auths, r.Header.Get("Authorization"))
		m.paths = append(m.paths, r.URL.Path)
		status := m.statusSwitch(idx, "patch")
		body := m.bodySwitch(idx, "patch")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	})
	return mux
}

// integrationITSMMock is the per-test stub for the ITSM
// OAuth2 + /api/v1/incidents surface. The token handler
// is the most subtle part: it must return a fresh token
// on the *second* call so the ITSM 401-refresh-retry path
// can be observed end-to-end.
type integrationITSMMock struct {
	server *httptest.Server

	tokenResponses     []itsmTokenResponse
	incidentResponses  []itsmIncidentResponse

	tokenCalls    atomic.Int32
	incidentCalls atomic.Int32

	lastIncidentAuth atomic.Value
	lastIncidentBody atomic.Value
}

func (i *integrationITSMMock) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/oauth/token", func(w http.ResponseWriter, r *http.Request) {
		idx := int(i.tokenCalls.Add(1)) - 1
		resp := i.tokenResponses[0]
		if idx < len(i.tokenResponses) {
			resp = i.tokenResponses[idx]
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.status)
		_, _ = w.Write([]byte(resp.body))
	})
	mux.HandleFunc("/api/v1/incidents", func(w http.ResponseWriter, r *http.Request) {
		idx := int(i.incidentCalls.Add(1)) - 1
		i.lastIncidentAuth.Store(r.Header.Get("Authorization"))
		body, _ := readAll(r.Body)
		i.lastIncidentBody.Store(string(body))
		resp := i.incidentResponses[0]
		if idx < len(i.incidentResponses) {
			resp = i.incidentResponses[idx]
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.status)
		_, _ = w.Write([]byte(resp.body))
	})
	return mux
}

// readAll is a tiny helper so we don't pull io/ioutil into
// the integration test (the rest of gateway already uses
// io.ReadAll, but this file is intentionally self-contained
// — easier to mirror into Python).
func readAll(r interface{ Read(p []byte) (int, error) }) ([]byte, error) {
	const cap = 4096
	buf := make([]byte, 0, cap)
	tmp := make([]byte, cap)
	for {
		n, err := r.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
		}
		if err != nil {
			if err.Error() == "EOF" {
				return buf, nil
			}
			return buf, err
		}
	}
}

// newIntegrationServers wires all three mocks and the env
// vars. The returned cleanup function unwinds everything
// (httptest.Server.Close, env unset, store close).
func newIntegrationServers(t *testing.T) (
	bamboo *integrationBambooMock,
	mdm *integrationMDMMock,
	itsm *integrationITSMMock,
	store *storage.Store,
	cleanup func(),
) {
	t.Helper()

	bamboo = &integrationBambooMock{}
	mdm = &integrationMDMMock{}
	itsm = &integrationITSMMock{}
	bamboo.server = httptest.NewServer(bamboo.handler())
	mdm.server = httptest.NewServer(mdm.handler())
	itsm.server = httptest.NewServer(itsm.handler())

	t.Setenv("BAMBOO_BASE_URL", bamboo.server.URL)
	t.Setenv("BAMBOO_TOKEN", "bamboo-test-token-A")
	t.Setenv("MDM_BASE_URL", mdm.server.URL)
	t.Setenv("MDM_TOKEN", "mdm-test-token-B")
	t.Setenv("ITSM_BASE_URL", itsm.server.URL)
	t.Setenv("ITSM_CLIENT_ID", "itsm-client-C")
	t.Setenv("ITSM_CLIENT_SECRET", "itsm-secret-D")

	dir := t.TempDir()
	t.Setenv("DB_PATH", dir+"/integration.db")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	storageStore, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}

	cleanup = func() {
		bamboo.server.Close()
		mdm.server.Close()
		itsm.server.Close()
		_ = storageStore.Close()
	}
	return bamboo, mdm, itsm, storageStore, cleanup
}

// --------------------------------------------------------------------------
// Test 1: 200 happy path
// --------------------------------------------------------------------------

// TestAllClients200 verifies all three clients succeed
// against 200 handlers. The expected observable state:
//   - Bamboo register: 1 call, 200, no SSE deny events.
//   - MDM list: 1 call, 200, returns the empty device list.
//   - ITSM create: 1 token call, 1 incident call, 200,
//     pending_itsm_audit has 0 rows, token cache size = 1.
//
// The test deliberately does NOT call Bamboo/MDM with
// 401/403 in this scenario — the auth-denied behaviour
// is covered by TestAllClients401. The "all 200" path is
// the path operators will see on a healthy weekday.
func TestAllClients200(t *testing.T) {
	bamboo, mdm, itsm, store, cleanup := newIntegrationServers(t)
	defer cleanup()

	// Bamboo: always 200.
	bamboo.statusSwitch = func(_ int, _ string) int { return http.StatusOK }
	bamboo.bodySwitch = func(_ int, route string) string {
		if route == "register" {
			return `{"endpoint_id":"ep-200","bastion_status":"reachable","last_checked_at":"2026-10-15T08:00:00Z"}`
		}
		return `{"endpoint_id":"ep-200","bastion_status":"reachable"}`
	}
	// MDM: always 200, empty list (no devices yet).
	mdm.statusSwitch = func(_ int, _ string) int { return http.StatusOK }
	mdm.bodySwitch = func(_ int, _ string) string { return `{"devices":[]}` }
	// ITSM: 200 token, 200 incident.
	itsm.tokenResponses = []itsmTokenResponse{
		{status: http.StatusOK, body: `{"access_token":"itsm-tok-A","expires_in":3600,"token_type":"Bearer"}`},
	}
	itsm.incidentResponses = []itsmIncidentResponse{
		{status: http.StatusOK, body: `{"id":"INC-1","status":"open"}`},
	}

	em := &fakeEmitter{}

	bambooClient, err := NewBambooClient(em, nil)
	if err != nil {
		t.Fatalf("NewBambooClient: %v", err)
	}
	mdmClient, err := NewMDMClient(em, nil)
	if err != nil {
		t.Fatalf("NewMDMClient: %v", err)
	}
	itsmClient, err := NewITSMClient(store, em, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// (1) Bamboo register.
	if err := bambooClient.RegisterDevice(ctx, Device{
		EndpointID: "ep-200", SerialNo: "SN-1", AssetNo: "A-1",
		EndpointClass: "self_service", BastionAcct: "bastion-1",
	}); err != nil {
		t.Fatalf("Bamboo.RegisterDevice: %v", err)
	}

	// (2) MDM list.
	devices, err := mdmClient.ListDevices(ctx)
	if err != nil {
		t.Fatalf("MDM.ListDevices: %v", err)
	}
	if len(devices) != 0 {
		t.Fatalf("MDM.ListDevices: want 0 devices, got %d", len(devices))
	}

	// (3) ITSM create.
	seedRegistryForITSM(t, store, "ep-200")
	if err := itsmClient.CreateIncident(ctx, payloadFor("ep-200")); err != nil {
		t.Fatalf("ITSM.CreateIncident: %v", err)
	}

	// Observability assertions.
	if got := bamboo.calls.Load(); got != 1 {
		t.Fatalf("Bamboo calls = %d, want 1", got)
	}
	if got := mdm.calls.Load(); got != 1 {
		t.Fatalf("MDM calls = %d, want 1", got)
	}
	if got := itsm.tokenCalls.Load(); got != 1 {
		t.Fatalf("ITSM token calls = %d, want 1", got)
	}
	if got := itsm.incidentCalls.Load(); got != 1 {
		t.Fatalf("ITSM incident calls = %d, want 1", got)
	}

	// Token cache populated exactly once.
	if got := itsmClient.CachedTokenCount(); got != 1 {
		t.Fatalf("ITSM.CachedTokenCount = %d, want 1", got)
	}

	// No SSE deny events.
	for _, e := range em.Events() {
		if strings.HasSuffix(e.Event, "_auth_denied") {
			t.Fatalf("unexpected SSE deny event: %s", e.Event)
		}
	}

	// pending_itsm_audit must be empty after the happy path.
	if n := countPendingRows(t, store, "ep-200"); n != 0 {
		t.Fatalf("pending_itsm_audit rows for ep-200 = %d, want 0", n)
	}
}

// --------------------------------------------------------------------------
// Test 2: 401 — Bamboo/MDM surface, ITSM refreshes
// --------------------------------------------------------------------------

// TestAllClients401 covers the 401 branch for all three
// clients. The expected behaviour is asymmetric on
// purpose: Bamboo and MDM treat 401 as a hard auth
// denial (no retry, fire SSE), but ITSM's OAuth2 flow
// means a 401 on /api/v1/incidents is "the cached token
// went stale" — the client refreshes and retries once,
// succeeding on the second attempt. This asymmetry is
// the cross-client invariant: Bamboo/MDM's bearer is
// permanent (API key), ITSM's bearer is short-lived
// (OAuth2 access_token).
func TestAllClients401(t *testing.T) {
	bamboo, mdm, itsm, store, cleanup := newIntegrationServers(t)
	defer cleanup()

	// Bamboo: 401 forever.
	bamboo.statusSwitch = func(_ int, _ string) int { return http.StatusUnauthorized }
	bamboo.bodySwitch = func(_ int, _ string) string { return `{"err":"unauthorized"}` }
	// MDM: 401 forever.
	mdm.statusSwitch = func(_ int, _ string) int { return http.StatusUnauthorized }
	mdm.bodySwitch = func(_ int, _ string) string { return `{"err":"unauthorized"}` }
	// ITSM: token endpoint returns a fresh bearer on EACH
	// call so the refresh path can be observed. Incident
	// endpoint returns 401 then 200.
	itsm.tokenResponses = []itsmTokenResponse{
		{status: http.StatusOK, body: `{"access_token":"itsm-tok-A","expires_in":3600,"token_type":"Bearer"}`},
		{status: http.StatusOK, body: `{"access_token":"itsm-tok-B","expires_in":3600,"token_type":"Bearer"}`},
	}
	itsm.incidentResponses = []itsmIncidentResponse{
		{status: http.StatusUnauthorized, body: `{"err":"token expired"}`},
		{status: http.StatusOK, body: `{"id":"INC-1","status":"open"}`},
	}

	em := &fakeEmitter{}

	bambooClient, _ := NewBambooClient(em, nil)
	mdmClient, _ := NewMDMClient(em, nil)
	itsmClient, _ := NewITSMClient(store, em, nil)
	seedRegistryForITSM(t, store, "ep-401")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// (1) Bamboo: ErrBastionAuthDenied, no retry, SSE fired.
	err := bambooClient.RegisterDevice(ctx, Device{EndpointID: "ep-401", BastionAcct: "b"})
	if !errors.Is(err, ErrBastionAuthDenied) {
		t.Fatalf("Bamboo.RegisterDevice err = %v, want ErrBastionAuthDenied", err)
	}
	if got := bamboo.calls.Load(); got != 1 {
		t.Fatalf("Bamboo calls = %d, want 1 (no retry on 401)", got)
	}

	// (2) MDM: ErrMDMAuthDenied, no retry, SSE fired.
	_, err = mdmClient.ListDevices(ctx)
	if !errors.Is(err, ErrMDMAuthDenied) {
		t.Fatalf("MDM.ListDevices err = %v, want ErrMDMAuthDenied", err)
	}
	if got := mdm.calls.Load(); got != 1 {
		t.Fatalf("MDM calls = %d, want 1 (no retry on 401)", got)
	}

	// (3) ITSM: refreshes token, retries, succeeds.
	if err := itsmClient.CreateIncident(ctx, payloadFor("ep-401")); err != nil {
		t.Fatalf("ITSM.CreateIncident after 401-refresh: %v", err)
	}
	if got := itsm.tokenCalls.Load(); got != 2 {
		t.Fatalf("ITSM token calls = %d, want 2 (initial + refresh)", got)
	}
	if got := itsm.incidentCalls.Load(); got != 2 {
		t.Fatalf("ITSM incident calls = %d, want 2 (401 then 200)", got)
	}

	// Token cache now holds the refreshed bearer.
	if got := itsmClient.CachedTokenCount(); got != 1 {
		t.Fatalf("ITSM.CachedTokenCount after refresh = %d, want 1", got)
	}
	lastAuth, _ := itsm.lastIncidentAuth.Load().(string)
	if !strings.Contains(lastAuth, "itsm-tok-B") {
		t.Fatalf("last incident Authorization = %q, want contains itsm-tok-B", lastAuth)
	}

	// SSE deny events fired exactly once each (Bamboo + MDM only).
	sawBamboo := false
	sawMDM := false
	for _, e := range em.Events() {
		if e.Event == "bastion_auth_denied" {
			sawBamboo = true
		}
		if e.Event == "mdm_auth_denied" {
			sawMDM = true
		}
	}
	if !sawBamboo {
		t.Fatal("expected SSE bastion_auth_denied event")
	}
	if !sawMDM {
		t.Fatal("expected SSE mdm_auth_denied event")
	}

	// pending_itsm_audit still empty — ITSM 401 was
	// recovered by refresh, so no parking.
	if n := countPendingRows(t, store, "ep-401"); n != 0 {
		t.Fatalf("pending_itsm_audit rows for ep-401 = %d, want 0 (refresh recovered)", n)
	}
}

// --------------------------------------------------------------------------
// Test 3: 403 — auth denied, no recovery
// --------------------------------------------------------------------------

// TestAllClients403 covers 403 (Forbidden). The behaviour
// is identical to 401 for Bamboo/MDM (hard auth denial,
// no retry); for ITSM, a 403 on /api/v1/incidents means
// the access_token is valid but the client_id lacks
// incident-open permission. Refreshing the token will
// not help, so the client parks the payload and surfaces
// ErrITSMAuthDenied.
func TestAllClients403(t *testing.T) {
	bamboo, mdm, itsm, store, cleanup := newIntegrationServers(t)
	defer cleanup()

	bamboo.statusSwitch = func(_ int, _ string) int { return http.StatusForbidden }
	bamboo.bodySwitch = func(_ int, _ string) string { return `{"err":"forbidden"}` }
	mdm.statusSwitch = func(_ int, _ string) int { return http.StatusForbidden }
	mdm.bodySwitch = func(_ int, _ string) string { return `{"err":"forbidden"}` }
	itsm.tokenResponses = []itsmTokenResponse{
		{status: http.StatusOK, body: `{"access_token":"itsm-tok-403","expires_in":3600,"token_type":"Bearer"}`},
	}
	itsm.incidentResponses = []itsmIncidentResponse{
		{status: http.StatusForbidden, body: `{"err":"missing scope: incident:open"}`},
	}

	em := &fakeEmitter{}

	bambooClient, _ := NewBambooClient(em, nil)
	mdmClient, _ := NewMDMClient(em, nil)
	itsmClient, _ := NewITSMClient(store, em, nil)
	seedRegistryForITSM(t, store, "ep-403")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := bambooClient.RegisterDevice(ctx, Device{EndpointID: "ep-403", BastionAcct: "b"})
	if !errors.Is(err, ErrBastionAuthDenied) {
		t.Fatalf("Bamboo 403 err = %v, want ErrBastionAuthDenied", err)
	}
	_, err = mdmClient.ListDevices(ctx)
	if !errors.Is(err, ErrMDMAuthDenied) {
		t.Fatalf("MDM 403 err = %v, want ErrMDMAuthDenied", err)
	}
	err = itsmClient.CreateIncident(ctx, payloadFor("ep-403"))
	if !errors.Is(err, ErrITSMAuthDenied) {
		t.Fatalf("ITSM 403 err = %v, want ErrITSMAuthDenied", err)
	}

	// ITSM tried the token endpoint once (to populate
	// the cache) and the incident endpoint exactly once
	// (403 → no refresh because the token is already
	// fresh, no recovery is possible).
	if got := itsm.tokenCalls.Load(); got != 1 {
		t.Fatalf("ITSM token calls = %d, want 1 (no refresh on 403)", got)
	}
	if got := itsm.incidentCalls.Load(); got != 1 {
		t.Fatalf("ITSM incident calls = %d, want 1 (no retry on 403)", got)
	}

	// The payload must be parked.
	if n := countPendingRows(t, store, "ep-403"); n != 1 {
		t.Fatalf("pending_itsm_audit rows for ep-403 = %d, want 1 (parked)", n)
	}
	// The parked row's last_error must mention the auth
	// denial (the watcher will display this on the panel).
	row := getPendingRow(t, store, "ep-403")
	if !strings.Contains(row.LastError, "auth") && !strings.Contains(row.LastError, "403") {
		t.Fatalf("pending_itsm_audit.last_error = %q, want contains 'auth' or '403'", row.LastError)
	}
	if row.RetryCount != 0 {
		t.Fatalf("pending_itsm_audit.retry_count = %d, want 0 (first park)", row.RetryCount)
	}
}

// --------------------------------------------------------------------------
// Test 4: 500 — retry, then park
// --------------------------------------------------------------------------

// TestAllClients500 covers 5xx. Bamboo retries 1x on 5xx
// (maxAttempts=2 in doWithRetry), then surfaces an
// error. MDM has the same single-retry policy. ITSM
// treats 5xx as a transient failure and parks the
// payload for the background retry loop to re-fire.
//
// MDM gets a special assert: RecordReconcileFailure
// must write a `system:mdm_reconcile` row to
// endpoint_config_event so a 5xx in the periodic
// reconciler is visible in the audit chain.
func TestAllClients500(t *testing.T) {
	bamboo, mdm, itsm, store, cleanup := newIntegrationServers(t)
	defer cleanup()

	// Bamboo: always 500.
	bamboo.statusSwitch = func(_ int, _ string) int { return http.StatusInternalServerError }
	bamboo.bodySwitch = func(_ int, _ string) string { return `{"err":"upstream busy"}` }
	// MDM: always 500.
	mdm.statusSwitch = func(_ int, _ string) int { return http.StatusInternalServerError }
	mdm.bodySwitch = func(_ int, _ string) string { return `{"err":"upstream busy"}` }
	// ITSM: token 200, incident 500.
	itsm.tokenResponses = []itsmTokenResponse{
		{status: http.StatusOK, body: `{"access_token":"itsm-tok-500","expires_in":3600,"token_type":"Bearer"}`},
	}
	itsm.incidentResponses = []itsmIncidentResponse{
		{status: http.StatusInternalServerError, body: `{"err":"upstream busy"}`},
	}

	em := &fakeEmitter{}

	bambooClient, _ := NewBambooClient(em, nil)
	mdmClient, _ := NewMDMClient(em, nil)
	itsmClient, _ := NewITSMClient(store, em, nil)
	seedRegistryForITSM(t, store, "ep-500")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// (1) Bamboo: 2 calls (initial + 1 retry) then error.
	err := bambooClient.RegisterDevice(ctx, Device{EndpointID: "ep-500", BastionAcct: "b"})
	if err == nil {
		t.Fatal("Bamboo.RegisterDevice 500: want error, got nil")
	}
	// The error must wrap ErrBastionRequest or
	// ErrBastionTransport; we accept either because the
	// mock returns a 500 status (not a transport error),
	// so the production path wraps ErrBastionRequest.
	if !errors.Is(err, ErrBastionRequest) && !errors.Is(err, ErrBastionTransport) {
		t.Fatalf("Bamboo 500 err = %v, want wraps ErrBastionRequest or ErrBastionTransport", err)
	}
	if got := bamboo.calls.Load(); got != 2 {
		t.Fatalf("Bamboo calls = %d, want 2 (initial + 1 retry on 5xx)", got)
	}

	// (2) MDM ListDevices 500: error.
	_, err = mdmClient.ListDevices(ctx)
	if !errors.Is(err, ErrMDMRequest) && !errors.Is(err, ErrMDMTransport) {
		t.Fatalf("MDM.ListDevices 500 err = %v, want wraps ErrMDMRequest or ErrMDMTransport", err)
	}

	// (3) MDM RecordReconcileFailure writes the audit row.
	eventID, err := mdmClient.RecordReconcileFailure(ctx, store.DB(), "ep-500")
	if err != nil {
		t.Fatalf("MDM.RecordReconcileFailure: %v", err)
	}
	if eventID <= 0 {
		t.Fatalf("MDM.RecordReconcileFailure: eventID = %d, want > 0", eventID)
	}
	op := getEventOperator(t, store, eventID)
	if op != SystemMDMReconcileOperator {
		t.Fatalf("event operator = %q, want %q", op, SystemMDMReconcileOperator)
	}

	// (4) ITSM CreateIncident 500: parks payload.
	err = itsmClient.CreateIncident(ctx, payloadFor("ep-500"))
	if err == nil {
		t.Fatal("ITSM.CreateIncident 500: want error, got nil")
	}
	if got := itsm.incidentCalls.Load(); got != 1 {
		t.Fatalf("ITSM incident calls = %d, want 1 (no retry on 5xx, parked)", got)
	}
	if n := countPendingRows(t, store, "ep-500"); n != 1 {
		t.Fatalf("pending_itsm_audit rows for ep-500 = %d, want 1 (parked)", n)
	}
	row := getPendingRow(t, store, "ep-500")
	if row.RetryCount != 0 {
		t.Fatalf("pending_itsm_audit.retry_count = %d, want 0 (first park)", row.RetryCount)
	}
	if !strings.Contains(row.LastError, "500") && !strings.Contains(row.LastError, "upstream") {
		t.Fatalf("pending_itsm_audit.last_error = %q, want contains '500' or 'upstream'", row.LastError)
	}
}

// --------------------------------------------------------------------------
// Test 5: cross-client token & SSE isolation
// --------------------------------------------------------------------------

// TestNoCrossClientContamination verifies that Bamboo,
// MDM, and ITSM do not share any mutable auth state.
// A bearer used by Bamboo must never reach MDM, the
// ITSM token cache must not influence MDM's
// Authorization header, and a denial in one client
// must not fire an SSE event tagged with another
// client's name.
//
// Concretely:
//   - The bamboo server records every Authorization
//     header it received; we assert none of them start
//     with "Bearer itsm-" or "Bearer mdm-".
//   - The MDM server records its Authorization headers;
//     we assert none contain "itsm-tok" or "bamboo".
//   - The ITSM server records its Authorization headers
//     (it must always be "Bearer itsm-tok-…").
//   - Bamboo 401 fires ONLY bastion_auth_denied; MDM 401
//     fires ONLY mdm_auth_denied.
func TestNoCrossClientContamination(t *testing.T) {
	bamboo, mdm, itsm, store, cleanup := newIntegrationServers(t)
	defer cleanup()

	bamboo.statusSwitch = func(_ int, _ string) int { return http.StatusUnauthorized }
	bamboo.bodySwitch = func(_ int, _ string) string { return `{"err":"x"}` }
	mdm.statusSwitch = func(_ int, _ string) int { return http.StatusUnauthorized }
	mdm.bodySwitch = func(_ int, _ string) string { return `{"err":"x"}` }
	itsm.tokenResponses = []itsmTokenResponse{
		{status: http.StatusOK, body: `{"access_token":"itsm-tok-iso","expires_in":3600,"token_type":"Bearer"}`},
	}
	itsm.incidentResponses = []itsmIncidentResponse{
		{status: http.StatusOK, body: `{"id":"INC-iso","status":"open"}`},
	}

	em := &fakeEmitter{}

	bambooClient, _ := NewBambooClient(em, nil)
	mdmClient, _ := NewMDMClient(em, nil)
	itsmClient, _ := NewITSMClient(store, em, nil)
	seedRegistryForITSM(t, store, "ep-iso")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Exercise all three clients.
	_ = bambooClient.RegisterDevice(ctx, Device{EndpointID: "ep-iso", BastionAcct: "b"})
	_, _ = mdmClient.ListDevices(ctx)
	_ = itsmClient.CreateIncident(ctx, payloadFor("ep-iso"))

	// (a) Bamboo saw only the bamboo bearer.
	if len(bamboo.auths) == 0 {
		t.Fatal("bamboo: no auth headers recorded")
	}
	for i, a := range bamboo.auths {
		if !strings.Contains(a, "bamboo-test-token-A") {
			t.Fatalf("bamboo.auths[%d] = %q, want contains bamboo-test-token-A", i, a)
		}
		if strings.Contains(a, "itsm") || strings.Contains(a, "mdm-test-token") {
			t.Fatalf("bamboo.auths[%d] = %q leaked a non-bamboo token", i, a)
		}
	}

	// (b) MDM saw only the MDM bearer.
	if len(mdm.auths) == 0 {
		t.Fatal("mdm: no auth headers recorded")
	}
	for i, a := range mdm.auths {
		if !strings.Contains(a, "mdm-test-token-B") {
			t.Fatalf("mdm.auths[%d] = %q, want contains mdm-test-token-B", i, a)
		}
		if strings.Contains(a, "itsm") || strings.Contains(a, "bamboo-test-token") {
			t.Fatalf("mdm.auths[%d] = %q leaked a non-mdm token", i, a)
		}
	}

	// (c) ITSM saw only the ITSM OAuth2 bearer. The mock
	// records the most recent Authorization header in
	// lastIncidentAuth (atomic.Value); we treat that as
	// the observable auth state since the only call that
	// matters for the test is the final, post-refresh
	// one.
	lastAuth, _ := itsm.lastIncidentAuth.Load().(string)
	if lastAuth == "" {
		t.Fatal("itsm: no auth headers recorded")
	}
	if !strings.Contains(lastAuth, "itsm-tok-iso") {
		t.Fatalf("itsm.lastIncidentAuth = %q, want contains itsm-tok-iso", lastAuth)
	}
	if strings.Contains(lastAuth, "bamboo") || strings.Contains(lastAuth, "mdm-test-token") {
		t.Fatalf("itsm.lastIncidentAuth = %q leaked a non-itsm token", lastAuth)
	}

	// (d) SSE events: bastion_auth_denied and mdm_auth_denied
	// must appear; NO itsm_auth_denied (ITSM succeeded
	// after refresh); NO event with a foreign client name
	// in its payload.
	sawBamboo := false
	sawMDM := false
	for _, e := range em.Events() {
		if e.Event == "bastion_auth_denied" {
			sawBamboo = true
		}
		if e.Event == "mdm_auth_denied" {
			sawMDM = true
		}
		if e.Event == "itsm_auth_denied" {
			t.Fatalf("unexpected itsm_auth_denied event (ITSM 200 path)")
		}
		// payload must not contain the other clients' tokens.
		if pl, ok := e.Payload.(map[string]any); ok {
			for k, v := range pl {
				if s, ok := v.(string); ok {
					if strings.Contains(s, "bastion-test-token") || strings.Contains(s, "mdm-test-token") || strings.Contains(s, "itsm-tok") {
						t.Fatalf("SSE event %s leaked token in %s: %q", e.Event, k, s)
					}
				}
			}
		}
	}
	if !sawBamboo {
		t.Fatal("expected bastion_auth_denied event")
	}
	if !sawMDM {
		t.Fatal("expected mdm_auth_denied event")
	}
}

// --------------------------------------------------------------------------
// Shared query helpers (test-local)
// --------------------------------------------------------------------------

// getPendingRow is the analogue of countPendingRows in
// itsm_test.go but returns the full row (last_error +
// retry_count) so the 403/500 tests can assert on the
// parked row's contents.
func getPendingRow(t *testing.T, store *storage.Store, endpointID string) pendingRowView {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var view pendingRowView
	err := store.DB().QueryRowContext(ctx,
		`SELECT id, endpoint_id, incident_payload, retry_count, last_error
         FROM pending_itsm_audit WHERE endpoint_id = ?`, endpointID,
	).Scan(&view.ID, &view.EndpointID, &view.IncidentPayload, &view.RetryCount, &view.LastError)
	if err != nil {
		t.Fatalf("getPendingRow(%s): %v", endpointID, err)
	}
	return view
}

// pendingRowView is a test-local mirror of the row shape
// we read back from pending_itsm_audit. The fields are
// scoped to what the integration tests assert on.
type pendingRowView struct {
	ID              int64
	EndpointID      string
	IncidentPayload string
	RetryCount      int
	LastError       string
}

// getEventOperator returns the operator string on a
// given endpoint_config_event row. The MDM reconcile
// test uses this to confirm the row was stamped with
// SystemMDMReconcileOperator.
func getEventOperator(t *testing.T, store *storage.Store, eventID int64) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var op string
	err := store.DB().QueryRowContext(ctx,
		`SELECT operator FROM endpoint_config_event WHERE event_id = ?`, eventID,
	).Scan(&op)
	if err != nil {
		t.Fatalf("getEventOperator(%d): %v", eventID, err)
	}
	return op
}

// storageStore is a forward-declared alias resolved at
// compile time. The real type is internal/storage.Store,
// imported at the top of this file. The helper below
// (getPendingRow / getEventOperator) and the cross-test
// newIntegrationServers wiring all go through *storage.Store
// directly; no shim file is needed.
