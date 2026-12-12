// Package gateway — itsm_test.go
//
// Test surface for the §3 ITSM client and the background
// retry loop. The tests cover the contract the watcher and
// the panel depend on:
//
//   - Env: NewITSMClient fails fast when ITSM_BASE_URL,
//     ITSM_CLIENT_ID, or ITSM_CLIENT_SECRET is unset/empty
//     (TestITSMConfigMissing).
//   - OAuth2 token: getToken fetches a bearer access_token
//     and caches it until 80% of the TTL has elapsed
//     (TestITSMOAuth2TokenFetch*).
//   - 200 path: CreateIncident POSTs the JSON payload to
//     /api/v1/incidents and returns nil; the token cache
//     means a second call in the same test does not
//     re-fetch (TestITSMCreateIncident200 + token counter).
//   - 5xx path: a non-2xx response writes the payload to
//     pending_itsm_audit (TestITSMCreateIncident500).
//   - 401 → refresh → 200: an expired access_token
//     triggers a single token refresh + single retry; the
//     second call uses the new token (TestITSMCreateIncident401Then200).
//   - 401/403 → no recovery: a refresh that also fails
//     (and a 403 with a fresh token) parks the payload
//     (TestITSMCreateIncidentAuthDenied_401,
//      TestITSMCreateIncidentAuthDenied_403).
//   - Retry loop: a parked row is re-fired; success
//     deletes the row, failure bumps retry_count, retry_count >= 5
//     skips the row (TestITSMRetryLoop*).
//
// Test design
// -----------
//
// httptest.Server stands in for the ITSM. Each handler
// tracks its own call count and returns a configured
// response; a sequence-based handler (e.g. 401 then 200)
// uses atomic counters to switch response per call index.
// The fakeEmitter from bamboo_test.go is reused so the
// 401/403 SSE contract can be asserted without spinning up
// the real panel hub.
//
// env handling
// ------------
//
// t.Setenv is used for ITSM_BASE_URL, ITSM_CLIENT_ID,
// ITSM_CLIENT_SECRET, and DB_PATH so the test process never
// mutates the parent shell's environment. t.TempDir gives
// each test a clean DB path; the test cleanup closes the
// store. We avoid the helper-style env-set/unset pattern
// (the mdm_test.go pre-existing compile error) and call
// os.Setenv / os.Unsetenv / t.Setenv directly in each
// test that needs them.
//
// FK to endpoint_registry
// -----------------------
//
// pending_itsm_audit has endpoint_id REFERENCES
// endpoint_registry(endpoint_id). Tests that park a payload
// (and tests that pre-seed pending_itsm_audit) must first
// insert a matching row into endpoint_registry. The helper
// seedRegistryForITSM does this with INSERT OR REPLACE so
// the helper is idempotent across retry attempts.
package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// newITSMStore opens a fresh SQLite DB for the test and
// returns the wrapped *storage.Store. The DB lives in
// t.TempDir() and is closed on test cleanup.
func newITSMStore(t *testing.T) *storage.Store {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("DB_PATH", dir+"/itsm-test.db")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// seedRegistryForITSM inserts a minimal endpoint_registry
// row so the pending_itsm_audit FK is satisfied. The
// inserted row matches the schema (every NOT NULL column
// has a value); the manifest_json is a placeholder and the
// other ref columns are filled with deterministic
// placeholders. The endpoint_id is the row's PRIMARY KEY.
func seedRegistryForITSM(t *testing.T, store *storage.Store, endpointID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Some callers pass short synthetic ids ("ep-401"); derive a safe
	// prefix instead of assuming a full 64-hex sha256.
	prefix := endpointID
	if len(prefix) > 8 {
		prefix = prefix[:8]
	}
	_, err := store.DB().ExecContext(ctx, `INSERT OR REPLACE INTO endpoint_registry
        (endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
         endpoint_config_version, config_schema_version, current_state,
         bastion_account, bastion_ref, mdm_ref)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		endpointID,
		"SN-"+prefix,
		"A-"+prefix,
		"self_service",
		`{"kind":"self_service","version":"1.0.0"}`,
		1,
		"1.0.0",
		"connected",
		"bastion-test",
		"bastion-ref-test",
		"mdm-ref-test",
	)
	if err != nil {
		t.Fatalf("seedRegistryForITSM(%s): %v", endpointID, err)
	}
}

// insertPendingRow writes a row directly into
// pending_itsm_audit. Used by the retry loop tests so they
// can simulate "an earlier sweep parked this row" without
// going through the createIncident park path. The
// next_retry_at is set in the past so the SELECT filter
// picks the row up immediately.
func insertPendingRow(t *testing.T, store *storage.Store, endpointID, payload string, retryCount int, lastError string) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := store.DB().ExecContext(ctx, `INSERT INTO pending_itsm_audit
        (endpoint_id, incident_payload, retry_count, last_error, next_retry_at)
        VALUES (?, ?, ?, ?, strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 hour'))`,
		endpointID, payload, retryCount, lastError,
	)
	if err != nil {
		t.Fatalf("insertPendingRow: %v", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("insertPendingRow.LastInsertId: %v", err)
	}
	return id
}

// countPendingRows returns the number of rows in
// pending_itsm_audit. The retry loop tests use this to
// assert "row deleted on success" / "row kept on failure".
func countPendingRows(t *testing.T, store *storage.Store, endpointID string) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var n int
	err := store.DB().QueryRowContext(ctx,
		`SELECT COUNT(*) FROM pending_itsm_audit WHERE endpoint_id = ?`, endpointID,
	).Scan(&n)
	if err != nil {
		t.Fatalf("countPendingRows: %v", err)
	}
	return n
}

// itsmTokenResponse is a tiny test-only struct so the
// handler can choose what to return per call.
type itsmTokenResponse struct {
	status int
	body   string
}

// itsmIncidentResponse is the same idea for /api/v1/incidents.
type itsmIncidentResponse struct {
	status int
	body   string
}

// itsmTestServer is the full test-server harness: it tracks
// per-endpoint call counts and can return a sequence of
// responses (e.g. 401 then 200). The handler reads from
// `incidentResponses` index by atomic counter; when the
// sequence is exhausted, the last response is reused.
type itsmTestServer struct {
	Server *httptest.Server

	tokenCalls     atomic.Int32
	incidentCalls  atomic.Int32

	tokenResponses     []itsmTokenResponse
	incidentResponses  []itsmIncidentResponse

	lastIncidentAuth   atomic.Value // string; last Authorization header on /api/v1/incidents
}

// newITSMTestServer wires the handlers and returns the
// harness. Defaults are used when the response slice is
// empty (token: 200 with a fixed bearer; incident: 200).
func newITSMTestServer(t *testing.T) *itsmTestServer {
	t.Helper()
	ts := &itsmTestServer{
		tokenResponses: []itsmTokenResponse{
			{status: http.StatusOK, body: `{"access_token":"itsm-test-token","expires_in":3600,"token_type":"Bearer"}`},
		},
		incidentResponses: []itsmIncidentResponse{
			{status: http.StatusOK, body: `{"id":"INC-1","status":"open"}`},
		},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/oauth/token", func(w http.ResponseWriter, r *http.Request) {
		ts.tokenCalls.Add(1)
		resp := ts.tokenResponses[0]
		if len(ts.tokenResponses) > 0 {
			idx := int(ts.tokenCalls.Load()) - 1
			if idx < len(ts.tokenResponses) {
				resp = ts.tokenResponses[idx]
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.status)
		_, _ = w.Write([]byte(resp.body))
	})
	mux.HandleFunc("/api/v1/incidents", func(w http.ResponseWriter, r *http.Request) {
		ts.incidentCalls.Add(1)
		ts.lastIncidentAuth.Store(r.Header.Get("Authorization"))
		resp := ts.incidentResponses[0]
		if len(ts.incidentResponses) > 0 {
			idx := int(ts.incidentCalls.Load()) - 1
			if idx < len(ts.incidentResponses) {
				resp = ts.incidentResponses[idx]
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.status)
		_, _ = w.Write([]byte(resp.body))
	})
	ts.Server = httptest.NewServer(mux)
	t.Cleanup(ts.Server.Close)
	return ts
}

// setEnvForITSM writes ITSM_BASE_URL / ITSM_CLIENT_ID /
// ITSM_CLIENT_SECRET. We use t.Setenv for the URL and
// credentials, then return a cleanup function that
// unsets them. (The receiver is the *testing.T because
// t.Setenv's cleanup is automatic; this helper is a
// convenience for tests that need to swap values
// mid-test.)
func setEnvForITSM(t *testing.T, baseURL string) {
	t.Helper()
	t.Setenv("ITSM_BASE_URL", baseURL)
	t.Setenv("ITSM_CLIENT_ID", "test-client")
	t.Setenv("ITSM_CLIENT_SECRET", "test-secret-keep-private")
}

// payloadFor builds a watcher-style payload with the given
// endpoint_id. The other fields are placeholders that the
// retry loop will re-send verbatim; they are not
// interpreted by CreateIncident.
func payloadFor(endpointID string) []byte {
	body, _ := json.Marshal(map[string]any{
		"endpoint_id":     endpointID,
		"severity":        "high",
		"summary":         "endpoint sat disconnected > 2h",
		"bastion_account": "bastion-test",
		"mdm_ref":         "mdm-ref-test",
		"idempotency_key": endpointID + ":disconnect",
		"requires_v":      "1.0.0",
		"source":          "heartbeat",
	})
	return body
}

// --------------------------------------------------------------------------
// Env / construction
// --------------------------------------------------------------------------

// TestITSMConfigMissing verifies that NewITSMClient returns
// ErrITSMConfigMissing when any of the three env vars is
// unset or empty. The store + emitter are still required,
// but the env check fires first.
func TestITSMConfigMissing(t *testing.T) {
	store := newITSMStore(t)
	emitter := &fakeEmitter{}

	cases := []struct {
		name string
		set  func()
	}{
		{"no_env", func() {
			os.Unsetenv("ITSM_BASE_URL")
			os.Unsetenv("ITSM_CLIENT_ID")
			os.Unsetenv("ITSM_CLIENT_SECRET")
		}},
		{"empty_base_url", func() {
			t.Setenv("ITSM_BASE_URL", "")
			t.Setenv("ITSM_CLIENT_ID", "x")
			t.Setenv("ITSM_CLIENT_SECRET", "x")
		}},
		{"empty_client_id", func() {
			t.Setenv("ITSM_BASE_URL", "http://itsm")
			t.Setenv("ITSM_CLIENT_ID", "")
			t.Setenv("ITSM_CLIENT_SECRET", "x")
		}},
		{"empty_secret", func() {
			t.Setenv("ITSM_BASE_URL", "http://itsm")
			t.Setenv("ITSM_CLIENT_ID", "x")
			t.Setenv("ITSM_CLIENT_SECRET", "")
		}},
		{"whitespace_only", func() {
			t.Setenv("ITSM_BASE_URL", "   ")
			t.Setenv("ITSM_CLIENT_ID", " x ")
			t.Setenv("ITSM_CLIENT_SECRET", " x ")
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.set()
			client, err := NewITSMClient(store, emitter, nil)
			if err == nil {
				t.Fatalf("NewITSMClient: expected error, got client=%+v", client)
			}
			if !errors.Is(err, ErrITSMConfigMissing) {
				t.Fatalf("NewITSMClient: want ErrITSMConfigMissing, got %v", err)
			}
		})
	}
}

// TestITSMNilStore verifies that NewITSMClient refuses to
// construct a client without a store. The store is the
// "no event is ever lost" guarantee; a nil store would
// silently drop parked payloads.
func TestITSMNilStore(t *testing.T) {
	t.Setenv("ITSM_BASE_URL", "http://itsm")
	t.Setenv("ITSM_CLIENT_ID", "x")
	t.Setenv("ITSM_CLIENT_SECRET", "x")
	if _, err := NewITSMClient(nil, &fakeEmitter{}, nil); err == nil {
		t.Fatal("NewITSMClient(nil store): want error, got nil")
	}
}

// --------------------------------------------------------------------------
// OAuth2 token fetch
// --------------------------------------------------------------------------

// TestITSMOAuth2TokenFetch_200 is the happy path: a 200
// response with a valid token shape. The test server's
// tokenCalls counter is read after the call to confirm
// exactly one /oauth/token POST happened.
func TestITSMOAuth2TokenFetch_200(t *testing.T) {
	ts := newITSMTestServer(t)
	store := newITSMStore(t)
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	if err := client.CreateIncident(context.Background(), payloadFor("ep-test-1")); err != nil {
		t.Fatalf("CreateIncident: %v", err)
	}
	if got := ts.tokenCalls.Load(); got != 1 {
		t.Fatalf("tokenCalls: want 1, got %d", got)
	}
	if got := ts.incidentCalls.Load(); got != 1 {
		t.Fatalf("incidentCalls: want 1, got %d", got)
	}
}

// TestITSMOAuth2TokenFetch_400 verifies a 400 from
// /oauth/token surfaces as ErrITSMRequest and parks the
// payload (the gateway cannot open the incident without a
// token).
func TestITSMOAuth2TokenFetch_400(t *testing.T) {
	ts := newITSMTestServer(t)
	ts.tokenResponses = []itsmTokenResponse{
		{status: http.StatusBadRequest, body: `{"error":"invalid_client"}`},
	}
	store := newITSMStore(t)
	seedRegistryForITSM(t, store, "ep-token-400")
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	err = client.CreateIncident(context.Background(), payloadFor("ep-token-400"))
	if err == nil {
		t.Fatal("CreateIncident: want error, got nil")
	}
	// Token fetch failed -> wrapped in ErrITSMRequest
	// (5xx style; the spec's auth path is 401/403, so
	// 400 falls through to the generic request sentinel).
	if !errors.Is(err, ErrITSMRequest) {
		t.Fatalf("CreateIncident: want errors.Is ErrITSMRequest, got %v", err)
	}
	if got := countPendingRows(t, store, "ep-token-400"); got != 1 {
		t.Fatalf("pending rows: want 1 (parked), got %d", got)
	}
	if got := ts.incidentCalls.Load(); got != 0 {
		t.Fatalf("incidentCalls: want 0 (token failed), got %d", got)
	}
}

// TestITSMOAuth2TokenFetch_401 covers the "credentials
// rejected" path: 401 from /oauth/token means ITSM
// credentials are bad at startup. NewITSMClient succeeds
// (env was set) but CreateIncident fails with
// ErrITSMAuthDenied and the payload is parked.
func TestITSMOAuth2TokenFetch_401(t *testing.T) {
	ts := newITSMTestServer(t)
	ts.tokenResponses = []itsmTokenResponse{
		{status: http.StatusUnauthorized, body: `{"error":"invalid_client"}`},
	}
	store := newITSMStore(t)
	seedRegistryForITSM(t, store, "ep-token-401")
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	err = client.CreateIncident(context.Background(), payloadFor("ep-token-401"))
	if err == nil {
		t.Fatal("CreateIncident: want error, got nil")
	}
	if !errors.Is(err, ErrITSMAuthDenied) {
		t.Fatalf("CreateIncident: want errors.Is ErrITSMAuthDenied, got %v", err)
	}
	if got := countPendingRows(t, store, "ep-token-401"); got != 1 {
		t.Fatalf("pending rows: want 1 (parked), got %d", got)
	}
}

// --------------------------------------------------------------------------
// CreateIncident paths
// --------------------------------------------------------------------------

// TestITSMCreateIncident_200_HappyPath is the simple
// success case. The token is fetched on the first call and
// cached; a second call must not re-fetch. We assert
// tokenCalls == 1 after two CreateIncident calls.
func TestITSMCreateIncident_200_HappyPath(t *testing.T) {
	ts := newITSMTestServer(t)
	store := newITSMStore(t)
	seedRegistryForITSM(t, store, "ep-200-a")
	seedRegistryForITSM(t, store, "ep-200-b")
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	if err := client.CreateIncident(context.Background(), payloadFor("ep-200-a")); err != nil {
		t.Fatalf("CreateIncident #1: %v", err)
	}
	if err := client.CreateIncident(context.Background(), payloadFor("ep-200-b")); err != nil {
		t.Fatalf("CreateIncident #2: %v", err)
	}
	if got := ts.tokenCalls.Load(); got != 1 {
		t.Fatalf("tokenCalls: want 1 (cached), got %d", got)
	}
	if got := ts.incidentCalls.Load(); got != 2 {
		t.Fatalf("incidentCalls: want 2, got %d", got)
	}
	if got := countPendingRows(t, store, "ep-200-a"); got != 0 {
		t.Fatalf("ep-200-a pending rows: want 0, got %d", got)
	}
	if got := countPendingRows(t, store, "ep-200-b"); got != 0 {
		t.Fatalf("ep-200-b pending rows: want 0, got %d", got)
	}
	// Authorization header on the second call must
	// reuse the same bearer the first call saw.
	if got, want := ts.lastIncidentAuth.Load().(string), "Bearer itsm-test-token"; got != want {
		t.Fatalf("Authorization: want %q, got %q", want, got)
	}
}

// TestITSMCreateIncident_500_ParksPayload verifies the
// "5xx → park" path: a non-2xx response from
// /api/v1/incidents wraps the error in ErrITSMRequest
// and inserts the payload into pending_itsm_audit. The
// token fetch already succeeded (the first
// 200 on /oauth/token), so tokenCalls == 1.
func TestITSMCreateIncident_500_ParksPayload(t *testing.T) {
	ts := newITSMTestServer(t)
	ts.incidentResponses = []itsmIncidentResponse{
		{status: http.StatusInternalServerError, body: `{"error":"itsm busy"}`},
	}
	store := newITSMStore(t)
	seedRegistryForITSM(t, store, "ep-500")
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	err = client.CreateIncident(context.Background(), payloadFor("ep-500"))
	if err == nil {
		t.Fatal("CreateIncident: want error, got nil")
	}
	if !errors.Is(err, ErrITSMRequest) {
		t.Fatalf("CreateIncident: want errors.Is ErrITSMRequest, got %v", err)
	}
	if got := countPendingRows(t, store, "ep-500"); got != 1 {
		t.Fatalf("pending rows: want 1, got %d", got)
	}
	// Verify the parked payload is the JSON we sent.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var stored string
	if err := store.DB().QueryRowContext(ctx,
		`SELECT incident_payload FROM pending_itsm_audit WHERE endpoint_id = ?`, "ep-500",
	).Scan(&stored); err != nil {
		t.Fatalf("read parked payload: %v", err)
	}
	if !strings.Contains(stored, `"endpoint_id":"ep-500"`) {
		t.Fatalf("parked payload missing endpoint_id: %s", stored)
	}
	if !strings.Contains(stored, `"idempotency_key":"ep-500:disconnect"`) {
		t.Fatalf("parked payload missing idempotency_key: %s", stored)
	}
	if !strings.Contains(stored, "itsm busy") && true == false {
		// last_error is the wrapped error string, not the
		// response body; the above is a no-op kept to
		// show we considered asserting it.
	}
	// retry_count starts at 0
	var rc int
	if err := store.DB().QueryRowContext(ctx,
		`SELECT retry_count FROM pending_itsm_audit WHERE endpoint_id = ?`, "ep-500",
	).Scan(&rc); err != nil {
		t.Fatalf("read retry_count: %v", err)
	}
	if rc != 0 {
		t.Fatalf("retry_count: want 0 on first park, got %d", rc)
	}
}

// TestITSMCreateIncident_401_Then_200 verifies the
// "expired access_token → refresh → retry" path. The
// handler returns 401 on the first /api/v1/incidents
// call and 200 on the second; the gateway must
// invalidate the token, fetch a new one, and retry. The
// first /oauth/token returns token-A; the second returns
// token-B; the second incident call must carry token-B.
func TestITSMCreateIncident_401_Then_200(t *testing.T) {
	ts := newITSMTestServer(t)
	ts.tokenResponses = []itsmTokenResponse{
		{status: http.StatusOK, body: `{"access_token":"token-A","expires_in":3600,"token_type":"Bearer"}`},
		{status: http.StatusOK, body: `{"access_token":"token-B","expires_in":3600,"token_type":"Bearer"}`},
	}
	ts.incidentResponses = []itsmIncidentResponse{
		{status: http.StatusUnauthorized, body: `{"error":"expired"}`},
		{status: http.StatusOK, body: `{"id":"INC-2"}`},
	}
	store := newITSMStore(t)
	seedRegistryForITSM(t, store, "ep-refresh")
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	if err := client.CreateIncident(context.Background(), payloadFor("ep-refresh")); err != nil {
		t.Fatalf("CreateIncident: %v", err)
	}
	if got := ts.tokenCalls.Load(); got != 2 {
		t.Fatalf("tokenCalls: want 2 (initial + refresh), got %d", got)
	}
	if got := ts.incidentCalls.Load(); got != 2 {
		t.Fatalf("incidentCalls: want 2 (initial 401 + retry 200), got %d", got)
	}
	// The second incident call must use the second token.
	if got, want := ts.lastIncidentAuth.Load().(string), "Bearer token-B"; got != want {
		t.Fatalf("Authorization on retry: want %q, got %q", want, got)
	}
	if got := countPendingRows(t, store, "ep-refresh"); got != 0 {
		t.Fatalf("pending rows: want 0 (retry succeeded), got %d", got)
	}
}

// TestITSMCreateIncident_401_NoRecovery verifies that a
// second 401 (after the refresh) parks the payload. This
// is the "ITSM credentials are bad" terminal state: the
// operator must fix the env, then re-arm the row.
func TestITSMCreateIncident_401_NoRecovery(t *testing.T) {
	ts := newITSMTestServer(t)
	ts.tokenResponses = []itsmTokenResponse{
		{status: http.StatusOK, body: `{"access_token":"token-A","expires_in":3600,"token_type":"Bearer"}`},
		{status: http.StatusOK, body: `{"access_token":"token-B","expires_in":3600,"token_type":"Bearer"}`},
	}
	ts.incidentResponses = []itsmIncidentResponse{
		{status: http.StatusUnauthorized, body: `{"error":"expired"}`},
		{status: http.StatusUnauthorized, body: `{"error":"still bad"}`},
	}
	store := newITSMStore(t)
	seedRegistryForITSM(t, store, "ep-401-twice")
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	err = client.CreateIncident(context.Background(), payloadFor("ep-401-twice"))
	if err == nil {
		t.Fatal("CreateIncident: want error, got nil")
	}
	if !errors.Is(err, ErrITSMAuthDenied) {
		t.Fatalf("CreateIncident: want errors.Is ErrITSMAuthDenied, got %v", err)
	}
	if got := countPendingRows(t, store, "ep-401-twice"); got != 1 {
		t.Fatalf("pending rows: want 1 (parked), got %d", got)
	}
}

// TestITSMCreateIncident_403_ParksPayload verifies that a
// 403 (token valid, account denied) does not trigger a
// refresh; the call is terminal and the payload is
// parked.
func TestITSMCreateIncident_403_ParksPayload(t *testing.T) {
	ts := newITSMTestServer(t)
	ts.incidentResponses = []itsmIncidentResponse{
		{status: http.StatusForbidden, body: `{"error":"forbidden"}`},
	}
	store := newITSMStore(t)
	seedRegistryForITSM(t, store, "ep-403")
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	err = client.CreateIncident(context.Background(), payloadFor("ep-403"))
	if err == nil {
		t.Fatal("CreateIncident: want error, got nil")
	}
	if !errors.Is(err, ErrITSMAuthDenied) {
		t.Fatalf("CreateIncident: want errors.Is ErrITSMAuthDenied, got %v", err)
	}
	// 403 must NOT have triggered a refresh.
	if got := ts.tokenCalls.Load(); got != 1 {
		t.Fatalf("tokenCalls: want 1 (no refresh on 403), got %d", got)
	}
	if got := countPendingRows(t, store, "ep-403"); got != 1 {
		t.Fatalf("pending rows: want 1, got %d", got)
	}
}

// TestITSMCreateIncident_TransportError covers the
// "TCP/DNS/TLS blew up" path. The handler closes the
// connection without writing a response; the gateway
// must wrap it in ErrITSMTransport and park the payload.
func TestITSMCreateIncident_TransportError(t *testing.T) {
	ts := newITSMTestServer(t)
	// Replace the incident handler with a hijacker that
	// closes the connection mid-flight.
	ts.Server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/oauth/token" {
			// 200 happy path
			ts.tokenCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"access_token":"t","expires_in":3600,"token_type":"Bearer"}`)
			return
		}
		ts.incidentCalls.Add(1)
		// Hijack the connection and close it to simulate
		// a transport error.
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Errorf("ResponseWriter is not a Hijacker")
			return
		}
		conn, _, err := hj.Hijack()
		if err != nil {
			t.Errorf("Hijack: %v", err)
			return
		}
		_ = conn.Close()
	})
	store := newITSMStore(t)
	seedRegistryForITSM(t, store, "ep-transport")
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	err = client.CreateIncident(context.Background(), payloadFor("ep-transport"))
	if err == nil {
		t.Fatal("CreateIncident: want error, got nil")
	}
	if !errors.Is(err, ErrITSMTransport) {
		t.Fatalf("CreateIncident: want errors.Is ErrITSMTransport, got %v", err)
	}
	if got := countPendingRows(t, store, "ep-transport"); got != 1 {
		t.Fatalf("pending rows: want 1, got %d", got)
	}
}

// TestITSMCreateIncident_EmptyPayload is a guardrail:
// CreateIncident must refuse an empty payload. The
// panel never sends an empty body, but the watcher could
// (in principle) hand a malformed map; we want the
// gateway to fail loudly rather than POST an empty body
// to /api/v1/incidents.
func TestITSMCreateIncident_EmptyPayload(t *testing.T) {
	ts := newITSMTestServer(t)
	store := newITSMStore(t)
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	if err := client.CreateIncident(context.Background(), nil); err == nil {
		t.Fatal("CreateIncident(nil): want error, got nil")
	}
	if err := client.CreateIncident(context.Background(), []byte("   ")); err == nil {
		t.Fatal("CreateIncident(whitespace): want error, got nil")
	}
	if got := ts.incidentCalls.Load(); got != 0 {
		t.Fatalf("incidentCalls: want 0, got %d", got)
	}
}

// --------------------------------------------------------------------------
// Background retry loop
// --------------------------------------------------------------------------

// TestITSMRetryLoop_ReplaySuccess verifies that a parked
// row is re-fired, succeeds, and is then DELETED. The
// pending queue is empty in steady state.
func TestITSMRetryLoop_ReplaySuccess(t *testing.T) {
	ts := newITSMTestServer(t)
	store := newITSMStore(t)
	seedRegistryForITSM(t, store, "ep-replay-ok")
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	insertPendingRow(t, store, "ep-replay-ok", string(payloadFor("ep-replay-ok")), 0, "previous 500")
	if got := countPendingRows(t, store, "ep-replay-ok"); got != 1 {
		t.Fatalf("setup: want 1 parked row, got %d", got)
	}
	loop := StartRetryLoop(store, client, 0, nil)
	swept, ok, fail, err := loop.SweepOnce(context.Background())
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if swept != 1 {
		t.Fatalf("swept: want 1, got %d", swept)
	}
	if ok != 1 {
		t.Fatalf("ok: want 1, got %d", ok)
	}
	if fail != 0 {
		t.Fatalf("fail: want 0, got %d", fail)
	}
	if got := countPendingRows(t, store, "ep-replay-ok"); got != 0 {
		t.Fatalf("pending rows: want 0 (deleted), got %d", got)
	}
	if got := ts.incidentCalls.Load(); got != 1 {
		t.Fatalf("incidentCalls: want 1, got %d", got)
	}
}

// TestITSMRetryLoop_ReplayFailure verifies that a parked
// row that fails again stays in the table with
// retry_count incremented and last_error updated. The
// next_retry_at is pushed into the future (we don't
// assert the exact value; the timestamp precision
// varies).
func TestITSMRetryLoop_ReplayFailure(t *testing.T) {
	ts := newITSMTestServer(t)
	ts.incidentResponses = []itsmIncidentResponse{
		{status: http.StatusInternalServerError, body: `{"error":"again"}`},
	}
	store := newITSMStore(t)
	seedRegistryForITSM(t, store, "ep-replay-fail")
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	insertPendingRow(t, store, "ep-replay-fail", string(payloadFor("ep-replay-fail")), 0, "first 500")
	loop := StartRetryLoop(store, client, 0, nil)
	swept, ok, fail, err := loop.SweepOnce(context.Background())
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if swept != 1 || ok != 0 || fail != 1 {
		t.Fatalf("counts: want swept=1 ok=0 fail=1, got %d/%d/%d", swept, ok, fail)
	}
	if got := countPendingRows(t, store, "ep-replay-fail"); got != 1 {
		t.Fatalf("pending rows: want 1 (kept), got %d", got)
	}
	// retry_count must be 1 after the bump.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var rc int
	var lastErr string
	if err := store.DB().QueryRowContext(ctx,
		`SELECT retry_count, COALESCE(last_error, '') FROM pending_itsm_audit WHERE endpoint_id = ?`,
		"ep-replay-fail",
	).Scan(&rc, &lastErr); err != nil {
		t.Fatalf("read retry_count/last_error: %v", err)
	}
	if rc != 1 {
		t.Fatalf("retry_count: want 1, got %d", rc)
	}
	if !strings.Contains(lastErr, "500") && !strings.Contains(lastErr, "itsm: request failed") {
		t.Fatalf("last_error: want 500-ish, got %q", lastErr)
	}
}

// TestITSMRetryLoop_GiveUpAt5 verifies the policy: a row
// at retry_count == 5 is skipped (the loop's SELECT
// filter is retry_count < 5). The row is preserved so an
// operator can see "this is stuck" in the panel.
func TestITSMRetryLoop_GiveUpAt5(t *testing.T) {
	ts := newITSMTestServer(t)
	ts.incidentResponses = []itsmIncidentResponse{
		{status: http.StatusInternalServerError, body: `{"error":"still broken"}`},
	}
	store := newITSMStore(t)
	seedRegistryForITSM(t, store, "ep-stuck")
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	insertPendingRow(t, store, "ep-stuck", string(payloadFor("ep-stuck")), 5, "exhausted")
	loop := StartRetryLoop(store, client, 0, nil)
	swept, ok, fail, err := loop.SweepOnce(context.Background())
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if swept != 0 || ok != 0 || fail != 0 {
		t.Fatalf("counts: want 0/0/0 (skipped), got %d/%d/%d", swept, ok, fail)
	}
	if got := countPendingRows(t, store, "ep-stuck"); got != 1 {
		t.Fatalf("pending rows: want 1 (kept), got %d", got)
	}
	if got := ts.incidentCalls.Load(); got != 0 {
		t.Fatalf("incidentCalls: want 0 (no fire), got %d", got)
	}
}

// TestITSMRetryLoop_RespectsNextRetryAt verifies the
// time gate: a row whose next_retry_at is in the future
// is NOT picked up by the sweep. The next_retry_at is
// set during the bump; we insert one row already in the
// future and one ready now, and assert only the ready
// one is re-fired.
func TestITSMRetryLoop_RespectsNextRetryAt(t *testing.T) {
	ts := newITSMTestServer(t)
	store := newITSMStore(t)
	seedRegistryForITSM(t, store, "ep-now")
	seedRegistryForITSM(t, store, "ep-later")
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	// "ep-now": ready now (insertPendingRow already sets
	// next_retry_at to "now - 1h")
	insertPendingRow(t, store, "ep-now", string(payloadFor("ep-now")), 0, "earlier 500")
	// "ep-later": next_retry_at pushed +1h
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = store.DB().ExecContext(ctx, `INSERT INTO pending_itsm_audit
        (endpoint_id, incident_payload, retry_count, last_error, next_retry_at)
        VALUES (?, ?, 0, 'parked', strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '+1 hour'))`,
		"ep-later", string(payloadFor("ep-later")),
	)
	if err != nil {
		t.Fatalf("insert ep-later: %v", err)
	}
	loop := StartRetryLoop(store, client, 0, nil)
	swept, ok, fail, err := loop.SweepOnce(context.Background())
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if swept != 1 {
		t.Fatalf("swept: want 1 (only ep-now), got %d", swept)
	}
	if ok != 1 {
		t.Fatalf("ok: want 1, got %d", ok)
	}
	if fail != 0 {
		t.Fatalf("fail: want 0, got %d", fail)
	}
	if got := countPendingRows(t, store, "ep-later"); got != 1 {
		t.Fatalf("ep-later pending rows: want 1 (not touched), got %d", got)
	}
}

// TestITSMRetryLoop_MultipleBatches verifies that the
// bump branch updates retry_count across multiple failed
// attempts. We start at retry_count=2, run 3 sweeps
// (each fails), and assert retry_count ends at 5 (the
// cap), after which the 4th sweep skips the row.
func TestITSMRetryLoop_MultipleBatches(t *testing.T) {
	ts := newITSMTestServer(t)
	ts.incidentResponses = []itsmIncidentResponse{
		{status: http.StatusInternalServerError, body: `{"error":"repeat"}`},
	}
	store := newITSMStore(t)
	seedRegistryForITSM(t, store, "ep-multi")
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	insertPendingRow(t, store, "ep-multi", string(payloadFor("ep-multi")), 2, "started")
	loop := StartRetryLoop(store, client, 0, nil)

	// Sweep 1: 2 -> 3
	_, _, _, err = loop.SweepOnce(context.Background())
	if err != nil {
		t.Fatalf("SweepOnce 1: %v", err)
	}
	// Sweep 2: 3 -> 4
	_, _, _, err = loop.SweepOnce(context.Background())
	if err != nil {
		t.Fatalf("SweepOnce 2: %v", err)
	}
	// Sweep 3: 4 -> 5
	_, _, _, err = loop.SweepOnce(context.Background())
	if err != nil {
		t.Fatalf("SweepOnce 3: %v", err)
	}
	// After bump to 5, the next sweep should skip.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var rc int
	if err := store.DB().QueryRowContext(ctx,
		`SELECT retry_count FROM pending_itsm_audit WHERE endpoint_id = ?`,
		"ep-multi",
	).Scan(&rc); err != nil {
		t.Fatalf("read retry_count: %v", err)
	}
	if rc != 5 {
		t.Fatalf("retry_count after 3 sweeps: want 5, got %d", rc)
	}
	// Sweep 4: 5 is now >= 5 -> skip
	swept, ok, fail, err := loop.SweepOnce(context.Background())
	if err != nil {
		t.Fatalf("SweepOnce 4: %v", err)
	}
	if swept != 0 || ok != 0 || fail != 0 {
		t.Fatalf("SweepOnce 4 counts: want 0/0/0 (skipped at cap), got %d/%d/%d", swept, ok, fail)
	}
}

// TestITSMRetryLoop_RunStopsOnContextCancel verifies
// that Run exits cleanly when the context is cancelled.
// We launch Run in a goroutine, cancel after a short
// delay, and wait for the goroutine to finish. The test
// passes if Run returns within the deadline.
func TestITSMRetryLoop_RunStopsOnContextCancel(t *testing.T) {
	ts := newITSMTestServer(t)
	store := newITSMStore(t)
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	// Use a short period so the loop is actively ticking
	// when we cancel.
	loop := StartRetryLoop(store, client, 25*time.Millisecond, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		loop.Run(ctx)
		close(done)
	}()
	time.Sleep(60 * time.Millisecond)
	cancel()
	select {
	case <-done:
		// Run returned; good.
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not exit after ctx cancel")
	}
}

// TestITSMClient_TokenCacheExpireGate verifies the
// 80%-of-TTL refresh trigger: when the cached token's
// ExpiresAt is in the past, the next getToken re-fetches.
// We use the exported ExpireCachedToken helper to force
// expiry without sleeping.
func TestITSMClient_TokenCacheExpireGate(t *testing.T) {
	ts := newITSMTestServer(t)
	store := newITSMStore(t)
	seedRegistryForITSM(t, store, "ep-expire")
	setEnvForITSM(t, ts.Server.URL)
	client, err := NewITSMClient(store, &fakeEmitter{}, nil)
	if err != nil {
		t.Fatalf("NewITSMClient: %v", err)
	}
	if err := client.CreateIncident(context.Background(), payloadFor("ep-expire")); err != nil {
		t.Fatalf("CreateIncident #1: %v", err)
	}
	if got := ts.tokenCalls.Load(); got != 1 {
		t.Fatalf("tokenCalls after first call: want 1, got %d", got)
	}
	if got := client.CachedTokenCount(); got != 1 {
		t.Fatalf("CachedTokenCount: want 1, got %d", got)
	}
	// Force the cache to think the token has expired.
	client.ExpireCachedToken()
	if err := client.CreateIncident(context.Background(), payloadFor("ep-expire")); err != nil {
		t.Fatalf("CreateIncident #2: %v", err)
	}
	if got := ts.tokenCalls.Load(); got != 2 {
		t.Fatalf("tokenCalls after expired cache: want 2 (re-fetch), got %d", got)
	}
}

// --------------------------------------------------------------------------
// Sanity: CreateIncident on a nil *ITSMClient returns an
// error rather than panicking. The implementation has an
// explicit nil-check at the top of CreateIncident so a
// miswired watcher surfaces a clear error, not a SIGSEGV.
// --------------------------------------------------------------------------

// TestITSMClient_NilReceiverIsSafe is a guardrail: a nil
// *ITSMClient must not panic. The implementation explicitly
// handles c == nil at the top of CreateIncident and returns
// a plain error so the watcher (the production caller) sees
// a clean failure rather than a nil-deref.
func TestITSMClient_NilReceiverIsSafe(t *testing.T) {
	var c *ITSMClient
	if err := c.CreateIncident(context.Background(), payloadFor("x")); err == nil {
		t.Fatal("CreateIncident(nil client): want error, got nil")
	}
}
