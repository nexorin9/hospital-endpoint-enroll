// Package gateway — bamboo_test.go
//
// Four tests cover the §1 bastion client contract:
//
//   - TestBamboo200: the happy path. RegisterDevice POSTs a JSON
//     body, GetDeviceStatus GETs the JSON status; both succeed.
//   - TestBamboo401: a 401 from the bastion must surface as
//     ErrBastionAuthDenied on the first call (no retry, no
//     re-send) and must emit one "bastion_auth_denied" SSE event.
//   - TestBamboo403: the same surface contract for 403, since the
//     bastion returns 403 when the endpoint_id is in scope but the
//     account is disabled (vs. 401 for "token bad" and 403 for
//     "token ok, account denied").
//   - TestBambooNoInfiniteRetry: a handler that always returns
//     5xx is hit AT MOST twice (initial + 1 retry), not forever.
//     The handler counts requests; the test asserts count == 2.
//
// Each test uses httptest.Server + t.Setenv so the production
// env is never touched. The fakeEmitter records events for the
// 401/403 SSE assertion.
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
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeEmitter mirrors the heartbeat package's test double: it
// records every Emit call so the test can assert the SSE contract
// without spinning up the real panel hub. errOnEmit is reserved
// for future "Emit fails, HTTP still succeeds" cases.
type fakeEmitter struct {
	mu     sync.Mutex
	events []fakeEmitted
}

type fakeEmitted struct {
	Event   string
	Payload any
}

func (f *fakeEmitter) Emit(event string, payload any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, fakeEmitted{Event: event, Payload: payload})
	return nil
}

func (f *fakeEmitter) Events() []fakeEmitted {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]fakeEmitted, len(f.events))
	copy(out, f.events)
	return out
}

// newBastion spins up a test server that records every call and
// returns the configured status + body. It is the canonical helper
// for the 4 happy / sad paths.
func newBastion(t *testing.T, status int, body string, recorder *int32) *httptest.Server {
	t.Helper()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if recorder != nil {
			atomic.AddInt32(recorder, 1)
		}
		// Verify the contract: Bearer token, JSON content type,
		// User-Agent identifying this product. Tests that
		// accidentally bypass NewBambooClient will still hit this
		// server, so the contract assertion catches drift early.
		if got := r.Header.Get("Authorization"); !strings.HasPrefix(got, "Bearer ") {
			t.Errorf("Authorization = %q, want Bearer prefix", got)
		}
		if got := r.Header.Get("Content-Type"); r.Method == http.MethodPost && got != "application/json" {
			t.Errorf("Content-Type = %q, want application/json (POST)", got)
		}
		if r.Method == http.MethodPost {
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

// withEnv sets BAMBOO_BASE_URL + BAMBOO_TOKEN for the lifetime of
// the test (t.Setenv handles restoration). The base URL is
// rewritten from the httptest server URL with no trailing slash so
// NewBambooClient's TrimRight guard is exercised.
func withEnv(t *testing.T, baseURL, token string) {
	t.Helper()
	t.Setenv("BAMBOO_BASE_URL", baseURL+"/") // exercise TrimRight
	t.Setenv("BAMBOO_TOKEN", token)
}

// TestBamboo200 covers the happy path: both RegisterDevice (POST)
// and GetDeviceStatus (GET) succeed against a 200 handler, and no
// auth-denied event is emitted.
func TestBamboo200(t *testing.T) {
	withEnv(t, "https://bastion.test", "tok-200")
	srv := newBastion(t, http.StatusOK,
		`{"endpoint_id":"ep-200","bastion_status":"reachable","last_checked_at":"2026-10-15T08:00:00Z"}`,
		nil)
	// Override BAMBOO_BASE_URL to point at the httptest server
	// (withEnv set the symbolic host above; replace it now so
	// the client actually reaches the test server).
	t.Setenv("BAMBOO_BASE_URL", srv.URL)

	em := &fakeEmitter{}
	c, err := NewBambooClient(em, nil)
	if err != nil {
		t.Fatalf("NewBambooClient: %v", err)
	}
	if c.BaseURL != strings.TrimRight(srv.URL, "/") {
		t.Fatalf("BaseURL = %q, want %q", c.BaseURL, strings.TrimRight(srv.URL, "/"))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dev := Device{
		EndpointID:    "ep-200",
		SerialNo:      "SN-200",
		AssetNo:       "A-200",
		EndpointClass: "self_service",
		BastionAcct:   "bastion_200",
	}
	if err := c.RegisterDevice(ctx, dev); err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
	st, err := c.GetDeviceStatus(ctx, "ep-200")
	if err != nil {
		t.Fatalf("GetDeviceStatus: %v", err)
	}
	if st.EndpointID != "ep-200" {
		t.Fatalf("EndpointID = %q, want ep-200", st.EndpointID)
	}
	if st.BastionStatus != "reachable" {
		t.Fatalf("BastionStatus = %q, want reachable", st.BastionStatus)
	}
	if len(em.Events()) != 0 {
		t.Fatalf("events = %d, want 0 (no auth denial on 200)", len(em.Events()))
	}
}

// TestBamboo401: a 401 from the bastion must surface as
// ErrBastionAuthDenied, must NOT retry, and must emit exactly one
// "bastion_auth_denied" SSE event.
func TestBamboo401(t *testing.T) {
	var calls int32
	srv := newBastion(t, http.StatusUnauthorized,
		`{"error":"invalid_token","message":"bearer token expired","hint":"rotate BAMBOO_TOKEN"}`,
		&calls)
	t.Setenv("BAMBOO_BASE_URL", srv.URL)
	t.Setenv("BAMBOO_TOKEN", "tok-401")

	em := &fakeEmitter{}
	c, err := NewBambooClient(em, nil)
	if err != nil {
		t.Fatalf("NewBambooClient: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = c.RegisterDevice(ctx, Device{EndpointID: "ep-401", BastionAcct: "bastion_401"})
	if !errors.Is(err, ErrBastionAuthDenied) {
		t.Fatalf("err = %v, want ErrBastionAuthDenied", err)
	}
	// No retry on 401: handler saw exactly 1 request.
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("calls = %d, want 1 (no retry on 401)", got)
	}
	// SSE event emitted exactly once.
	evs := em.Events()
	if len(evs) != 1 {
		t.Fatalf("events = %d, want 1", len(evs))
	}
	if evs[0].Event != "bastion_auth_denied" {
		t.Fatalf("event = %q, want bastion_auth_denied", evs[0].Event)
	}
	payload, ok := evs[0].Payload.(map[string]any)
	if !ok {
		t.Fatalf("payload type = %T, want map[string]any", evs[0].Payload)
	}
	if payload["bastion_status"] != "auth_denied" {
		t.Fatalf("payload[bastion_status] = %v, want auth_denied", payload["bastion_status"])
	}
	if payload["status"] != float64(http.StatusUnauthorized) {
		t.Fatalf("payload[status] = %v, want 401", payload["status"])
	}
	// And the same for GetDeviceStatus: 401 → ErrBastionAuthDenied, no retry.
	if _, err := c.GetDeviceStatus(ctx, "ep-401"); !errors.Is(err, ErrBastionAuthDenied) {
		t.Fatalf("GetDeviceStatus err = %v, want ErrBastionAuthDenied", err)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("calls after GetDeviceStatus = %d, want 2 (1 register + 1 status, no retry on either)", got)
	}
}

// TestBamboo403 mirrors TestBamboo401 for the 403 path: the
// bastion returns 403 when the token is valid but the account is
// disabled for this endpoint. Same surface contract:
// ErrBastionAuthDenied, no retry, one SSE event.
func TestBamboo403(t *testing.T) {
	var calls int32
	srv := newBastion(t, http.StatusForbidden,
		`{"error":"account_disabled","message":"bastion account locked","hint":"contact IAM"}`,
		&calls)
	t.Setenv("BAMBOO_BASE_URL", srv.URL)
	t.Setenv("BAMBOO_TOKEN", "tok-403")

	em := &fakeEmitter{}
	c, err := NewBambooClient(em, nil)
	if err != nil {
		t.Fatalf("NewBambooClient: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = c.RegisterDevice(ctx, Device{EndpointID: "ep-403", BastionAcct: "bastion_403"})
	if !errors.Is(err, ErrBastionAuthDenied) {
		t.Fatalf("err = %v, want ErrBastionAuthDenied", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("calls = %d, want 1 (no retry on 403)", got)
	}
	evs := em.Events()
	if len(evs) != 1 {
		t.Fatalf("events = %d, want 1", len(evs))
	}
	if evs[0].Event != "bastion_auth_denied" {
		t.Fatalf("event = %q, want bastion_auth_denied", evs[0].Event)
	}
}

// TestBambooNoInfiniteRetry: a handler that always returns 500
// must be hit at most twice (initial + 1 retry). The test uses a
// slow-fail counter so a regression to "infinite loop" is
// caught immediately. We use a 500 (not 401) so the doWithRetry
// retry path is exercised; 401/403 are explicitly excluded from
// retry by construction.
func TestBambooNoInfiniteRetry(t *testing.T) {
	var calls int32
	srv := newBastion(t, http.StatusInternalServerError,
		`{"error":"upstream_timeout","message":"bastion core busy"}`,
		&calls)
	t.Setenv("BAMBOO_BASE_URL", srv.URL)
	t.Setenv("BAMBOO_TOKEN", "tok-500")

	em := &fakeEmitter{}
	c, err := NewBambooClient(em, nil)
	if err != nil {
		t.Fatalf("NewBambooClient: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = c.RegisterDevice(ctx, Device{EndpointID: "ep-500", BastionAcct: "bastion_500"})
	if err == nil {
		t.Fatal("err = nil, want non-nil (5xx must fail)")
	}
	// Initial + 1 retry, then stop. Anything more is the
	// "infinite retry" anti-pattern this test guards against.
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("calls = %d, want 2 (initial + 1 retry, no infinite loop)", got)
	}
	// The 5xx path is NOT auth denied, so no SSE event.
	if len(em.Events()) != 0 {
		t.Fatalf("events = %d, want 0 (5xx is not an auth denial)", len(em.Events()))
	}
	// The error should be a non-auth Request error (the
	// doWithRetry path wraps with ErrBastionRequest, not
	// ErrBastionAuthDenied).
	if errors.Is(err, ErrBastionAuthDenied) {
		t.Fatalf("err = %v, want non-auth (5xx must not be tagged as auth denied)", err)
	}
}

// TestBambooConfigMissing: when BAMBOO_BASE_URL or BAMBOO_TOKEN is
// unset, NewBambooClient must fail fast with
// ErrBastionConfigMissing. We test all three cases (both empty,
// URL only, token only) so a deployment regression where one env
// is set but not the other is caught at startup rather than at
// the first HTTP call.
func TestBambooConfigMissing(t *testing.T) {
	em := &fakeEmitter{}
	// Unset both env vars; t.Cleanup restores whatever the test
	// process started with.
	prevURL, hadURL := os.LookupEnv("BAMBOO_BASE_URL")
	prevTok, hadTok := os.LookupEnv("BAMBOO_TOKEN")
	t.Cleanup(func() {
		if hadURL {
			_ = os.Setenv("BAMBOO_BASE_URL", prevURL)
		} else {
			_ = os.Unsetenv("BAMBOO_BASE_URL")
		}
		if hadTok {
			_ = os.Setenv("BAMBOO_TOKEN", prevTok)
		} else {
			_ = os.Unsetenv("BAMBOO_TOKEN")
		}
	})
	_ = os.Unsetenv("BAMBOO_BASE_URL")
	_ = os.Unsetenv("BAMBOO_TOKEN")

	_, err := NewBambooClient(em, nil)
	if !errors.Is(err, ErrBastionConfigMissing) {
		t.Fatalf("err = %v, want ErrBastionConfigMissing", err)
	}

	// Now set only the URL, leave the token empty → still
	// ErrBastionConfigMissing.
	_ = os.Setenv("BAMBOO_BASE_URL", "https://bastion.test")
	_ = os.Unsetenv("BAMBOO_TOKEN")
	_, err = NewBambooClient(em, nil)
	if !errors.Is(err, ErrBastionConfigMissing) {
		t.Fatalf("URL-only err = %v, want ErrBastionConfigMissing", err)
	}

	// Now set only the token, leave the URL empty → still
	// ErrBastionConfigMissing.
	_ = os.Unsetenv("BAMBOO_BASE_URL")
	_ = os.Setenv("BAMBOO_TOKEN", "tok-only")
	_, err = NewBambooClient(em, nil)
	if !errors.Is(err, ErrBastionConfigMissing) {
		t.Fatalf("token-only err = %v, want ErrBastionConfigMissing", err)
	}
}

// TestBambooGetDeviceStatusDecode checks that GetDeviceStatus
// decodes a well-formed JSON body and returns the bastion_status
// field verbatim. The watcher copies this field straight into
// heartbeat_log.bastion_status, so an empty / missing field would
// silently corrupt the DB.
func TestBambooGetDeviceStatusDecode(t *testing.T) {
	withEnv(t, "https://bastion.test", "tok-decode")
	srv := newBastion(t, http.StatusOK,
		`{"endpoint_id":"ep-d1","bastion_status":"auth_denied","last_checked_at":"2026-10-15T08:30:00Z","note":"account disabled per IAM-2026-1042"}`,
		nil)
	t.Setenv("BAMBOO_BASE_URL", srv.URL)
	c, err := NewBambooClient(nil, nil)
	if err != nil {
		t.Fatalf("NewBambooClient: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := c.GetDeviceStatus(ctx, "ep-d1")
	if err != nil {
		t.Fatalf("GetDeviceStatus: %v", err)
	}
	if st.BastionStatus != "auth_denied" {
		t.Fatalf("BastionStatus = %q, want auth_denied", st.BastionStatus)
	}
	if st.LastCheckedAt == "" {
		t.Fatal("LastCheckedAt = \"\", want non-empty")
	}
	if st.Note == "" {
		t.Fatal("Note = \"\", want non-empty (the IAM ticket reference)")
	}
}

// TestBambooGetDeviceStatusMalformedBody: a 200 with a non-JSON
// body must return a decode error, not silently return a zero
// DeviceStatus. The watcher depends on the bastion_status field
// being present; a decode failure surfaces as an explicit error
// the caller can branch on.
func TestBambooGetDeviceStatusMalformedBody(t *testing.T) {
	withEnv(t, "https://bastion.test", "tok-malformed")
	srv := newBastion(t, http.StatusOK, `<html>not json</html>`, nil)
	t.Setenv("BAMBOO_BASE_URL", srv.URL)
	c, err := NewBambooClient(nil, nil)
	if err != nil {
		t.Fatalf("NewBambooClient: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = c.GetDeviceStatus(ctx, "ep-x")
	if err == nil {
		t.Fatal("err = nil, want decode error for malformed body")
	}
	if errors.Is(err, ErrBastionAuthDenied) {
		t.Fatalf("err = %v, want non-auth decode error", err)
	}
}

// TestBambooBodyExcerptRedacted checks that the body excerpt
// embedded in the auth-denied error does NOT leak the bearer
// token. A 401 body that echoes the token must have it redacted
// before it lands in err.Error(). This is the safety net for the
// "panel logs the error verbatim" path.
func TestBambooBodyExcerptRedacted(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		// Echo the token back; this is a real-world bastion
		// regression mode where the auth proxy returns the
		// bearer in the error body.
		_, _ = w.Write([]byte(`{"error":"bad_bearer","message":"token=very-secret-bearer-AAA was rejected"}`))
	}))
	t.Cleanup(srv.Close)
	t.Setenv("BAMBOO_BASE_URL", srv.URL)
	t.Setenv("BAMBOO_TOKEN", "very-secret-bearer-AAA")

	c, err := NewBambooClient(nil, nil)
	if err != nil {
		t.Fatalf("NewBambooClient: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = c.RegisterDevice(ctx, Device{EndpointID: "ep-redact", BastionAcct: "bastion_redact"})
	if !errors.Is(err, ErrBastionAuthDenied) {
		t.Fatalf("err = %v, want ErrBastionAuthDenied", err)
	}
	if strings.Contains(err.Error(), "very-secret-bearer-AAA") {
		t.Fatalf("err.Error() leaked the bearer token: %q", err.Error())
	}
	if !strings.Contains(err.Error(), "***") {
		t.Fatalf("err.Error() = %q, want *** redaction marker", err.Error())
	}
}

// TestBambooDevicePayloadShape pins the JSON wire shape of
// RegisterDevice's body. The bastion parser depends on these
// exact field names; a future refactor that reorders them (e.g.
// moves endpoint_id to a wrapper) would silently break the
// integration.
func TestBambooDevicePayloadShape(t *testing.T) {
	withEnv(t, "https://bastion.test", "tok-shape")
	var got []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(srv.Close)
	t.Setenv("BAMBOO_BASE_URL", srv.URL)
	c, err := NewBambooClient(nil, nil)
	if err != nil {
		t.Fatalf("NewBambooClient: %v", err)
	}
	dev := Device{
		EndpointID:    "ep-shape-1",
		SerialNo:      "SN-001",
		AssetNo:       "A-001",
		EndpointClass: "self_service",
		BastionAcct:   "bastion_shape_1",
	}
	if err := c.RegisterDevice(context.Background(), dev); err != nil {
		t.Fatalf("RegisterDevice: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(got, &parsed); err != nil {
		t.Fatalf("server received non-JSON body: %v (raw=%q)", err, got)
	}
	for _, k := range []string{"endpoint_id", "serial_no", "asset_no", "endpoint_class", "bastion_account"} {
		if _, ok := parsed[k]; !ok {
			t.Fatalf("bastion body missing key %q: parsed=%v", k, parsed)
		}
	}
	if parsed["endpoint_id"] != "ep-shape-1" {
		t.Fatalf("endpoint_id = %v, want ep-shape-1", parsed["endpoint_id"])
	}
}

// (env helpers inlined via os.LookupEnv / os.Setenv / os.Unsetenv
// above; no shared util package yet.)
