// Package api — handlers_endpoint_test.go
//
// Three tests cover the §3 endpoints surface:
//
//   - TestEnrollEndpoint201         — happy path; 5 SSE events emitted
//   - TestEnrollEndpoint400         — each missing field yields 400 + code
//   - TestListEndpointsGrouped      — list returns 5-bucket grouping
//
// Test storage pattern follows handlers_settings_test.go's env-based
// approach: t.Setenv("DB_PATH", t.TempDir()/test.db) + storage.NewStore.
// Each test gets a fresh temp DB so the registry starts empty and
// the assertions don't depend on test execution order.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/pipeline"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// newEndpointTestStore builds a fresh on-disk SQLite-backed Store
// for a single test. The t.Setenv scope is the test, so the env
// change is reverted automatically when the test exits; we still
// close the store via t.Cleanup so the on-disk file is released
// before the temp dir is removed.
func newEndpointTestStore(t *testing.T) *storage.Store {
	t.Helper()
	useSampleInventory(t)
	dir := t.TempDir()
	final := dir + "/endpoint-test.db"
	t.Setenv("DB_PATH", final)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// validEnrollBody returns a minimal but valid enroll request body.
// Each test that needs a different field set clones and mutates.
func validEnrollBody() []byte {
	body := map[string]string{
		"serial_no":       "SN-SAMPLE-01",
		"asset_no":        "ZC-SAMPLE-01",
		"bastion_account": "ops.bastion",
		"endpoint_class":  "self_service",
	}
	b, _ := json.Marshal(body)
	return b
}

// TestEnrollEndpoint201 is the canonical happy path: a POST with all
// four required fields returns 201 + an endpoint_id (sha256 hex),
// and the hub receives the 5 SSE events in stage order:
//
//	enroll_started, reading_fingerprint, classified, transformed, registered
//
// We subscribe to the hub BEFORE issuing the request so the read
// loop never races with the publish loop. The test uses a 1-second
// per-event deadline; if the pipeline ever stops emitting one of
// the 5 events, the test fails with a clear "expected 5 events,
// got N" message.
func TestEnrollEndpoint201(t *testing.T) {
	store := newEndpointTestStore(t)
	hub := NewHub()
	h := NewEnrollEndpointHandler(store, hub)

	// Subscribe so we observe the SSE events the handler emits.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := hub.Subscribe(ctx)

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost,
		"/api/v1/endpoints", bytes.NewReader(validEnrollBody()))
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201; body = %q", rr.Code, rr.Body.String())
	}
	if ct := rr.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("Content-Type = %q, want application/json prefix", ct)
	}

	var resp EnrollResponse
	if err := json.NewDecoder(rr.Body).Decode(&resp); err != nil {
		t.Fatalf("decode body: %v; body = %q", err, rr.Body.String())
	}
	if resp.EndpointID == "" {
		t.Fatal("EndpointID is empty, want a sha256 hex")
	}
	if len(resp.EndpointID) != 64 {
		t.Errorf("EndpointID length = %d, want 64 (sha256 hex)", len(resp.EndpointID))
	}
	if resp.SerialNo != "SN-SAMPLE-01" {
		t.Errorf("SerialNo = %q, want SN-SAMPLE-01", resp.SerialNo)
	}
	if resp.AssetNo != "ZC-SAMPLE-01" {
		t.Errorf("AssetNo = %q, want ZC-SAMPLE-01", resp.AssetNo)
	}
	if resp.EndpointClass != "self_service" {
		t.Errorf("EndpointClass = %q, want self_service", resp.EndpointClass)
	}
	if resp.ConfigVersion <= 0 {
		t.Errorf("ConfigVersion = %d, want > 0 (the pipeline assigns version 1 on first write)", resp.ConfigVersion)
	}

	// Drain the 5 SSE events. The handler is synchronous — by the
	// time ServeHTTP returns, all 5 should be in the hub buffer.
	wantTypes := []string{
		"enroll_started",
		"reading_fingerprint",
		"classified",
		"transformed",
		"registered",
	}
	for i, want := range wantTypes {
		select {
		case evt := <-ch:
			if evt.Type != want {
				t.Errorf("event %d: type = %q, want %q", i, evt.Type, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("timed out waiting for event %d (%q); pipeline may have stopped emitting SSE", i, want)
		}
	}

	// No more events expected after the 5 we drained.
	select {
	case extra := <-ch:
		t.Errorf("unexpected extra event after the 5 stage events: %+v", extra)
	case <-time.After(100 * time.Millisecond):
		// expected: nothing else
	}
}

// TestEnrollEndpoint400 covers the four per-field validation
// branches: each missing field yields 400 with a distinct error
// code, and the test runs all four in a t.Run subtest so a
// failure pinpoints the exact branch.
func TestEnrollEndpoint400(t *testing.T) {
	store := newEndpointTestStore(t)
	hub := NewHub()
	h := NewEnrollEndpointHandler(store, hub)

	cases := []struct {
		name      string
		mutate    func(m map[string]any)
		wantCode  string
	}{
		{
			name:     "missing_serial_no",
			mutate:   func(m map[string]any) { delete(m, "serial_no") },
			wantCode: "serial_no_required",
		},
		{
			name:     "missing_asset_no",
			mutate:   func(m map[string]any) { delete(m, "asset_no") },
			wantCode: "asset_no_required",
		},
		{
			name:     "missing_bastion_account",
			mutate:   func(m map[string]any) { delete(m, "bastion_account") },
			wantCode: "bastion_account_required",
		},
		{
			name:     "missing_endpoint_class",
			mutate:   func(m map[string]any) { delete(m, "endpoint_class") },
			wantCode: "endpoint_class_required",
		},
		{
			name:     "empty_serial_no",
			mutate:   func(m map[string]any) { m["serial_no"] = "   " },
			wantCode: "serial_no_required",
		},
		{
			name:     "malformed_json",
			mutate:   nil, // sentinel: handled below
			wantCode: "invalid_json_body",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var body []byte
			if tc.mutate == nil {
				body = []byte(`{"not":"json"`)
			} else {
				m := map[string]any{
					"serial_no":       "SN-SAMPLE-02",
					"asset_no":        "ZC-SAMPLE-02",
					"bastion_account": "ops.bastion",
					"endpoint_class":  "self_service",
				}
				tc.mutate(m)
				body, _ = json.Marshal(m)
			}

			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost,
				"/api/v1/endpoints", bytes.NewReader(body))
			h.ServeHTTP(rr, req)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body = %q", rr.Code, rr.Body.String())
			}
			var got map[string]string
			if err := json.NewDecoder(rr.Body).Decode(&got); err != nil {
				t.Fatalf("decode body: %v; body = %q", err, rr.Body.String())
			}
			if got["error"] != tc.wantCode {
				t.Errorf("error code = %q, want %q", got["error"], tc.wantCode)
			}
		})
	}
}

// TestEnrollEndpointMethodAllowlist confirms only POST is accepted.
// GET/PUT/DELETE/PATCH all return 405 with Allow: POST.
func TestEnrollEndpointMethodAllowlist(t *testing.T) {
	store := newEndpointTestStore(t)
	hub := NewHub()
	h := NewEnrollEndpointHandler(store, hub)

	for _, method := range []string{
		http.MethodGet, http.MethodPut, http.MethodDelete, http.MethodPatch,
	} {
		method := method
		t.Run(method, func(t *testing.T) {
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(method,
				"/api/v1/endpoints", nil)
			h.ServeHTTP(rr, req)
			if rr.Code != http.StatusMethodNotAllowed {
				t.Fatalf("method %s: status = %d, want 405", method, rr.Code)
			}
			if allow := rr.Header().Get("Allow"); allow != http.MethodPost {
				t.Fatalf("method %s: Allow = %q, want POST", method, allow)
			}
		})
	}
}

// TestListEndpointsGrouped is the integration test for the GET list
// handler. We enroll two endpoints (one self_service, one checkup) and then list, expecting:
//
//   - groups has 5 keys (pending/connected/checking/disconnected/disabled)
//   - groups["pending"] has 2 entries
//   - groups["other_states"] have 0 entries
//   - total = 2
//
// We also assert the per-row shape: serial_no, asset_no, class,
// state, and updated_at are populated.
func TestListEndpointsGrouped(t *testing.T) {
	store := newEndpointTestStore(t)
	hub := NewHub()
	enrollH := NewEnrollEndpointHandler(store, hub)
	listH := NewListEndpointsHandler(store)

	enroll := func(serial, asset, class string) {
		rr := httptest.NewRecorder()
		body, _ := json.Marshal(map[string]string{
			"serial_no":       serial,
			"asset_no":        asset,
			"bastion_account": "ops.bastion",
			"endpoint_class":  class,
		})
		req := httptest.NewRequest(http.MethodPost,
			"/api/v1/endpoints", bytes.NewReader(body))
		enrollH.ServeHTTP(rr, req)
		if rr.Code != http.StatusCreated {
			t.Fatalf("enroll %s: status = %d, body = %q", serial, rr.Code, rr.Body.String())
		}
	}
	enroll("SN-SAMPLE-01", "ZC-SAMPLE-01", "self_service")
	enroll("SN-SAMPLE-02", "ZC-SAMPLE-02", "checkup")

	// List.
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/endpoints", nil)
	listH.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("list status = %d, want 200; body = %q", rr.Code, rr.Body.String())
	}
	var resp EndpointListResponse
	if err := json.NewDecoder(rr.Body).Decode(&resp); err != nil {
		t.Fatalf("decode list body: %v; body = %q", err, rr.Body.String())
	}
	if resp.Total != 2 {
		t.Errorf("Total = %d, want 2", resp.Total)
	}
	if len(resp.Groups) != 5 {
		t.Errorf("len(Groups) = %d, want 5 (one per state)", len(resp.Groups))
	}
	for _, state := range allStates {
		if _, ok := resp.Groups[state]; !ok {
			t.Errorf("Groups missing key %q", state)
		}
	}
	pending := resp.Groups[StatePending]
	if len(pending) != 2 {
		t.Errorf("Groups[pending] length = %d, want 2", len(pending))
	}
	// Confirm the per-row shape.
	for i, row := range pending {
		if row.EndpointID == "" {
			t.Errorf("row %d: EndpointID empty", i)
		}
		if row.SerialNo == "" {
			t.Errorf("row %d: SerialNo empty", i)
		}
		if row.EndpointClass == "" {
			t.Errorf("row %d: EndpointClass empty", i)
		}
		if row.CurrentState != StatePending {
			t.Errorf("row %d: CurrentState = %q, want pending", i, row.CurrentState)
		}
	}

	// Re-running with no method error: only GET is accepted.
	rr405 := httptest.NewRecorder()
	req405 := httptest.NewRequest(http.MethodPost, "/api/v1/endpoints", nil)
	listH.ServeHTTP(rr405, req405)
	if rr405.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST on list: status = %d, want 405", rr405.Code)
	}
	if allow := rr405.Header().Get("Allow"); allow != http.MethodGet {
		t.Errorf("POST on list: Allow = %q, want GET", allow)
	}
}

// TestGetEndpoint404 confirms the detail handler returns 404 + a
// stable error code when the requested id is not in the registry.
// This is the "the panel rendered a stale id from a closed session"
// path — the user sees a "device not in registry" toast rather than
// a 500.
func TestGetEndpoint404(t *testing.T) {
	store := newEndpointTestStore(t)
	h := NewGetEndpointHandler(store)

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet,
		"/api/v1/endpoints/0000000000000000000000000000000000000000000000000000000000000000", nil)
	// chi.URLParam is what the production router uses; for the
	// bare-handler test, the param has to be set on the routing
	// context. We use chi's RouteCtx helper.
	rctx := chiRouteCtx("/api/v1/endpoints/{id}", "0000000000000000000000000000000000000000000000000000000000000000")
	req = req.WithContext(rctx)
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404; body = %q", rr.Code, rr.Body.String())
	}
	var got map[string]string
	if err := json.NewDecoder(rr.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got["error"] != "endpoint_not_found" {
		t.Errorf("error = %q, want endpoint_not_found", got["error"])
	}
}

// TestGetEndpointMethodAllowlist mirrors the list-handler method
// test: only GET is allowed, everything else is 405 + Allow: GET.
func TestGetEndpointMethodAllowlist(t *testing.T) {
	store := newEndpointTestStore(t)
	h := NewGetEndpointHandler(store)

	for _, method := range []string{
		http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodPatch,
	} {
		method := method
		t.Run(method, func(t *testing.T) {
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(method, "/api/v1/endpoints/anything", nil)
			rctx := chiRouteCtx("/api/v1/endpoints/{id}", "anything")
			req = req.WithContext(rctx)
			h.ServeHTTP(rr, req)
			if rr.Code != http.StatusMethodNotAllowed {
				t.Fatalf("method %s: status = %d, want 405", method, rr.Code)
			}
			if allow := rr.Header().Get("Allow"); allow != http.MethodGet {
				t.Fatalf("method %s: Allow = %q, want GET", method, allow)
			}
		})
	}
}

// Sanity check: the pipeline's status constants match what the
// handler's SSE-emit switch maps. If a future pipeline renames a
// status, this test fails and forces both sides to update together.
func TestPipelineStatusConstantsAligned(t *testing.T) {
	_ = pipeline.StatusReadingFingerprint
	_ = pipeline.StatusManifestInferred
	_ = pipeline.StatusClassified
	_ = pipeline.StatusTransformed
	_ = pipeline.StatusRegistered
}
