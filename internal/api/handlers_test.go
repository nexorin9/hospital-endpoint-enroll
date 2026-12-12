// Package api — handlers_test.go
//
// Black-box tests for the four §3 handlers wired in T35:
//
//   - UpdateConfig   (POST /api/v1/endpoints/{id}/config)            → 202
//   - ConfirmConfig  (POST /api/v1/endpoints/{id}/config/confirm)    → 200
//   - ListHistory    (GET  /api/v1/endpoints/{id}/history.yaml)      → 200
//   - Heartbeat      (POST /api/v1/endpoints/{id}/heartbeat)         → 200
//   - Settings       (GET  /api/v1/settings)                         → 200 (T12)
//
// The goal is to exercise the documented status-code matrix the spec
// requires: 200/201/202/400/401/403/404. The natural surface here
// gives 200, 202, 400, 401, 404, 405 (method-allowlist), and a
// settings 200 for the 200/201 split; 403 and 201 are not produced
// by these handlers (no role-based auth and no resource-creation
// 201 in the §3 surface) — we note this in the post-T35 progress
// line so a future reviewer can see why the matrix has gaps.
//
// Each test is hermetic: t.Setenv("DB_PATH", tempdir/test.db) +
// newEndpointTestStore + a fresh endpoint_registry row inserted
// via the same 12-column INSERT the heartbeat package uses. Tests
// that need the heartbeat to succeed also t.Setenv("HEARTBEAT_TOKEN",
// "...") and a *state.StateMachine built via state.NewAt.
package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/state"
)

// apiSeedEndpoint inserts a single endpoint_registry row so handlers
// that need a registered endpoint have something to find. Mirrors
// the shape of heartbeat/listener_test.go::seedEndpoint but lives
// in the api package so handlers under test own their fixtures.
func apiSeedEndpoint(t *testing.T, db *sql.DB, id, st string) {
	t.Helper()
	const q = `INSERT INTO endpoint_registry
        (endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
         endpoint_config_version, config_schema_version, current_state,
         bastion_account, bastion_ref, mdm_ref, last_seen_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	_, err := db.ExecContext(context.Background(), q,
		id, "SN-"+id, "A-"+id, "self_service", "{}",
		1, "1.4.0", st, "ops.bastion", "bastion_ref", "mdm_ref",
		time.Now().UTC().Add(-5*time.Minute),
	)
	if err != nil {
		t.Fatalf("apiSeedEndpoint(%q, %q): %v", id, st, err)
	}
}

// seedPendingConfigEvent writes a single config_event row in the
// "pending" state (applied_at IS NULL) so the confirm-step tests
// can pick a known event_id up. Returns the inserted event_id.
func seedPendingConfigEvent(t *testing.T, db *sql.DB, endpointID, prevYAML, nextYAML, operator, requiresV, stateAfter string) int64 {
	t.Helper()
	now := time.Now().UTC()
	ackAt := now
	_, err := db.ExecContext(context.Background(),
		`INSERT INTO endpoint_config_event
            (endpoint_id, prev_yaml, next_yaml, operator, requires_v, ack_at, applied_at, state_after)
            VALUES (?, NULLIF(?, ''), ?, ?, ?, ?, NULL, ?)`,
		endpointID, prevYAML, nextYAML, operator, requiresV, ackAt, stateAfter)
	if err != nil {
		t.Fatalf("seedPendingConfigEvent: %v", err)
	}
	id, err := lastEventID(t, db, endpointID)
	if err != nil {
		t.Fatalf("seedPendingConfigEvent last id: %v", err)
	}
	return id
}

// lastEventID returns the most recent event_id for an endpoint.
// Used by the seed helper to fetch the just-INSERTed rowid.
func lastEventID(t *testing.T, db *sql.DB, endpointID string) (int64, error) {
	t.Helper()
	var id int64
	err := db.QueryRowContext(context.Background(),
		`SELECT event_id FROM endpoint_config_event
         WHERE endpoint_id = ? ORDER BY event_id DESC LIMIT 1`, endpointID).Scan(&id)
	return id, err
}

// callHandler runs h with a JSON body and a populated chi route ctx.
// Returns the recorder so the test can assert on status, headers, body.
func callHandler(h http.HandlerFunc, pattern, id, method string, body []byte) *httptest.ResponseRecorder {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req := httptest.NewRequest(method, "/"+strings.TrimLeft(pattern, "/"), reader).
		WithContext(chiRouteCtx(pattern, id))
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// ─────────────────────────────────────────────────────────────────────
// UpdateConfig (POST /api/v1/endpoints/{id}/config)
// ─────────────────────────────────────────────────────────────────────

// TestUpdateConfig_202_HappyPath: a valid POST returns 202 with
// phase=pending_overwrite and a new event_id; the audit chain
// receives a row with applied_at=NULL.
func TestUpdateConfig_202_HappyPath(t *testing.T) {
	t.Setenv("MIN_CONFIG_VERSION", "1.4.0")
	store := newEndpointTestStore(t)
	db := store.DB()
	apiSeedEndpoint(t, db, "ep-cfg-1", "connected")

	configH, _ := NewUpdateConfigHandler(db)
	body, _ := json.Marshal(map[string]string{
		"next_yaml":   "endpoint_class: self_service\nversion: 2\n",
		"requires_v":  "1.4.0",
		"operator":    "ops.zhangsan",
		"reason":      "季度升级",
	})
	rec := callHandler(configH, "/api/v1/endpoints/{id}/config", "ep-cfg-1", http.MethodPost, body)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d (want 202); body = %s", rec.Code, rec.Body.String())
	}
	var resp updateConfigResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v (body=%s)", err, rec.Body.String())
	}
	if resp.Phase != "pending_overwrite" {
		t.Errorf("phase = %q, want pending_overwrite", resp.Phase)
	}
	if resp.EndpointID != "ep-cfg-1" {
		t.Errorf("endpoint_id = %q, want ep-cfg-1", resp.EndpointID)
	}
	if resp.StateAfter != "connected" {
		t.Errorf("state_after = %q, want connected (no transition yet)", resp.StateAfter)
	}
	if resp.EventID == 0 {
		t.Errorf("event_id = 0, want non-zero")
	}
	// Verify the audit chain got the row in the right shape.
	var appliedAt sql.NullTime
	var stateAfter string
	if err := db.QueryRowContext(context.Background(),
		`SELECT applied_at, state_after FROM endpoint_config_event WHERE event_id = ?`,
		resp.EventID).Scan(&appliedAt, &stateAfter); err != nil {
		t.Fatalf("read back event row: %v", err)
	}
	if appliedAt.Valid {
		t.Errorf("applied_at = %v, want NULL (pending)", appliedAt.Time)
	}
	if stateAfter != "connected" {
		t.Errorf("state_after in db = %q, want connected", stateAfter)
	}
}

// TestUpdateConfig_400_MissingFields: each missing required field
// yields 400 with a code specific to the field.
func TestUpdateConfig_400_MissingFields(t *testing.T) {
	t.Setenv("MIN_CONFIG_VERSION", "1.4.0")
	store := newEndpointTestStore(t)
	db := store.DB()
	apiSeedEndpoint(t, db, "ep-cfg-2", "connected")
	configH, _ := NewUpdateConfigHandler(db)

	cases := []struct {
		name string
		body map[string]string
		code string
	}{
		{"missing next_yaml", map[string]string{"requires_v": "1.4.0", "operator": "ops"}, "next_yaml_required"},
		{"missing requires_v", map[string]string{"next_yaml": "v: 1", "operator": "ops"}, "requires_v_required"},
		{"missing operator", map[string]string{"next_yaml": "v: 1", "requires_v": "1.4.0"}, "operator_required"},
		{"blank next_yaml", map[string]string{"next_yaml": "   ", "requires_v": "1.4.0", "operator": "ops"}, "next_yaml_required"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body, _ := json.Marshal(tc.body)
			rec := callHandler(configH, "/api/v1/endpoints/{id}/config", "ep-cfg-2", http.MethodPost, body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
			}
			var env map[string]any
			_ = json.Unmarshal(rec.Body.Bytes(), &env)
			if env["error"] != tc.code {
				t.Errorf("error code = %v, want %q (body=%s)", env["error"], tc.code, rec.Body.String())
			}
		})
	}
}

// TestUpdateConfig_404_UnknownEndpoint: POST against an id not in
// the registry returns 404 with error="endpoint_not_found".
func TestUpdateConfig_404_UnknownEndpoint(t *testing.T) {
	t.Setenv("MIN_CONFIG_VERSION", "1.4.0")
	store := newEndpointTestStore(t)
	configH, _ := NewUpdateConfigHandler(store.DB())
	body, _ := json.Marshal(map[string]string{
		"next_yaml": "v: 1", "requires_v": "1.4.0", "operator": "ops",
	})
	rec := callHandler(configH, "/api/v1/endpoints/{id}/config", "ghost", http.MethodPost, body)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404; body=%s", rec.Code, rec.Body.String())
	}
	var env map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &env)
	if env["error"] != "endpoint_not_found" {
		t.Errorf("error = %v, want endpoint_not_found", env["error"])
	}
}

// TestUpdateConfig_400_BelowMinVersion: requires_v lower than
// MIN_CONFIG_VERSION yields 400 requires_v_below_min.
func TestUpdateConfig_400_BelowMinVersion(t *testing.T) {
	t.Setenv("MIN_CONFIG_VERSION", "1.4.0")
	store := newEndpointTestStore(t)
	db := store.DB()
	apiSeedEndpoint(t, db, "ep-cfg-3", "connected")
	configH, _ := NewUpdateConfigHandler(db)
	body, _ := json.Marshal(map[string]string{
		"next_yaml":  "v: 1",
		"requires_v": "1.0.0", // below min
		"operator":   "ops",
	})
	rec := callHandler(configH, "/api/v1/endpoints/{id}/config", "ep-cfg-3", http.MethodPost, body)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}
	var env map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &env)
	if env["error"] != "requires_v_below_min" {
		t.Errorf("error = %v, want requires_v_below_min", env["error"])
	}
}

// TestUpdateConfig_405_MethodNotAllowed: a non-POST request hits
// the method-allowlist and returns 405 with Allow: POST.
func TestUpdateConfig_405_MethodNotAllowed(t *testing.T) {
	t.Setenv("MIN_CONFIG_VERSION", "1.4.0")
	store := newEndpointTestStore(t)
	configH, _ := NewUpdateConfigHandler(store.DB())
	rec := callHandler(configH, "/api/v1/endpoints/{id}/config", "ep", http.MethodGet, nil)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405; body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Allow"); got != http.MethodPost {
		t.Errorf("Allow = %q, want %q", got, http.MethodPost)
	}
}

// ─────────────────────────────────────────────────────────────────────
// ConfirmConfig (POST /api/v1/endpoints/{id}/config/confirm)
// ─────────────────────────────────────────────────────────────────────

// TestConfirmConfig_200_HappyPath: the two-step approval flow.
// Step 1 (update) returns 202 + a pending event_id. Step 2
// (confirm) returns 200 + a new applied event_id. The audit chain
// now contains 2 rows for the endpoint: 1 pending, 1 applied.
func TestConfirmConfig_200_HappyPath(t *testing.T) {
	t.Setenv("MIN_CONFIG_VERSION", "1.4.0")
	store := newEndpointTestStore(t)
	db := store.DB()
	apiSeedEndpoint(t, db, "ep-cfm-1", "connected")

	configH, confirmH := NewUpdateConfigHandler(db)
	body, _ := json.Marshal(map[string]string{
		"next_yaml":  "endpoint_class: self_service\nversion: 3\n",
		"requires_v": "1.4.0",
		"operator":   "ops.zhangsan",
	})
	rec := callHandler(configH, "/api/v1/endpoints/{id}/config", "ep-cfm-1", http.MethodPost, body)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("step1 status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	var step1 updateConfigResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &step1)
	if step1.EventID == 0 {
		t.Fatalf("step1 event_id = 0")
	}

	// Step 2: confirm.
	confirmBody, _ := json.Marshal(map[string]any{
		"event_id": step1.EventID,
		"operator": "ops.lisi",
	})
	rec2 := callHandler(confirmH, "/api/v1/endpoints/{id}/config/confirm", "ep-cfm-1", http.MethodPost, confirmBody)
	if rec2.Code != http.StatusOK {
		t.Fatalf("step2 status = %d, want 200; body=%s", rec2.Code, rec2.Body.String())
	}
	var step2 confirmConfigResponse
	if err := json.Unmarshal(rec2.Body.Bytes(), &step2); err != nil {
		t.Fatalf("decode step2: %v (body=%s)", err, rec2.Body.String())
	}
	if step2.EndpointID != "ep-cfm-1" {
		t.Errorf("endpoint_id = %q, want ep-cfm-1", step2.EndpointID)
	}
	if step2.EventID == 0 || step2.EventID == step1.EventID {
		t.Errorf("step2 event_id = %d, want new non-zero distinct from step1 (%d)", step2.EventID, step1.EventID)
	}
	if step2.StateAfter != "connected" {
		t.Errorf("state_after = %q, want connected", step2.StateAfter)
	}

	// Audit chain should now have 2 rows for the endpoint.
	var count int
	if err := db.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM endpoint_config_event WHERE endpoint_id = ?`,
		"ep-cfm-1").Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 2 {
		t.Errorf("audit chain count = %d, want 2 (1 pending + 1 applied)", count)
	}
	// The original row remains pending (applied_at=NULL); the new row is applied.
	var applied int
	if err := db.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM endpoint_config_event WHERE endpoint_id = ? AND applied_at IS NOT NULL`,
		"ep-cfm-1").Scan(&applied); err != nil {
		t.Fatalf("count applied: %v", err)
	}
	if applied != 1 {
		t.Errorf("applied rows = %d, want 1", applied)
	}
}

// TestConfirmConfig_404_UnknownEvent: a /confirm with a bogus
// event_id returns 404 with code=pending_event_not_found.
func TestConfirmConfig_404_UnknownEvent(t *testing.T) {
	t.Setenv("MIN_CONFIG_VERSION", "1.4.0")
	store := newEndpointTestStore(t)
	db := store.DB()
	apiSeedEndpoint(t, db, "ep-cfm-2", "connected")
	_, confirmH := NewUpdateConfigHandler(db)
	body, _ := json.Marshal(map[string]any{"event_id": 999999, "operator": "ops"})
	rec := callHandler(confirmH, "/api/v1/endpoints/{id}/config/confirm", "ep-cfm-2", http.MethodPost, body)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404; body=%s", rec.Code, rec.Body.String())
	}
	var env map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &env)
	if env["error"] != "pending_event_not_found" {
		t.Errorf("error = %v, want pending_event_not_found", env["error"])
	}
}

// TestConfirmConfig_400_MissingFields: missing event_id or operator.
func TestConfirmConfig_400_MissingFields(t *testing.T) {
	t.Setenv("MIN_CONFIG_VERSION", "1.4.0")
	store := newEndpointTestStore(t)
	db := store.DB()
	apiSeedEndpoint(t, db, "ep-cfm-3", "connected")
	_, confirmH := NewUpdateConfigHandler(db)

	body, _ := json.Marshal(map[string]string{"operator": "ops"}) // event_id missing
	rec := callHandler(confirmH, "/api/v1/endpoints/{id}/config/confirm", "ep-cfm-3", http.MethodPost, body)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}
	var env map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &env)
	if env["error"] != "event_id_required" {
		t.Errorf("error = %v, want event_id_required", env["error"])
	}
}

// ─────────────────────────────────────────────────────────────────────
// ListHistory (GET /api/v1/endpoints/{id}/history.yaml)
// ─────────────────────────────────────────────────────────────────────

// TestListHistory_200_YAMLStream: with two seeded events the
// handler returns a 200 with text/x-yaml and a `---`-separated
// multi-document stream. The first document corresponds to the
// most recent event; both state_after values appear.
func TestListHistory_200_YAMLStream(t *testing.T) {
	t.Setenv("MIN_CONFIG_VERSION", "1.4.0")
	store := newEndpointTestStore(t)
	db := store.DB()
	apiSeedEndpoint(t, db, "ep-hist-1", "connected")
	seedPendingConfigEvent(t, db, "ep-hist-1", "", "v: 1\n", "ops.a", "1.4.0", "connected")
	seedPendingConfigEvent(t, db, "ep-hist-1", "v: 1\n", "v: 2\n", "ops.b", "1.4.0", "connected")

	h := NewListHistoryHandler(db)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/endpoints/ep-hist-1/history.yaml", nil).
		WithContext(chiRouteCtx("/api/v1/endpoints/{id}/history.yaml", "ep-hist-1"))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/x-yaml") {
		t.Errorf("Content-Type = %q, want application/x-yaml...", ct)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "---") {
		t.Errorf("body lacks document separator; body=%q", body)
	}
	if !strings.Contains(body, "operator: ops.b") || !strings.Contains(body, "operator: ops.a") {
		t.Errorf("body missing operator rows; body=%q", body)
	}
	if !strings.Contains(body, "state_after: connected") {
		t.Errorf("body missing state_after: body=%q", body)
	}
	if !strings.Contains(body, "prev_yaml: |") {
		t.Errorf("body missing prev_yaml block scalar: body=%q", body)
	}
}

// TestListHistory_200_EmptyChain: a registered endpoint with no
// config events still returns 200 (no 404), with an empty body.
func TestListHistory_200_EmptyChain(t *testing.T) {
	t.Setenv("MIN_CONFIG_VERSION", "1.4.0")
	store := newEndpointTestStore(t)
	db := store.DB()
	apiSeedEndpoint(t, db, "ep-hist-2", "pending")
	h := NewListHistoryHandler(db)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/endpoints/ep-hist-2/history.yaml", nil).
		WithContext(chiRouteCtx("/api/v1/endpoints/{id}/history.yaml", "ep-hist-2"))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if rec.Body.Len() != 0 {
		t.Errorf("body = %q, want empty", rec.Body.String())
	}
}

// TestListHistory_400_InvalidLimit: limit=0 and limit=10001 (or
// other invalid forms) yield 400 with a code specific to the
// failure.
func TestListHistory_400_InvalidLimit(t *testing.T) {
	t.Setenv("MIN_CONFIG_VERSION", "1.4.0")
	store := newEndpointTestStore(t)
	db := store.DB()
	apiSeedEndpoint(t, db, "ep-hist-3", "pending")
	h := NewListHistoryHandler(db)

	cases := []struct {
		name string
		url  string
		code string
	}{
		{"limit zero", "/api/v1/endpoints/ep-hist-3/history.yaml?limit=0", "invalid_limit"},
		{"limit negative", "/api/v1/endpoints/ep-hist-3/history.yaml?limit=-5", "invalid_limit"},
		{"limit non-numeric", "/api/v1/endpoints/ep-hist-3/history.yaml?limit=abc", "invalid_limit"},
		{"limit too large", "/api/v1/endpoints/ep-hist-3/history.yaml?limit=10001", "limit_too_large"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.url, nil).
				WithContext(chiRouteCtx("/api/v1/endpoints/{id}/history.yaml", "ep-hist-3"))
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
			}
			var env map[string]any
			_ = json.Unmarshal(rec.Body.Bytes(), &env)
			if env["error"] != tc.code {
				t.Errorf("error = %v, want %q", env["error"], tc.code)
			}
		})
	}
}

// TestListHistory_405_MethodNotAllowed: a non-GET on history
// returns 405 with Allow: GET.
func TestListHistory_405_MethodNotAllowed(t *testing.T) {
	store := newEndpointTestStore(t)
	h := NewListHistoryHandler(store.DB())
	req := httptest.NewRequest(http.MethodPost, "/api/v1/endpoints/x/history.yaml", nil).
		WithContext(chiRouteCtx("/api/v1/endpoints/{id}/history.yaml", "x"))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", rec.Code)
	}
	if got := rec.Header().Get("Allow"); got != http.MethodGet {
		t.Errorf("Allow = %q, want GET", got)
	}
}

// ─────────────────────────────────────────────────────────────────────
// Heartbeat (POST /api/v1/endpoints/{id}/heartbeat)
// ─────────────────────────────────────────────────────────────────────

// TestHeartbeat_401_NoToken: HEARTBEAT_TOKEN is empty (fail-closed)
// so the request returns 401 even with a Bearer token set; the
// WWW-Authenticate header is set per the spec.
func TestHeartbeat_401_NoToken(t *testing.T) {
	t.Setenv("HEARTBEAT_TOKEN", "") // fail-closed
	store := newEndpointTestStore(t)
	db := store.DB()
	apiSeedEndpoint(t, db, "ep-hb-1", "connected")
	sm, err := state.NewAt(state.StateConnected)
	if err != nil {
		t.Fatalf("NewAt: %v", err)
	}
	hub := NewHub()
	h := NewHeartbeatHandler(db, sm, hub)
	body, _ := json.Marshal(map[string]any{"bastion_status": "reachable"})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/endpoints/ep-hb-1/heartbeat", bytes.NewReader(body)).
		WithContext(chiRouteCtx("/api/v1/endpoints/{id}/heartbeat", "ep-hb-1"))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer anything")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401; body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("WWW-Authenticate"); got == "" {
		t.Errorf("WWW-Authenticate header missing")
	}
}

// TestHeartbeat_401_WrongToken: token set but mismatched → 401.
func TestHeartbeat_401_WrongToken(t *testing.T) {
	t.Setenv("HEARTBEAT_TOKEN", "correct-token-xyz")
	store := newEndpointTestStore(t)
	db := store.DB()
	apiSeedEndpoint(t, db, "ep-hb-2", "connected")
	sm, _ := state.NewAt(state.StateConnected)
	hub := NewHub()
	h := NewHeartbeatHandler(db, sm, hub)
	body, _ := json.Marshal(map[string]string{"bastion_status": "reachable"})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/endpoints/ep-hb-2/heartbeat", bytes.NewReader(body)).
		WithContext(chiRouteCtx("/api/v1/endpoints/{id}/heartbeat", "ep-hb-2"))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer wrong-token")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401; body=%s", rec.Code, rec.Body.String())
	}
}

// TestHeartbeat_404_UnknownEndpoint: token matches but the
// endpoint is not in the registry → 404 endpoint_not_found.
func TestHeartbeat_404_UnknownEndpoint(t *testing.T) {
	t.Setenv("HEARTBEAT_TOKEN", "tok-1")
	store := newEndpointTestStore(t)
	db := store.DB()
	sm, _ := state.NewAt(state.StateConnected)
	hub := NewHub()
	h := NewHeartbeatHandler(db, sm, hub)
	body, _ := json.Marshal(map[string]string{"bastion_status": "reachable"})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/endpoints/ghost/heartbeat", bytes.NewReader(body)).
		WithContext(chiRouteCtx("/api/v1/endpoints/{id}/heartbeat", "ghost"))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer tok-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404; body=%s", rec.Code, rec.Body.String())
	}
	var env map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &env)
	if env["error"] != "endpoint_not_found" {
		t.Errorf("error = %v, want endpoint_not_found", env["error"])
	}
}

// TestHeartbeat_400_InvalidBastionStatus: an enum value outside
// the closed set yields 400 invalid_bastion_status.
func TestHeartbeat_400_InvalidBastionStatus(t *testing.T) {
	t.Setenv("HEARTBEAT_TOKEN", "tok-2")
	store := newEndpointTestStore(t)
	db := store.DB()
	apiSeedEndpoint(t, db, "ep-hb-3", "connected")
	sm, _ := state.NewAt(state.StateConnected)
	hub := NewHub()
	h := NewHeartbeatHandler(db, sm, hub)
	body, _ := json.Marshal(map[string]string{"bastion_status": "almost_reachable"})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/endpoints/ep-hb-3/heartbeat", bytes.NewReader(body)).
		WithContext(chiRouteCtx("/api/v1/endpoints/{id}/heartbeat", "ep-hb-3"))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer tok-2")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}
	var env map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &env)
	if env["error"] != "invalid_bastion_status" {
		t.Errorf("error = %v, want invalid_bastion_status", env["error"])
	}
}

// TestHeartbeat_200_HappyPath: token matches, endpoint exists,
// state=connected (no transition), valid bastion_status → 200
// with current_state echoed back and a heartbeat_log row written.
func TestHeartbeat_200_HappyPath(t *testing.T) {
	t.Setenv("HEARTBEAT_TOKEN", "tok-3")
	store := newEndpointTestStore(t)
	db := store.DB()
	apiSeedEndpoint(t, db, "ep-hb-4", "connected")
	sm, _ := state.NewAt(state.StateConnected)
	hub := NewHub()
	h := NewHeartbeatHandler(db, sm, hub)
	rtt := 87
	body, _ := json.Marshal(map[string]any{
		"rtt_ms":         rtt,
		"bastion_status": "reachable",
		"payload_digest": "sha256:abc",
	})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/endpoints/ep-hb-4/heartbeat", bytes.NewReader(body)).
		WithContext(chiRouteCtx("/api/v1/endpoints/{id}/heartbeat", "ep-hb-4"))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer tok-3")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var resp heartbeatResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp.EndpointID != "ep-hb-4" {
		t.Errorf("endpoint_id = %q, want ep-hb-4", resp.EndpointID)
	}
	if resp.CurrentState != "connected" {
		t.Errorf("current_state = %q, want connected", resp.CurrentState)
	}
	if resp.StateChanged {
		t.Errorf("state_changed = true, want false (already connected)")
	}
	if resp.HeartbeatID == 0 {
		t.Errorf("heartbeat_id = 0, want non-zero")
	}
	// heartbeat_log should now have 1 row.
	var hbCount int
	if err := db.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM heartbeat_log WHERE endpoint_id = ?`, "ep-hb-4").Scan(&hbCount); err != nil {
		t.Fatalf("count heartbeat_log: %v", err)
	}
	if hbCount != 1 {
		t.Errorf("heartbeat_log rows = %d, want 1", hbCount)
	}
}

// ─────────────────────────────────────────────────────────────────────
// Settings (GET /api/v1/settings) — T12 already covers this; T35
// re-asserts it to round out the §3 status-code matrix in one place.
// ─────────────────────────────────────────────────────────────────────

// TestSettingsHandler_200: a clean GET returns 200 with the
// min_config_version, server_time, schema_version triple.
func TestSettingsHandler_200(t *testing.T) {
	t.Setenv("MIN_CONFIG_VERSION", "1.4.0")
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/settings", nil)
	NewSettingsHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body["min_config_version"] != "1.4.0" {
		t.Errorf("min_config_version = %v, want 1.4.0", body["min_config_version"])
	}
	if body["server_time"] == nil {
		t.Errorf("server_time missing")
	}
	if body["schema_version"] == nil {
		t.Errorf("schema_version missing")
	}
}
