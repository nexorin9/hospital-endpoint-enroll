package itsm_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/integrations/itsm"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

func newStore(t *testing.T) *storage.Store {
	t.Helper()
	t.Setenv("DB_PATH", filepath.Join(t.TempDir(), "itsm.db"))
	store, err := storage.NewStore(context.Background())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func newClient(t *testing.T, handler http.HandlerFunc) *itsm.Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	t.Setenv("ITSM_CLIENT_ID", "client-id")
	t.Setenv("ITSM_CLIENT_SECRET", "client-secret")
	store := newStore(t)
	// pending_itsm_audit.endpoint_id has a FK to endpoint_registry, so the
	// tests must seed the registry row the parked payload refers to.
	_, err := store.ExecContext(context.Background(), `INSERT INTO endpoint_registry
		(endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
		 endpoint_config_version, config_schema_version, current_state,
		 bastion_account, bastion_ref, mdm_ref)
		VALUES ('ep-1', 'SN-1', 'ZC-1', 'self_service', '{}', 1, '1.4.0',
		        'pending', 'acct-1', 'bastion-ref', 'mdm-ref')`)
	if err != nil {
		t.Fatalf("seed endpoint: %v", err)
	}
	return &itsm.Client{
		BaseURL:    server.URL,
		HTTPClient: &http.Client{Timeout: 2 * time.Second},
		Store:      store,
	}
}

func writeToken(t *testing.T, w http.ResponseWriter, expiresIn int) {
	t.Helper()
	if err := json.NewEncoder(w).Encode(map[string]any{
		"access_token": "tok-1",
		"expires_in":   expiresIn,
		"token_type":   "Bearer",
	}); err != nil {
		t.Errorf("encode token: %v", err)
	}
}

func TestCreateIncidentSuccess(t *testing.T) {
	tokenCalls := 0
	client := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/oauth/token":
			tokenCalls++
			writeToken(t, w, 300)
		case r.URL.Path == "/api/v1/incidents" && r.Method == http.MethodPost:
			if got := r.Header.Get("Authorization"); got != "Bearer tok-1" {
				t.Errorf("unexpected Authorization %q", got)
			}
			w.WriteHeader(http.StatusCreated)
			fmt.Fprint(w, `{"id":"INC-1"}`)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
	})
	id, err := client.CreateIncident(context.Background(), []byte(`{"endpoint_id":"ep-1","title":"timeout"}`))
	if err != nil || id != "INC-1" {
		t.Fatalf("CreateIncident = %q, %v", id, err)
	}
	if tokenCalls != 1 {
		t.Fatalf("expected 1 token fetch, got %d", tokenCalls)
	}
	var count int
	if err := client.Store.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM incident_map WHERE incident_id = 'INC-1'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("incident_map should mirror the created incident, got %d rows", count)
	}
}

func TestTokenCacheRefreshesAt60sWindow(t *testing.T) {
	tokenCalls := 0
	incidentCalls := 0
	client := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/oauth/token":
			tokenCalls++
			// 90s > the 60s refresh window, so the cache should be reused.
			writeToken(t, w, 90)
		case r.URL.Path == "/api/v1/incidents":
			incidentCalls++
			w.WriteHeader(http.StatusCreated)
			fmt.Fprintf(w, `{"id":"INC-%d"}`, incidentCalls)
		}
	})
	payload := []byte(`{"endpoint_id":"ep-1"}`)
	if _, err := client.CreateIncident(context.Background(), payload); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CreateIncident(context.Background(), payload); err != nil {
		t.Fatal(err)
	}
	if tokenCalls != 1 {
		t.Fatalf("second call should reuse cached token, token fetches=%d", tokenCalls)
	}
	client.ExpireCachedToken()
	if _, err := client.CreateIncident(context.Background(), payload); err != nil {
		t.Fatal(err)
	}
	if tokenCalls != 2 {
		t.Fatalf("expired cache should trigger refresh, token fetches=%d", tokenCalls)
	}
}

func TestTimeoutReplayDoesNotDuplicateParkedRow(t *testing.T) {
	postCalls := 0
	client := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/oauth/token":
			writeToken(t, w, 300)
		case r.URL.Path == "/api/v1/incidents":
			postCalls++
			time.Sleep(90 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
			fmt.Fprint(w, `{"id":"INC-late"}`)
		}
	})
	client.HTTPClient.Timeout = 20 * time.Millisecond
	payload := []byte(`{"endpoint_id":"ep-1","title":"slow"}`)
	for i := 0; i < 2; i++ {
		id, err := client.CreateIncident(context.Background(), payload)
		if id != "" || !errors.Is(err, itsm.ErrTransport) {
			t.Fatalf("call %d: id=%q err=%v", i, id, err)
		}
	}
	if postCalls != 6 {
		t.Fatalf("expected 3 attempts per call, got %d total posts", postCalls)
	}
	var count int
	if err := client.Store.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM pending_itsm_audit WHERE endpoint_id = 'ep-1'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("payload_digest idempotency broken: %d parked rows, want 1", count)
	}
}

func Test5xxThreeAttemptsThenEscalatesToManual(t *testing.T) {
	postCalls := 0
	client := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/oauth/token":
			writeToken(t, w, 300)
		case r.URL.Path == "/api/v1/incidents":
			postCalls++
			w.WriteHeader(http.StatusBadGateway)
		}
	})
	_, err := client.CreateIncident(context.Background(), []byte(`{"endpoint_id":"ep-1"}`))
	if !errors.Is(err, itsm.ErrServer) {
		t.Fatalf("expected ErrServer, got %v", err)
	}
	if postCalls != 3 {
		t.Fatalf("5xx should be attempted 3 times, got %d", postCalls)
	}
	var lastError string
	var retryCount int
	if err := client.Store.QueryRowContext(context.Background(),
		`SELECT last_error, retry_count FROM pending_itsm_audit WHERE endpoint_id = 'ep-1'`).
		Scan(&lastError, &retryCount); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(lastError, "escalated_to_manual") {
		t.Errorf("parked row should be escalated to manual: %q", lastError)
	}
	if retryCount != 3 {
		t.Errorf("parked retry_count = %d, want 3", retryCount)
	}
}

func TestGetIncidentMirrorsStatus(t *testing.T) {
	client := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/oauth/token":
			writeToken(t, w, 300)
		case strings.HasPrefix(r.URL.Path, "/api/v1/incidents/"):
			fmt.Fprint(w, `{"id":"INC-9","endpoint_id":"ep-9","status":"in_progress","updated_at":"2026-01-01T00:00:00Z"}`)
		}
	})
	status, err := client.GetIncident(context.Background(), "INC-9")
	if err != nil {
		t.Fatalf("GetIncident: %v", err)
	}
	if status.IncidentID != "INC-9" || status.EndpointID != "ep-9" || status.Status != "in_progress" {
		t.Fatalf("unexpected status: %+v", status)
	}
	var mirrored string
	if err := client.Store.QueryRowContext(context.Background(),
		`SELECT status FROM incident_map WHERE incident_id = 'INC-9'`).Scan(&mirrored); err != nil {
		t.Fatal(err)
	}
	if mirrored != "in_progress" {
		t.Fatalf("incident_map status = %q", mirrored)
	}
}

func TestNewRequiresBaseURL(t *testing.T) {
	t.Setenv("ITSM_BASE_URL", "")
	if _, err := itsm.New(); !errors.Is(err, itsm.ErrConfigMissing) {
		t.Fatalf("expected ErrConfigMissing, got %v", err)
	}
	t.Setenv("ITSM_BASE_URL", "http://itsm.example/")
	if client, err := itsm.New(); err != nil || client.HTTPClient == nil {
		t.Fatalf("New: client=%+v err=%v", client, err)
	}
}
