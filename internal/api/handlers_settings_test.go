package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// TestSettingsHandlerGETHappyPath pins the canonical response shape:
// GET /api/v1/endpoint-registry/settings returns 200 + a JSON body
// containing min_config_version (echoed from env), server_time
// (RFC3339), and schema_version. The test uses t.Setenv so the env
// change is reverted at the end of the test, which keeps the test
// order-independent within the package.
func TestSettingsHandlerGETHappyPath(t *testing.T) {
	t.Setenv("MIN_CONFIG_VERSION", "1.4.0")

	h := NewSettingsHandler()
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet,
		"/api/v1/endpoint-registry/settings", nil)
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %q", rr.Code, rr.Body.String())
	}
	if ct := rr.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("Content-Type = %q, want application/json prefix", ct)
	}
	if cc := rr.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", cc)
	}

	var got SettingsResponse
	if err := json.NewDecoder(rr.Body).Decode(&got); err != nil {
		t.Fatalf("decode body: %v; body = %q", err, rr.Body.String())
	}
	if got.MinConfigVersion != "1.4.0" {
		t.Fatalf("MinConfigVersion = %q, want 1.4.0", got.MinConfigVersion)
	}
	// DefaultSchemaVersion is a configversion-package constant; the
	// api tests don't import configversion directly to keep the
	// surface narrow, so we compare against the literal here.
	if got.SchemaVersion != "1.4.0" {
		t.Fatalf("SchemaVersion = %q, want 1.4.0", got.SchemaVersion)
	}
	if got.ServerTime == "" {
		t.Fatal("ServerTime is empty, want a non-empty RFC3339 timestamp")
	}
	// Loose RFC3339 check: must contain 'T'. A missing 'T' would
	// mean time.Format was passed the wrong layout.
	if !strings.Contains(got.ServerTime, "T") {
		t.Fatalf("ServerTime = %q, want RFC3339 with T separator", got.ServerTime)
	}
}

// TestSettingsHandlerEmptyEnv confirms that when MIN_CONFIG_VERSION
// is unset, the handler still returns 200 (with an empty
// min_config_version) instead of erroring. The fail-fast at startup
// is the serve command's job; the handler only reflects the env.
func TestSettingsHandlerEmptyEnv(t *testing.T) {
	// t.Setenv to "" is treated as "still set" by the stdlib; we
	// must explicitly unset to match the production startup
	// fail-fast precondition. Cleanup restores the prior value.
	prev, had := os.LookupEnv("MIN_CONFIG_VERSION")
	t.Cleanup(func() {
		if had {
			_ = os.Setenv("MIN_CONFIG_VERSION", prev)
		} else {
			_ = os.Unsetenv("MIN_CONFIG_VERSION")
		}
	})
	_ = os.Unsetenv("MIN_CONFIG_VERSION")

	h := NewSettingsHandler()
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet,
		"/api/v1/endpoint-registry/settings", nil)
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %q", rr.Code, rr.Body.String())
	}
	var got SettingsResponse
	if err := json.NewDecoder(rr.Body).Decode(&got); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if got.MinConfigVersion != "" {
		t.Fatalf("MinConfigVersion = %q, want empty when env is unset", got.MinConfigVersion)
	}
}

// TestSettingsHandlerRejectsNonGET covers the method-allowlist
// contract: only GET is accepted. A POST/PUT/DELETE returns 405 +
// Allow: GET, which is the standard http.Error convention.
func TestSettingsHandlerRejectsNonGET(t *testing.T) {
	h := NewSettingsHandler()
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(method,
				"/api/v1/endpoint-registry/settings", nil)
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
