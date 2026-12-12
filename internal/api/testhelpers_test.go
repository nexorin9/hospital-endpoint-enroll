// Package api — testhelpers_test.go
//
// Shared helpers used by the handler tests in this package:
//
//   - chiRouteCtx: attach a chi-style route context (with the {id}
//     param) to a plain httptest.NewRequest, so a bare
//     http.HandlerFunc that uses chi.URLParam can be exercised
//     without a full chi.Mux.
//
// We keep this in a separate file so the helpers can be re-used
// across handler test files (handlers_endpoint_test.go,
// handlers_settings_test.go, future audit / gateway handler tests)
// without each file re-declaring its own copy.
package api

import (
	"context"
	"net/http"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/pipeline"
)

// chiRouteCtx returns a request context with a chi.RouteCtx keyed
// for the given pattern + param value. The bare-handler tests use
// this so the handler can call chi.URLParam(r, "id") and read the
// value we passed.
//
// Example:
//
//	rctx := chiRouteCtx("/api/v1/endpoints/{id}", "abc123")
//	req := httptest.NewRequest(http.MethodGet, "/api/v1/endpoints/abc123", nil).
//	    WithContext(rctx)
//
// In production the chi.Mux populates RouteCtx before invoking the
// handler; this helper reproduces that for the bare-handler unit
// tests where we want to skip the router and exercise the handler
// directly.
func chiRouteCtx(pattern, id string) context.Context {
	rctx := chi.NewRouteContext()
	rctx.RoutePatterns = []string{pattern}
	// chi stores URL params as a map[string]string on RouteCtx; the
	// public access path is chi.URLParam, which reads from
	// URLParams after copyParams.
	if id != "" {
		rctx.URLParams.Add("id", id)
	}
	return context.WithValue(context.Background(), chi.RouteCtxKey, rctx)
}

// useSampleInventory points the pipeline's stage-1 inventory reader at
// the repository's examples/inventory.sample.json. go test runs each
// package with its working directory set to the package source dir
// (internal/api), so the reader's default relative path
// ("examples/inventory.sample.json") does not resolve from here. We
// derive the absolute path from this file's location instead of from
// the CWD so the helper is independent of how go test was invoked.
func useSampleInventory(t *testing.T) {
	t.Helper()
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("useSampleInventory: runtime.Caller failed")
	}
	p := filepath.Join(filepath.Dir(thisFile), "..", "..", "examples", "inventory.sample.json")
	t.Setenv(pipeline.InventoryEnvVar, p)
}

// _ silences the import of net/http if a future test file removes
// its only http use. Keeping the import in this file means every
// test file that imports this helper implicitly also imports the
// http package.
var _ = http.MethodGet
