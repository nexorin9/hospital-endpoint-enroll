// Package api: server_test.go covers the chi server, the middleware
// chain (requestID / slogRequest / recoverer), and the two fail-fast
// startup gates (MIN_CONFIG_VERSION + DB_PATH). All tests are unit
// tests — they do not bind a TCP port. The SUT is srv.Handler()
// wrapped in httptest.NewRecorder (synchronous) or, for the recoverer
// test, a direct call with a panicking handler.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/configversion"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/state"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// withEnv sets env for the duration of fn, restoring the previous
// value (or removing the var if it was unset) on return.
func withEnv(t *testing.T, key, val string, fn func()) {
	t.Helper()
	prev, had := os.LookupEnv(key)
	if val == "" {
		_ = os.Unsetenv(key)
	} else {
		if err := os.Setenv(key, val); err != nil {
			t.Fatalf("setenv %s: %v", key, err)
		}
	}
	defer func() {
		if had {
			_ = os.Setenv(key, prev)
		} else {
			_ = os.Unsetenv(key)
		}
	}()
	fn()
}

func tempDBPath(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	return filepath.Join(dir, "agent.db")
}

// withServerDeps fills in the dependencies NewServer now requires at
// boot (Store / Hub / StateMachine). storage.NewStore reads DB_PATH
// from the environment, so we point it at the same path we hand to
// ServerConfig.DBPath. Call only from happy-path tests — the
// fail-fast gate tests deliberately omit fields and must stay bare.
func withServerDeps(t *testing.T, cfg ServerConfig) ServerConfig {
	t.Helper()
	t.Setenv("DB_PATH", cfg.DBPath)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	cfg.Store = store
	cfg.Hub = NewHub()
	cfg.StateMachine = state.New()
	return cfg
}

// TestServerStartupHappy — both gates satisfied, server boots.
func TestServerStartupHappy(t *testing.T) {
	withEnv(t, configversion.EnvKey, "1.0.0", func() {
		srv, err := NewServer(withServerDeps(t, ServerConfig{
			DBPath:     tempDBPath(t),
			ListenAddr: "127.0.0.1:0", // 0 means kernel-assigned, but we never bind in NewServer
		}))
		if err != nil {
			t.Fatalf("NewServer happy path failed: %v", err)
		}
		if srv == nil || srv.Handler() == nil {
			t.Fatal("NewServer returned nil server or nil handler")
		}
		if srv.Addr() != "127.0.0.1:0" {
			t.Errorf("expected Addr() to echo config, got %q", srv.Addr())
		}
	})
}

// TestServerStartupFailsWithoutMinConfigVersion — first gate fires.
func TestServerStartupFailsWithoutMinConfigVersion(t *testing.T) {
	withEnv(t, configversion.EnvKey, "", func() {
		_, err := NewServer(ServerConfig{DBPath: tempDBPath(t)})
		if err == nil {
			t.Fatal("expected NewServer to fail when MIN_CONFIG_VERSION is empty")
		}
		if !strings.Contains(err.Error(), "MIN_CONFIG_VERSION") {
			t.Errorf("expected error to mention MIN_CONFIG_VERSION, got: %v", err)
		}
	})
}

// TestServerStartupFailsWithoutDBPath — second gate fires (no DBPath).
func TestServerStartupFailsWithoutDBPath(t *testing.T) {
	withEnv(t, configversion.EnvKey, "1.0.0", func() {
		_, err := NewServer(ServerConfig{})
		if err == nil {
			t.Fatal("expected NewServer to fail when DBPath is empty")
		}
		if !strings.Contains(err.Error(), "DBPath") {
			t.Errorf("expected error to mention DBPath, got: %v", err)
		}
	})
}

// TestServerStartupFailsWhenDBPathUnwritable — second gate fires
// when the path can't be opened for write. We pass a path that is an
// existing directory: os.OpenFile fails on a directory with O_RDWR
// (EISDIR on Linux, ERROR_ACCESS_DENIED on Windows) but the parent
// MkdirAll succeeds, so the error surface is the DB_PATH one rather
// than the mkdir one. Cross-platform safe.
func TestServerStartupFailsWhenDBPathUnwritable(t *testing.T) {
	withEnv(t, configversion.EnvKey, "1.0.0", func() {
		dir := t.TempDir() // already exists as a directory
		_, err := NewServer(ServerConfig{DBPath: dir})
		if err == nil {
			t.Fatal("expected NewServer to fail when DBPath is not writable")
		}
		// Error must reference the gate, not be some unrelated nil
		// dereference. Accept either "DB_PATH" (the OpenFile gate) or
		// "db dir" (the MkdirAll gate, only on truly bad input).
		if !strings.Contains(err.Error(), "DB_PATH") && !strings.Contains(err.Error(), "db dir") {
			t.Errorf("expected error to mention DB_PATH or db dir, got: %v", err)
		}
	})
}

// TestHealthz — well-known route, 200 + {"status":"ok"}.
func TestHealthz(t *testing.T) {
	withEnv(t, configversion.EnvKey, "1.0.0", func() {
		srv, err := NewServer(withServerDeps(t, ServerConfig{DBPath: tempDBPath(t)}))
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		var body map[string]string
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("healthz body not JSON: %v", err)
		}
		if body["status"] != "ok" {
			t.Errorf("expected status=ok, got %q", body["status"])
		}
		if got := rec.Header().Get("X-Request-Id"); len(got) < 8 {
			t.Errorf("expected X-Request-Id to be set, got %q", got)
		}
	})
}

// TestReadyzHappy — MIN_CONFIG_VERSION loaded → 200 + status=ready.
func TestReadyzHappy(t *testing.T) {
	withEnv(t, configversion.EnvKey, "2.0.0", func() {
		srv, err := NewServer(withServerDeps(t, ServerConfig{DBPath: tempDBPath(t)}))
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, `"status":"ready"`) {
			t.Errorf("expected status=ready, got %s", body)
		}
		if !strings.Contains(body, `"min_config_version":"2.0.0"`) {
			t.Errorf("expected min_config_version=2.0.0, got %s", body)
		}
	})
}

// TestRequestIDGeneratesWhenAbsent — middleware produces a 32-char
// hex id when the client does not send X-Request-Id.
func TestRequestIDGeneratesWhenAbsent(t *testing.T) {
	withEnv(t, configversion.EnvKey, "1.0.0", func() {
		srv, err := NewServer(withServerDeps(t, ServerConfig{DBPath: tempDBPath(t)}))
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		srv.Handler().ServeHTTP(rec, req)
		id := rec.Header().Get(HeaderRequestID)
		if len(id) != 32 {
			t.Errorf("expected 32-char request id, got %d chars: %q", len(id), id)
		}
		for i, c := range id {
			ok := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
			if !ok {
				t.Errorf("expected lowercase hex at pos %d, got %q in %q", i, c, id)
			}
		}
	})
}

// TestRequestIDHonoursValidIncoming — middleware accepts a well-formed
// incoming X-Request-Id and echoes it.
func TestRequestIDHonoursValidIncoming(t *testing.T) {
	withEnv(t, configversion.EnvKey, "1.0.0", func() {
		srv, err := NewServer(withServerDeps(t, ServerConfig{DBPath: tempDBPath(t)}))
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		incoming := "client-req-abcd1234" // 19 chars, [a-z0-9-] only
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		req.Header.Set(HeaderRequestID, incoming)
		srv.Handler().ServeHTTP(rec, req)
		if got := rec.Header().Get(HeaderRequestID); got != incoming {
			t.Errorf("expected echoed id %q, got %q", incoming, got)
		}
	})
}

// TestRequestIDRejectsUnsafeIncoming — middleware drops an unsafe
// incoming X-Request-Id (contains a control char) and generates a new
// one. This is the log-injection guard.
func TestRequestIDRejectsUnsafeIncoming(t *testing.T) {
	withEnv(t, configversion.EnvKey, "1.0.0", func() {
		srv, err := NewServer(withServerDeps(t, ServerConfig{DBPath: tempDBPath(t)}))
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		// Embed a newline that would corrupt the log line if echoed.
		unsafe := "abc\ndef-ghi-injection-attempt"
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		req.Header.Set(HeaderRequestID, unsafe)
		srv.Handler().ServeHTTP(rec, req)
		got := rec.Header().Get(HeaderRequestID)
		if got == unsafe {
			t.Fatalf("middleware echoed unsafe id verbatim: %q", got)
		}
		if strings.ContainsAny(got, "\r\n") {
			t.Fatalf("middleware generated id with newline: %q", got)
		}
	})
}

// TestRecovererCatchesPanic — when a handler panics, the response is
// 500 with a stable envelope and logs/panic.log gets a JSON line.
func TestRecovererCatchesPanic(t *testing.T) {
	panicLog := filepath.Join(t.TempDir(), "panic.log")
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	mw := recovererMiddleware(logger, panicLog)
	panicHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		panic("intentional_test_panic")
	})
	srv := mw(panicHandler)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/explode", nil)
	defer func() {
		if x := recover(); x != nil {
			t.Fatalf("middleware did not catch panic: %v\n%s", x, debug.Stack())
		}
	}()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500, got %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"error":"internal_error"`) {
		t.Errorf("expected stable error envelope, got %s", body)
	}
	b, err := os.ReadFile(panicLog)
	if err != nil {
		t.Fatalf("panic log not written: %v", err)
	}
	if !strings.Contains(string(b), "intentional_test_panic") {
		t.Errorf("panic log missing panic value: %s", b)
	}
	if !strings.Contains(string(b), `"level":"panic"`) {
		t.Errorf("panic log missing level field: %s", b)
	}
}

// TestRecovererPassesHappyThrough — non-panicking handlers return
// their normal response, recoverer is a no-op.
func TestRecovererPassesHappyThrough(t *testing.T) {
	mw := recovererMiddleware(slog.New(slog.NewJSONHandler(io.Discard, nil)), "")
	srv := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot)
		_, _ = w.Write([]byte("ok"))
	}))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusTeapot {
		t.Fatalf("expected 418, got %d", rec.Code)
	}
}

// TestSlogRequestEmitsLine — slogRequestMiddleware writes one JSON
// line per request. We capture it in a buffer and parse.
func TestSlogRequestEmitsLine(t *testing.T) {
	var buf bytes.Buffer
	var mu sync.Mutex
	logger := slog.New(slog.NewJSONHandler(&safeBuffer{buf: &buf, mu: &mu}, nil))

	mw := slogRequestMiddleware(logger)
	srv := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"x":1}`))
	}))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/widget", nil)
	srv.ServeHTTP(rec, req)

	mu.Lock()
	raw := buf.String()
	mu.Unlock()
	if !strings.Contains(raw, `"component":"api.request"`) {
		t.Errorf("slog line missing component: %s", raw)
	}
	if !strings.Contains(raw, `"status":202`) {
		t.Errorf("slog line missing status=202: %s", raw)
	}
	if !strings.Contains(raw, `"path":"/widget"`) {
		t.Errorf("slog line missing path: %s", raw)
	}
	if !strings.Contains(raw, `"request_id":`) {
		t.Errorf("slog line missing request_id: %s", raw)
	}
	if !strings.Contains(raw, `"latency_ms":`) {
		t.Errorf("slog line missing latency_ms: %s", raw)
	}
}

// TestSlogRequestStatusDefaultsTo200 — when a handler only calls
// Write without WriteHeader, the recorded status is 200 (Go's
// net/http behaviour, mirrored in responseRecorder).
func TestSlogRequestStatusDefaultsTo200(t *testing.T) {
	var buf bytes.Buffer
	var mu sync.Mutex
	logger := slog.New(slog.NewJSONHandler(&safeBuffer{buf: &buf, mu: &mu}, nil))
	mw := slogRequestMiddleware(logger)
	srv := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("hi"))
	}))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	srv.ServeHTTP(rec, req)
	mu.Lock()
	raw := buf.String()
	mu.Unlock()
	if !strings.Contains(raw, `"status":200`) {
		t.Errorf("expected default 200, got: %s", raw)
	}
}

// TestIsSafeRequestID — exhaustive unit test for the log-injection
// guard. Ensures well-formed ids pass and the obvious bad ones don't.
func TestIsSafeRequestID(t *testing.T) {
	good := []string{
		"abcd1234",                  // exactly 8
		strings.Repeat("a", 128),    // exactly 128
		"req-2026-10-15-abcd1234",   // 22 chars, mixed punct
		"client.req.1234567890abc",  // dots
		"abc_def_1234567890",        // underscores
	}
	for _, s := range good {
		if !isSafeRequestID(s) {
			t.Errorf("isSafeRequestID(%q) = false, want true", s)
		}
	}
	bad := []string{
		"",         // empty
		"short",    // too short
		strings.Repeat("a", 129),  // too long
		"has space",                // space
		"line\nbreak",              // newline
		"bell\x07char",             // control char
		"semicol;on",               // semicolon
		"<script>alert(1)</script>", // angle brackets
		"日本語テストabcdefg",         // non-ASCII
	}
	for _, s := range bad {
		if isSafeRequestID(s) {
			t.Errorf("isSafeRequestID(%q) = true, want false", s)
		}
	}
}

// TestNewRequestIDUnique — 100 generated ids should be distinct.
func TestNewRequestIDUnique(t *testing.T) {
	seen := make(map[string]struct{}, 100)
	for i := 0; i < 100; i++ {
		id := newRequestID()
		if len(id) != 32 {
			t.Fatalf("expected 32-char id, got %d chars: %q", len(id), id)
		}
		if _, dup := seen[id]; dup {
			t.Fatalf("collision after %d ids: %q", i, id)
		}
		seen[id] = struct{}{}
	}
}

// TestListenAndServeHonoursContextCancel — server returns within 2s
// when its ctx is cancelled. This is the graceful-shutdown path.
func TestListenAndServeHonoursContextCancel(t *testing.T) {
	withEnv(t, configversion.EnvKey, "1.0.0", func() {
		srv, err := NewServer(withServerDeps(t, ServerConfig{
			DBPath:     tempDBPath(t),
			ListenAddr: "127.0.0.1:0", // 0 → kernel-assigned; safer than a hard-coded port in parallel test runs
		}))
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- srv.ListenAndServe(ctx) }()
		// Give the goroutine a moment to enter ListenAndServe.
		time.Sleep(50 * time.Millisecond)
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("ListenAndServe returned error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("ListenAndServe did not return within 2s of ctx cancel")
		}
	})
}

// safeBuffer is a goroutine-safe io.Writer that wraps a *bytes.Buffer.
// slog's JSONHandler is concurrency-safe at the line level, but our
// test wants a single buffer; the mutex serialises appends.
type safeBuffer struct {
	buf *bytes.Buffer
	mu  *sync.Mutex
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}
