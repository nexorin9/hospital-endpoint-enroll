// Package api: server.go is the chi-based HTTP server that hosts the
// panel, the SSE stream, and the JSON handlers. It is the long-running
// process entry point: ListenAndServe blocks until ctx is cancelled or
// the listener dies.
//
// Layering:
//
//	NewServer        — fail-fast validation + wire middleware + build router
//	ListenAndServe   — non-blocking: spawns goroutine, returns when ctx dies
//	Handler          — returns the chi.Mux (used by httptest in tests)
//
// Fail-fast gates (run in this order, first failure returns):
//
//  1. MIN_CONFIG_VERSION must be present and non-empty
//     (configversion.MustLoadMinConfigVersion). Empty string here would
//     let the daemon boot without a version gate; the panel would then
//     show "no upgrade required" forever, which defeats the spec §3.5
//     acceptance.
//  2. DB_PATH must be writable: we touch the file with O_RDWR|O_CREATE
//     and immediately close. A read-only or missing dir fails here, not
//     on the first request, so the operator sees a clear "cannot write
//     to X" message at boot.
//
// Middleware order (outer to inner):
//
//	requestID → slogRequest → recoverer → handler
//
// requestID runs first so a panic still gets tagged with a request id
// in logs/panic.log. slogRequest runs second so the log line is emitted
// even on a panic (recoverer writes the response AFTER slogRequest has
// already observed the status). recoverer runs third to catch panics
// from the handler chain and emit a 500 with a stable error envelope.
//
// Threading: a single Server is safe to share across goroutines. The
// chi.Mux is concurrency-safe; http.Server handles its own accept
// loop. The slog logger is concurrency-safe.
package api

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/configversion"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/state"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

const (
	// DefaultListenAddr is the bind address used when ServerConfig.
	// ListenAddr is empty. 127.0.0.1 only — the panel is browser-served
	// from the same host, so binding 0.0.0.0 in production would expose
	// the unauthenticated panel to the LAN.
	DefaultListenAddr = "127.0.0.1:8080"

	// HeaderRequestID is the canonical header. Both directions:
	// incoming X-Request-Id is honoured if it is well-formed, and the
	// server echoes the id it used on the response so a panel XHR can
	// attach it to a bug report.
	HeaderRequestID = "X-Request-Id"

	// DefaultPanicLog is the file the recoverer middleware appends to
	// when it catches a panic. Kept separate from the slog stream so a
	// debugging operator can `tail -f logs/panic.log` without grepping
	// the JSON.
	DefaultPanicLog = "logs/panic.log"
)

// ctxKey is unexported on purpose — only this package writes/reads
// request ids in the request context.
type ctxKey string

const ctxKeyRequestID ctxKey = "request_id"

// ServerConfig is the set of knobs NewServer needs at boot. Anything
// that should be settable from env (LISTEN_ADDR, DB_PATH, MIN_CONFIG_VERSION)
// is read by the caller and passed in here — NewServer does not call
// os.Getenv directly, which keeps it testable.
type ServerConfig struct {
	// ListenAddr is the bind address. Empty → DefaultListenAddr.
	ListenAddr string

	// DBPath is the SQLite file the agent will own. Must be writable;
	// NewServer opens it O_RDWR|O_CREATE|0o600 and immediately closes
	// as a write-probe.
	DBPath string

	// PanicLog is the path the recoverer appends to on every caught
	// panic. Empty → DefaultPanicLog (relative to the working dir).
	PanicLog string

	// ReadTimeout / WriteTimeout bound each HTTP request. Zero means
	// "use the defaults" (30s read, 30s write, 10s read-header).
	ReadTimeout  time.Duration
	WriteTimeout time.Duration

	// Logger is the slog logger the slogRequest middleware writes one
	// line per request to. Nil → slog.Default() (slog Set by main).
	Logger *slog.Logger

	// Store is the SQLite-backed endpoint registry store. The
	// endpoints-API handlers (ListEndpoints / GetEndpoint /
	// EnrollEndpoint) and the SSE handler all read from and write to
	// this store. Required: NewServer returns an error if it is nil
	// and any of the endpoints-API routes would otherwise panic on a
	// nil-deref.
	Store *storage.Store

	// Hub is the SSE event hub the EnrollEndpoint handler publishes
	// stage events into and the /api/v1/events stream consumes. A
	// nil Hub would cause EnrollEndpoint to no-op the publish step
	// (defensive) rather than panic, but the /api/v1/events handler
	// would fail to mount — so we also gate on non-nil at boot.
	Hub *Hub

	// StateMachine is the per-endpoint state machine the heartbeat
	// handler validates transitions against. Required when the
	// heartbeat route is mounted (which is the default); we fail at
	// boot rather than 500 on the first agent ping so a misconfigured
	// deployment is loud, not silent.
	StateMachine *state.StateMachine
}

// Server is the long-running HTTP process. Construct with NewServer;
// run with ListenAndServe; tear down by cancelling the ctx passed to
// ListenAndServe.
type Server struct {
	cfg     ServerConfig
	router  *chi.Mux
	httpSrv *http.Server
	logger  *slog.Logger
}

// NewServer validates the fail-fast gates, wires the middleware chain,
// and mounts the well-known routes (healthz / readyz / settings). It
// does NOT bind the listener — that happens in ListenAndServe so the
// constructor can be called from a test that only needs the Handler
// (e.g. httptest.NewServer(srv.Handler())).
func NewServer(cfg ServerConfig) (*Server, error) {
	// 1. MIN_CONFIG_VERSION must be present.
	if _, err := configversion.MustLoadMinConfigVersion(); err != nil {
		return nil, fmt.Errorf("api: server startup gate failed (MIN_CONFIG_VERSION): %w", err)
	}

	// 2. DB_PATH must be writable.
	if cfg.DBPath == "" {
		return nil, errors.New("api: ServerConfig.DBPath is required")
	}
	if dir := filepath.Dir(cfg.DBPath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("api: mkdir db dir %q: %w", dir, err)
		}
	}
	probe, err := os.OpenFile(cfg.DBPath, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("api: DB_PATH %q not writable: %w", cfg.DBPath, err)
	}
	if err := probe.Close(); err != nil {
		return nil, fmt.Errorf("api: close db probe: %w", err)
	}

	addr := cfg.ListenAddr
	if addr == "" {
		addr = DefaultListenAddr
	}
	panicLog := cfg.PanicLog
	if panicLog == "" {
		panicLog = DefaultPanicLog
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	// 3. Store and Hub must both be present. The endpoints API and
	// the SSE stream both depend on them; mounting either without
	// the other would yield a partial surface that fails the panel
	// with 500s the first time it tries to use the missing half.
	if cfg.Store == nil {
		return nil, errors.New("api: ServerConfig.Store is required (registry)")
	}
	if cfg.Hub == nil {
		return nil, errors.New("api: ServerConfig.Hub is required (SSE)")
	}

	// 4. StateMachine must be present. The /api/v1/endpoints/{id}/heartbeat
	// route is mounted unconditionally (it is the inbound channel from the
	// endpoint agent and the panel is useless without it) and it validates
	// transitions against the StateMachine. We fail here rather than 500
	// on the first agent ping so a misconfigured deployment is loud.
	if cfg.StateMachine == nil {
		return nil, errors.New("api: ServerConfig.StateMachine is required (heartbeat transitions)")
	}

	router := chi.NewRouter()
	router.Use(requestIDMiddleware())
	router.Use(slogRequestMiddleware(logger))
	router.Use(recovererMiddleware(logger, panicLog))

	// Health probes — kept minimal so they don't pull in deps. The
	// panel can poll /healthz on its own schedule; /readyz reflects
	// the MIN_CONFIG_VERSION gate, which is the only "is the daemon
	// actually allowed to serve" signal we have at boot.
	router.Get("/healthz", healthzHandler())
	router.Get("/readyz", readyzHandler())

	// Existing settings handler (T13) is mounted unchanged.
	router.Get("/api/v1/endpoint-registry/settings", NewSettingsHandler())

	// T36 observability: 24h run summary and the alert ledger CSV export.
	// Both read the same registry DB the panel already owns.
	router.Get("/api/v1/summary", NewSummaryHandler(cfg.Store.DB()))
	router.Get("/api/v1/alerts/export.csv", NewAlertsExportHandler(cfg.Store.DB()))

	// §3 endpoints API: list (grouped by current_state), detail, and
	// the enroll POST. The SSE stream is mounted at /api/v1/events
	// (the same hub, but the route lives at the package root — see
	// sseHandler for the handler shape).
	store := cfg.Store
	hub := cfg.Hub
	router.Get("/api/v1/endpoints", NewListEndpointsHandler(store))
	router.Get("/api/v1/endpoints/{id}", NewGetEndpointHandler(store))
	router.Post("/api/v1/endpoints", NewEnrollEndpointHandler(store, hub))
	router.Get("/api/v1/events", sseHandler(hub))

	// §4 per-endpoint command surface: the two-step config approval
	// (UpdateConfig + ConfirmConfig), the history stream (YAML, not
	// JSON, so it pipes cleanly into `less` during incident response),
	// and the inbound heartbeat from the endpoint agent. The handlers
	// take the underlying *sql.DB from the store (the storage layer
	// exposes Store.DB() for exactly this purpose) so we do not have
	// to widen the storage.Store surface with new accessors.
	db := store.DB()
	configH, confirmH := NewUpdateConfigHandler(db)
	router.Post("/api/v1/endpoints/{id}/config", configH)
	router.Post("/api/v1/endpoints/{id}/config/confirm", confirmH)
	router.Get("/api/v1/endpoints/{id}/history.yaml", NewListHistoryHandler(db))
	router.Post("/api/v1/endpoints/{id}/heartbeat", NewHeartbeatHandler(db, cfg.StateMachine, hub))

	readTimeout := cfg.ReadTimeout
	if readTimeout == 0 {
		readTimeout = 30 * time.Second
	}
	writeTimeout := cfg.WriteTimeout
	if writeTimeout == 0 {
		writeTimeout = 30 * time.Second
	}

	s := &Server{
		cfg:    cfg,
		router: router,
		logger: logger,
	}
	s.httpSrv = &http.Server{
		Addr:              addr,
		Handler:           router,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       60 * time.Second,
	}
	return s, nil
}

// Handler returns the underlying chi.Mux so tests can mount it under
// httptest.NewServer without binding a TCP port.
func (s *Server) Handler() http.Handler { return s.router }

// Addr returns the configured listen address. Useful for tests that
// need to assert "the server was wired with the right LISTEN_ADDR".
func (s *Server) Addr() string { return s.httpSrv.Addr }

// ListenAndServe binds the listener and serves until ctx is cancelled
// or the listener dies. On ctx cancellation it issues a graceful
// shutdown with a 5s deadline. On listener error it returns the error
// from http.Server.ListenAndServe.
func (s *Server) ListenAndServe(ctx context.Context) error {
	serveErr := make(chan error, 1)
	go func() {
		s.logger.Info("api: server starting",
			slog.String("addr", s.httpSrv.Addr),
			slog.String("component", "api.server"),
		)
		err := s.httpSrv.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
			return
		}
		serveErr <- nil
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		s.logger.Info("api: server shutting down",
			slog.String("component", "api.server"),
			slog.String("reason", ctx.Err().Error()),
		)
		if err := s.httpSrv.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("api: graceful shutdown: %w", err)
		}
		// Wait for the goroutine to finish so a follow-up ListenAndServe
		// call (in tests) can re-bind the port cleanly.
		<-serveErr
		return nil
	case err := <-serveErr:
		return err
	}
}

// requestIDMiddleware pulls the incoming X-Request-Id header if it is
// well-formed; otherwise it generates a 16-byte hex id. The id is set
// on the response header and stashed in the request context for
// downstream middleware (slog line, panic log) to consume.
func requestIDMiddleware() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id := r.Header.Get(HeaderRequestID)
			if !isSafeRequestID(id) {
				id = newRequestID()
			}
			w.Header().Set(HeaderRequestID, id)
			ctx := context.WithValue(r.Context(), ctxKeyRequestID, id)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// responseRecorder wraps http.ResponseWriter so the slog middleware
// can observe the final status code and bytes-written without forcing
// every handler to call a wrapper. Defaults status to 200 if Write was
// called without an explicit WriteHeader (Go's net/http behaviour).
type responseRecorder struct {
	http.ResponseWriter
	status      int
	bytes       int
	wroteHeader bool
}

func (r *responseRecorder) WriteHeader(code int) {
	if r.wroteHeader {
		return
	}
	r.status = code
	r.wroteHeader = true
	r.ResponseWriter.WriteHeader(code)
}

func (r *responseRecorder) Write(p []byte) (int, error) {
	if !r.wroteHeader {
		r.status = http.StatusOK
		r.wroteHeader = true
	}
	n, err := r.ResponseWriter.Write(p)
	r.bytes += n
	return n, err
}

// Flush forwards the flush capability to the wrapped writer. Without
// this, embedding the http.ResponseWriter interface would hide
// http.Flusher from downstream handlers and the SSE stream would fail
// its Flusher check with 500 on every request that goes through the
// middleware chain.
func (r *responseRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Status returns the status code that was written (or 200 if Write
// was called without WriteHeader). Useful for tests.
func (r *responseRecorder) Status() int {
	if r.status == 0 {
		return http.StatusOK
	}
	return r.status
}

// slogRequestMiddleware writes one slog line per request AFTER the
// handler returns, so the line carries the final status code. The line
// is structured: request_id / method / path / status / latency / bytes /
// remote. We deliberately do NOT log the body — endpoint ids and
// configuration values can land in the body of a settings request,
// and the audit story lives at the modelgateway layer.
func slogRequestMiddleware(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rec := &responseRecorder{ResponseWriter: w}
			next.ServeHTTP(rec, r)
			latency := time.Since(start)
			// T36: SSE streams are long-lived. Logging one line when a
			// browser tab closes hours later floods the log with noise and
			// masks real write-path entries. Skip the per-request line for
			// the SSE endpoint; its connection is observable via Hub count.
			if isSSEPath(r.URL.Path) {
				return
			}
			id, _ := r.Context().Value(ctxKeyRequestID).(string)
			logger.Info("api: http",
				slog.String("component", "api.request"),
				slog.String("request_id", id),
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", rec.Status()),
				slog.Int64("latency_ms", latency.Milliseconds()),
				slog.Int("bytes", rec.bytes),
				slog.String("remote", r.RemoteAddr),
			)
		})
	}
}

// isSSEPath reports whether p is the long-lived SSE event stream. Kept as a
// helper so both the request logger and tests agree on the exact path.
func isSSEPath(p string) bool {
	return p == "/api/v1/events" || strings.HasSuffix(p, "/api/v1/events")
}

// recovererMiddleware catches any panic in the downstream handler chain
// and turns it into a 500 with a stable JSON envelope, while appending
// the panic + stack to logs/panic.log so a post-mortem has the full
// stack without the slog rotation potentially losing it. The recovered
// panic is also written to the slog stream at ERROR level so it shows
// up alongside the request line emitted by slogRequestMiddleware.
func recovererMiddleware(logger *slog.Logger, panicLogPath string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				rec := recover()
				if rec == nil {
					return
				}
				stack := debug.Stack()
				id, _ := r.Context().Value(ctxKeyRequestID).(string)
				logger.Error("api: panic recovered",
					slog.String("component", "api.recoverer"),
					slog.String("request_id", id),
					slog.String("method", r.Method),
					slog.String("path", r.URL.Path),
					slog.Any("panic", rec),
					slog.String("stack_first_line", firstLine(string(stack))),
				)
				appendPanicLog(panicLogPath, id, r.Method, r.URL.Path, rec, stack)
				// Use a fresh ResponseWriter-shaped object so a half-
				// written response from the panicking handler doesn't
				// confuse the recorder. Status is 500; envelope is fixed.
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"error":"internal_error"}`))
			}()
			next.ServeHTTP(w, r)
		})
	}
}

// healthzHandler always returns 200. It does not touch the DB or the
// LLM gateway; it is the liveness probe (the process is up and the
// HTTP stack is accepting connections).
func healthzHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}
}

// readyzHandler reflects the MIN_CONFIG_VERSION gate. If the env var
// is empty (which would only happen in a test — production goes
// through NewServer which fails on empty), we return 503 so an
// orchestrator's readiness probe can react.
func readyzHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		v := configversion.LoadMinConfigVersion()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		if v == "" {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"not_ready","reason":"min_config_version_empty"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ready","min_config_version":"` + v + `"}`))
	}
}

// appendPanicLog writes one JSON line to the panic log file. We use
// a hand-rolled JSON marshal because we want exact field order and
// because importing encoding/json here would slow the panic path on
// hot code that never actually panics. The line is flushed on every
// write — the panic log is small and operator-pulled.
func appendPanicLog(path, reqID, method, p string, rec any, stack []byte) {
	if path == "" {
		return
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		// Best effort — MkdirAll failure is non-fatal: the slog stream
		// still got the ERROR line, and a missing panic log is better
		// than a hard panic in the recoverer.
		_ = os.MkdirAll(dir, 0o755)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	ts := time.Now().UTC().Format(time.RFC3339Nano)
	line := fmt.Sprintf(
		`{"time":%q,"level":"panic","request_id":%q,"method":%q,"path":%q,"panic":%q,"stack":%q}`+"\n",
		ts,
		reqID,
		method,
		p,
		fmt.Sprintf("%v", rec),
		// Newlines in the stack are escaped so the file stays one-
		// line-per-incident and `jq` can parse it.
		strings.ReplaceAll(string(stack), "\n", "\\n"),
	)
	_, _ = f.WriteString(line)
}

// firstLine returns the first non-empty line of s (trimmed). Used so
// the slog "stack_first_line" field is short and operator-readable;
// the full stack is in logs/panic.log.
func firstLine(s string) string {
	for _, ln := range strings.Split(s, "\n") {
		ln = strings.TrimSpace(ln)
		if ln != "" {
			return ln
		}
	}
	return ""
}

// newRequestID returns a 32-char lowercase hex string. 16 random bytes
// is well above collision-resistant for a single-process request log
// (we don't need a distributed UUID; a server restart is itself a
// natural boundary).
func newRequestID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		// Extremely unlikely (Linux: getrandom failure). Fall back to
		// a timestamp so the log line is never missing an id.
		return fmt.Sprintf("rid-fallback-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

// isSafeRequestID reports whether an incoming X-Request-Id header is
// acceptable. We restrict to [A-Za-z0-9_.-] to prevent log injection
// (newlines, control chars, ANSI escapes) and to a 8-128 char window
// to prevent abuse (a 1 MB header shouldn't be a denial of service).
func isSafeRequestID(s string) bool {
	if len(s) < 8 || len(s) > 128 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z':
		case c >= 'a' && c <= 'z':
		case c >= '0' && c <= '9':
		case c == '-' || c == '_' || c == '.':
		default:
			return false
		}
	}
	return true
}
