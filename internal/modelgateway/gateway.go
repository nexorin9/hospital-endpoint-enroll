// Package modelgateway: gateway.go is the HTTP layer that talks to any
// OpenAI-compatible /v1/chat/completions endpoint. It is the single seam
// between the agent and the LLM — business code does NOT call OpenAI /
// vLLM / TGI directly.
//
// Four error classes are recognised and every one of them is converted to
// a deterministic fallback (rendered by the Fallback delegate, real
// implementation in fallback.go (T31)). The agent never crashes because
// the LLM is down, slow, misconfigured, or returning nonsense; it always
// returns a ChatResponse and writes a single audit JSON line.
//
// Audit safety: APIKey, raw request body and raw response body are NEVER
// passed to the slog logger. The only fields on the audit line are
// source / scenario / latency_ms / model / reason / err. The audit path
// (when set via NewGatewayWithAuditFile) is opened with mode 0o600 so a
// multi-tenant host can't read another tenant's call log.
package modelgateway

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v5"
)

// Sentinel errors — the 4 error classes the gateway recognises.
//
// Note: Chat() never RETURNS these. They exist so the audit log (and the
// fallback delegate) can tell which class of failure was hit. A caller
// receiving a non-nil error from Chat() is seeing caller misuse (e.g.
// nil ctx), not an LLM failure.
var (
	ErrLLMAuth        = errors.New("modelgateway: auth failed (401/403)")
	ErrLLM5xx         = errors.New("modelgateway: server error (5xx)")
	ErrLLMTimeout     = errors.New("modelgateway: timeout")
	ErrLLMUnparseable = errors.New("modelgateway: unparseable response")
)

// FallbackFunc is the contract for the deterministic template renderer.
// The gateway calls it on every failure path with a short reason string
// ("auth_401", "auth_403", "server_5xx", "timeout", "unparseable_envelope",
// "unparseable_content", "schema_violation", "scenario_violation",
// "not_configured", "unknown_scenario", "marshal_error", ...).
//
// The real implementation lives in fallback.go (Task 31); the placeholder
// below keeps the contract wired so unit tests in this file can run in
// isolation without circular dependencies.
type FallbackFunc func(req ChatRequest, reason string) Result

// fallbackFn is the package-level default used when Gateway.Fallback is nil.
// Task 31 reassigns this via init() once the real template renderer lands.
var fallbackFn FallbackFunc = func(req ChatRequest, reason string) Result {
	return Result{
		EndpointID: "",
		Op:         "ack_dialog",
		Message: fmt.Sprintf(
			"[modelgateway:fallback:placeholder] reason=%s scenario=%s (T31 will replace with deterministic template)",
			reason, req.Scenario),
	}
}

//go:embed scenarios/ack.json
var ackSchemaBytes []byte

//go:embed scenarios/diff.json
var diffSchemaBytes []byte

// Schema resource URIs. jsonschema/v5 requires URL-like IDs; the URI is
// local (no actual network fetch — these are passed to AddResource).
const (
	ackSchemaURI  = "https://chaosforge.dev/schemas/modelgateway/ack.v1.json"
	diffSchemaURI = "https://chaosforge.dev/schemas/modelgateway/diff.v1.json"
)

// schemaValidator adapts a compiled *jsonschema.Schema so that Validate
// can accept arbitrary Go values, in particular the Result struct. The
// upstream jsonschema/v5 library refuses to validate a struct directly
// (it reports "invalid jsonType: modelgateway.Result"), so we round-trip
// the value through JSON into a generic map/slice/primitive tree first.
// The embedded *jsonschema.Schema keeps all other methods available.
type schemaValidator struct {
	*jsonschema.Schema
}

// Validate implements the interface used by both Chat() and the integration
// tests: v may be a typed struct (e.g. Result) or an already-decoded JSON
// value. Either way the underlying schema sees a generic JSON tree.
func (v schemaValidator) Validate(value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("modelgateway: marshal for schema validation: %w", err)
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return fmt.Errorf("modelgateway: unmarshal for schema validation: %w", err)
	}
	return v.Schema.Validate(decoded)
}

// Gateway is the single seam between business code and any OpenAI-
// compatible LLM endpoint. It owns the HTTP client, the loaded schemas,
// the audit log writer, and the fallback delegate.
//
// Threading: a single Gateway is safe to share across goroutines. The
// net/http.Client is concurrency-safe; the embedded Schemas are immutable
// after NewGateway; AuditLogger serialises log writes so a single file can
// be appended from any goroutine without interleaving.
type Gateway struct {
	Config     Config
	HTTPClient *http.Client
	Schemas    map[Scenario]schemaValidator
	Fallback   FallbackFunc
	Logger     *slog.Logger
	AuditPath  string
	Audit      *AuditLogger

	auditMu sync.Mutex
}

// NewGateway compiles the embedded scenarios/*.json schemas and returns a
// ready-to-call Gateway. If cfg.Timeout is zero or negative, DefaultTimeout
// is used. If logger is nil, audit logging is a no-op (useful for unit
// tests that don't care about the log).
//
// For production use, prefer NewGatewayWithAuditFile so the audit JSON
// lines are persisted.
func NewGateway(cfg Config, logger *slog.Logger) (*Gateway, error) {
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}

	schemas := make(map[Scenario]schemaValidator, len(AllScenarios))
	for _, sc := range AllScenarios {
		var (
			raw    []byte
			uri    string
			scName string
		)
		switch sc {
		case ScenarioAck:
			raw, uri, scName = ackSchemaBytes, ackSchemaURI, "ack"
		case ScenarioDiff:
			raw, uri, scName = diffSchemaBytes, diffSchemaURI, "diff"
		default:
			return nil, fmt.Errorf("modelgateway: unknown scenario %q in AllScenarios", sc)
		}
		compiler := jsonschema.NewCompiler()
		if err := compiler.AddResource(uri, bytes.NewReader(raw)); err != nil {
			return nil, fmt.Errorf("modelgateway: add %s schema: %w", scName, err)
		}
		sch, err := compiler.Compile(uri)
		if err != nil {
			return nil, fmt.Errorf("modelgateway: compile %s schema: %w", scName, err)
		}
		schemas[sc] = schemaValidator{Schema: sch}
	}

	return &Gateway{
		Config:     cfg,
		HTTPClient: &http.Client{Timeout: cfg.Timeout},
		Schemas:    schemas,
		Fallback:   fallbackFn,
		Logger:     logger,
		Audit:      NewAuditLogger(logger),
	}, nil
}

// appendFileWriter is a write-through io.Writer for the audit log. It
// opens the file in append mode with mode 0o600 for each Write and closes
// it immediately, so no descriptor is leaked and short-lived callers
// (including t.TempDir() cleanup in tests) can reclaim the log file.
type appendFileWriter struct {
	path string
	mu   sync.Mutex
}

func (w *appendFileWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	f, err := os.OpenFile(w.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	return f.Write(p)
}

// NewGatewayWithAuditFile is the production constructor. It opens
// auditPath in append mode (creating the parent directory if needed) and
// wires a slog JSON handler so every Chat call produces one JSON line
// on disk.
//
// Each line is written through appendFileWriter, which opens/closes the
// file per Write rather than holding a descriptor for the process
// lifetime. auditPath=="" leaves the logger nil, in which case audit is
// a no-op.
func NewGatewayWithAuditFile(cfg Config, auditPath string) (*Gateway, error) {
	g, err := NewGateway(cfg, nil)
	if err != nil {
		return nil, err
	}
	if auditPath == "" {
		return g, nil
	}
	if dir := filepath.Dir(auditPath); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("modelgateway: mkdir for audit log: %w", err)
		}
	}
	handler := slog.NewJSONHandler(&appendFileWriter{path: auditPath}, &slog.HandlerOptions{Level: slog.LevelInfo})
	g.Logger = slog.New(handler)
	// NewGateway(cfg, nil) built g.Audit with a nil logger (a no-op). Wire
	// the file-backed logger in so Chat()'s audit lines actually persist.
	g.Audit.SetLogger(g.Logger)
	g.AuditPath = auditPath
	return g, nil
}

// Chat is the single entry point for the LLM. The contract:
//
//   - Configured + happy path: return ChatResponse{Source: "model",
//     Result: <schema-validated>}, nil
//   - Any failure (auth, 5xx, timeout, transport, unparseable,
//     schema-violation, missing-config): return ChatResponse{Source:
//     "fallback", Error: <reason>}, nil
//   - Go error is returned ONLY for caller misuse (nil ctx)
//
// Every call writes exactly one audit JSON line (when Logger != nil) with
// source, scenario, latency_ms, optional model, optional reason, optional
// err. The line never contains the API key, the request body, or the
// response body.
func (g *Gateway) Chat(ctx context.Context, req ChatRequest) (ChatResponse, error) {
	if ctx == nil {
		return ChatResponse{}, errors.New("modelgateway: ctx is nil")
	}

	// 1. Not configured → fallback (defence in depth: Configured() is the
	//    real check, but Config{} zero value must also short-circuit safely).
	if !g.Config.Configured() {
		return g.fallbackResponse(req, "not_configured", 0, nil), nil
	}

	// 2. Unknown scenario → fallback (typo in req.Scenario, not a 5xx).
	if _, ok := g.Schemas[req.Scenario]; !ok {
		return g.fallbackResponse(req, "unknown_scenario", 0, nil), nil
	}

	// 3. Marshal the wire request.
	body, err := json.Marshal(req)
	if err != nil {
		return g.fallbackResponse(req, "marshal_error", 0, err), nil
	}

	// 4. Build the HTTP request. The caller's ctx is layered with our
	//    timeout. HTTPClient.Timeout is the backstop in case the
	//    ctx.WithTimeout is somehow not honoured.
	url := strings.TrimRight(g.Config.BaseURL, "/") + "/v1/chat/completions"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return g.fallbackResponse(req, "request_build_error", 0, err), nil
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+g.Config.APIKey)

	callCtx, cancel := context.WithTimeout(ctx, g.Config.Timeout)
	defer cancel()
	httpReq = httpReq.WithContext(callCtx)

	// 5. Send.
	start := time.Now()
	resp, err := g.HTTPClient.Do(httpReq)
	latencyMS := time.Since(start).Milliseconds()
	if err != nil {
		reason := classifyTransportError(err)
		return g.fallbackResponse(req, reason, latencyMS, err), nil
	}
	defer resp.Body.Close()

	// 6. Status code classification.
	switch {
	case resp.StatusCode == http.StatusUnauthorized, resp.StatusCode == http.StatusForbidden:
		return g.fallbackResponse(req, fmt.Sprintf("auth_%d", resp.StatusCode), latencyMS,
			fmt.Errorf("%w: status %d", ErrLLMAuth, resp.StatusCode)), nil
	case resp.StatusCode >= 500:
		return g.fallbackResponse(req, "server_5xx", latencyMS,
			fmt.Errorf("%w: status %d", ErrLLM5xx, resp.StatusCode)), nil
	case resp.StatusCode < 200 || resp.StatusCode >= 300:
		return g.fallbackResponse(req, fmt.Sprintf("http_%d", resp.StatusCode), latencyMS,
			fmt.Errorf("status %d", resp.StatusCode)), nil
	}

	// 7. Read body with a 1 MiB cap (a chatty model can be huge; we don't
	//    want a 1 GB reply to OOM the agent).
	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return g.fallbackResponse(req, "read_body_error", latencyMS, err), nil
	}

	// 8. Parse the OpenAI chat-completion envelope.
	var oai struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
		Model string `json:"model"`
		Usage *Usage `json:"usage"`
	}
	if err := json.Unmarshal(bodyBytes, &oai); err != nil {
		return g.fallbackResponse(req, "unparseable_envelope", latencyMS,
			fmt.Errorf("%w: envelope: %v", ErrLLMUnparseable, err)), nil
	}
	if len(oai.Choices) == 0 {
		return g.fallbackResponse(req, "no_choices", latencyMS,
			errors.New("modelgateway: response had zero choices")), nil
	}

	// 9. Parse the inner content (the model's structured output). Decode it
	// twice: into Result (for ValidateForScenario and the response body) and
	// into a generic JSON tree (for schema validation). The struct decoder
	// silently drops unknown keys, which would defeat the schema's
	// additionalProperties=false check — the generic tree keeps them.
	var result Result
	content := oai.Choices[0].Message.Content
	if err := json.Unmarshal([]byte(content), &result); err != nil {
		return g.fallbackResponse(req, "unparseable_content", latencyMS,
			fmt.Errorf("%w: content: %v", ErrLLMUnparseable, err)), nil
	}
	var resultJSON any
	if err := json.Unmarshal([]byte(content), &resultJSON); err != nil {
		return g.fallbackResponse(req, "unparseable_content", latencyMS,
			fmt.Errorf("%w: content: %v", ErrLLMUnparseable, err)), nil
	}

	// 10. Check the per-scenario op enum first. An op that belongs to a
	//     different scenario (e.g. "diff_summary" for an ack request) is a
	//     scenario_violation — distinct from a structural schema violation
	//     checked below. Doing this first lets us report the precise reason.
	if err := result.ValidateForScenario(req.Scenario); err != nil {
		return g.fallbackResponse(req, "scenario_violation", latencyMS, err), nil
	}

	// 11. JSON Schema validation. Even though req.ResponseFormat pinned the
	//     schema on the request side, a misconfigured gateway or a model
	//     that ignored the schema can still return non-conforming output
	//     (extra keys, bad patterns, out-of-range lengths, ...).
	sch := g.Schemas[req.Scenario]
	if err := sch.Validate(resultJSON); err != nil {
		return g.fallbackResponse(req, "schema_violation", latencyMS, err), nil
	}

	// 12. Success.
	modelName := oai.Model
	if modelName == "" {
		modelName = g.Config.Model
	}
	g.audit("model", req.Scenario, latencyMS, modelName, "", nil, req, result.EndpointID)
	return ChatResponse{
		Result:    result,
		Model:     modelName,
		Source:    "model",
		LatencyMS: latencyMS,
		Error:     "",
		Usage:     oai.Usage,
	}, nil
}

// fallbackResponse builds the deterministic ChatResponse when any failure
// path is hit. It calls the Fallback delegate to render the result body
// and writes one audit JSON line tagged source=fallback.
func (g *Gateway) fallbackResponse(req ChatRequest, reason string, latencyMS int64, cause error) ChatResponse {
	fb := g.Fallback
	if fb == nil {
		fb = fallbackFn
	}
	res := fb(req, reason)
	g.audit("fallback", req.Scenario, latencyMS, "", reason, cause, req, "")
	return ChatResponse{
		Result:    res,
		Model:     "fallback",
		Source:    "fallback",
		LatencyMS: latencyMS,
		Error:     reason,
	}
}

// classifyTransportError maps a non-status error from the HTTP client to
// a short reason string. context.DeadlineExceeded and net.Error.Timeout()
// both map to "timeout"; everything else is "transport_error".
func classifyTransportError(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	type timeouter interface{ Timeout() bool }
	if t, ok := err.(timeouter); ok && t.Timeout() {
		return "timeout"
	}
	return "transport_error"
}

// audit writes a single slog JSON line describing one Chat call via the
// canonical AuditLogger (see audit.go). The line never contains the API
// key, the request body, or the response body — only metadata that an
// operator can use to diagnose "did the LLM run, how long, which
// scenario, and did we fall back".
//
// req is included so the audit line can record endpoint_id_sha256 and
// prompt_sha256 without the call site having to pre-extract them. The
// AuditLogger hashes both before logging so the line never contains
// patient data or the LLM prompt text.
func (g *Gateway) audit(source string, scenario Scenario, latencyMS int64, modelName string, reason string, cause error, req ChatRequest, resultEndpointID string) {
	if g.Audit == nil {
		return
	}
	g.auditMu.Lock()
	defer g.auditMu.Unlock()

	// The AuditLogger takes the status as a string and re-uses reason
	// (which is "ok" on the model path because reason is empty there;
	// the success path explicitly passes reason="" so we map it to "ok").
	status := reason
	if status == "" {
		status = "ok"
	}
	endpointID, prompt := extractEndpointIDAndPrompt(req)
	// On the model path the authoritative endpoint id is the one echoed in
	// the model's schema-validated Result (the user prompt may only carry a
	// short reference). Prefer it when supplied.
	if resultEndpointID != "" {
		endpointID = resultEndpointID
	}
	g.Audit.AuditCall(context.Background(), source, scenario, status, latencyMS, modelName, endpointID, prompt)
}

// extractEndpointIDAndPrompt pulls the two values that AuditLogger will
// hash before logging. The endpoint id is scanned from the last user
// message (whitespace-token boundary, 64 hex chars); the prompt is the
// concatenation of role+content for every message. Both are returned
// as raw strings; the AuditLogger is responsible for hashing.
func extractEndpointIDAndPrompt(req ChatRequest) (endpointID string, prompt string) {
	var b strings.Builder
	for _, m := range req.Messages {
		b.WriteString(m.Role)
		b.WriteString(":")
		b.WriteString(m.Content)
		b.WriteString("\n")
		if m.Role == "user" {
			for _, tok := range strings.Fields(m.Content) {
				if isHex64(tok) {
					endpointID = tok
				}
			}
		}
	}
	return endpointID, b.String()
}
