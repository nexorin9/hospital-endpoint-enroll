// Package modelgateway: audit.go is the canonical slog JSON line writer
// for one Chat call. The audit log is the only side-effect of the
// gateway layer; everything else stays in memory.
//
// Audit safety contract (this is the line that protects credentials —
// do not weaken without re-reading the test asserts in audit_test.go):
//
//  1. APIKey is NEVER a field. The only caller signature takes
//     (source, scenario, status, latencyMS, modelName, endpointID, prompt)
//     — no *Config, no *http.Request, no body bytes.
//  2. Request body and response body are NEVER logged. The "prompt" we
//     accept is the user-facing role-content text; we sha256 it before
//     emitting and log the digest only, so an operator can match logs
//     across calls without seeing the patient-facing text.
//  3. EndpointID is sha256'd before logging. Same reasoning: in the
//     diff scenario the id is fingerprintable enough to be useful in a
//     cross-call log search, and sha256 is one-way.
//  4. The slog.Logger's destination is whatever the caller wired in.
//     NewGatewayWithAuditFile uses mode 0o600 so a multi-tenant host
//     cannot read another tenant's call log.
//
// Fields written (in this fixed order, all slog.String / slog.Int64 /
// slog.Bool — no JSON marshalling tricks that would change the shape):
//
//	source             "model" | "fallback"
//	scenario           "ack"   | "diff"   (or "" for caller misuse)
//	status             short status, mirrors reason ("ok" | "auth_401"
//	                   | "timeout" | "schema_violation" | ...)
//	reason             failure reason, mirrors status; omitted when status=="ok"
//	latency_ms         int64
//	model              deployment name; omitted if blank
//	fallback_used      bool
//	endpoint_id_sha256 hex sha256(endpoint_id); omitted if endpoint_id is blank
//	prompt_sha256      hex sha256(prompt); omitted if prompt is blank
//
// The msg key is fixed at "modelgateway.call" so a log indexer can grep
// for it without knowing the field set.
package modelgateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"sync"
)

// AuditLogger wraps an slog.Logger and serialises writes. A nil
// *AuditLogger is a valid no-op (callers can pass nil and AuditCall
// will safely do nothing).
type AuditLogger struct {
	mu     sync.Mutex
	logger *slog.Logger
}

// NewAuditLogger wraps an existing slog.Logger. logger may be nil — in
// which case AuditCall is a silent no-op (useful for unit tests that
// do not want to spin up a file or buffer).
func NewAuditLogger(logger *slog.Logger) *AuditLogger {
	return &AuditLogger{logger: logger}
}

// SetLogger swaps the underlying slog.Logger. The mutex is taken
// briefly to ensure no AuditCall is mid-flight when the swap happens.
// Pass nil to disable audit logging.
func (a *AuditLogger) SetLogger(logger *slog.Logger) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.logger = logger
}

// AuditCall writes one slog JSON line summarising one Chat call. The
// signature is the safety contract — only these primitives are accepted;
// no *Config, no body bytes.
//
// Parameters:
//   - source:     "model" or "fallback". Empty string is treated as
//     "fallback" (defensive default).
//   - scenario:   ScenarioAck / ScenarioDiff. Empty string OK.
//   - status:     short status. Mirrors the reason string in the
//     fallback case; "ok" for the success case.
//   - latencyMS:  wall-clock duration. 0 is allowed (e.g. config-missing
//     fallback path makes no network call).
//   - modelName:  deployment name. Empty for fallback.
//   - endpointID: raw endpoint id. sha256'd before logging; pass "" to
//     skip the endpoint_id_sha256 field.
//   - prompt:     concatenation of all role+content text. sha256'd
//     before logging; pass "" to skip the prompt_sha256 field.
func (a *AuditLogger) AuditCall(
	ctx context.Context,
	source string,
	scenario Scenario,
	status string,
	latencyMS int64,
	modelName string,
	endpointID string,
	prompt string,
) {
	if a == nil || a.logger == nil {
		return
	}
	if source == "" {
		source = "fallback"
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	fallbackUsed := source == "fallback"
	args := []any{
		slog.String("source", source),
		slog.String("scenario", string(scenario)),
		slog.String("status", status),
		slog.Int64("latency_ms", latencyMS),
		slog.Bool("fallback_used", fallbackUsed),
	}
	// On the fallback path status mirrors the failure reason; also expose it
	// under an explicit "reason" key so operators can grep failures without
	// interpreting the status semantics. The success path uses status="ok"
	// and has no reason to report, so the field is omitted there.
	if status != "ok" {
		args = append(args, slog.String("reason", status))
	}
	if modelName != "" {
		args = append(args, slog.String("model", modelName))
	}
	if endpointID != "" {
		args = append(args, slog.String("endpoint_id_sha256", sha256Hex(endpointID)))
	}
	if prompt != "" {
		args = append(args, slog.String("prompt_sha256", sha256Hex(prompt)))
	}
	a.logger.InfoContext(ctx, "modelgateway.call", args...)
}

// sha256Hex returns the lowercase hex sha256 of s. Standalone helper
// so tests can assert against a known digest without recomputing.
func sha256Hex(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}
