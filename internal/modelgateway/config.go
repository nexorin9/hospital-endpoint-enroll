// Package modelgateway is the single seam through which the agent talks to
// any LLM. It is deliberately small:
//
//  1. LoadConfig() reads LLM_BASE_URL / LLM_API_KEY / LLM_MODEL / LLM_TIMEOUT
//     from the environment. If any required field is missing, Config.Configured()
//     returns false and Chat() must short-circuit to a deterministic fallback
//     (rendered from a template, no network). This is the "医院信息科愿意写进
//     采购清单" guarantee: the system never silently calls a model the operator
//     did not authorise, and never crashes when LLM_* is unset.
//
//  2. types.go defines the wire contract: ChatRequest with ResponseFormat =
//     json_schema (the schema is embedded per scenario, ack | diff), and a
//     ChatResponse whose Result is validated against the same schema before
//     the business layer sees it. The result always carries endpoint_id +
//     op + message so ack dialog and config-diff explanations share the same
//     envelope and audit shape.
//
//  3. gateway.go (Task 30) does the HTTP POST with Bearer auth, ctx timeout,
//     and four error classes (401, 5xx, timeout, unparseable) — every one of
//     which falls back to the deterministic template.
//
//  4. fallback.go + audit.go (Task 31) render the offline message and write
//     a slog JSON line to logs/llm.log that contains the model name, scenario,
//     latency, fallback flag, and the SHA-256 of the prompt — never the API
//     key, never the raw payload.
//
// Credentials (LLM_API_KEY) are only read from the environment, never written
// to disk, never logged, never returned by LoadConfig via a String() method
// (the APIKey field has no Stringer).
package modelgateway

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

// ErrLLMNotConfigured is returned by LoadConfig when any required env var
// is missing. Callers MUST treat this as "use fallback, never as fatal" —
// the agent must stay functional offline. errors.Is is the only check.
var ErrLLMNotConfigured = errors.New(
	"modelgateway: LLM not configured (env LLM_BASE_URL / LLM_API_KEY / LLM_MODEL missing or blank)",
)

// DefaultTimeout is used when LLM_TIMEOUT is unset or unparseable. 5s is
// short enough that a slow LLM never blocks the enrollment path, and long
// enough to tolerate a couple of cold-start round-trips on a LAN-deployed
// inference server (the typical deployment for a 院内 LLM 网关).
const DefaultTimeout = 5 * time.Second

// Config is the immutable view of LLM_* environment variables at the moment
// LoadConfig was called. Pass-by-value; do not mutate.
type Config struct {
	// BaseURL is the OpenAI-compatible /chat/completions endpoint, e.g.
	// "http://10.0.5.21:8080/v1" for an in-hospital vLLM. Required.
	BaseURL string

	// APIKey is the Bearer token. Required. NEVER logged.
	APIKey string

	// Model is the deployment name (e.g. "qwen2.5-14b-instruct"). Required.
	Model string

	// Timeout is the per-request context deadline. Defaults to DefaultTimeout.
	Timeout time.Duration
}

// Configured returns true only if all three required fields are non-blank.
// Timeout is allowed to be zero — LoadConfig substitutes DefaultTimeout.
func (c Config) Configured() bool {
	return strings.TrimSpace(c.BaseURL) != "" &&
		strings.TrimSpace(c.APIKey) != "" &&
		strings.TrimSpace(c.Model) != ""
}

// String returns a redacted representation safe for logs and error messages.
// APIKey is replaced with "***" so a stray "%+v" or fmt.Println never leaks
// the credential into logs/llm.log or a panic trace.
func (c Config) String() string {
	return fmt.Sprintf("Config{BaseURL=%q Model=%q Timeout=%s APIKey=***}",
		c.BaseURL, c.Model, c.Timeout)
}

// LoadConfig reads the LLM_* environment variables. It does NOT touch the
// filesystem, does NOT call os.LookupEnv (so empty strings are treated like
// unset), and does NOT log anything — silent on success, explicit error
// on failure.
//
// Behaviour matrix:
//
//	LLM_BASE_URL / LLM_API_KEY / LLM_MODEL all blank → ErrLLMNotConfigured
//	LLM_TIMEOUT blank or unparseable                → Config{Timeout: DefaultTimeout}
//	LLM_TIMEOUT parseable (e.g. "8s", "1500ms")     → Config{Timeout: parsed}
//
// Callers should:
//
//	cfg, err := modelgateway.LoadConfig()
//	if err != nil { return err }              // fail-fast at boot
//	if !cfg.Configured() { ...fallback... }    // belt-and-suspenders
func LoadConfig() (Config, error) {
	base := strings.TrimSpace(os.Getenv("LLM_BASE_URL"))
	key := strings.TrimSpace(os.Getenv("LLM_API_KEY"))
	model := strings.TrimSpace(os.Getenv("LLM_MODEL"))
	timeoutStr := strings.TrimSpace(os.Getenv("LLM_TIMEOUT"))

	if base == "" || key == "" || model == "" {
		return Config{}, ErrLLMNotConfigured
	}

	timeout := DefaultTimeout
	if timeoutStr != "" {
		if d, err := time.ParseDuration(timeoutStr); err == nil && d > 0 {
			timeout = d
		}
		// unparseable values silently fall back to DefaultTimeout;
		// a typo in LLM_TIMEOUT should never take the agent offline
	}

	return Config{
		BaseURL: base,
		APIKey:  key,
		Model:   model,
		Timeout: timeout,
	}, nil
}
