package modelgateway

import (
	"encoding/json"
	"fmt"
)

// Scenario is the closed set of structured-output scenarios the agent needs
// from the LLM. Each scenario has its own JSON schema (see scenarios/*.json)
// and its own fallback template (see fallback.go). Adding a new scenario
// requires updating both files AND this enum — kept narrow on purpose.
type Scenario string

const (
	// ScenarioAck is "一次性接入守则 dialog" — the LLM is asked to phrase
	// the three enrollment guardrails (人脸脱敏 / 查体终端不外发可识别患者
	// 信息 / 改配置前二次审批) into a short, polite reminder tied to the
	// specific endpoint. The fallback template ships the canonical wording
	// so the dialog is never blocked on the LLM.
	ScenarioAck Scenario = "ack"

	// ScenarioDiff is "配置差异解释" — given a previous vs next endpoint
	// config YAML, the LLM is asked to attribute the diff to a likely cause
	// (策略补丁 / 误改 / 版本回滚 / ...) and warn the operator before the
	// change is applied. The fallback template produces a deterministic
	// one-liner based on the YAML diff (no model needed).
	ScenarioDiff Scenario = "diff"
)

// AllScenarios is the canonical ordered list used by tests, docs and the
// schema loader. Order = ack, diff — stable, do not reshuffle.
var AllScenarios = []Scenario{ScenarioAck, ScenarioDiff}

// ChatRequest is the wire request sent to an OpenAI-compatible
// /chat/completions endpoint. The ResponseFormat is mandatory: every request
// MUST pin response_format.type = "json_schema" so the model cannot return
// free-form prose that would bypass our schema validation.
type ChatRequest struct {
	// Scenario is informational (some gateways echo it back). The
	// authoritative schema is loaded from internal/modelgateway/scenarios/
	// based on this field.
	Scenario Scenario `json:"scenario"`

	// Messages is the OpenAI-compatible conversation. Always at least one
	// "system" message describing the role + the scenario, followed by one
	// "user" message with the request body.
	Messages []Message `json:"messages"`

	// ResponseFormat pins the structured-output contract. Never omit.
	ResponseFormat *ResponseFormat `json:"response_format"`

	// Temperature is passed through if non-nil. Default 0.2 (low — we want
	// stable wording across calls, not creative writing).
	Temperature *float32 `json:"temperature,omitempty"`
}

// Message is a single turn in the conversation. Kept flat — no tool calls,
// no multimodal, no function_calling. If we ever need those, add a new type.
type Message struct {
	Role    string `json:"role"`    // "system" | "user" | "assistant"
	Content string `json:"content"` // plain text
}

// ResponseFormat matches the OpenAI structured-outputs shape exactly so we
// can hit any compatible gateway (vLLM, TGI, Xinference, 院内自建).
type ResponseFormat struct {
	Type       string   `json:"type"`        // MUST be "json_schema"
	JSONSchema JSONSpec `json:"json_schema"` // the per-scenario schema
}

// JSONSpec is the per-scenario schema envelope. Name is used by some
// gateways to cache the compiled schema; Strict is forwarded to those that
// honour it (OpenAI strict mode, vLLM guided decoding).
type JSONSpec struct {
	Name   string          `json:"name"`
	Strict bool            `json:"strict"`
	Schema json.RawMessage `json:"schema"` // the embedded scenarios/*.json body
}

// ChatResponse is what the gateway layer returns. The Source field tells
// callers whether the bytes came from the model or from the deterministic
// fallback — important for audit ("did the LLM actually run?") and for
// not silently masking a broken integration as a "fallback".
type ChatResponse struct {
	// Result is the schema-validated structured output. Always populated,
	// even on fallback (fallback.go produces a Result that satisfies the
	// same schema so downstream code can stay schema-agnostic).
	Result Result `json:"result"`

	// Model is the deployment that produced the bytes. "fallback" when
	// Source == "fallback". Useful for ops dashboards.
	Model string `json:"model"`

	// Source is "model" or "fallback". Never blank.
	Source string `json:"source"`

	// LatencyMS is the wall-clock duration of the call. 0 for fallback
	// (no network was made) — a cheap way for ops to see "did we hit LLM
	// at all" without parsing logs.
	LatencyMS int64 `json:"latency_ms"`

	// Error is non-empty only when Source == "fallback" and the fallback
	// was chosen because of a specific failure (401, 5xx, timeout,
	// unparseable). Kept short, safe to log.
	Error string `json:"error,omitempty"`

	// Usage is populated when the model responded; nil for fallback.
	Usage *Usage `json:"usage,omitempty"`
}

// Result is the structured output the model (or fallback) must produce.
// The schema is the same shape for both scenarios so downstream code
// (ack dialog renderer, diff attribution viewer) can consume a single
// type and just dispatch on Op.
type Result struct {
	// EndpointID is the 32-hex sha256 endpoint_id the message is about.
	// Pattern-checked by the schema. Required.
	EndpointID string `json:"endpoint_id"`

	// Op is a short verb tag identifying the operation. ScenarioAck uses
	// "ack_dialog" or "ack_reminder"; ScenarioDiff uses "diff_summary",
	// "diff_warn" or "diff_blocked". Enforced by the per-scenario schema.
	Op string `json:"op"`

	// Message is the human-readable string the operator sees. Bounded
	// length per scenario (ack ≤ 200, diff ≤ 400) so a chatty model
	// cannot blow up the SSE payload.
	Message string `json:"message"`
}

// Usage is the optional token accounting returned by OpenAI-compatible
// gateways. Omitted for fallback.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// ValidateForScenario checks that r satisfies the per-scenario op enum.
// It is the last line of defence after JSON Schema validation: a paranoid
// belt-and-suspenders for the case where a gateway returns a schema-
// compliant envelope but the op value is misspelt (we have seen vLLM
// pass-throughs do this when guided-decoding is misconfigured).
func (r Result) ValidateForScenario(s Scenario) error {
	switch s {
	case ScenarioAck:
		switch r.Op {
		case "ack_dialog", "ack_reminder":
			return nil
		}
		return fmt.Errorf("modelgateway: Result.Op=%q invalid for scenario=ack (want ack_dialog|ack_reminder)", r.Op)
	case ScenarioDiff:
		switch r.Op {
		case "diff_summary", "diff_warn", "diff_blocked":
			return nil
		}
		return fmt.Errorf("modelgateway: Result.Op=%q invalid for scenario=diff (want diff_summary|diff_warn|diff_blocked)", r.Op)
	default:
		return fmt.Errorf("modelgateway: unknown scenario %q", s)
	}
}
