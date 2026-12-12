// Package modelgateway: fallback.go is the deterministic template renderer
// that replaces the LLM on every failure path — auth_401, auth_403,
// server_5xx, timeout, unparseable_envelope, unparseable_content,
// schema_violation, scenario_violation, not_configured, unknown_scenario,
// marshal_error, request_build_error, read_body_error, transport_error.
//
// The renderer is pure: given a ChatRequest and a reason string, it
// returns a Result that already satisfies the per-scenario JSON schema
// (enforced by Chat's success path; on the fallback path the gateway
// does not re-validate, but the template values MUST be valid because
// downstream code (ack dialog renderer, diff attribution viewer, audit
// logger) consumes Result as if it came from the model).
//
// Why deterministic? The whole point of the fallback is to keep the
// enrollment path operational when the LLM is down, slow, misconfigured,
// or returning nonsense. A non-deterministic fallback (e.g. one that
// calls another LLM, or one that rotates wording) inherits the same
// failure modes we are trying to escape. So:
//   - No network.
//   - No clock dependency.
//   - No random.
//   - No environment lookup (LLM_* vars are read once by LoadConfig, not
//     here).
//   - Op and message are chosen by a small keyword scan over the user
//     message; endpoint_id is either a 64-hex token already present in
//     the user message, or the sha256 of "fallback|<reason>|<scenario>".
package modelgateway

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

// DefaultFallback is the canonical FallbackFunc. Task 30's placeholder
// is replaced by RenderTemplate via init() below; package-level
// consumers can also assign their own FallbackFunc on a Gateway to
// override per-instance.
var DefaultFallback FallbackFunc = RenderTemplate

// fallbackInit wires RenderTemplate into the package-level fallbackFn
// used by Gateway.Fallback = nil path. Runs after all package-level
// var initialisers, so the assignment is visible to NewGateway callers.
func init() {
	fallbackFn = RenderTemplate
}

// RenderTemplate is the production fallback. It is safe to call from
// any goroutine; it does not mutate package state and does not call out
// to the network.
//
// The returned Result always satisfies the per-scenario schema:
//   - EndpointID is either a 64-hex token from the user message or a
//     deterministic sha256 hex string (also 64 chars).
//   - Op is one of the per-scenario enum values (ack_dialog | ack_reminder
//     | diff_summary | diff_warn | diff_blocked). pickOp() guarantees it.
//   - Message is at least 20 Chinese characters for ack and at least 30
//     for diff (templates are sized to clear minLength), and never
//     exceeds 200 (ack) or 400 (diff) characters.
//
// reason is one of the short strings documented on FallbackFunc in
// gateway.go (e.g. "auth_401", "timeout", "not_configured", ...). The
// caller has already classified the failure; this function only chooses
// the human-readable text.
func RenderTemplate(req ChatRequest, reason string) Result {
	return Result{
		EndpointID: fallbackEndpointID(req, reason),
		Op:         pickFallbackOp(req),
		Message:    renderFallbackMessage(req, reason),
	}
}

// fallbackEndpointID scans the last user message for a 64-hex token; if
// none is found, it returns sha256("fallback|<reason>|<scenario>") so the
// returned id is deterministic, lowercase, 64 hex chars, and not empty.
//
// The scan is whitespace-token-based — we do NOT regex-match a 64-hex
// substring inside a longer word, because endpoint ids in this system
// are space-delimited and a longer-token false positive would be a
// bug (the schema pattern is ^...$, anchored).
func fallbackEndpointID(req ChatRequest, reason string) string {
	for _, m := range req.Messages {
		if m.Role != "user" {
			continue
		}
		for _, tok := range strings.Fields(m.Content) {
			if isHex64(tok) {
				return tok
			}
		}
	}
	h := sha256.Sum256([]byte(fmt.Sprintf("fallback|%s|%s", reason, req.Scenario)))
	return hex.EncodeToString(h[:])
}

// isHex64 reports whether s is exactly 64 lowercase hex characters.
// Anchored on both ends: length 64, every char in [0-9a-f].
func isHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// pickFallbackOp maps the user message to one of the per-scenario enum
// values. The mapping is deliberately small and explainable — no
// statistical heuristics, no LLM in the loop. A future contributor who
// wants to add a new op must update this function AND the schema AND
// Result.ValidateForScenario.
//
// Ack keywords (case-sensitive Chinese + English):
//   "重提" | "再次" | "remind" | "提醒" → ack_reminder
//   everything else                       → ack_dialog
//
// Diff keywords (lower-cased first for ASCII matches):
//   "blocked" | "禁止" | "封禁" | "停用" → diff_blocked
//   "warn"    | "警告" | "风险" | "异常" → diff_warn
//   everything else                       → diff_summary
//
// Unknown scenario: ack_dialog (the request is malformed; we still
// return a Result the caller can log without crashing).
func pickFallbackOp(req ChatRequest) string {
	userMsg := lastUserContent(req)
	switch req.Scenario {
	case ScenarioAck:
		if containsAny(userMsg, []string{"重提", "再次", "remind", "提醒"}) {
			return "ack_reminder"
		}
		return "ack_dialog"
	case ScenarioDiff:
		low := strings.ToLower(userMsg)
		if containsAny(low, []string{"blocked", "禁止", "封禁", "停用"}) {
			return "diff_blocked"
		}
		if containsAny(low, []string{"warn", "警告", "风险", "异常"}) {
			return "diff_warn"
		}
		return "diff_summary"
	}
	return "ack_dialog"
}

// renderFallbackMessage picks the Chinese template based on scenario
// and reason. Each template is sized to clear the per-scenario
// minLength (ack ≥ 20, diff ≥ 30) and never exceeds maxLength (ack ≤ 200,
// diff ≤ 400) — both verified manually and by the integration test.
func renderFallbackMessage(req ChatRequest, reason string) string {
	switch req.Scenario {
	case ScenarioAck:
		return ackFallbackMessage(reason)
	case ScenarioDiff:
		return diffFallbackMessage(reason)
	}
	return fmt.Sprintf("[modelgateway:fallback] reason=%s scenario=%s", reason, req.Scenario)
}

// ackFallbackMessage returns the canonical "请确认接入守则" message with
// a short parenthetical noting why we are using the offline template.
// The base message names the three guardrails (人脸脱敏 / 查体终端不外发
// 可识别患者信息 / 改配置前需二次审批) so the operator sees them even
// when the LLM is down.
func ackFallbackMessage(reason string) string {
	const base = "请确认接入守则：人脸脱敏、查体终端不外发可识别患者信息、改配置前需二次审批。"
	switch reason {
	case "not_configured":
		return base + "（未配置 LLM，当前以离线模板提示。）"
	case "unknown_scenario":
		return base + "（请求场景未识别，当前以离线模板提示。）"
	case "timeout":
		return base + "（LLM 网关响应超时，已切到离线提示。）"
	case "auth_401", "auth_403":
		return base + "（LLM 鉴权失败，请检查 LLM_API_KEY 是否过期。）"
	case "server_5xx":
		return base + "（LLM 网关返回 5xx，已切到离线提示。）"
	case "unparseable_envelope", "unparseable_content":
		return base + "（LLM 返回结构异常，已切到离线提示。）"
	case "schema_violation":
		return base + "（LLM 返回不符合 schema，已切到离线提示。）"
	case "scenario_violation":
		return base + "（LLM 返回与请求场景不一致，已切到离线提示。）"
	case "marshal_error", "request_build_error":
		return base + "（请求构造失败，已切到离线提示。）"
	case "transport_error":
		return base + "（LLM 网关不可达，已切到离线提示。）"
	case "read_body_error":
		return base + "（读取 LLM 响应失败，已切到离线提示。）"
	case "no_choices":
		return base + "（LLM 响应无候选，已切到离线提示。）"
	default:
		return base + "（已切到离线提示。）"
	}
}

// diffFallbackMessage returns the canonical "配置差异已生成" message.
// Longer than ack (diff has more to explain); mentions the three
// guardrails so the operator has the same review checklist whether the
// diff came from the model or the offline template.
func diffFallbackMessage(reason string) string {
	const base = "配置差异已生成，请人工核对：人脸脱敏默认值、查体终端不外发可识别患者信息字段、改配置前二次审批开关均应保持原状。"
	switch reason {
	case "not_configured":
		return base + "（未配置 LLM，当前以离线模板提示。）"
	case "unknown_scenario":
		return base + "（请求场景未识别，当前以离线模板提示。）"
	case "timeout":
		return base + "（LLM 网关响应超时，已切到离线模板。）"
	case "auth_401", "auth_403":
		return base + "（LLM 鉴权失败，请检查 LLM_API_KEY 是否过期。）"
	case "server_5xx":
		return base + "（LLM 网关返回 5xx，已切到离线模板。）"
	case "unparseable_envelope", "unparseable_content":
		return base + "（LLM 返回结构异常，已切到离线模板。）"
	case "schema_violation":
		return base + "（LLM 返回不符合 schema，已切到离线模板。）"
	case "scenario_violation":
		return base + "（LLM 返回与请求场景不一致，已切到离线模板。）"
	case "marshal_error", "request_build_error":
		return base + "（请求构造失败，已切到离线模板。）"
	case "transport_error":
		return base + "（LLM 网关不可达，已切到离线模板。）"
	case "read_body_error":
		return base + "（读取 LLM 响应失败，已切到离线模板。）"
	case "no_choices":
		return base + "（LLM 响应无候选，已切到离线模板。）"
	default:
		return base + "（已切到离线模板。）"
	}
}

// lastUserContent returns the content of the last user-role message,
// or "" if no user message exists. Used by pickFallbackOp and would
// be used by any future heuristic that wants to read the user prompt
// without re-walking the messages slice.
func lastUserContent(req ChatRequest) string {
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if req.Messages[i].Role == "user" {
			return req.Messages[i].Content
		}
	}
	return ""
}

// containsAny reports whether haystack contains any of the needles as
// a substring. Linear scan; needles are short (≤ 8 entries per call
// site) so we don't bother with a trie.
func containsAny(haystack string, needles []string) bool {
	for _, n := range needles {
		if strings.Contains(haystack, n) {
			return true
		}
	}
	return false
}
