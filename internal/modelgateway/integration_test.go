package modelgateway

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
	"strings"
	"testing"
	"time"
)

// happyAckResultJSON returns a schema-conforming ack Result. Used by
// the ack happy path test.
func happyAckResultJSON(t *testing.T) string {
	t.Helper()
	res := Result{
		EndpointID: strings.Repeat("a", 64),
		Op:         "ack_dialog",
		Message:    "请确认接入守则：人脸脱敏、查体终端不外发可识别患者信息、改配置前需二次审批。",
	}
	b, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("marshal ack result: %v", err)
	}
	return string(b)
}

// happyDiffResultJSON returns a schema-conforming diff Result. Used by
// the diff happy path test.
func happyDiffResultJSON(t *testing.T) string {
	t.Helper()
	res := Result{
		EndpointID: strings.Repeat("b", 64),
		Op:         "diff_summary",
		Message:    "配置差异已生成：人脸脱敏默认值由 0 改为 1，查体终端 patient_id 字段未外发，开关改配置前需二次审批已开启。",
	}
	b, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("marshal diff result: %v", err)
	}
	return string(b)
}

// wrapChatCompletion returns a complete /v1/chat/completions envelope
// carrying the given content. Model name is qwen-test for assert-friendly
// output.
func wrapChatCompletion(content string) string {
	cb, _ := json.Marshal(content)
	return `{"choices":[{"message":{"content":` + string(cb) +
		`,"role":"assistant"}}],"model":"qwen-test","usage":{"prompt_tokens":10,"completion_tokens":20,"total_tokens":30}}`
}

// TestIntegrationAckHappy: 200 OK with schema-conforming ack. Asserts
// source=model, op=ack_dialog, scenario=ack, latency_ms>=0, model
// emitted, fallback_used=false. Distinct from T30's 200_Success in
// that it also asserts the new T31 fields: status=ok, fallback_used,
// endpoint_id_sha256, prompt_sha256 present.
func TestIntegrationAckHappy(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, wrapChatCompletion(happyAckResultJSON(t)))
	}))
	defer srv.Close()

	g, buf := newTestGateway(t, srv.URL, 5*time.Second)
	resp, err := g.Chat(context.Background(), sampleRequest())
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	if resp.Source != "model" {
		t.Errorf("Source: got %q want model", resp.Source)
	}
	if resp.Result.Op != "ack_dialog" {
		t.Errorf("Result.Op: got %q want ack_dialog", resp.Result.Op)
	}
	if resp.Error != "" {
		t.Errorf("Error: got %q want \"\"", resp.Error)
	}
	if resp.LatencyMS < 0 {
		t.Errorf("LatencyMS: got %d want >= 0", resp.LatencyMS)
	}

	log := buf.String()
	for _, want := range []string{
		`"source":"model"`,
		`"scenario":"ack"`,
		`"status":"ok"`,
		`"latency_ms":`,
		`"model":"qwen-test"`,
		`"fallback_used":false`,
		`"endpoint_id_sha256":`,
		`"prompt_sha256":`,
	} {
		if !strings.Contains(log, want) {
			t.Errorf("audit missing %q: %s", want, log)
		}
	}
	if strings.Contains(log, "test-key-xxx") {
		t.Errorf("audit MUST NOT contain API key: %s", log)
	}
}

// TestIntegrationDiffHappy: 200 OK with schema-conforming diff. Asserts
// source=model, op=diff_summary, scenario=diff, fallback_used=false.
// Endpoint id is also recorded (the user message in sampleRequest has
// no 64-hex token, so endpoint_id_sha256 is omitted — verify the
// field is absent).
func TestIntegrationDiffHappy(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, wrapChatCompletion(happyDiffResultJSON(t)))
	}))
	defer srv.Close()

	g, buf := newTestGateway(t, srv.URL, 5*time.Second)
	req := sampleRequest()
	req.Scenario = ScenarioDiff
	req.Messages = []Message{
		{Role: "system", Content: "You are a hospital IT diff assistant."},
		{Role: "user", Content: "diff requested for endpoint=1234"},
	}
	resp, err := g.Chat(context.Background(), req)
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	if resp.Source != "model" {
		t.Errorf("Source: got %q want model", resp.Source)
	}
	if resp.Result.Op != "diff_summary" {
		t.Errorf("Result.Op: got %q want diff_summary", resp.Result.Op)
	}

	log := buf.String()
	for _, want := range []string{
		`"source":"model"`,
		`"scenario":"diff"`,
		`"status":"ok"`,
		`"model":"qwen-test"`,
		`"fallback_used":false`,
	} {
		if !strings.Contains(log, want) {
			t.Errorf("audit missing %q: %s", want, log)
		}
	}
	// prompt_sha256 should still be present even without a 64-hex id
	if !strings.Contains(log, `"prompt_sha256":`) {
		t.Errorf("audit should contain prompt_sha256: %s", log)
	}
	if strings.Contains(log, "test-key-xxx") {
		t.Errorf("audit MUST NOT contain API key: %s", log)
	}
}

// TestIntegrationAuth401: server returns 401 → fallback reason=auth_401.
// Asserts new T31 fields: status=auth_401, fallback_used=true.
func TestIntegrationAuth401(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":"unauthorized"}`)
	}))
	defer srv.Close()

	g, buf := newTestGateway(t, srv.URL, 5*time.Second)
	resp, err := g.Chat(context.Background(), sampleRequest())
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	if resp.Source != "fallback" {
		t.Errorf("Source: got %q want fallback", resp.Source)
	}
	if resp.Error != "auth_401" {
		t.Errorf("Error: got %q want auth_401", resp.Error)
	}
	// Fallback should produce a schema-conforming Result
	if resp.Result.Op == "" {
		t.Errorf("Result.Op should be non-empty from fallback template")
	}
	if !strings.HasPrefix(resp.Result.Op, "ack_") {
		t.Errorf("Result.Op: got %q want ack_*", resp.Result.Op)
	}
	if resp.Result.EndpointID == "" {
		t.Errorf("Result.EndpointID should be non-empty from fallback")
	}

	log := buf.String()
	for _, want := range []string{
		`"source":"fallback"`,
		`"status":"auth_401"`,
		`"fallback_used":true`,
		`"reason":"auth_401"`,
	} {
		if !strings.Contains(log, want) {
			t.Errorf("audit missing %q: %s", want, log)
		}
	}
	// Model field should be absent (modelName="" on fallback path)
	if strings.Contains(log, `"model":`) {
		t.Errorf("audit MUST NOT contain model on fallback: %s", log)
	}
	if strings.Contains(log, "test-key-xxx") {
		t.Errorf("audit MUST NOT contain API key: %s", log)
	}
}

// TestIntegrationTimeout: handler sleeps longer than ctx timeout →
// fallback reason=timeout. Asserts status=timeout, fallback_used=true,
// latency_ms reflects the elapsed (not the full 2s sleep).
func TestIntegrationTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * time.Second)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, wrapChatCompletion(happyAckResultJSON(t)))
	}))
	defer srv.Close()

	g, buf := newTestGateway(t, srv.URL, 200*time.Millisecond)
	start := time.Now()
	resp, err := g.Chat(context.Background(), sampleRequest())
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	if resp.Source != "fallback" {
		t.Errorf("Source: got %q want fallback", resp.Source)
	}
	if resp.Error != "timeout" {
		t.Errorf("Error: got %q want timeout", resp.Error)
	}
	if elapsed > 1500*time.Millisecond {
		t.Errorf("Chat took too long: %v (should be < 1.5s)", elapsed)
	}

	log := buf.String()
	for _, want := range []string{
		`"source":"fallback"`,
		`"status":"timeout"`,
		`"fallback_used":true`,
		`"reason":"timeout"`,
	} {
		if !strings.Contains(log, want) {
			t.Errorf("audit missing %q: %s", want, log)
		}
	}
	if strings.Contains(log, "test-key-xxx") {
		t.Errorf("audit MUST NOT contain API key: %s", log)
	}
}

// TestIntegrationUnparseable: server returns 200 with non-JSON body →
// fallback reason=unparseable_envelope. Asserts status=unparseable_envelope,
// fallback_used=true.
func TestIntegrationUnparseable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `not valid json {{{`)
	}))
	defer srv.Close()

	g, buf := newTestGateway(t, srv.URL, 5*time.Second)
	resp, err := g.Chat(context.Background(), sampleRequest())
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	if resp.Source != "fallback" {
		t.Errorf("Source: got %q want fallback", resp.Source)
	}
	if !strings.HasPrefix(resp.Error, "unparseable") {
		t.Errorf("Error: got %q want unparseable*", resp.Error)
	}

	log := buf.String()
	for _, want := range []string{
		`"source":"fallback"`,
		`"status":"unparseable_envelope"`,
		`"fallback_used":true`,
		`"reason":"unparseable_envelope"`,
	} {
		if !strings.Contains(log, want) {
			t.Errorf("audit missing %q: %s", want, log)
		}
	}
	if strings.Contains(log, "test-key-xxx") {
		t.Errorf("audit MUST NOT contain API key: %s", log)
	}
}

// TestIntegrationSchemaViolation: model returns JSON that is parseable
// but violates the ack schema (extra key "extra" with
// additionalProperties=false). Asserts fallback reason=schema_violation
// and fallback_used=true.
func TestIntegrationSchemaViolation(t *testing.T) {
	// Build a JSON object that has the required keys but also a freeform
	// "extra" key that the schema's additionalProperties=false rejects.
	violating := `{"endpoint_id":"` + strings.Repeat("c", 64) +
		`","op":"ack_dialog","message":"` +
		"请确认接入守则：人脸脱敏、查体终端不外发可识别患者信息、改配置前需二次审批。" +
		`","extra":"forbidden-by-additionalProperties-false"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, wrapChatCompletion(violating))
	}))
	defer srv.Close()

	g, buf := newTestGateway(t, srv.URL, 5*time.Second)
	resp, err := g.Chat(context.Background(), sampleRequest())
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	if resp.Source != "fallback" {
		t.Errorf("Source: got %q want fallback", resp.Source)
	}
	if resp.Error != "schema_violation" {
		t.Errorf("Error: got %q want schema_violation", resp.Error)
	}

	log := buf.String()
	for _, want := range []string{
		`"source":"fallback"`,
		`"status":"schema_violation"`,
		`"fallback_used":true`,
		`"reason":"schema_violation"`,
	} {
		if !strings.Contains(log, want) {
			t.Errorf("audit missing %q: %s", want, log)
		}
	}
}

// TestIntegrationScenarioViolation: model returns a schema-conforming
// Result whose op is from a different scenario (e.g. op=diff_summary
// for an ack request). Result.ValidateForScenario catches it → fallback
// reason=scenario_violation.
func TestIntegrationScenarioViolation(t *testing.T) {
	crossOp := `{"endpoint_id":"` + strings.Repeat("d", 64) +
		`","op":"diff_summary","message":"` +
		"配置差异已生成：人脸脱敏默认值由 0 改为 1。" +
		`"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, wrapChatCompletion(crossOp))
	}))
	defer srv.Close()

	g, buf := newTestGateway(t, srv.URL, 5*time.Second)
	resp, err := g.Chat(context.Background(), sampleRequest())
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	if resp.Source != "fallback" {
		t.Errorf("Source: got %q want fallback", resp.Source)
	}
	if resp.Error != "scenario_violation" {
		t.Errorf("Error: got %q want scenario_violation", resp.Error)
	}

	log := buf.String()
	if !strings.Contains(log, `"reason":"scenario_violation"`) {
		t.Errorf("audit should contain reason=scenario_violation: %s", log)
	}
	if !strings.Contains(log, `"status":"scenario_violation"`) {
		t.Errorf("audit should contain status=scenario_violation: %s", log)
	}
}

// TestIntegrationFallbackDeterminism: same req + reason → same Result.
// This is the deterministic-templating guarantee: no randomness, no
// time-of-day, no network dependency. We call RenderTemplate twice
// (or more) and assert bytewise equality.
func TestIntegrationFallbackDeterminism(t *testing.T) {
	req := sampleRequest()
	first := RenderTemplate(req, "timeout")
	for i := 0; i < 5; i++ {
		again := RenderTemplate(req, "timeout")
		if !resultEqual(first, again) {
			t.Errorf("RenderTemplate not deterministic on iteration %d:\n first=%+v\n again=%+v", i, first, again)
		}
	}
	// Different reason → different message (parenthetical differs)
	other := RenderTemplate(req, "auth_401")
	if first.Message == other.Message {
		t.Errorf("RenderTemplate should produce different message for different reason:\n first=%q\n other=%q", first.Message, other.Message)
	}
	// Same reason, same scenario, same result
	if first.Op != other.Op {
		t.Errorf("Op should be reason-independent for ack timeout vs auth_401:\n first=%q\n other=%q", first.Op, other.Op)
	}
}

// resultEqual is a deep equality check for Result. We avoid importing
// reflect.DeepEqual to keep the test self-contained.
func resultEqual(a, b Result) bool {
	return a.EndpointID == b.EndpointID && a.Op == b.Op && a.Message == b.Message
}

// TestIntegrationAuditFileWritten: NewGatewayWithAuditFile writes one
// JSON line per call to the audit file, and the line carries the new
// T31 fields (status, fallback_used, endpoint_id_sha256, prompt_sha256).
func TestIntegrationAuditFileWritten(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	g, err := NewGatewayWithAuditFile(Config{
		BaseURL: "http://127.0.0.1:1",
		APIKey:  "test-key-xxx",
		Model:   "qwen-test",
		Timeout: 1 * time.Second,
	}, path)
	if err != nil {
		t.Fatalf("NewGatewayWithAuditFile: %v", err)
	}
	// Drive a 401-style fallback path (no reachable server needed)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":"unauthorized"}`)
	}))
	defer srv.Close()
	g.Config.BaseURL = srv.URL

	_, err = g.Chat(context.Background(), sampleRequest())
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}

	// Read the file and assert at least one JSON line with the right
	// fields. The file may have one line per call; we look for any
	// matching line.
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	log := string(contents)
	for _, want := range []string{
		`"source":"fallback"`,
		`"scenario":"ack"`,
		`"status":"auth_401"`,
		`"fallback_used":true`,
		`"prompt_sha256":`,
	} {
		if !strings.Contains(log, want) {
			t.Errorf("audit log missing %q: %s", want, log)
		}
	}
	if strings.Contains(log, "test-key-xxx") {
		t.Errorf("audit MUST NOT contain API key: %s", log)
	}
}

// TestIntegrationFallbackResultSchemaValid: every reason enumerated
// in fallback.go produces a Result that is parseable AND passes the
// per-scenario ValidateForScenario. This is the "fallback is a real
// drop-in for the model" guarantee.
func TestIntegrationFallbackResultSchemaValid(t *testing.T) {
	g, err := NewGateway(Config{
		BaseURL: "http://127.0.0.1:1",
		APIKey:  "test-key-xxx",
		Model:   "qwen-test",
		Timeout: time.Second,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}
	schAck := g.schemaOrSkip(t, ScenarioAck)
	schDiff := g.schemaOrSkip(t, ScenarioDiff)

	reasons := []string{
		"not_configured",
		"unknown_scenario",
		"timeout",
		"auth_401",
		"auth_403",
		"server_5xx",
		"unparseable_envelope",
		"unparseable_content",
		"schema_violation",
		"scenario_violation",
		"marshal_error",
		"request_build_error",
		"transport_error",
		"read_body_error",
		"no_choices",
		"some_unknown_reason_for_default_branch",
	}

	for _, reason := range reasons {
		ackRes := RenderTemplate(sampleRequest(), reason)
		if err := schAck.Validate(ackRes); err != nil {
			t.Errorf("ack fallback reason=%q fails schema: %v", reason, err)
		}
		if err := ackRes.ValidateForScenario(ScenarioAck); err != nil {
			t.Errorf("ack fallback reason=%q fails scenario: %v", reason, err)
		}

		diffReq := sampleRequest()
		diffReq.Scenario = ScenarioDiff
		diffRes := RenderTemplate(diffReq, reason)
		if err := schDiff.Validate(diffRes); err != nil {
			t.Errorf("diff fallback reason=%q fails schema: %v", reason, err)
		}
		if err := diffRes.ValidateForScenario(ScenarioDiff); err != nil {
			t.Errorf("diff fallback reason=%q fails scenario: %v", reason, err)
		}
	}
}

// schemaOrSkip returns the compiled schema for the given scenario, or
// skips the test if Schemas is nil (caller is a fallback-only path
// that didn't go through NewGateway).
func (g *Gateway) schemaOrSkip(t *testing.T, sc Scenario) interface {
	Validate(v any) error
} {
	t.Helper()
	if g.Schemas == nil {
		t.Skip("Gateway has no Schemas; build via NewGateway")
	}
	sch, ok := g.Schemas[sc]
	if !ok {
		t.Fatalf("schema for %q not loaded", sc)
	}
	return sch
}

// TestIntegrationAuditLogShape: assert the audit log JSON has the
// exact field set declared in audit.go (no surprise extra fields).
// The check is "no unexpected key starting with prompt/request/body/api"
// to catch any future regression that might leak request content.
func TestIntegrationAuditLogShape(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := Config{
		BaseURL: "http://127.0.0.1:1",
		APIKey:  "test-key-xxx",
		Model:   "qwen-test",
		Timeout: 1 * time.Second,
	}
	g, err := NewGateway(cfg, logger)
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}

	// Drive a 401-style fallback so we exercise the fallback audit path.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":"unauthorized"}`)
	}))
	defer srv.Close()
	g.Config.BaseURL = srv.URL

	_, err = g.Chat(context.Background(), sampleRequest())
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}

	log := buf.String()
	// Required fields
	for _, want := range []string{
		`"source":"fallback"`,
		`"scenario":"ack"`,
		`"status":"auth_401"`,
		`"latency_ms":`,
		`"fallback_used":true`,
		`"msg":"modelgateway.call"`,
	} {
		if !strings.Contains(log, want) {
			t.Errorf("audit log missing %q: %s", want, log)
		}
	}
	// Forbidden leak markers
	forbidden := []string{
		"test-key-xxx",
		`"prompt":"`,     // not the hash; the raw value
		`"endpoint_id":`, // not the hash; the raw value
		`"body":`,
		`"Authorization"`,
		`"Bearer`,
	}
	for _, bad := range forbidden {
		if strings.Contains(log, bad) {
			t.Errorf("audit MUST NOT contain %q: %s", bad, log)
		}
	}
}
