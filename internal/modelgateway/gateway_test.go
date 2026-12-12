package modelgateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// validAckResultJSON returns a schema-conforming ack Result as a JSON
// string (the value of message.content in an OpenAI chat-completion reply).
func validAckResultJSON(t *testing.T) string {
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

// wrapOpenAIChatCompletion wraps a message-content string in the standard
// OpenAI /chat/completions JSON envelope.
func wrapOpenAIChatCompletion(content string) string {
	cb, _ := json.Marshal(content)
	return `{"choices":[{"message":{"content":` + string(cb) +
		`,"role":"assistant"}}],"model":"qwen-test","usage":{"prompt_tokens":10,"completion_tokens":20,"total_tokens":30}}`
}

// newTestGateway spins up a Gateway with a buffer-backed slog logger so
// the test can assert what was written. baseURL is supplied by the caller
// (point it at httptest.NewServer).
func newTestGateway(t *testing.T, baseURL string, timeout time.Duration) (*Gateway, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := Config{
		BaseURL: baseURL,
		APIKey:  "test-key-xxx",
		Model:   "qwen-test",
		Timeout: timeout,
	}
	g, err := NewGateway(cfg, logger)
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}
	return g, &buf
}

func sampleRequest() ChatRequest {
	return ChatRequest{
		Scenario: ScenarioAck,
		Messages: []Message{
			{Role: "system", Content: "You are a hospital IT guardrail assistant."},
			{Role: "user", Content: "endpoint=abcd remind operator"},
		},
	}
}

// TestLLMMockError_200_Success: model returns a schema-conforming reply.
// Asserts Source=model, Result validated, audit source=model, Bearer
// header sent, no API key in audit log, usage reported.
func TestLLMMockError_200_Success(t *testing.T) {
	content := validAckResultJSON(t)
	var bearerSeen string
	var methodSeen string
	var ctSeen string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		methodSeen = r.Method
		ctSeen = r.Header.Get("Content-Type")
		bearerSeen = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, wrapOpenAIChatCompletion(content))
	}))
	defer srv.Close()

	g, auditBuf := newTestGateway(t, srv.URL, 5*time.Second)

	resp, err := g.Chat(context.Background(), sampleRequest())
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}

	if methodSeen != http.MethodPost {
		t.Errorf("method: got %q want POST", methodSeen)
	}
	if ctSeen != "application/json" {
		t.Errorf("Content-Type: got %q want application/json", ctSeen)
	}
	if !strings.HasPrefix(bearerSeen, "Bearer test-key-xxx") {
		t.Errorf("Authorization should be Bearer test-key-xxx, got %q", bearerSeen)
	}
	if resp.Source != "model" {
		t.Errorf("Source: got %q want %q", resp.Source, "model")
	}
	if resp.Result.Op != "ack_dialog" {
		t.Errorf("Result.Op: got %q want ack_dialog", resp.Result.Op)
	}
	if resp.Result.EndpointID != strings.Repeat("a", 64) {
		t.Errorf("Result.EndpointID mismatch: got %q", resp.Result.EndpointID)
	}
	if resp.Error != "" {
		t.Errorf("Error should be empty on success, got %q", resp.Error)
	}
	if resp.LatencyMS < 0 {
		t.Errorf("LatencyMS should be >= 0, got %d", resp.LatencyMS)
	}
	if resp.Usage == nil || resp.Usage.TotalTokens != 30 {
		t.Errorf("Usage should be {10,20,30}, got %+v", resp.Usage)
	}

	log := auditBuf.String()
	for _, want := range []string{
		`"source":"model"`,
		`"scenario":"ack"`,
		`"latency_ms":`,
		`"model":"qwen-test"`,
	} {
		if !strings.Contains(log, want) {
			t.Errorf("audit missing %q: %s", want, log)
		}
	}
	if strings.Contains(log, "test-key-xxx") {
		t.Errorf("audit MUST NOT contain API key: %s", log)
	}
	if strings.Contains(log, "sk-") {
		t.Errorf("audit MUST NOT contain any sk-... token: %s", log)
	}
}

// TestLLMMockError_401_Auth: server returns 401 → fallback with reason=auth_401.
func TestLLMMockError_401_Auth(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":"unauthorized"}`)
	}))
	defer srv.Close()

	g, auditBuf := newTestGateway(t, srv.URL, 5*time.Second)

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
	if resp.Model != "fallback" {
		t.Errorf("Model: got %q want fallback", resp.Model)
	}

	log := auditBuf.String()
	if !strings.Contains(log, `"source":"fallback"`) {
		t.Errorf("audit should contain source=fallback: %s", log)
	}
	if !strings.Contains(log, `"reason":"auth_401"`) {
		t.Errorf("audit should contain reason=auth_401: %s", log)
	}
	if strings.Contains(log, "test-key-xxx") {
		t.Errorf("audit MUST NOT contain API key: %s", log)
	}
}

// TestLLMMockError_5xx_Server: server returns 503 → fallback with reason=server_5xx.
func TestLLMMockError_5xx_Server(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":"service unavailable"}`)
	}))
	defer srv.Close()

	g, auditBuf := newTestGateway(t, srv.URL, 5*time.Second)

	resp, err := g.Chat(context.Background(), sampleRequest())
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	if resp.Source != "fallback" {
		t.Errorf("Source: got %q want fallback", resp.Source)
	}
	if resp.Error != "server_5xx" {
		t.Errorf("Error: got %q want server_5xx", resp.Error)
	}

	log := auditBuf.String()
	if !strings.Contains(log, `"reason":"server_5xx"`) {
		t.Errorf("audit should contain reason=server_5xx: %s", log)
	}
}

// TestLLMMockError_Timeout: handler sleeps longer than ctx timeout → fallback reason=timeout.
func TestLLMMockError_Timeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * time.Second)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, wrapOpenAIChatCompletion(validAckResultJSON(t)))
	}))
	defer srv.Close()

	g, auditBuf := newTestGateway(t, srv.URL, 200*time.Millisecond)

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

	log := auditBuf.String()
	if !strings.Contains(log, `"reason":"timeout"`) {
		t.Errorf("audit should contain reason=timeout: %s", log)
	}
	if strings.Contains(log, "test-key-xxx") {
		t.Errorf("audit MUST NOT contain API key: %s", log)
	}
}

// TestLLMMockError_Unparseable: server returns 200 with non-JSON body.
func TestLLMMockError_Unparseable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `not valid json {{{`)
	}))
	defer srv.Close()

	g, auditBuf := newTestGateway(t, srv.URL, 5*time.Second)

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

	log := auditBuf.String()
	if !strings.Contains(log, `"reason":"unparseable_envelope"`) {
		t.Errorf("audit should contain reason=unparseable_envelope: %s", log)
	}
	if strings.Contains(log, "test-key-xxx") {
		t.Errorf("audit MUST NOT contain API key: %s", log)
	}
}

// TestGatewayNotConfigured: Config empty → fallback without any HTTP call.
func TestGatewayNotConfigured(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	g, err := NewGateway(Config{}, logger)
	if err != nil {
		t.Fatalf("NewGateway: %v", err)
	}

	resp, err := g.Chat(context.Background(), sampleRequest())
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	if resp.Source != "fallback" {
		t.Errorf("Source: got %q want fallback", resp.Source)
	}
	if resp.Error != "not_configured" {
		t.Errorf("Error: got %q want not_configured", resp.Error)
	}
	if !strings.Contains(buf.String(), `"reason":"not_configured"`) {
		t.Errorf("audit should mention reason=not_configured: %s", buf.String())
	}
}

// TestGatewayUnknownScenario: req.Scenario not in Schemas → fallback reason=unknown_scenario.
func TestGatewayUnknownScenario(t *testing.T) {
	g, auditBuf := newTestGateway(t, "http://127.0.0.1:1", 1*time.Second)
	req := sampleRequest()
	req.Scenario = Scenario("bogus")

	resp, err := g.Chat(context.Background(), req)
	if err != nil {
		t.Fatalf("Chat: %v", err)
	}
	if resp.Source != "fallback" {
		t.Errorf("Source: got %q want fallback", resp.Source)
	}
	if resp.Error != "unknown_scenario" {
		t.Errorf("Error: got %q want unknown_scenario", resp.Error)
	}
	if !strings.Contains(auditBuf.String(), `"reason":"unknown_scenario"`) {
		t.Errorf("audit should mention reason=unknown_scenario: %s", auditBuf.String())
	}
}
