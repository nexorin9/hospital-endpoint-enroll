package modelgateway

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestResultValidateForScenarioAck(t *testing.T) {
	good := Result{EndpointID: strings.Repeat("a", 64), Op: "ack_dialog", Message: "请确认接入守则"}
	if err := good.ValidateForScenario(ScenarioAck); err != nil {
		t.Errorf("ack_dialog should validate: %v", err)
	}

	goodReminder := Result{EndpointID: strings.Repeat("a", 64), Op: "ack_reminder", Message: "请再次确认"}
	if err := goodReminder.ValidateForScenario(ScenarioAck); err != nil {
		t.Errorf("ack_reminder should validate: %v", err)
	}

	bad := Result{EndpointID: strings.Repeat("a", 64), Op: "diff_warn", Message: "x"}
	if err := bad.ValidateForScenario(ScenarioAck); err == nil {
		t.Error("diff_warn should NOT validate for scenario=ack")
	}

	badUnknown := Result{EndpointID: strings.Repeat("a", 64), Op: "ack_something_weird", Message: "x"}
	if err := badUnknown.ValidateForScenario(ScenarioAck); err == nil {
		t.Error("unknown op should NOT validate for scenario=ack")
	}
}

func TestResultValidateForScenarioDiff(t *testing.T) {
	for _, op := range []string{"diff_summary", "diff_warn", "diff_blocked"} {
		r := Result{EndpointID: strings.Repeat("b", 64), Op: op, Message: "change detected"}
		if err := r.ValidateForScenario(ScenarioDiff); err != nil {
			t.Errorf("op %q should validate: %v", op, err)
		}
	}

	bad := Result{EndpointID: strings.Repeat("b", 64), Op: "ack_dialog", Message: "x"}
	if err := bad.ValidateForScenario(ScenarioDiff); err == nil {
		t.Error("ack_dialog should NOT validate for scenario=diff")
	}
}

func TestResultValidateForUnknownScenario(t *testing.T) {
	r := Result{EndpointID: strings.Repeat("c", 64), Op: "ack_dialog", Message: "x"}
	if err := r.ValidateForScenario(Scenario("bogus")); err == nil {
		t.Error("unknown scenario should fail validation")
	}
}

func TestChatRequestJSONShape(t *testing.T) {
	// Round-trip: ensure the wire shape stays stable. Any change here is a
	// breaking change for every LLM gateway we talk to.
	temp := float32(0.2)
	req := ChatRequest{
		Scenario: ScenarioAck,
		Messages: []Message{
			{Role: "system", Content: "You are a hospital IT guardrail assistant."},
			{Role: "user", Content: "endpoint=abcd1234 remind operator"},
		},
		ResponseFormat: &ResponseFormat{
			Type: "json_schema",
			JSONSchema: JSONSpec{
				Name:   "ack_result",
				Strict: true,
				Schema: json.RawMessage(`{"type":"object"}`),
			},
		},
		Temperature: &temp,
	}

	b, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	s := string(b)

	// every field that downstream gateways key on must survive Marshal
	for _, key := range []string{
		`"scenario":"ack"`,
		`"response_format"`,
		`"type":"json_schema"`,
		`"json_schema"`,
		`"strict":true`,
		`"temperature":0.2`,
		`"role":"system"`,
		`"role":"user"`,
	} {
		if !strings.Contains(s, key) {
			t.Errorf("ChatRequest JSON missing %q\nfull: %s", key, s)
		}
	}
}

func TestChatResponseJSONShape(t *testing.T) {
	resp := ChatResponse{
		Result: Result{
			EndpointID: strings.Repeat("d", 64),
			Op:         "ack_dialog",
			Message:    "请确认",
		},
		Model:      "qwen2.5-14b",
		Source:     "model",
		LatencyMS:  1234,
		Error:      "",
		Usage:      &Usage{PromptTokens: 100, CompletionTokens: 50, TotalTokens: 150},
	}

	b, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	s := string(b)
	for _, key := range []string{
		`"endpoint_id":"dddddddd`,
		`"op":"ack_dialog"`,
		`"message":"请确认"`,
		`"model":"qwen2.5-14b"`,
		`"source":"model"`,
		`"latency_ms":1234`,
		`"usage"`,
		`"prompt_tokens":100`,
	} {
		if !strings.Contains(s, key) {
			t.Errorf("ChatResponse JSON missing %q\nfull: %s", key, s)
		}
	}
}

func TestAllScenariosOrderingStable(t *testing.T) {
	// The order matters: ack first (used during enrollment onboarding),
	// diff second (used during config change review). Tests and the
	// schema loader rely on this order.
	if len(AllScenarios) != 2 {
		t.Fatalf("AllScenarios length: got %d want 2", len(AllScenarios))
	}
	if AllScenarios[0] != ScenarioAck {
		t.Errorf("AllScenarios[0] = %q, want %q", AllScenarios[0], ScenarioAck)
	}
	if AllScenarios[1] != ScenarioDiff {
		t.Errorf("AllScenarios[1] = %q, want %q", AllScenarios[1], ScenarioDiff)
	}
}

func TestResultValidateForScenarioEdgeCases(t *testing.T) {
	// empty Result should NOT validate under any scenario
	empty := Result{}
	if err := empty.ValidateForScenario(ScenarioAck); err == nil {
		t.Error("empty Result should NOT validate for scenario=ack")
	}
	if err := empty.ValidateForScenario(ScenarioDiff); err == nil {
		t.Error("empty Result should NOT validate for scenario=diff")
	}
}
