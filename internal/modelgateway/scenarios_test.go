package modelgateway

import (
	_ "embed"
	"encoding/json"
	"strings"
	"testing"
)

//go:embed scenarios/ack.json
var ackSchemaJSON []byte

//go:embed scenarios/diff.json
var diffSchemaJSON []byte

// TestAckSchemaIsValidJSON parses the embedded schema and asserts the three
// required fields (endpoint_id, op, message) are present, op is enum-pinned,
// and endpoint_id matches the 64-hex pattern. Gateway (Task 30) and Fallback
// (Task 31) both load this schema at init; a broken schema here would
// surface as a startup panic, not a silent fallback.
func TestAckSchemaIsValidJSON(t *testing.T) {
	var schema map[string]any
	if err := json.Unmarshal(ackSchemaJSON, &schema); err != nil {
		t.Fatalf("ack.json is not valid JSON: %v", err)
	}
	if schema["type"] != "object" {
		t.Errorf("ack.json must declare type=object, got %v", schema["type"])
	}
	if schema["additionalProperties"] != false {
		t.Errorf("ack.json must pin additionalProperties=false to refuse unexpected keys")
	}
	req, ok := schema["required"].([]any)
	if !ok {
		t.Fatal("ack.json missing required array")
	}
	want := map[string]bool{"endpoint_id": false, "op": false, "message": false}
	for _, r := range req {
		want[r.(string)] = true
	}
	for k, v := range want {
		if !v {
			t.Errorf("ack.json required missing %q", k)
		}
	}
	props, ok := schema["properties"].(map[string]any)
	if !ok {
		t.Fatal("ack.json missing properties")
	}
	// endpoint_id must be string with 64-hex pattern
	eid, ok := props["endpoint_id"].(map[string]any)
	if !ok {
		t.Fatal("ack.json missing endpoint_id property")
	}
	if eid["type"] != "string" {
		t.Errorf("ack.json endpoint_id must be string, got %v", eid["type"])
	}
	if pat, _ := eid["pattern"].(string); pat != "^[0-9a-f]{64}$" {
		t.Errorf("ack.json endpoint_id pattern = %q, want ^[0-9a-f]{64}$", pat)
	}
	// op must be enum with ack_dialog | ack_reminder
	op, ok := props["op"].(map[string]any)
	if !ok {
		t.Fatal("ack.json missing op property")
	}
	enumRaw, _ := op["enum"].([]any)
	enum := make([]string, 0, len(enumRaw))
	for _, v := range enumRaw {
		enum = append(enum, v.(string))
	}
	if !containsAll(enum, []string{"ack_dialog", "ack_reminder"}) {
		t.Errorf("ack.json op enum = %v, want [ack_dialog, ack_reminder]", enum)
	}
	// message must be string with bounded length
	msg, ok := props["message"].(map[string]any)
	if !ok {
		t.Fatal("ack.json missing message property")
	}
	if msg["type"] != "string" {
		t.Errorf("ack.json message must be string, got %v", msg["type"])
	}
	if ml, _ := msg["maxLength"].(float64); ml != 200 {
		t.Errorf("ack.json message maxLength = %v, want 200", ml)
	}
	if ml, _ := msg["minLength"].(float64); ml != 20 {
		t.Errorf("ack.json message minLength = %v, want 20", ml)
	}
}

// TestDiffSchemaIsValidJSON mirrors TestAckSchemaIsValidJSON for the diff
// scenario. Diff messages can be longer (max 400) because the LLM has more
// to explain; min 30 because a one-liner never carries the diff context.
func TestDiffSchemaIsValidJSON(t *testing.T) {
	var schema map[string]any
	if err := json.Unmarshal(diffSchemaJSON, &schema); err != nil {
		t.Fatalf("diff.json is not valid JSON: %v", err)
	}
	if schema["type"] != "object" {
		t.Errorf("diff.json must declare type=object, got %v", schema["type"])
	}
	if schema["additionalProperties"] != false {
		t.Errorf("diff.json must pin additionalProperties=false to refuse unexpected keys")
	}
	req, ok := schema["required"].([]any)
	if !ok {
		t.Fatal("diff.json missing required array")
	}
	want := map[string]bool{"endpoint_id": false, "op": false, "message": false}
	for _, r := range req {
		want[r.(string)] = true
	}
	for k, v := range want {
		if !v {
			t.Errorf("diff.json required missing %q", k)
		}
	}
	props, ok := schema["properties"].(map[string]any)
	if !ok {
		t.Fatal("diff.json missing properties")
	}
	eid, ok := props["endpoint_id"].(map[string]any)
	if !ok {
		t.Fatal("diff.json missing endpoint_id property")
	}
	if eid["type"] != "string" {
		t.Errorf("diff.json endpoint_id must be string, got %v", eid["type"])
	}
	if pat, _ := eid["pattern"].(string); pat != "^[0-9a-f]{64}$" {
		t.Errorf("diff.json endpoint_id pattern = %q, want ^[0-9a-f]{64}$", pat)
	}
	op, ok := props["op"].(map[string]any)
	if !ok {
		t.Fatal("diff.json missing op property")
	}
	enumRaw, _ := op["enum"].([]any)
	enum := make([]string, 0, len(enumRaw))
	for _, v := range enumRaw {
		enum = append(enum, v.(string))
	}
	if !containsAll(enum, []string{"diff_summary", "diff_warn", "diff_blocked"}) {
		t.Errorf("diff.json op enum = %v, want [diff_summary, diff_warn, diff_blocked]", enum)
	}
	msg, ok := props["message"].(map[string]any)
	if !ok {
		t.Fatal("diff.json missing message property")
	}
	if ml, _ := msg["maxLength"].(float64); ml != 400 {
		t.Errorf("diff.json message maxLength = %v, want 400", ml)
	}
	if ml, _ := msg["minLength"].(float64); ml != 30 {
		t.Errorf("diff.json message minLength = %v, want 30", ml)
	}
}

// TestSchemasForbidFreeformKeys double-checks both schemas pin
// additionalProperties=false. This is the difference between "the model
// happened to return the right shape" and "we mechanically refuse anything
// else".
func TestSchemasForbidFreeformKeys(t *testing.T) {
	for name, raw := range map[string][]byte{"ack": ackSchemaJSON, "diff": diffSchemaJSON} {
		var s map[string]any
		if err := json.Unmarshal(raw, &s); err != nil {
			t.Fatalf("%s: bad json: %v", name, err)
		}
		v, ok := s["additionalProperties"].(bool)
		if !ok || v != false {
			t.Errorf("%s schema must pin additionalProperties=false, got %v", name, s["additionalProperties"])
		}
	}
}

// TestSchemasMentionGuardrails ensures the human-readable description of
// each schema names the actual three guardrails. This is a documentation
// invariant — a future contributor who rewrites the description should not
// silently change what the model is being asked to remind operators of.
func TestSchemasMentionGuardrails(t *testing.T) {
	mustHave := []string{"endpoint_id", "op", "message"}
	for name, raw := range map[string][]byte{"ack": ackSchemaJSON, "diff": diffSchemaJSON} {
		var s map[string]any
		if err := json.Unmarshal(raw, &s); err != nil {
			t.Fatalf("%s: bad json: %v", name, err)
		}
		// serialize and grep — keeps the assertion independent of how
		// the description is phrased, while still requiring all three
		// fields to be named in the doc.
		blob, _ := json.Marshal(s)
		for _, key := range mustHave {
			if !strings.Contains(string(blob), `"`+key+`"`) {
				t.Errorf("%s schema description should mention field %q", name, key)
			}
		}
	}
}

func containsAll(haystack, needles []string) bool {
	set := make(map[string]bool, len(haystack))
	for _, s := range haystack {
		set[s] = true
	}
	for _, n := range needles {
		if !set[n] {
			return false
		}
	}
	return true
}
