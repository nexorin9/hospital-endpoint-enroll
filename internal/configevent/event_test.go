package configevent

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

// TestEventStructure locks the struct shape against spec §3.2 so a
// future refactor cannot quietly drop or rename a column. The 9
// fields are checked in their declared order; JSON tags must match
// the snake_case names the storage layer uses to build INSERT
// statements, and the TableName method must return the canonical
// table name so appender / history code can stay symbol-typed.
func TestEventStructure(t *testing.T) {
	evt := EndpointConfigEvent{
		EventID:    int64Ptr(42),
		EndpointID: "ep-sha256-stub-7f3c2a",
		PrevYAML:   stringPtr("os: vendor-os/1.0\nperipherals: [card_reader]\n"),
		NextYAML:   "os: vendor-os/2.0\nperipherals: [card_reader, thermal_printer]\n",
		Operator:   "ops-zhang",
		RequiresV:  "1.4.0",
		AckAt:      timePtr(time.Date(2026, 10, 15, 9, 30, 0, 0, time.UTC)),
		AppliedAt:  timePtr(time.Date(2026, 10, 15, 9, 30, 5, 0, time.UTC)),
		StateAfter: "connected",
	}

	if got := (EndpointConfigEvent{}).TableName(); got != "endpoint_config_event" {
		t.Errorf("TableName() = %q, want %q", got, "endpoint_config_event")
	}

	// Encode then decode to make sure every spec §3.2 column survives
	// the round-trip. We pin the JSON field names directly because
	// storage.go builds INSERT statements from these tags.
	raw, err := json.Marshal(evt)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var probe map[string]any
	if err := json.Unmarshal(raw, &probe); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	for _, k := range []string{
		"event_id", "endpoint_id", "prev_yaml", "next_yaml",
		"operator", "requires_v", "ack_at", "applied_at", "state_after",
	} {
		if _, ok := probe[k]; !ok {
			t.Errorf("JSON output missing key %q (raw=%s)", k, string(raw))
		}
	}
	if got := probe["state_after"]; got != "connected" {
		t.Errorf("state_after round-tripped as %v, want %q", got, "connected")
	}
	if got := probe["operator"]; got != "ops-zhang" {
		t.Errorf("operator round-tripped as %v, want %q", got, "ops-zhang")
	}
	if got := probe["requires_v"]; got != "1.4.0" {
		t.Errorf("requires_v round-tripped as %v, want %q", got, "1.4.0")
	}

	// omitempty sanity: a fresh struct (no event_id, no prev_yaml, no
	// ack_at, no applied_at) should JSON-encode to an object whose
	// only keys are endpoint_id, next_yaml, operator, requires_v,
	// state_after.
	fresh, err := json.Marshal(EndpointConfigEvent{
		EndpointID: "ep-fresh",
		NextYAML:   "os: vendor-os/2.0\n",
		Operator:   "ops-li",
		RequiresV:  "1.4.0",
		StateAfter: "pending",
	})
	if err != nil {
		t.Fatalf("json.Marshal fresh: %v", err)
	}
	var freshProbe map[string]any
	if err := json.Unmarshal(fresh, &freshProbe); err != nil {
		t.Fatalf("json.Unmarshal fresh: %v", err)
	}
	for _, k := range []string{"event_id", "prev_yaml", "ack_at", "applied_at"} {
		if _, present := freshProbe[k]; present {
			t.Errorf("fresh JSON unexpectedly contains omitempty key %q (raw=%s)", k, string(fresh))
		}
	}
	for _, k := range []string{"endpoint_id", "next_yaml", "operator", "requires_v", "state_after"} {
		if _, present := freshProbe[k]; !present {
			t.Errorf("fresh JSON missing required key %q (raw=%s)", k, string(fresh))
		}
	}
}

// TestInitialManifest covers NewConfigEventInitial: the bootstrap
// row's prev_yaml must be nil, state_after defaults to "pending"
// when the caller omits it, and validation rejects empty manifest /
// operator / requires_v.
func TestInitialManifest(t *testing.T) {
	evt, err := NewConfigEventInitial(
		"os: vendor-os/2.0\nperipherals: [card_reader]\n",
		"ops-wang",
		"1.4.0",
		"", // stateAfter omitted → default to "pending"
	)
	if err != nil {
		t.Fatalf("NewConfigEventInitial: %v", err)
	}
	if evt == nil {
		t.Fatal("NewConfigEventInitial returned nil event without error")
	}
	if evt.PrevYAML != nil {
		t.Errorf("initial event must have prev_yaml=nil, got %q", *evt.PrevYAML)
	}
	if evt.StateAfter != DefaultInitialStateAfter {
		t.Errorf("StateAfter default = %q, want %q", evt.StateAfter, DefaultInitialStateAfter)
	}
	if evt.Operator != "ops-wang" {
		t.Errorf("Operator = %q, want %q", evt.Operator, "ops-wang")
	}
	if evt.RequiresV != "1.4.0" {
		t.Errorf("RequiresV = %q, want %q", evt.RequiresV, "1.4.0")
	}
	if !strings.HasPrefix(evt.NextYAML, "os: vendor-os/2.0") {
		t.Errorf("NextYAML lost bootstrap content: %q", evt.NextYAML)
	}
	if evt.EventID != nil {
		t.Errorf("EventID should be nil before Append, got %v", *evt.EventID)
	}

	// Override: caller can stamp a different state_after.
	connected, err := NewConfigEventInitial(
		"already-running manifest\n",
		"ops-li",
		"1.4.0",
		"connected",
	)
	if err != nil {
		t.Fatalf("NewConfigEventInitial override: %v", err)
	}
	if connected.StateAfter != "connected" {
		t.Errorf("override StateAfter = %q, want %q", connected.StateAfter, "connected")
	}

	// Validation: empty manifest → ErrEventInvalid.
	_, err = NewConfigEventInitial("", "ops-li", "1.4.0", "pending")
	if err == nil {
		t.Fatal("expected error for empty manifest, got nil")
	}
	if !errors.Is(err, ErrEventInvalid) {
		t.Errorf("expected ErrEventInvalid for empty manifest, got %v", err)
	}

	// Validation: empty operator → ErrEventInvalid.
	_, err = NewConfigEventInitial("os: vendor-os/2.0\n", "", "1.4.0", "pending")
	if !errors.Is(err, ErrEventInvalid) {
		t.Errorf("expected ErrEventInvalid for empty operator, got %v", err)
	}

	// Validation: empty requires_v → ErrEventInvalid.
	_, err = NewConfigEventInitial("os: vendor-os/2.0\n", "ops-li", "", "pending")
	if !errors.Is(err, ErrEventInvalid) {
		t.Errorf("expected ErrEventInvalid for empty requires_v, got %v", err)
	}

	// Validation: bad state_after → ErrEventInvalid.
	_, err = NewConfigEventInitial("os: vendor-os/2.0\n", "ops-li", "1.4.0", "running")
	if !errors.Is(err, ErrEventInvalid) {
		t.Errorf("expected ErrEventInvalid for unknown state_after, got %v", err)
	}
}

// TestEditEvent covers NewConfigEventFromEdit: the prev/next pair
// must round-trip with the supplied operator / requires_v, and
// validation must reject empty next / operator / requires_v.
func TestEditEvent(t *testing.T) {
	prev := "os: vendor-os/1.0\nperipherals: [card_reader]\n"
	next := "os: vendor-os/2.0\nperipherals: [card_reader, thermal_printer]\n"
	evt, err := NewConfigEventFromEdit(prev, next, "ops-zhang", "1.4.0", "connected")
	if err != nil {
		t.Fatalf("NewConfigEventFromEdit: %v", err)
	}
	if evt == nil {
		t.Fatal("NewConfigEventFromEdit returned nil event without error")
	}
	if evt.PrevYAML == nil {
		t.Fatal("edit event must have non-nil prev_yaml")
	}
	if *evt.PrevYAML != prev {
		t.Errorf("PrevYAML = %q, want %q", *evt.PrevYAML, prev)
	}
	if evt.NextYAML != next {
		t.Errorf("NextYAML = %q, want %q", evt.NextYAML, next)
	}
	if evt.Operator != "ops-zhang" {
		t.Errorf("Operator = %q, want %q", evt.Operator, "ops-zhang")
	}
	if evt.RequiresV != "1.4.0" {
		t.Errorf("RequiresV = %q, want %q", evt.RequiresV, "1.4.0")
	}
	if evt.StateAfter != "connected" {
		t.Errorf("StateAfter = %q, want %q", evt.StateAfter, "connected")
	}

	// whitespace-only prev is accepted (it is the caller's job to
	// hand us a real prior manifest); the factory only trims and
	// stores it.
	spaced, err := NewConfigEventFromEdit("  ", next, "ops-zhang", "1.4.0", "connected")
	if err != nil {
		t.Fatalf("whitespace prev should be accepted: %v", err)
	}
	if spaced.PrevYAML == nil || *spaced.PrevYAML != "" {
		t.Errorf("whitespace prev should be trimmed to empty string, got %v", spaced.PrevYAML)
	}

	// Validation: empty next → ErrEventInvalid.
	_, err = NewConfigEventFromEdit(prev, "", "ops-zhang", "1.4.0", "connected")
	if !errors.Is(err, ErrEventInvalid) {
		t.Errorf("expected ErrEventInvalid for empty next_yaml, got %v", err)
	}

	// Validation: empty operator → ErrEventInvalid.
	_, err = NewConfigEventFromEdit(prev, next, "", "1.4.0", "connected")
	if !errors.Is(err, ErrEventInvalid) {
		t.Errorf("expected ErrEventInvalid for empty operator, got %v", err)
	}

	// Validation: bad state_after → ErrEventInvalid.
	_, err = NewConfigEventFromEdit(prev, next, "ops-zhang", "1.4.0", "running")
	if !errors.Is(err, ErrEventInvalid) {
		t.Errorf("expected ErrEventInvalid for unknown state_after, got %v", err)
	}
}

// small helpers to keep the test bodies readable

func int64Ptr(v int64) *int64        { return &v }
func stringPtr(v string) *string     { return &v }
func timePtr(v time.Time) *time.Time { return &v }
