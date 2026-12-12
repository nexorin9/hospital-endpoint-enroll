package pipeline

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/manifest"
)

// TestTransformBambooHappy pins the contract for the bamboo /
// create_account plan. A self_service manifest with a populated
// bastion_account must produce a plan whose target_system, action,
// and three payload fields all match the spec, and whose JSON
// round-trip preserves the field types.
func TestTransformBambooHappy(t *testing.T) {
	m := manifest.Manifest{
		EndpointClass:  "self_service",
		BastionAccount: "ep-self-service-001",
		BastionRef:     "ep-self-service-001",
		IPWhitelist:    []string{"10.0.0.0/24"},
	}

	plan, err := NewEndpointTransform(m, "self_service", AdaptBamboo)
	if err != nil {
		t.Fatalf("NewEndpointTransform(bamboo/self_service) returned error: %v", err)
	}
	if plan.TargetSystem != "bamboo" {
		t.Errorf("TargetSystem mismatch: got %q want %q", plan.TargetSystem, "bamboo")
	}
	if plan.Action != "create_account" {
		t.Errorf("Action mismatch: got %q want %q", plan.Action, "create_account")
	}

	// Payload field shape: account_name (string) / access_window
	// (string) / audit_to_syslog (bool).
	accountName, ok := plan.Payload["account_name"].(string)
	if !ok || accountName != "ep-self-service-001" {
		t.Errorf("account_name mismatch: got %v (%T) want ep-self-service-001",
			plan.Payload["account_name"], plan.Payload["account_name"])
	}
	accessWindow, ok := plan.Payload["access_window"].(string)
	if !ok || accessWindow != "08:00-18:00" {
		t.Errorf("access_window mismatch: got %v want 08:00-18:00",
			plan.Payload["access_window"])
	}
	auditToSyslog, ok := plan.Payload["audit_to_syslog"].(bool)
	if !ok || !auditToSyslog {
		t.Errorf("audit_to_syslog mismatch: got %v want true",
			plan.Payload["audit_to_syslog"])
	}

	// JSON contract round trip: the wire format is what the SSE
	// handler and the Bamboo gateway client consume, so the field
	// types must survive json.Marshal + json.Unmarshal.
	if err := assertPlanJSONRoundTrip(plan, "bamboo", "create_account"); err != nil {
		t.Fatalf("plan JSON round trip failed: %v", err)
	}
}

// TestTransformMDMHappy pins the contract for the mdm / patch_policy
// plan. A checkup manifest with face_camera peripherals must produce a
// plan whose target_system, action, and four payload fields (policy_id,
// device_id, camera_disabled, ip_whitelist) all match the spec. The
// test also exercises the camera_disabled→true branch by including the
// "camera_disabled" peripheral.
func TestTransformMDMHappy(t *testing.T) {
	m := manifest.Manifest{
		EndpointClass: "checkup",
		Peripherals:   []string{"face_camera", "fingerprint_reader", "label_printer", "camera_disabled"},
		IPWhitelist:   []string{"10.0.0.0/24", "10.0.1.0/24"},
		BastionRef:    "ASSET-CK-002",
		MDMRef:        "policy-mdm-checkup-v3",
	}

	plan, err := NewEndpointTransform(m, "checkup", AdaptMDM)
	if err != nil {
		t.Fatalf("NewEndpointTransform(mdm/checkup) returned error: %v", err)
	}
	if plan.TargetSystem != "mdm" {
		t.Errorf("TargetSystem mismatch: got %q want %q", plan.TargetSystem, "mdm")
	}
	if plan.Action != "patch_policy" {
		t.Errorf("Action mismatch: got %q want %q", plan.Action, "patch_policy")
	}

	// policy_id: string
	policyID, ok := plan.Payload["policy_id"].(string)
	if !ok || policyID != "policy-mdm-checkup-v3" {
		t.Errorf("policy_id mismatch: got %v want policy-mdm-checkup-v3",
			plan.Payload["policy_id"])
	}
	// device_id: string (derived from BastionRef)
	deviceID, ok := plan.Payload["device_id"].(string)
	if !ok || deviceID != "ASSET-CK-002" {
		t.Errorf("device_id mismatch: got %v want ASSET-CK-002",
			plan.Payload["device_id"])
	}
	// camera_disabled: bool (true since peripheral list contains it)
	camDisabled, ok := plan.Payload["camera_disabled"].(bool)
	if !ok || !camDisabled {
		t.Errorf("camera_disabled mismatch: got %v want true",
			plan.Payload["camera_disabled"])
	}
	// ip_whitelist: []string (length preserved)
	ipList, ok := plan.Payload["ip_whitelist"].([]string)
	if !ok || len(ipList) != 2 {
		t.Errorf("ip_whitelist mismatch: got %v (len=%d) want len=2",
			plan.Payload["ip_whitelist"], len(ipList))
	}

	// JSON contract round trip.
	if err := assertPlanJSONRoundTrip(plan, "mdm", "patch_policy"); err != nil {
		t.Fatalf("plan JSON round trip failed: %v", err)
	}
}

// TestTransformDirectSSHBuilder pins the contract for the sshd /
// add_sshkey plan via the unexported builder. NewEndpointTransform's
// closed-set (class, strategy) check refuses (iot, direct_ssh) because
// strategyForClass("iot") returns AdaptBamboo; direct_ssh is reserved
// for future operator-driven recovery and reaches the builder via a
// path the daemon will wire once a fifth class enters the closed set.
// The builder itself is the unit that pins the wire contract, so the
// test calls it directly to keep that contract covered today.
func TestTransformDirectSSHBuilder(t *testing.T) {
	m := manifest.Manifest{
		EndpointClass:  "iot",
		BastionAccount: "ep-iot-004",
		BastionRef:     "ASSET-IOT-004",
	}

	plan, err := buildDirectSSHPlan(m, "iot")
	if err != nil {
		t.Fatalf("buildDirectSSHPlan returned error: %v", err)
	}
	if plan.TargetSystem != "sshd" {
		t.Errorf("TargetSystem mismatch: got %q want %q", plan.TargetSystem, "sshd")
	}
	if plan.Action != "add_sshkey" {
		t.Errorf("Action mismatch: got %q want %q", plan.Action, "add_sshkey")
	}

	publicKey, ok := plan.Payload["public_key"].(string)
	if !ok || publicKey == "" {
		t.Fatalf("public_key missing or empty: %v", plan.Payload["public_key"])
	}
	if !strings.Contains(publicKey, "ASSET-IOT-004") {
		t.Errorf("public_key must embed BastionRef ASSET-IOT-004 (got %q)", publicKey)
	}
	if !strings.HasPrefix(publicKey, "ssh-ed25519 ") {
		t.Errorf("public_key must be a placeholder ed25519 key (got %q)", publicKey)
	}

	forcedCommand, ok := plan.Payload["forced_command"].(string)
	if !ok {
		t.Fatalf("forced_command wrong type: %T", plan.Payload["forced_command"])
	}
	if !strings.HasPrefix(forcedCommand, "/usr/local/bin/svc-diag --class=iot") {
		t.Errorf("forced_command mismatch: got %q want prefix /usr/local/bin/svc-diag --class=iot",
			forcedCommand)
	}
	if !strings.Contains(forcedCommand, "--read-only") {
		t.Errorf("forced_command must be read-only (got %q)", forcedCommand)
	}

	// JSON contract round trip.
	if err := assertPlanJSONRoundTrip(plan, "sshd", "add_sshkey"); err != nil {
		t.Fatalf("plan JSON round trip failed: %v", err)
	}
}

// assertPlanJSONRoundTrip marshals the plan, decodes it back into a
// generic map, and asserts the top-level shape (target_system /
// action / payload) survived intact. Field-type stability is the
// contract the SSE handler and the gateway clients see on the wire.
func assertPlanJSONRoundTrip(plan TransformPlan, wantTarget, wantAction string) error {
	raw, err := json.Marshal(plan)
	if err != nil {
		return err
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return err
	}
	if got, _ := decoded["target_system"].(string); got != wantTarget {
		return fmt.Errorf("round-trip target_system: got %q want %q", got, wantTarget)
	}
	if got, _ := decoded["action"].(string); got != wantAction {
		return fmt.Errorf("round-trip action: got %q want %q", got, wantAction)
	}
	if _, ok := decoded["payload"].(map[string]any); !ok {
		return fmt.Errorf("round-trip payload wrong type: %T", decoded["payload"])
	}
	return nil
}
