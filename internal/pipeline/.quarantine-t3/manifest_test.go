package pipeline

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/manifest"
)

func TestInferEndpointManifestHappy(t *testing.T) {
	// A canonical self-service manifest with a version inside the
	// daemon's required range should validate, decode, and hand back
	// a typed InferEndpoint the rest of the pipeline can use.
	fp := SampleSelfServiceFingerprint
	body := []byte(`{
		"endpoint_class": "self_service",
		"config_schema_version": "1.4.0",
		"peripherals": ["card_reader", "thermal_printer", "wide_screen"],
		"ip_whitelist": ["10.0.0.0/24"]
	}`)

	got, err := InferEndpointManifest(
		context.Background(),
		fp,
		body,
		PipelineOptions{Requires: ">=1.0.0, <2.0.0"},
	)
	if err != nil {
		t.Fatalf("InferEndpointManifest happy path returned error: %v", err)
	}
	if got.Fingerprint.OS != fp.OS {
		t.Errorf("Fingerprint.OS mismatch: got %q want %q", got.Fingerprint.OS, fp.OS)
	}
	if got.Manifest.EndpointClass != "self_service" {
		t.Errorf("Manifest.EndpointClass mismatch: got %q", got.Manifest.EndpointClass)
	}
	if got.Manifest.ConfigSchemaVersion != "1.4.0" {
		t.Errorf("Manifest.ConfigSchemaVersion mismatch: got %q", got.Manifest.ConfigSchemaVersion)
	}
}

func TestInferEndpointManifestRequiresTooOld(t *testing.T) {
	// Manifest authored against 0.9.0 against a daemon that requires
	// >=1.0.0 must fail with ErrRequiresIncompatible and the verdict
	// should classify the manifest as too_old.
	body := []byte(`{
		"endpoint_class": "self_service",
		"config_schema_version": "0.9.0",
		"peripherals": ["card_reader"],
		"ip_whitelist": ["10.0.0.0/24"]
	}`)

	_, err := InferEndpointManifest(
		context.Background(),
		SampleSelfServiceFingerprint,
		body,
		PipelineOptions{Requires: ">=1.0.0, <2.0.0"},
	)
	if err == nil {
		t.Fatal("expected ErrRequiresIncompatible, got nil")
	}
	if !errors.Is(err, ErrRequiresIncompatible) {
		t.Errorf("expected ErrRequiresIncompatible, got %v", err)
	}
	msg := err.Error()
	// Error message must carry both sides so the operator can quote
	// them in a bastion ticket without re-running the pipeline.
	if !strings.Contains(msg, ">=1.0.0, <2.0.0") {
		t.Errorf("error message %q should include expected constraint", msg)
	}
	if !strings.Contains(msg, "0.9.0") {
		t.Errorf("error message %q should include actual version", msg)
	}
	if !strings.Contains(msg, "too_old") {
		t.Errorf("error message %q should classify verdict as too_old", msg)
	}
}

func TestInferEndpointManifestRequiresTooNew(t *testing.T) {
	// Manifest authored against 2.1.0 against a daemon that requires
	// >=1.0.0, <2.0.0 must fail with verdict "too_new" — the bastion
	// host is ahead of the daemon, the operator should upgrade the
	// binary rather than downgrade the schema.
	body := []byte(`{
		"endpoint_class": "checkup",
		"config_schema_version": "2.1.0",
		"peripherals": ["face_camera"],
		"ip_whitelist": ["10.0.0.0/24"]
	}`)

	_, err := InferEndpointManifest(
		context.Background(),
		SampleCheckupFingerprint,
		body,
		PipelineOptions{Requires: ">=1.0.0, <2.0.0"},
	)
	if err == nil {
		t.Fatal("expected ErrRequiresIncompatible, got nil")
	}
	if !errors.Is(err, ErrRequiresIncompatible) {
		t.Errorf("expected ErrRequiresIncompatible, got %v", err)
	}
	msg := err.Error()
	if !strings.Contains(msg, "2.1.0") {
		t.Errorf("error message %q should include actual version", msg)
	}
	if !strings.Contains(msg, "too_new") {
		t.Errorf("error message %q should classify verdict as too_new", msg)
	}
}

func TestInferEndpointManifestManifestMissingField(t *testing.T) {
	// A manifest missing a required structural field must fail with
	// the manifest package's sentinel, NOT with ErrRequiresIncompatible.
	// This is important: classify (T7) and transform (T8) need to
	// branch on errors.Is and would mishandle the case otherwise.
	body := []byte(`{
		"endpoint_class": "print",
		"peripherals": ["thermal_printer"]
	}`)

	_, err := InferEndpointManifest(
		context.Background(),
		SamplePrintFingerprint,
		body,
		PipelineOptions{Requires: ">=1.0.0, <2.0.0"},
	)
	if err == nil {
		t.Fatal("expected error for missing field, got nil")
	}
	if !errors.Is(err, manifest.ErrManifestMissingField) {
		t.Errorf("expected manifest.ErrManifestMissingField, got %v", err)
	}
	// Critically: must NOT also wrap ErrRequiresIncompatible. The
	// semver gate is short-circuited by the structural failure.
	if errors.Is(err, ErrRequiresIncompatible) {
		t.Errorf("structural failure should not surface as ErrRequiresIncompatible")
	}
}

func TestInferEndpointManifestRequiresEmptyAllowed(t *testing.T) {
	// An empty Requires constraint is allowed (development / pre-prod
	// mode) and should let any semver through, including pre-release
	// tags. The version still lands in endpoint_registry.
	body := []byte(`{
		"endpoint_class": "iot",
		"config_schema_version": "1.4.0-rc.1",
		"peripherals": ["ble_bridge"],
		"ip_whitelist": ["fe80::/10"]
	}`)

	got, err := InferEndpointManifest(
		context.Background(),
		SampleIoTFingerprint,
		body,
		PipelineOptions{Requires: ""},
	)
	if err != nil {
		t.Fatalf("empty Requires should pass through, got %v", err)
	}
	if got.Manifest.ConfigSchemaVersion != "1.4.0-rc.1" {
		t.Errorf("prerelease version not preserved: %q", got.Manifest.ConfigSchemaVersion)
	}
}

func TestInferEndpointManifestInvalidRequires(t *testing.T) {
	// A malformed Requires constraint is a config bug, not a manifest
	// bug. We surface it as ErrRequiresIncompatible because that's
	// the only gate in stage 2 and the operator needs to know which
	// stage refused.
	body := []byte(`{
		"endpoint_class": "self_service",
		"config_schema_version": "1.4.0",
		"peripherals": ["card_reader"],
		"ip_whitelist": ["10.0.0.0/24"]
	}`)

	_, err := InferEndpointManifest(
		context.Background(),
		SampleSelfServiceFingerprint,
		body,
		PipelineOptions{Requires: "this is not a constraint"},
	)
	if err == nil {
		t.Fatal("expected ErrRequiresIncompatible for bad constraint, got nil")
	}
	if !errors.Is(err, ErrRequiresIncompatible) {
		t.Errorf("expected ErrRequiresIncompatible, got %v", err)
	}
	if !strings.Contains(err.Error(), "this is not a constraint") {
		t.Errorf("error message %q should include the bad constraint", err.Error())
	}
}
