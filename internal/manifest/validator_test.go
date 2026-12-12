package manifest

import (
	"errors"
	"strings"
	"testing"
)

func TestValidateManifestHappy(t *testing.T) {
	// A canonical, well-formed manifest should validate, decode into
	// the typed Manifest, and carry every required field through.
	body := []byte(`{
		"endpoint_class": "self_service",
		"config_schema_version": "1.4.0",
		"peripherals": ["card_reader", "thermal_printer", "wide_screen"],
		"ip_whitelist": ["10.0.0.0/24", "fe80::/10"],
		"os": "vendor-os/2.0",
		"cpu": "vendor-x86-4c/2.1GHz",
		"bastion_account": "ops-svc",
		"bastion_ref": "/hosts/SER-SS-7f3c2a",
		"mdm_ref": "MDM-DEVICE-001"
	}`)

	m, err := ValidateManifest(body)
	if err != nil {
		t.Fatalf("ValidateManifest happy path returned error: %v", err)
	}
	if m.EndpointClass != "self_service" {
		t.Errorf("EndpointClass mismatch: got %q want %q", m.EndpointClass, "self_service")
	}
	if m.ConfigSchemaVersion != "1.4.0" {
		t.Errorf("ConfigSchemaVersion mismatch: got %q want %q", m.ConfigSchemaVersion, "1.4.0")
	}
	if len(m.Peripherals) != 3 {
		t.Errorf("Peripherals length: got %d want 3", len(m.Peripherals))
	}
	if len(m.IPWhitelist) != 2 {
		t.Errorf("IPWhitelist length: got %d want 2", len(m.IPWhitelist))
	}
	if m.MDMRef != "MDM-DEVICE-001" {
		t.Errorf("MDMRef mismatch: got %q", m.MDMRef)
	}
}

func TestValidateManifestMissingEndpointClass(t *testing.T) {
	// endpoint_class is the first required field. Omitting it must
	// surface as ErrManifestMissingField carrying the field name.
	body := []byte(`{
		"config_schema_version": "1.4.0",
		"peripherals": ["card_reader"],
		"ip_whitelist": ["10.0.0.0/24"]
	}`)
	_, err := ValidateManifest(body)
	if err == nil {
		t.Fatal("expected error for missing endpoint_class, got nil")
	}
	if !errors.Is(err, ErrManifestMissingField) {
		t.Errorf("expected ErrManifestMissingField, got %v", err)
	}
	if !strings.Contains(err.Error(), "endpoint_class") {
		t.Errorf("error message %q should name the missing field", err.Error())
	}
}

func TestValidateManifestMissingIPWhitelist(t *testing.T) {
	// ip_whitelist missing entirely — should be reported with the
	// field name in the wrapped message.
	body := []byte(`{
		"endpoint_class": "checkup",
		"config_schema_version": "1.4.0",
		"peripherals": ["face_camera"]
	}`)
	_, err := ValidateManifest(body)
	if err == nil {
		t.Fatal("expected error for missing ip_whitelist, got nil")
	}
	if !errors.Is(err, ErrManifestMissingField) {
		t.Errorf("expected ErrManifestMissingField, got %v", err)
	}
	if !strings.Contains(err.Error(), "ip_whitelist") {
		t.Errorf("error message %q should name ip_whitelist", err.Error())
	}
}

func TestValidateManifestEmptyIPWhitelist(t *testing.T) {
	// An explicit empty ip_whitelist is structurally a "missing
	// required field" — the bastion host forgot to fill it in. The
	// schema would also catch it via minItems: 1; we want the error
	// type to be the sentinel, not a generic schema violation.
	body := []byte(`{
		"endpoint_class": "print",
		"config_schema_version": "1.4.0",
		"peripherals": ["thermal_printer"],
		"ip_whitelist": []
	}`)
	_, err := ValidateManifest(body)
	if err == nil || !errors.Is(err, ErrManifestMissingField) {
		t.Errorf("expected ErrManifestMissingField, got %v", err)
	}
}

func TestValidateManifestInvalidEndpointClass(t *testing.T) {
	// An enum mismatch is structurally malformed (not "missing a
	// field"), so it must surface as ErrManifestMalformed.
	body := []byte(`{
		"endpoint_class": "robot_butler",
		"config_schema_version": "1.4.0",
		"peripherals": ["card_reader"],
		"ip_whitelist": ["10.0.0.0/24"]
	}`)
	_, err := ValidateManifest(body)
	if err == nil {
		t.Fatal("expected error for invalid endpoint_class, got nil")
	}
	if !errors.Is(err, ErrManifestMalformed) {
		t.Errorf("expected ErrManifestMalformed, got %v", err)
	}
}

func TestValidateManifestEmptyPayload(t *testing.T) {
	// An empty payload is treated as a missing-field error so the
	// operator sees a consistent message; the field name reported
	// is endpoint_class because that's the first required key.
	_, err := ValidateManifest(nil)
	if err == nil || !errors.Is(err, ErrManifestMissingField) {
		t.Errorf("expected ErrManifestMissingField for nil payload, got %v", err)
	}
	_, err = ValidateManifest([]byte{})
	if err == nil || !errors.Is(err, ErrManifestMissingField) {
		t.Errorf("expected ErrManifestMissingField for empty payload, got %v", err)
	}
}

func TestValidateManifestMalformedJSON(t *testing.T) {
	// Trailing junk after the JSON object should not be accepted.
	body := []byte(`{"endpoint_class": "iot"`)
	_, err := ValidateManifest(body)
	if err == nil {
		t.Fatal("expected error for truncated JSON, got nil")
	}
	if !errors.Is(err, ErrManifestMalformed) {
		t.Errorf("expected ErrManifestMalformed, got %v", err)
	}
}

func TestValidateManifestAllEndpointClasses(t *testing.T) {
	// All four documented endpoint classes must round-trip cleanly.
	for _, klass := range []string{"self_service", "checkup", "print", "iot"} {
		body := []byte(`{
			"endpoint_class": "` + klass + `",
			"config_schema_version": "1.4.0",
			"peripherals": ["card_reader"],
			"ip_whitelist": ["10.0.0.0/24"]
		}`)
		m, err := ValidateManifest(body)
		if err != nil {
			t.Errorf("class %q failed: %v", klass, err)
			continue
		}
		if m.EndpointClass != klass {
			t.Errorf("class round-trip mismatch: got %q want %q", m.EndpointClass, klass)
		}
	}
}
