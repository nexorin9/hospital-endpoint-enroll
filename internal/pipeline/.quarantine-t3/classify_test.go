package pipeline

import (
	"errors"
	"strings"
	"testing"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/manifest"
)

func TestClassifySelfServiceHappy(t *testing.T) {
	// A self_service manifest whose peripherals include card_reader +
	// wide_screen (the canonical self-service kiosk shape) must
	// classify as self_service with the bamboo strategy.
	m := manifest.Manifest{
		EndpointClass: "self_service",
		Peripherals:   []string{"card_reader", "thermal_printer", "camera_disabled", "wide_screen"},
	}

	class, strategy, err := Classify(m)
	if err != nil {
		t.Fatalf("Classify(self_service) returned error: %v", err)
	}
	if class != "self_service" {
		t.Errorf("class mismatch: got %q want %q", class, "self_service")
	}
	if strategy != AdaptBamboo {
		t.Errorf("strategy mismatch: got %q want %q", strategy, AdaptBamboo)
	}
}

func TestClassifyCheckupHappy(t *testing.T) {
	// A checkup manifest whose peripherals include face_camera must
	// classify as checkup with the mdm strategy. The face_camera rule
	// must win even when the manifest also exposes a printer
	// (label_printer in the checkup sample), so the test pins the
	// priority order.
	m := manifest.Manifest{
		EndpointClass: "checkup",
		Peripherals:   []string{"face_camera", "fingerprint_reader", "label_printer"},
	}

	class, strategy, err := Classify(m)
	if err != nil {
		t.Fatalf("Classify(checkup) returned error: %v", err)
	}
	if class != "checkup" {
		t.Errorf("class mismatch: got %q want %q", class, "checkup")
	}
	if strategy != AdaptMDM {
		t.Errorf("strategy mismatch: got %q want %q", strategy, AdaptMDM)
	}
}

func TestClassifyPrintHappy(t *testing.T) {
	// A print manifest whose peripherals include a thermal_printer
	// and a small status LCD (no user-facing screen) must classify as
	// print with the mdm strategy. The "lcd_small" peripheral must
	// not be treated as a user screen; otherwise this case would
	// collapse into self_service or iot.
	m := manifest.Manifest{
		EndpointClass: "print",
		Peripherals:   []string{"thermal_printer", "lcd_small"},
	}

	class, strategy, err := Classify(m)
	if err != nil {
		t.Fatalf("Classify(print) returned error: %v", err)
	}
	if class != "print" {
		t.Errorf("class mismatch: got %q want %q", class, "print")
	}
	if strategy != AdaptMDM {
		t.Errorf("strategy mismatch: got %q want %q", strategy, AdaptMDM)
	}
}

func TestClassifyIotHappy(t *testing.T) {
	// An IoT manifest whose peripherals have neither a face_camera,
	// nor a (card_reader + user_screen) combo, nor a printer must
	// classify as iot with the bamboo strategy. ble_bridge +
	// barcode_reader is the canonical IoT shape.
	m := manifest.Manifest{
		EndpointClass: "iot",
		Peripherals:   []string{"ble_bridge", "barcode_reader"},
	}

	class, strategy, err := Classify(m)
	if err != nil {
		t.Fatalf("Classify(iot) returned error: %v", err)
	}
	if class != "iot" {
		t.Errorf("class mismatch: got %q want %q", class, "iot")
	}
	if strategy != AdaptBamboo {
		t.Errorf("strategy mismatch: got %q want %q", strategy, AdaptBamboo)
	}
}

func TestClassifyUnrecognizedErr(t *testing.T) {
	// A manifest whose declared class disagrees with the
	// peripheral-derived class must fail with
	// ErrUnrecognizedManifest, not silently follow the declared
	// class. The peripheral set here is the checkup sample (has
	// face_camera → implies checkup) but the manifest declares
	// self_service; this is a real-world misconfiguration the daemon
	// must refuse rather than advance.
	m := manifest.Manifest{
		EndpointClass: "self_service",
		Peripherals:   []string{"face_camera", "fingerprint_reader", "label_printer"},
	}

	_, _, err := Classify(m)
	if err == nil {
		t.Fatal("Classify(mismatched manifest) returned nil error, want ErrUnrecognizedManifest")
	}
	if !errors.Is(err, ErrUnrecognizedManifest) {
		t.Errorf("err is not ErrUnrecognizedManifest: %v", err)
	}
	// The error message must surface both sides of the disagreement
	// so the operator can route the ticket without re-running the
	// daemon.
	msg := err.Error()
	if !strings.Contains(msg, "self_service") {
		t.Errorf("error message must mention declared class self_service: %q", msg)
	}
	if !strings.Contains(msg, "checkup") {
		t.Errorf("error message must mention peripheral-derived class checkup: %q", msg)
	}
}
