// Sample fingerprints for development, seed scripts, and tests.
//
// These fixtures deliberately embed the (serial_no, asset_no) into the OS
// field as "<asset_no>:<serial_no>:<label>" so they can be looked up
// through the same FingerprintInventoryKey.String() contract. Production
// fingerprints received from the bastion host are expected to populate
// the serial_no/asset_no fields explicitly.

package pipeline

// Sample fingerprint constants. Names follow the dominant endpoint_class
// (see internal/pipeline/classify.go, T7) so seed scripts and tests can
// pick the right one without duplicating strings.
var (
	// SampleSelfServiceFingerprint is a self-service kiosk fingerprint:
	// card reader + thermal printer + camera (disabled), wide screen.
	// OS field encodes <serial_no>:<asset_no>:<label> so Key() parses
	// them into FingerprintInventoryKey{SerialNo, AssetNo} correctly.
	SampleSelfServiceFingerprint = EndpointFingerprint{
		OS:          "SER-SS-7f3c2a:ASSET-SS-001:self_service",
		CPU:         "vendor-x86-4c/2.1GHz",
		Peripherals: []string{"card_reader", "thermal_printer", "camera_disabled", "wide_screen"},
	}

	// SampleCheckupFingerprint is a checkup terminal fingerprint:
	// face camera + fingerprint reader + label printer.
	SampleCheckupFingerprint = EndpointFingerprint{
		OS:          "SER-CK-91ab:ASSET-CK-002:checkup",
		CPU:         "vendor-arm-8c/1.8GHz",
		Peripherals: []string{"face_camera", "fingerprint_reader", "label_printer"},
	}

	// SamplePrintFingerprint is a printer-only fingerprint: thermal
	// printer + small LCD.
	SamplePrintFingerprint = EndpointFingerprint{
		OS:          "SER-PR-22bd:ASSET-PR-003:print",
		CPU:         "vendor-arm-4c/1.2GHz",
		Peripherals: []string{"thermal_printer", "lcd_small"},
	}

	// SampleIoTFingerprint is an IoT sensor: BLE bridge + barcode reader.
	SampleIoTFingerprint = EndpointFingerprint{
		OS:          "SER-IOT-55ce:ASSET-IOT-004:iot",
		CPU:         "vendor-mips-1c/0.8GHz",
		Peripherals: []string{"ble_bridge", "barcode_reader"},
	}
)

// SampleFingerprints returns the canonical list of sample fingerprints.
// Used by scripts/seed.sh to populate MockInventory and by tests to
// pick a sample without re-typing its fields.
func SampleFingerprints() []EndpointFingerprint {
	return []EndpointFingerprint{
		SampleSelfServiceFingerprint,
		SampleCheckupFingerprint,
		SamplePrintFingerprint,
		SampleIoTFingerprint,
	}
}

// SampleSerialAsset returns the (serial_no, asset_no) pair encoded in a
// sample fingerprint's OS field. Used by tests that need to drive
// ReadInventory through the normal lookup path.
func SampleSerialAsset(label string) (serial, asset string) {
	for _, fp := range SampleFingerprints() {
		if fp.Key().AssetNo == "" {
			continue
		}
		if containsLabel(fp.OS, label) {
			return fp.Key().SerialNo, fp.Key().AssetNo
		}
	}
	return "", ""
}

func containsLabel(os, label string) bool {
	if len(os) < len(label) {
		return false
	}
	return os[len(os)-len(label):] == label
}
