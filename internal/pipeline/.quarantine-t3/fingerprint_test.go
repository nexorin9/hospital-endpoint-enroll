package pipeline

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestReadInventoryHappy(t *testing.T) {
	// Drive ReadInventory through the normal mock path. Use a unique
	// sample so we can be sure we hit MockInventory rather than a stale
	// entry from another test.
	fp := EndpointFingerprint{
		OS:          "ASSET-T-100:SER-T-100abc:test_happy",
		CPU:         "vendor-test-1c/1.0GHz",
		Peripherals: []string{"card_reader", "screen"},
	}
	RegisterMockInventory(fp)

	got, err := ReadInventory(context.Background(), fp.Key().SerialNo, fp.Key().AssetNo)
	if err != nil {
		t.Fatalf("ReadInventory happy path returned error: %v", err)
	}
	if got.OS != fp.OS {
		t.Errorf("OS mismatch: got %q want %q", got.OS, fp.OS)
	}
	if got.CPU != fp.CPU {
		t.Errorf("CPU mismatch: got %q want %q", got.CPU, fp.CPU)
	}
	if len(got.Peripherals) != len(fp.Peripherals) {
		t.Errorf("Peripherals length mismatch: got %d want %d", len(got.Peripherals), len(fp.Peripherals))
	}
	if got.SampleHash == "" {
		t.Error("SampleHash should be populated after ReadInventory")
	}
	// SampleHash must be stable across calls.
	got2, err := ReadInventory(context.Background(), fp.Key().SerialNo, fp.Key().AssetNo)
	if err != nil {
		t.Fatalf("ReadInventory second call failed: %v", err)
	}
	if got.SampleHash != got2.SampleHash {
		t.Errorf("SampleHash drift across calls: %q vs %q", got.SampleHash, got2.SampleHash)
	}
}

func TestReadInventoryMissing(t *testing.T) {
	// ErrFingerprintUnreachable must surface when the lookup returns
	// (zero, false). The wrapped message must contain both inputs so an
	// operator can copy/paste it into an ITSM ticket.
	_, err := ReadInventory(context.Background(), "SER-MISSING-zzz", "ASSET-MISSING-zzz")
	if err == nil {
		t.Fatal("expected error for missing fingerprint, got nil")
	}
	if !errors.Is(err, ErrFingerprintUnreachable) {
		t.Errorf("expected ErrFingerprintUnreachable, got %v", err)
	}
	msg := err.Error()
	if !strings.Contains(msg, "SER-MISSING-zzz") || !strings.Contains(msg, "ASSET-MISSING-zzz") {
		t.Errorf("error message %q should carry both serial_no and asset_no", msg)
	}
}

func TestReadInventoryEmptyFields(t *testing.T) {
	// Either field empty is treated as unreachable so the pipeline never
	// silently writes an empty-key row into endpoint_registry.
	_, err := ReadInventory(context.Background(), "", "ASSET-X")
	if err == nil || !errors.Is(err, ErrFingerprintUnreachable) {
		t.Errorf("empty serial_no should be ErrFingerprintUnreachable, got %v", err)
	}
	_, err = ReadInventory(context.Background(), "SER-X", "")
	if err == nil || !errors.Is(err, ErrFingerprintUnreachable) {
		t.Errorf("empty asset_no should be ErrFingerprintUnreachable, got %v", err)
	}
}

func TestReadInventoryLookupErrorWrapped(t *testing.T) {
	// A lookup implementation that returns an error must surface the
	// underlying error wrapped in ErrFingerprintUnreachable, with both
	// inputs in the message.
	prev := SetFingerprintLookup(func(_ context.Context, _ FingerprintInventoryKey) (EndpointFingerprint, bool, error) {
		return EndpointFingerprint{}, false, fmt.Errorf("bastion 503")
	})
	t.Cleanup(func() { SetFingerprintLookup(prev) })

	_, got := ReadInventory(context.Background(), "SER-Y", "ASSET-Y")
	if got == nil {
		t.Fatal("expected error from failing lookup")
	}
	if !errors.Is(got, ErrFingerprintUnreachable) {
		t.Errorf("expected ErrFingerprintUnreachable wrapped, got %v", got)
	}
	if !strings.Contains(got.Error(), "bastion 503") {
		t.Errorf("error message %q should carry underlying cause", got.Error())
	}
}

func TestSampleSelfServiceFingerprintRegistered(t *testing.T) {
	// The four sample fingerprints must be pre-installed in MockInventory
	// so scripts/seed.sh and downstream tests can find them by key.
	for _, fp := range SampleFingerprints() {
		key := fp.Key()
		if key.SerialNo == "" || key.AssetNo == "" {
			t.Errorf("sample %q missing serial/asset in OS field %q", fp.OS, fp.OS)
			continue
		}
		got, ok := MockInventory[key.String()]
		if !ok {
			t.Errorf("sample %q not pre-registered", key)
			continue
		}
		if got.OS != fp.OS {
			t.Errorf("registered OS mismatch for %q", key)
		}
	}
}

func TestFingerprintHashStable(t *testing.T) {
	// Same fields → same hash. Peripherals order should not change the
	// hash because we sort before hashing.
	a := EndpointFingerprint{
		OS:          "ASSET-H-1:SER-H-1:hash",
		CPU:         "vendor-x",
		Peripherals: []string{"a", "b", "c"},
	}
	b := EndpointFingerprint{
		OS:          "ASSET-H-1:SER-H-1:hash",
		CPU:         "vendor-x",
		Peripherals: []string{"c", "b", "a"},
	}
	if FingerprintHash(a) != FingerprintHash(b) {
		t.Error("FingerprintHash should be stable across peripheral ordering")
	}
	if FingerprintHash(a) == "" {
		t.Error("FingerprintHash must return a non-empty hex string")
	}
}
