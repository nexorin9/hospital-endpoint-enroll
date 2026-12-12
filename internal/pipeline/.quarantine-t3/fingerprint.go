// Package pipeline implements the 5-stage endpoint enrollment pipeline:
// fingerprint → manifest → classify → transform → write.
//
// Stage 1 (fingerprint.ReadInventory) is responsible for collecting an
// endpoint's hardware/OS fingerprint from the bastion host inventory.
//
// In a production deployment this would speak to BAMBOO_BASE_URL and ask
// for the device inventory record associated with (serial_no, asset_no).
// During development we use a process-local mock inventory that is seeded
// by scripts/seed.sh. The seam between mock and live is the InventoryLookup
// function variable, which is overridable from tests and seed scripts.
package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// ErrFingerprintUnreachable is returned by ReadInventory when the bastion
// host inventory does not contain a record for the given (serialNo,
// assetNo) tuple. The error message always carries the inputs so it can
// be surfaced verbatim in CLI/SSE error frames and is auditable.
var ErrFingerprintUnreachable = errors.New("fingerprint unreachable")

// EndpointFingerprint captures the hardware/OS fingerprint collected from
// the bastion host. SampleHash is a SHA-256 hex digest computed locally
// from the structured fields so a downstream stage can detect drift
// without re-hitting the bastion host.
type EndpointFingerprint struct {
	OS          string   `json:"os"`
	CPU         string   `json:"cpu"`
	Peripherals []string `json:"peripherals"`
	SampleHash  string   `json:"sample_hash"`
}

// FingerprintInventoryKey uniquely identifies a device row in the bastion
// inventory. The bastion host uses the asset_no as the primary identifier
// and the serial_no as a secondary, but we key by both to catch typos
// early.
type FingerprintInventoryKey struct {
	SerialNo string
	AssetNo  string
}

func (k FingerprintInventoryKey) String() string {
	return fmt.Sprintf("serial_no=%s asset_no=%s", k.SerialNo, k.AssetNo)
}

// InventoryLookup is the seam between fingerprint.ReadInventory and the
// underlying bastion host. Production wires this to a Bamboo HTTP client
// (see internal/gateway/bamboo.go); tests and seed scripts inject an
// in-memory map.
type InventoryLookup func(ctx context.Context, key FingerprintInventoryKey) (EndpointFingerprint, bool, error)

// mockInventoryMu guards MockInventory for concurrent enrollment workers.
var mockInventoryMu sync.RWMutex

// MockInventory is the process-local stand-in for the bastion host
// inventory. Seed scripts populate it via RegisterMockInventory at the
// start of an enrollment run; tests can write into it directly. The map
// is keyed by FingerprintInventoryKey.String().
var MockInventory = map[string]EndpointFingerprint{
	SampleSelfServiceFingerprint.Key().String(): SampleSelfServiceFingerprint,
	// A second sample so the classify test in T7 has a checkup-class
	// device to discriminate with.
	SampleCheckupFingerprint.Key().String(): SampleCheckupFingerprint,
	SamplePrintFingerprint.Key().String():   SamplePrintFingerprint,
	SampleIoTFingerprint.Key().String():     SampleIoTFingerprint,
}

// RegisterMockInventory installs or replaces an entry in MockInventory.
// Used by scripts/seed.sh; safe for concurrent callers.
func RegisterMockInventory(fp EndpointFingerprint) {
	mockInventoryMu.Lock()
	defer mockInventoryMu.Unlock()
	MockInventory[fp.Key().String()] = fp
}

// LookupMockInventory is the default InventoryLookup wired into ReadInventory
// during development and tests. It reads from MockInventory.
func LookupMockInventory(_ context.Context, key FingerprintInventoryKey) (EndpointFingerprint, bool, error) {
	mockInventoryMu.RLock()
	defer mockInventoryMu.RUnlock()
	fp, ok := MockInventory[key.String()]
	return fp, ok, nil
}

// fingerprintLookup is the InventoryLookup that ReadInventory uses. It is
// a package-level variable so test files can swap in fakes without
// rewiring the pipeline.
var fingerprintLookup InventoryLookup = LookupMockInventory

// SetFingerprintLookup swaps the InventoryLookup implementation. Returns
// to caller-supplied lookup; pass nil to restore the default mock. Used
// by production wiring in cmd/agent/main.go and by tests in
// fingerprint_test.go.
func SetFingerprintLookup(fn InventoryLookup) InventoryLookup {
	prev := fingerprintLookup
	if fn == nil {
		fingerprintLookup = LookupMockInventory
	} else {
		fingerprintLookup = fn
	}
	return prev
}

// ReadInventory collects the device fingerprint for (serialNo, assetNo).
// It first normalizes the inputs, then delegates to the active
// InventoryLookup. Returns ErrFingerprintUnreachable if the inventory
// does not contain the device; the wrapped error carries both inputs so
// the caller can show the difference to the operator without re-running
// the query.
func ReadInventory(ctx context.Context, serialNo, assetNo string) (EndpointFingerprint, error) {
	if serialNo == "" || assetNo == "" {
		return EndpointFingerprint{}, fmt.Errorf(
			"%w: %s (both serial_no and asset_no are required)",
			ErrFingerprintUnreachable,
			FingerprintInventoryKey{SerialNo: serialNo, AssetNo: assetNo},
		)
	}

	key := FingerprintInventoryKey{SerialNo: serialNo, AssetNo: assetNo}
	fp, ok, err := fingerprintLookup(ctx, key)
	if err != nil {
		return EndpointFingerprint{}, fmt.Errorf(
			"%w: %s: lookup error: %v",
			ErrFingerprintUnreachable, key, err,
		)
	}
	if !ok {
		return EndpointFingerprint{}, fmt.Errorf("%w: %s", ErrFingerprintUnreachable, key)
	}

	// Always recompute SampleHash locally so downstream stages cannot be
	// fooled by a tampered inventory row.
	fp.SampleHash = FingerprintHash(fp)
	return fp, nil
}

// FingerprintHash returns the canonical SHA-256 hex digest of the
// fingerprint fields. Peripherals are sorted to make the hash stable
// across map iteration orders.
func FingerprintHash(fp EndpointFingerprint) string {
	parts := append([]string(nil), fp.Peripherals...)
	sort.Strings(parts)
	h := sha256.New()
	h.Write([]byte(fp.OS))
	h.Write([]byte{0})
	h.Write([]byte(fp.CPU))
	h.Write([]byte{0})
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// Key derives the inventory key for a fingerprint. Used by seed scripts
// that need to install the sample at a deterministic lookup key.
func (fp EndpointFingerprint) Key() FingerprintInventoryKey {
	// The sample fingerprints embed their serial_no/asset_no in the OS
	// field with a deterministic prefix; for real fingerprints we expect
	// the bastion host to populate these fields explicitly. We keep
	// this stub so the Fingerprint type is self-describing without
	// changing the JSON contract.
	return fromFPOS(fp.OS)
}

func fromFPOS(os string) FingerprintInventoryKey {
	// Format is "<asset_no>:<serial_no>:<label>" embedded by the seed
	// fixtures. Production fingerprints come with explicit fields and
	// this fallback returns empty keys (the caller is expected to pass
	// serial_no / asset_no separately).
	var serial, asset string
	for i, c := range os {
		if c == ':' {
			asset = os[:i]
			rest := os[i+1:]
			for j, c2 := range rest {
				if c2 == ':' {
					serial = rest[:j]
					break
				}
			}
			break
		}
	}
	return FingerprintInventoryKey{SerialNo: serial, AssetNo: asset}
}
