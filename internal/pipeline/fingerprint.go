package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
)

// ErrInventoryDeviceNotFound means the inventory has no row for the
// (serial_no, asset_no) pair the operator typed into panel 触发 A. This is the
// single most common enroll failure in the field — the label was retyped, or
// the terminal was swapped without updating the asset ledger — so the error
// names both values and says what to check.
var ErrInventoryDeviceNotFound = errors.New("pipeline: no inventory record for serial_no/asset_no")

// ErrInventoryUnreadable means the inventory source exists but could not be
// parsed. Kept distinct from ErrInventoryDeviceNotFound because the fix is
// different: a corrupt file is the operator's problem to report, a missing row
// is a lookup to redo.
var ErrInventoryUnreadable = errors.New("pipeline: inventory source unreadable")

// Fingerprint is stage 1's output (spec §3.4: ReadInventory(serial_no, asset_no)
// → 终端指纹 JSON with OS、CPU、外设清单). It is the hardware identity the rest
// of the pipeline adapts configuration for, and the input that — together with
// the asset number and the bastion account — derives endpoint_id.
type Fingerprint struct {
	OS          string    `json:"os"`
	CPU         string    `json:"cpu"`
	Peripherals []string  `json:"peripherals"`
	CollectedAt time.Time `json:"collected_at"`
}

// InventoryReader abstracts where the terminal fingerprint comes from.
//
// The production source is the bastion host agent's inventory API, replaced in
// task 11 (the sample/diagnostic implementation used by the CLI, the tests and
// offline runs reads a JSON file instead — see SampleInventory). Keeping it an
// interface is what makes that swap a one-line change at the call site rather
// than a rewrite of stage 1.
type InventoryReader interface {
	// Lookup returns the fingerprint for one terminal. It must return an error
	// wrapping ErrInventoryDeviceNotFound when the pair is absent — callers
	// branch on that with errors.Is, never on the message text.
	Lookup(ctx context.Context, serialNo, assetNo string) (*Fingerprint, error)
}

// inventoryFile is the on-disk shape SampleInventory reads.
//
// Peripherals are "<类别>:<型号>" strings (e.g. "printer:sample-receipt") rather
// than nested objects, because the registry stores the list verbatim inside
// manifest_json and a flat string list keeps that snapshot diffable line by
// line when an operator compares two enrollment records.
type inventoryFile struct {
	Devices []inventoryDevice `json:"devices"`
}

type inventoryDevice struct {
	SerialNo    string   `json:"serial_no"`
	AssetNo     string   `json:"asset_no"`
	OS          string   `json:"os"`
	CPU         string   `json:"cpu"`
	Peripherals []string `json:"peripherals"`
}

// SampleInventory is the offline InventoryReader: it reads one JSON document
// from disk and answers lookups against it. It is the default for the CLI and
// the only source used in tests, and it is explicitly NOT the production
// integration surface — spec §4's terminal fingerprint comes from the bastion
// host agent over its inventory API (task 11), and this reader exists so the
// pipeline can be exercised without one.
type SampleInventory struct {
	path string
}

// DefaultInventoryPath is where the CLI looks for the sample inventory unless
// the INVENTORY_SAMPLE environment variable overrides it. The variable is the
// injection point for tests and for an operator pointing the CLI at a real
// export from the bastion host agent.
const DefaultInventoryPath = "examples/inventory.sample.json"

// InventoryEnvVar names the environment variable that overrides
// DefaultInventoryPath.
const InventoryEnvVar = "INVENTORY_SAMPLE"

// NewSampleInventory builds a SampleInventory over path. An empty path falls
// back to the environment override and then to DefaultInventoryPath.
func NewSampleInventory(path string) *SampleInventory {
	if path == "" {
		path = os.Getenv(InventoryEnvVar)
	}
	if path == "" {
		path = DefaultInventoryPath
	}
	return &SampleInventory{path: path}
}

// Path reports the file this reader was built with, for error messages and for
// the CLI's "source" line.
func (s *SampleInventory) Path() string {
	if s == nil {
		return ""
	}
	return s.path
}

// Lookup implements InventoryReader.
func (s *SampleInventory) Lookup(ctx context.Context, serialNo, assetNo string) (*Fingerprint, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s == nil || s.path == "" {
		return nil, fmt.Errorf("%w: sample inventory has no path", ErrInventoryUnreadable)
	}
	raw, err := os.ReadFile(s.path)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrInventoryUnreadable, s.path, err)
	}
	var doc inventoryFile
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrInventoryUnreadable, s.path, err)
	}
	for _, d := range doc.Devices {
		if d.SerialNo != serialNo || d.AssetNo != assetNo {
			continue
		}
		// Sort a copy: the manifest embeds this list verbatim, and two reads of
		// the same device must produce byte-identical manifest_json or the
		// idempotency check on re-enroll reports a spurious diff.
		peripherals := append([]string(nil), d.Peripherals...)
		sort.Strings(peripherals)
		if peripherals == nil {
			peripherals = []string{}
		}
		return &Fingerprint{
			OS:          strings.TrimSpace(d.OS),
			CPU:         strings.TrimSpace(d.CPU),
			Peripherals: peripherals,
			CollectedAt: time.Now().UTC(),
		}, nil
	}
	return nil, fmt.Errorf("%w: serial_no=%q asset_no=%q（请核对标签与资产台账；样例清单见 %s）",
		ErrInventoryDeviceNotFound, serialNo, assetNo, s.path)
}

// staticInventory is an in-memory InventoryReader for callers that already hold
// the device list (tests, and later the live bastion inventory client).
type staticInventory map[string]*Fingerprint

func (m staticInventory) Lookup(_ context.Context, serialNo, assetNo string) (*Fingerprint, error) {
	fp, ok := m[inventoryKey(serialNo, assetNo)]
	if !ok {
		return nil, fmt.Errorf("%w: serial_no=%q asset_no=%q", ErrInventoryDeviceNotFound, serialNo, assetNo)
	}
	return fp, nil
}

// inventoryKey joins the two labels with a NUL — the same separator
// EndpointIdFromFingerprint uses, so a lookup key and an endpoint_id are built
// from identically-delimited inputs.
func inventoryKey(serialNo, assetNo string) string {
	return serialNo + "\x00" + assetNo
}

// ReadInventory is stage 1 (spec §3.4: ReadInventory(serial_no, asset_no) →
// 终端指纹). It is the only place stage 1 touches an InventoryReader, so the
// production inventory client (task 11) substitutes without Enroll changing.
//
// A nil inv falls back to the sample file reader rather than panicking: the
// CLI relies on that default, and a nil reader is a configuration mistake, not
// a reason to crash a pipeline the operator is watching over SSE.
func ReadInventory(ctx context.Context, serialNo, assetNo string, inv InventoryReader) (*Fingerprint, error) {
	if strings.TrimSpace(serialNo) == "" {
		return nil, errors.New("pipeline: ReadInventory: serial_no is required")
	}
	if strings.TrimSpace(assetNo) == "" {
		return nil, errors.New("pipeline: ReadInventory: asset_no is required")
	}
	if inv == nil {
		inv = NewSampleInventory("")
	}
	fp, err := inv.Lookup(ctx, serialNo, assetNo)
	if err != nil {
		return nil, err
	}
	if fp == nil {
		return nil, fmt.Errorf("%w: serial_no=%q asset_no=%q", ErrInventoryDeviceNotFound, serialNo, assetNo)
	}
	if strings.TrimSpace(fp.OS) == "" || strings.TrimSpace(fp.CPU) == "" {
		return nil, fmt.Errorf("%w: serial_no=%q asset_no=%q is missing os or cpu",
			ErrInventoryUnreadable, serialNo, assetNo)
	}
	if fp.CollectedAt.IsZero() {
		fp.CollectedAt = time.Now().UTC()
	}
	return fp, nil
}
