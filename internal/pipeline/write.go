package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// Stage-5 constants. They are exported because internal/api and the panel
// render the same literals, and because a drift between "what the pipeline
// wrote" and "what the panel claims it wrote" is exactly the kind of thing a
// 飞检 reviewer reads off the screen.
const (
	// InitialConfigVersion is the endpoint_config_version a first enrollment
	// must land on. Re-enrollment bumps to +1 via storage.UpsertEndpoint.
	InitialConfigVersion = 1

	// InitialState is the state a terminal enters at registration (spec §3.1:
	// pending). It only becomes connected after the operator acks 接入守则
	// (spec §4 触发 A), which is why a row written here has ack_at = NULL.
	InitialState = "pending"

	// InitialOperator is the endpoint_config_event.operator for an automated
	// enrollment. Spec §3.2 lists system:auto_enroll alongside the info-tech
	// account values, so an auditor can tell a script run from a human push.
	InitialOperator = "system:auto_enroll"
)

// BastionRefPending and MDMRefPending satisfy the NOT NULL constraints on
// endpoint_registry.bastion_ref / mdm_ref before stage 4's transform and the
// gateway wiring (tasks 8 / 12) can resolve real references.
//
// They are deliberately recognisable placeholders rather than plausible-looking
// URLs: an operator grepping the registry must be able to tell "this endpoint
// has no resolved bastion yet" from "somebody typed a real address in".
const (
	BastionRefPending = "pending://bastion"
	MDMRefPending     = "pending://mdm"
)

// EndpointIdFromFingerprint derives endpoint_id per spec §3.1:
//
//	sha256(serial_no + NUL + asset_no + NUL + bastion_account) → 64 hex chars
//
// The NUL separators are load-bearing. Without them, ("AB","C","D") and
// ("A","BC","D") would hash identically — and hospital serial numbers and asset
// numbers are both free-form strings an operator types by hand, so ambiguous
// concatenation is a realistic collision, not a theoretical one.
//
// The bastion account is part of the identity on purpose: the same physical
// terminal onboarded by two different hospital accounts is two different
// endpoints, because their configuration and their audit chain differ.
func EndpointIdFromFingerprint(serialNo, assetNo, bastionAccount string) string {
	h := sha256.New()
	h.Write([]byte(serialNo))
	h.Write([]byte{0})
	h.Write([]byte(assetNo))
	h.Write([]byte{0})
	h.Write([]byte(bastionAccount))
	return hex.EncodeToString(h.Sum(nil))
}

// WriteOptions carries the registry columns that cannot be derived from the
// fingerprint alone. They are grouped rather than appended to
// WriteEndpointManifest's positional parameters because there are nine of them
// and mis-ordering two same-typed strings in a call site is a silent data bug.
type WriteOptions struct {
	SerialNo       string // terminal serial, echoed onto the row
	AssetNo        string // hospital asset number, echoed onto the row
	EndpointClass  string // one of ValidEndpointClasses
	BastionAccount string // ops account used for this endpoint
	BastionRef     string // resolved reference; BastionRefPending until task 8
	MDMRef         string // resolved reference; MDMRefPending until task 12
	RequiresV      string // config schema version the manifest was rendered against
	CurrentState   string // empty ⇒ InitialState
	Operator       string // config event operator; empty ⇒ InitialOperator
}

// withDefaults fills the fields a caller may legitimately leave empty. It
// returns a copy, so a caller's struct is never mutated underneath them.
func (o WriteOptions) withDefaults() WriteOptions {
	if strings.TrimSpace(o.BastionRef) == "" {
		o.BastionRef = BastionRefPending
	}
	if strings.TrimSpace(o.MDMRef) == "" {
		o.MDMRef = MDMRefPending
	}
	if strings.TrimSpace(o.CurrentState) == "" {
		o.CurrentState = InitialState
	}
	if strings.TrimSpace(o.Operator) == "" {
		o.Operator = InitialOperator
	}
	return o
}

// WriteEndpointManifest is stage 5 (spec §3.4: WriteEndpointManifest(endpoint_id,
// manifest, version) → 注册表行 + EndpointConfigEvent 首条).
//
// It performs the two writes that make an enrollment real:
//
//  1. storage.UpsertEndpoint — the endpoint_registry row, created or bumped
//     (idempotent: same id ⇒ same row, version +1).
//  2. storage.AppendConfigEvent — one append-only row with prev_yaml empty,
//     which storage persists as SQL NULL. That NULL is the marker the panel
//     uses to recognise "初始 manifest" versus a later configuration push.
//
// version is the minimum endpoint_config_version the caller expects to see land;
// pass 0 to skip the assertion. Enroll passes InitialConfigVersion, which holds
// both for a first enrollment (1) and a re-enrollment (2+).
//
// The returned int is the version that actually landed, which is what the CLI
// prints as endpoint_config_version.
//
// Signature note: the task specification lists
// WriteEndpointManifest(ctx, store, id, fp, manifest, version). Every one of
// those parameters is kept verbatim; WriteOptions is appended because
// endpoint_registry has NOT NULL columns (endpoint_class, config_schema_version,
// bastion_account, bastion_ref, mdm_ref, current_state) that are not derivable
// from a fingerprint or a manifest document.
func WriteEndpointManifest(
	ctx context.Context,
	store *storage.Store,
	id string,
	fp *Fingerprint,
	manifest map[string]any,
	version int,
	opts WriteOptions,
) (int, error) {
	if store == nil {
		return 0, errors.New("pipeline: WriteEndpointManifest: store is nil")
	}
	if fp == nil {
		return 0, errors.New("pipeline: WriteEndpointManifest: fingerprint is nil")
	}
	if len(manifest) == 0 {
		return 0, errors.New("pipeline: WriteEndpointManifest: manifest document is empty")
	}
	opts = opts.withDefaults()

	// Validate before the first write so a bad class never lands as a row the
	// CHECK constraint rejects halfway through the caller's error handling.
	if err := ValidateEndpointClass(opts.EndpointClass); err != nil {
		return 0, err
	}
	if err := ValidateRequiresV(opts.RequiresV); err != nil {
		return 0, err
	}

	// The fingerprint is merged into the manifest document rather than kept in a
	// separate column: spec §4's 接入守则 is generated from the manifest, and
	// having the fingerprint appear in exactly one place means a diff between two
	// registry rows covers the terminal identity too.
	doc := make(map[string]any, len(manifest)+2)
	for k, v := range manifest {
		doc[k] = v
	}
	doc["fingerprint"] = FingerprintDoc(fp)

	manifestJSON, err := marshalCanonical(doc)
	if err != nil {
		return 0, fmt.Errorf("pipeline: WriteEndpointManifest: render manifest: %w", err)
	}

	landed, _, err := store.UpsertEndpoint(ctx, storage.EndpointRecord{
		EndpointID:          id,
		SerialNo:            opts.SerialNo,
		AssetNo:             opts.AssetNo,
		EndpointClass:       opts.EndpointClass,
		ManifestJSON:        manifestJSON,
		ConfigSchemaVersion: opts.RequiresV,
		CurrentState:        opts.CurrentState,
		BastionAccount:      opts.BastionAccount,
		BastionRef:          opts.BastionRef,
		MDMRef:              opts.MDMRef,
		// LastSeenAt and AckAt are deliberately zero: stage 1 has just been
		// answered but the heartbeat loop (task 9) has not run, and an ack does
		// not exist until the operator confirms 接入守则. UpsertEndpoint treats
		// zero as "leave as-is / leave NULL".
	})
	if err != nil {
		return 0, fmt.Errorf("pipeline: WriteEndpointManifest: upsert registry: %w", err)
	}
	if version > 0 && landed < version {
		return 0, fmt.Errorf("pipeline: WriteEndpointManifest: expected endpoint_config_version >= %d, storage wrote %d",
			version, landed)
	}

	// Chain the event to its predecessor. On a first enrollment there is no
	// predecessor, so PrevYAML stays empty and AppendConfigEvent stores SQL NULL
	// — the "初始 manifest" marker spec §4 requires. On a re-enrollment the
	// previous event's next_yaml becomes this event's prev_yaml, so the append-only
	// table can be replayed to reconstruct the configuration history without
	// reading the registry row, which only ever holds the latest manifest.
	prevYAML := ""
	prior, err := store.ListConfigEventsDESC(ctx, id, 1)
	if err != nil {
		return landed, fmt.Errorf("pipeline: WriteEndpointManifest: read config event chain: %w", err)
	}
	if len(prior) > 0 {
		prevYAML = prior[0].NextYAML
	}

	if _, err := store.AppendConfigEvent(ctx, storage.ConfigEvent{
		EndpointID: id,
		// Empty PrevYAML is stored as SQL NULL by AppendConfigEvent — that is
		// the "初始 manifest" marker spec §4 requires.
		PrevYAML:   prevYAML,
		NextYAML:   manifestJSON,
		Operator:   opts.Operator,
		RequiresV:  opts.RequiresV,
		StateAfter: opts.CurrentState,
		// AckAt / AppliedAt stay zero (NULL). Applied is written by the bastion
		// delivery path (task 12), not by registration.
	}); err != nil {
		// The registry row is already committed, so this is a partial write.
		// Re-running the enrollment is safe — UpsertEndpoint bumps the version
		// and AppendConfigEvent appends the missing chain link — so the error
		// says so instead of leaving the operator to guess.
		return landed, fmt.Errorf(
			"pipeline: WriteEndpointManifest: registry row %s v%d written but config event rejected (%w); "+
				"re-run enroll to append the missing chain link", id, landed, err)
	}
	return landed, nil
}

// FingerprintDoc renders a Fingerprint as the map embedded in the manifest
// document. Keys match the field names in spec §3.4's 终端指纹 JSON so the
// registry's manifest_json reads like the document the operator signed off on.
func FingerprintDoc(fp *Fingerprint) map[string]any {
	peripherals := fp.Peripherals
	if peripherals == nil {
		peripherals = []string{}
	}
	return map[string]any{
		"os":           fp.OS,
		"cpu":          fp.CPU,
		"peripherals":  peripherals,
		"collected_at": fp.CollectedAt.UTC().Format(time.RFC3339),
	}
}

// marshalCanonical renders v as JSON with Go's encoder, which sorts map keys.
// Deterministic output is not cosmetic here: manifest_json is compared across
// re-enrollments to decide whether the configuration actually changed, and
// Go's map iteration order would otherwise make every re-enroll look like a
// change.
//
// The document is stored as JSON rather than YAML even though the column is
// named next_yaml: JSON is a subset of YAML, so the bytes stay parseable once
// task 8's real YAML renderer lands, and between now and then the audit chain
// carries the same content the panel displays.
func marshalCanonical(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// DefaultRequiresV is the config schema version an enrollment targets when the
// operator does not name one. Spec §3.2 records 1.4.0 as the version the
// hospital is currently on; 1.0.0 is the conservative floor that every later
// manifest must remain compatible with, and it is what the CLI uses so a bare
// `enroll` never produces a row the registry considers ahead of itself.
const DefaultRequiresV = "1.0.0"

// ResolveRequiresV picks the config schema version for an enrollment, in
// priority order: the request's explicit RequiresV, then the process-wide
// option, then DefaultRequiresV. An empty result is impossible unless
// DefaultRequiresV is itself invalid, which the next line catches.
func ResolveRequiresV(reqV, optV string) (string, error) {
	v := strings.TrimSpace(reqV)
	if v == "" {
		v = strings.TrimSpace(optV)
	}
	if v == "" {
		v = DefaultRequiresV
	}
	if err := ValidateRequiresV(v); err != nil {
		return "", err
	}
	return v, nil
}

// ValidateRequiresV accepts a three-component numeric version — 1.0.0,
// 2.13.4 — and rejects anything else.
//
// This is deliberately a small local check rather than a semver library call.
// The value never gets compared or ordered in this task; it is only ever
// string-compared against config_schema_version (storage.AppendConfigEvent) and
// round-tripped through the panel. Prerelease and build-metadata suffixes
// ("1.0.0-rc1", "1.0.0+hotfix") are therefore rejected rather than accepted and
// then silently mishandled — a registry whose version column holds a string no
// manifest was rendered against is a worse outcome than an enroll that stops
// with "invalid requires_v".
func ValidateRequiresV(v string) error {
	s := strings.TrimSpace(v)
	if s == "" {
		return errors.New("pipeline: requires_v is empty")
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return fmt.Errorf("pipeline: requires_v %q is not a 3-component numeric version (want e.g. 1.4.0)", v)
	}
	for _, p := range parts {
		if p == "" {
			return fmt.Errorf("pipeline: requires_v %q has an empty component", v)
		}
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return fmt.Errorf("pipeline: requires_v %q has a non-numeric component %q", v, p)
		}
	}
	return nil
}
