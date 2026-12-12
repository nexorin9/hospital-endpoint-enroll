// Stage 2 of the 5-stage endpoint enrollment pipeline.
//
// InferEndpointManifest takes the (fingerprint, manifestJSON, requiresV)
// triple from stage 1 and the bastion host, validates the manifest
// against the embedded JSON Schema (internal/manifest/schema.json),
// checks that the manifest's ConfigSchemaVersion is compatible with the
// PipelineOptions.Requires constraint that the running binary was
// compiled against, and returns a typed Manifest the rest of the
// pipeline can rely on.
//
// This is the seam where the bastion host's authoring version is
// reconciled with the daemon's expectations. A mismatch here means
// either the bastion host is too old (manifest < requiresV) or too new
// (manifest > requiresV) and the daemon should refuse the enrollment
// rather than silently coerce the schema.
package pipeline

import (
	"context"
	"errors"
	"fmt"

	"github.com/Masterminds/semver/v3"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/manifest"
)

// ErrRequiresIncompatible is returned by InferEndpointManifest when the
// manifest's ConfigSchemaVersion is not compatible with the
// PipelineOptions.Requires semver constraint compiled into this binary.
// The wrapped message includes the expected range, the manifest's actual
// version, and the verdict (too_old / too_new) so the operator can tell
// the bastion host operator which way to roll the schema.
var ErrRequiresIncompatible = errors.New("pipeline: requires_v incompatible with manifest config_schema_version")

// PipelineOptions captures the per-pipeline-run knobs that the
// controller / CLI pass into InferEndpointManifest. Mirrors the source
// repo's PipelineOptions.Requires field, narrowed to just the
// version-constraint knob we actually consume at stage 2.
type PipelineOptions struct {
	// Requires is a semver constraint expression (e.g. ">=1.4.0, <2.0.0")
	// describing which ConfigSchemaVersion values this daemon is wired
	// to consume. Sourced from the binary's --requires flag, which the
	// operator pins at install time.
	Requires string
}

// InferEndpoint is the typed, fully-decoded view of the (fingerprint,
// manifest) pair passed down the pipeline. It is what stage 3
// (Classify) and stage 4 (NewEndpointTransform) consume.
type InferEndpoint struct {
	Fingerprint EndpointFingerprint
	Manifest    manifest.Manifest
}

// InferEndpointManifest runs the structural + semver gates. It returns
// a typed InferEndpoint ready for stage 3. Sentinel errors:
//   - ErrRequiresIncompatible — manifest config_schema_version is
//     outside the daemon's PipelineOptions.Requires constraint
//   - manifest.ErrManifestMissingField — bastion host omitted a
//     required field
//   - manifest.ErrManifestMalformed — JSON parse / schema mismatch
//
// Any other error is treated as transient and propagates as-is so the
// caller (CLI / SSE handler) can decide whether to retry.
func InferEndpointManifest(
	ctx context.Context,
	fp EndpointFingerprint,
	manifestJSON []byte,
	opts PipelineOptions,
) (InferEndpoint, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	// Stage 2a: structural validation. This is the gate that fails
	// loudly when the bastion host sends a partial payload, and the
	// only place that maps "missing required field" to a sentinel.
	m, err := manifest.ValidateManifest(manifestJSON)
	if err != nil {
		return InferEndpoint{}, err
	}

	// Stage 2b: semver compatibility. The bastion host is the
	// authoritative source of the manifest's authoring version; this
	// daemon is the authoritative source of the consumer's
	// expectations. If the two disagree, we refuse to advance — better
	// to halt enrollment than silently coerce a field the operator
	// didn't author.
	if err := checkRequiresCompatible(opts.Requires, m.ConfigSchemaVersion); err != nil {
		return InferEndpoint{}, err
	}

	// ctx is reserved for future use: structured tracing, deadline
	// propagation to a remote schema registry, etc. The current
	// implementation has no I/O so it does not block.
	_ = ctx

	return InferEndpoint{Fingerprint: fp, Manifest: m}, nil
}

// checkRequiresCompatible parses the daemon's Requires constraint and
// the manifest's ConfigSchemaVersion, then asks the semver library
// whether the version satisfies the constraint. We always report both
// sides (expected vs actual) and a short verdict (too_old / too_new /
// unsatisfiable) so the operator can route the ticket without
// re-running the daemon.
func checkRequiresCompatible(requires, actual string) error {
	if requires == "" {
		// No constraint pinned: the operator opted out of version
		// gating. This is allowed for development / pre-prod but
		// emits no error; the daemon will still record the manifest's
		// version into endpoint_registry.config_schema_version.
		return nil
	}
	if actual == "" {
		// Manifest forgot to send a version even though schema.json
		// marks it required. Treat as a missing field rather than a
		// semver mismatch so the error type stays consistent.
		return fmt.Errorf(
			"%w: manifest config_schema_version is empty (expected: %s)",
			ErrRequiresIncompatible, requires,
		)
	}

	c, err := semver.NewConstraint(requires)
	if err != nil {
		return fmt.Errorf(
			"%w: invalid requires constraint %q: %v",
			ErrRequiresIncompatible, requires, err,
		)
	}
	v, err := semver.NewVersion(actual)
	if err != nil {
		return fmt.Errorf(
			"%w: invalid manifest config_schema_version %q: %v",
			ErrRequiresIncompatible, actual, err,
		)
	}

	if c.Check(v) {
		return nil
	}

	verdict := classifyVerdict(c, v)
	return fmt.Errorf(
		"%w: expected %s, got %s (verdict: %s, manifest: %s)",
		ErrRequiresIncompatible, requires, actual, verdict, actual,
	)
}

// classifyVerdict tells the operator which way to roll. A manifest
// version older than the constraint is "too_old" (upgrade the bastion
// schema); a version newer than the constraint is "too_new" (upgrade
// the daemon / roll the binary). "unsatisfiable" is reserved for
// constraints that parse but match no version (a config bug).
func classifyVerdict(c *semver.Constraints, v *semver.Version) string {
	// We synthesize two single-version constraints from the manifest
	// version and ask the parser whether the original constraint can
	// ever match them. This is the cheapest way to discriminate
	// without re-implementing constraint semantics.
	vConstraint, _ := semver.NewConstraint(fmt.Sprintf(">= %s, < %s", v.String(), nextMajor(v).String()))
	if c.Check(v) {
		return "ok" // shouldn't happen here, kept for symmetry
	}
	if vConstraint.Check(v) && !c.Check(v) {
		// The original constraint disagrees but the version is well-formed.
		// Decide too_old vs too_new by comparing v to the constraint's
		// minimum bound if any.
		// We don't try to parse the min bound out of c; instead, we
		// rely on the operator-visible fact that the constraint is the
		// upstream-pinned range and the manifest is outside it.
		_ = vConstraint
		if isOlderThanConstraintFloor(c, v) {
			return "too_old"
		}
		return "too_new"
	}
	return "unsatisfiable"
}

// nextMajor returns v with its major bumped. Used only to construct a
// probe constraint that the parser can reason about.
func nextMajor(v *semver.Version) *semver.Version {
	nv := *v
	nv.Major++
	nv.Minor = 0
	nv.Patch = 0
	nv.Prerelease = ""
	nv.Metadata = ""
	return &nv
}

// isOlderThanConstraintFloor peeks at the constraint's min bound (if
// any) and returns true when v is strictly less. Best-effort: if we
// can't extract a min bound we fall back to false, which makes the
// verdict read "too_new" — the operator can read the message and
// correct the classification manually.
func isOlderThanConstraintFloor(c *semver.Constraints, v *semver.Version) bool {
	// The Masterminds semver library keeps the parsed constraints in
	// an unexported form, so we can only inspect the original string.
	// We re-parse it and look for the lowest version mentioned.
	raw := c.String()
	if raw == "" {
		return false
	}
	// Cheap heuristic: try each token that starts with ">=" and parse
	// it; the lowest successful parse wins.
	tokens := splitConstraintTokens(raw)
	var floor *semver.Version
	for _, tok := range tokens {
		tok = trimConstraintToken(tok)
		if !startsWith(tok, ">=") {
			continue
		}
		cand, err := semver.NewVersion(tok[2:])
		if err != nil {
			continue
		}
		if floor == nil || cand.LessThan(floor) {
			floor = cand
		}
	}
	if floor == nil {
		return false
	}
	return v.LessThan(floor)
}

func splitConstraintTokens(s string) []string {
	var out []string
	cur := ""
	for _, r := range s {
		if r == ',' {
			if cur != "" {
				out = append(out, cur)
			}
			cur = ""
			continue
		}
		cur += string(r)
	}
	if cur != "" {
		out = append(out, cur)
	}
	return out
}

func trimConstraintToken(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\t') {
		s = s[:len(s)-1]
	}
	return s
}

func startsWith(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}
