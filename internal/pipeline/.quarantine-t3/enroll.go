// Stage 0 of the 5-stage endpoint enrollment pipeline: the controller
// that chains the five stages into a single Enroll() call.
//
// Enroll is the single seam the rest of the daemon (CLI subcommand,
// SSE handler, retry worker) talks to. It owns:
//
//  1. the 5-stage sequence (fingerprint → manifest → classify →
//     transform → write);
//  2. the status callback (`fn func(step string)`) that the SSE handler
//     streams to the operator's browser, with the exact five labels the
//     panel renders: "reading_fingerprint" → "manifest_inferred" →
//     "classified" → "transformed" → "registered";
//  3. atomicity — the only side-effect that has to persist is the
//     write stage, and WriteEndpointManifest already wraps the two
//     SQL statements (registry UPSERT + event INSERT) in a single
//     Tx. Stages 1–4 are pure: a failure there produces no DB rows,
//     so "rollback" simply means returning the error to the caller
//     without a Tx to roll back. This keeps the controller free of
//     its own Tx book-keeping while still preserving the
//     "no half-written enrollment" guarantee.
//
// The `writeManifest` parameter is the stage-5 function (passed in by
// the test suite to substitute a recording mock and by production to
// pin the real WriteEndpointManifest). This keeps Enroll testable
// without a real Store.
//
// The manifest JSON (stage-2 input) is sourced through a package-level
// seam variable `manifestLookup` (analogous to `fingerprintLookup` in
// stage 1) so production code can wire it to the bastion HTTP client
// and tests can substitute a fixture. The seam is a function value
// (not a func pointer) so swapping is a single, atomic assignment.
package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/manifest"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// ErrEnrollManifestUnavailable is returned by Enroll when the manifest
// lookup seam (production: bastion HTTP client; tests: fixture) cannot
// return a payload for the (serialNo, assetNo) pair. The wrapped error
// is the underlying cause so the operator can tell whether the bastion
// was unreachable (transient — retry) or refused the request (terminal
// — needs ticket routing).
var ErrEnrollManifestUnavailable = errors.New("pipeline: manifest lookup failed")

// ManifestSource is the seam the production daemon implements to fetch
// the manifest JSON for an in-flight enrollment. The seam is kept
// narrow on purpose: stage 2 (InferEndpointManifest) already owns the
// structural + semver validation, so the source only needs to return
// raw bytes.
//
// Returning an error here stops the pipeline at stage 2; no DB rows
// have been written, so the operator can safely retry.
type ManifestSource func(ctx context.Context, serialNo, assetNo string) ([]byte, error)

// DefaultManifestLookup is the dev/test fallback that returns a
// canonical, valid manifest for any (serialNo, assetNo). It mirrors
// the canonical sample fixture in write_test.go so end-to-end tests
// can drive the pipeline without a real bastion host.
//
// Production code MUST replace this via SetManifestLookup before
// serving traffic; the test that fails to do so is a config bug we
// want to surface loudly (manifest_json in endpoint_registry would
// carry this placeholder value).
func DefaultManifestLookup(ctx context.Context, serialNo, assetNo string) ([]byte, error) {
	// Hard-coded valid manifest. The OS field encodes the (serial, asset)
	// pair so the write stage's extractField can pick them back up.
	// config_schema_version is set to 1.4.0 to match the test fixture.
	body := fmt.Sprintf(`{
        "endpoint_class": "self_service",
        "config_schema_version": "1.4.0",
        "peripherals": ["card_reader", "thermal_printer"],
        "ip_whitelist": ["10.0.0.0/24"],
        "os": "%s:%s:self_service",
        "bastion_account": "ep-self-service-001",
        "bastion_ref": "ep-self-service-001"
    }`, serialNo, assetNo)
	return []byte(body), nil
}

// manifestLookup is the active ManifestSource. Package-level so the
// production main can wire it once at startup; tests use SetManifestLookup
// to substitute a fixture.
//
// var rather than const because function values aren't const in Go.
var manifestLookup ManifestSource = DefaultManifestLookup

// manifestLookupMu guards manifestLookup. Read-mostly access pattern:
// SetManifestLookup is called once at startup, GetManifestLookup is
// called once per Enroll. Mutex is overkill for that pattern but
// keeps the seam honest if a future test wants to swap mid-run.
var manifestLookupMu sync.RWMutex

// SetManifestLookup replaces the active manifest source. Returns the
// previous source so a test can restore it on cleanup. Pattern matches
// SetFingerprintLookup so the two seams feel symmetric.
func SetManifestLookup(fn ManifestSource) ManifestSource {
	manifestLookupMu.Lock()
	defer manifestLookupMu.Unlock()
	prev := manifestLookup
	manifestLookup = fn
	return prev
}

// GetManifestLookup returns the active manifest source. Used by Enroll
// itself; exported so tests can introspect the current wiring.
func GetManifestLookup() ManifestSource {
	manifestLookupMu.RLock()
	defer manifestLookupMu.RUnlock()
	return manifestLookup
}

// StatusStep is the canonical label set the panel's SSE handler
// expects. Keeping them as constants (rather than free-form strings)
// means a typo in a stage's fn call is a compile error instead of a
// silent panel render bug.
const (
	StatusReadingFingerprint = "reading_fingerprint"
	StatusManifestInferred   = "manifest_inferred"
	StatusClassified         = "classified"
	StatusTransformed        = "transformed"
	StatusRegistered         = "registered"
)

// Enroll is the public 5-stage controller. It is the single seam the
// rest of the daemon (CLI subcommand, SSE handler, retry worker) talks
// to. See package doc for the 3 ownership rules.
//
// Parameters:
//   - ctx:       cancellation / deadline context. ctx is passed down to
//     each stage; stages that touch the DB also forward it.
//   - serialNo:  the device's serial number (e.g. "SER-SS-7f3c2a").
//   - assetNo:   the device's asset number (e.g. "ASSET-SS-001").
//   - opts:      per-run knobs (currently: PipelineOptions.Requires).
//   - store:     the SQLite-backed *storage.Store. Nil → ErrWriteRegistryFailed
//     via stage 5.
//   - writeManifest: the stage-5 function. Production pins
//     WriteEndpointManifest; tests pass a recording stub.
//   - fn:        optional status callback. Called exactly 5 times on
//     the happy path (once per stage), in the order listed
//     in the package doc. May be nil (e.g. a one-shot CLI
//     invocation that doesn't stream to a browser).
//
// Returns the canonical endpoint_id (sha256 hex) on success so the
// caller can pin it in audit logs / SSE payload / response body.
//
// Error contract:
//   - On any stage failure, the error is returned verbatim (wrapped with
//     stage context). No DB rows are persisted because only stage 5
//     touches the DB, and WriteEndpointManifest owns its own Tx. There
//     is therefore no Tx to roll back at this layer; the upstream
//     guarantee is "stages 1–4 are pure", which is why this function
//     does not need a Tx.
//   - Sentinel errors (errors.Is testable): ErrEnrollManifestUnavailable
//     wraps stage-2 lookup failures; the per-stage sentinels from
//     fingerprint / manifest / classify / transform / write are
//     propagated as-is so the caller can branch on them.
func Enroll(
	ctx context.Context,
	serialNo, assetNo string,
	opts PipelineOptions,
	store *storage.Store,
	writeManifest func(ctx context.Context, store *storage.Store, id string, m manifest.Manifest, version string) (int64, error),
	fn func(step string),
) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if writeManifest == nil {
		writeManifest = WriteEndpointManifest
	}

	// status is a tiny adapter: it makes nil-tolerance explicit and
	// keeps the per-stage call sites one-liners. The fn callback
	// contract is "5 calls on the happy path, in stage order"; we
	// preserve that here.
	status := func(step string) {
		if fn != nil {
			fn(step)
		}
	}

	// ----- Stage 1: fingerprint ---------------------------------------
	// Pure: reads from the inventory seam. No DB I/O. A failure here
	// means the bastion / MDM inventory didn't have this serial, which
	// is recoverable (operator can retry once inventory catches up).
	status(StatusReadingFingerprint)
	fp, err := ReadInventory(ctx, serialNo, assetNo)
	if err != nil {
		return "", fmt.Errorf("enroll: stage 1 (fingerprint): %w", err)
	}

	// ----- Stage 2: manifest inference --------------------------------
	// Two parts: (a) fetch raw JSON via the manifestLookup seam,
	// (b) validate + semver-gate via InferEndpointManifest. We separate
	// them so a lookup failure (transient: bastion unreachable) is
	// distinguishable from a validation failure (terminal: bastion
	// sent a bad payload).
	status(StatusManifestInferred)
	lookup := GetManifestLookup()
	manifestJSON, err := lookup(ctx, serialNo, assetNo)
	if err != nil {
		return "", fmt.Errorf(
			"%w: lookup (serial=%s, asset=%s): %v",
			ErrEnrollManifestUnavailable, serialNo, assetNo, err,
		)
	}
	inferred, err := InferEndpointManifest(ctx, fp, manifestJSON, opts)
	if err != nil {
		return "", fmt.Errorf("enroll: stage 2 (manifest): %w", err)
	}

	// ----- Stage 3: classify -----------------------------------------
	// Pure: reconciles manifest.EndpointClass with peripheral-derived
	// class, returns (class, strategy).
	status(StatusClassified)
	class, strategy, err := Classify(inferred.Manifest)
	if err != nil {
		return "", fmt.Errorf("enroll: stage 3 (classify): %w", err)
	}

	// ----- Stage 4: transform ----------------------------------------
	// Pure: produces a typed TransformPlan (the gateway payload).
	// Validates that (class, strategy) match the closed mapping.
	status(StatusTransformed)
	plan, err := NewEndpointTransform(inferred.Manifest, class, strategy)
	if err != nil {
		return "", fmt.Errorf("enroll: stage 4 (transform): %w", err)
	}
	// The plan is what the gateway will ship; we keep the variable
	// alive here for future stages that need to inspect it (e.g. a
	// plan-aware SSE payload). Suppress the unused-var lint without
	// discarding the work the transform did.
	_ = plan

	// ----- Stage 5: write --------------------------------------------
	// The only stage that touches the DB. Compute the endpoint_id
	// (deterministic, NUL-separated) and let writeManifest commit
	// the two SQL statements atomically. We emit StatusRegistered
	// *before* the write so the panel can render "commit pending";
	// the write itself reports its own event_id on success.
	id := EndpointIdFromFingerprint(serialNo, assetNo, inferred.Manifest.BastionAccount)
	status(StatusRegistered)
	if _, err := writeManifest(ctx, store, id, inferred.Manifest, inferred.Manifest.ConfigSchemaVersion); err != nil {
		return "", fmt.Errorf("enroll: stage 5 (write): %w", err)
	}
	return id, nil
}
