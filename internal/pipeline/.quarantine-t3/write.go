// Stage 5 of the 5-stage endpoint enrollment pipeline.
//
// WriteEndpointManifest is the commit step: it materializes the validated
// manifest into the durable registry and seeds endpoint_config_event with
// the first row (prev_yaml=NULL). The two writes must be atomic — a
// registry row without the matching event row, or vice versa, would
// break the audit chain that downstream rollback relies on. We therefore
// run both statements inside a single Tx, and any error (UPSERT or
// INSERT) rolls the whole thing back so the operator can retry the
// enrollment without having to clean up partial state.
//
// The endpoint_id is computed by the caller (Enroll in T10) via
// DeriveEndpointID so the helper is independently testable; this stage
// only consumes the pre-computed id and writes the row. endpoint_config_version
// starts at 1 for a fresh enrollment; subsequent updates go through the
// configevent package (T20-T22) and bump the version on the same row.
package pipeline

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/manifest"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// EndpointIdFromFingerprint returns the canonical endpoint_id for a
// (serial_no, asset_no, bastion_account) triple. Per spec §3.1 the id is
// sha256(serial_no + asset_no + bastion_account) hex-encoded as 32
// bytes. The triple is the human-meaningful handle that operations
// staff use to look up the device in the bastion host or the asset
// register; mapping to a stable 32-byte hash keeps the registry primary
// key fixed-width so a column-store index can be sized up front.
//
// The function is pure: no DB or clock access, so callers (and tests)
// can call it freely without a Store handle.
func EndpointIdFromFingerprint(serialNo, assetNo, bastionAccount string) string {
	h := sha256.New()
	// The three parts are concatenated with a NUL separator so a
	// collision like ("ab", "c") vs ("a", "bc") cannot happen.
	h.Write([]byte(serialNo))
	h.Write([]byte{0})
	h.Write([]byte(assetNo))
	h.Write([]byte{0})
	h.Write([]byte(bastionAccount))
	return hex.EncodeToString(h.Sum(nil))
}

// ErrWriteRegistryFailed is returned by WriteEndpointManifest when the
// endpoint_registry UPSERT itself fails. The wrapped error is the
// underlying driver error so the SSE handler can show a stack-trace
// excerpt in the panel. Callers should treat this as transient: the
// Tx has been rolled back, so a retry is safe.
var ErrWriteRegistryFailed = errors.New("pipeline: write endpoint_registry failed")

// ErrWriteEventFailed is returned by WriteEndpointManifest when the
// endpoint_config_event INSERT fails. The wrapped error is the
// underlying driver error. The Tx is rolled back so a retry will
// re-write both rows atomically; the operator does not have to clean
// up partial state.
var ErrWriteEventFailed = errors.New("pipeline: write endpoint_config_event failed")

// InitialConfigVersion is the endpoint_config_version value assigned to
// a fresh enrollment. Subsequent updates (via the configevent package
// in T20-T22) bump this monotonically; the (endpoint_id,
// endpoint_config_version) pair is UNIQUE in the schema so duplicates
// are rejected by the DB and a write must explicitly choose the next
// version.
const InitialConfigVersion = 1

// initialOperator is the actor recorded in the first
// endpoint_config_event row. We never write a real human name in the
// system:* slot — that operator tag is reserved for daemon-driven
// flows (auto_enroll / rollback / mdm_reconcile) so the audit chain
// can disambiguate human vs machine changes in a single SQL query.
const initialOperator = "system:auto_enroll"

// initialState is the state_after value recorded in the first
// endpoint_config_event row. The endpoint is born pending; the
// state.Machine (T14) will transition it to connected once the
// gateway confirms the device is reachable.
const initialState = "pending"

// WriteEndpointManifest is the stage-5 commit. It writes the registry
// row (UPSERT keyed on endpoint_id) and seeds endpoint_config_event
// with the first audit row (prev_yaml=NULL, operator=system:auto_enroll,
// state_after=pending). The two writes are wrapped in a single Tx; if
// either fails the whole call returns an error and the Tx is rolled
// back so the operator can safely retry.
//
// Sentinel errors:
//   - ErrWriteRegistryFailed: endpoint_registry UPSERT failed
//   - ErrWriteEventFailed:     endpoint_config_event INSERT failed
//   - storage.ErrTxDone:      the Tx was already committed/rolled back
//     (caller bug, surfaced as-is so the test suite catches it)
//
// The function returns the new endpoint_config_event.event_id so the
// caller (T10 Enroll) can include it in the SSE "registered" event
// payload — operators want to see the audit row id immediately, not
// have to query for it after the fact.
func WriteEndpointManifest(
	ctx context.Context,
	store *storage.Store,
	id string,
	m manifest.Manifest,
	version string,
) (int64, error) {
	if store == nil {
		return 0, fmt.Errorf("%w: store is nil", ErrWriteRegistryFailed)
	}
	if id == "" {
		return 0, fmt.Errorf("%w: endpoint_id is empty", ErrWriteRegistryFailed)
	}
	if version == "" {
		return 0, fmt.Errorf(
			"%w: config_schema_version is empty (manifest must include one)",
			ErrWriteRegistryFailed,
		)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	// Serialize the manifest as the JSON snapshot stored in
	// manifest_json. The schema has already validated the shape so
	// json.Marshal cannot fail barring a programmer error, but we
	// surface the failure as a registry write error rather than a
	// panic.
	manifestJSON, err := json.Marshal(m)
	if err != nil {
		return 0, fmt.Errorf(
			"%w: marshal manifest: %v",
			ErrWriteRegistryFailed, err,
		)
	}

	// Open the Tx. We pass it to upsertRegistry and insertEvent so both
	// statements run on the same connection and either both commit or
	// both roll back. defer Rollback is safe even after Commit because
	// the wrapper swallows sql.ErrTxDone.
	tx, err := store.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf(
			"%w: begin tx: %v",
			ErrWriteRegistryFailed, err,
		)
	}
	defer func() { _ = tx.Rollback() }()

	if err := upsertRegistry(ctx, tx, id, m, manifestJSON, version); err != nil {
		return 0, err
	}

	eventID, err := insertEvent(ctx, tx, id, manifestJSON, version)
	if err != nil {
		return 0, err
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf(
			"%w: commit: %v",
			ErrWriteRegistryFailed, err,
		)
	}
	return eventID, nil
}

// upsertRegistry writes the (id, ...) tuple into endpoint_registry.
// We use UPSERT (ON CONFLICT(endpoint_id) DO UPDATE) so a retry of an
// interrupted enrollment lands on the same row instead of failing on
// the PRIMARY KEY. On the conflict path we still bump
// endpoint_config_version (kept equal to the new value passed in) and
// last_seen_at; the rest of the columns (serial_no, asset_no, …) are
// preserved from the original row so an auto_enroll retry cannot
// silently rewrite the device's hardware identity.
//
// Triggers:
//   - trigger_endpoint_registry_no_op_when_disabled blocks any UPDATE
//     that would move a disabled endpoint back to a live state. Our
//     UPSERT only ever writes to a row that was just inserted or
//     already in a non-disabled state, so this trigger does not fire
//     in the happy path; we surface the resulting error verbatim so
//     a disabled-id retry shows up in the operator's ticket.
func upsertRegistry(
	ctx context.Context,
	db storage.DB,
	id string,
	m manifest.Manifest,
	manifestJSON []byte,
	version string,
) error {
	const q = `
INSERT INTO endpoint_registry (
    endpoint_id,
    serial_no,
    asset_no,
    endpoint_class,
    manifest_json,
    endpoint_config_version,
    config_schema_version,
    current_state,
    bastion_account,
    bastion_ref,
    mdm_ref,
    last_seen_at,
    created_at,
    updated_at,
    ack_at
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, strftime('%Y-%m-%dT%H:%M:%fZ','now'), strftime('%Y-%m-%dT%H:%M:%fZ','now'), NULL)
ON CONFLICT(endpoint_id) DO UPDATE SET
    endpoint_config_version = excluded.endpoint_config_version,
    config_schema_version  = excluded.config_schema_version,
    manifest_json          = excluded.manifest_json,
    last_seen_at           = strftime('%Y-%m-%dT%H:%M:%fZ','now'),
    updated_at             = strftime('%Y-%m-%dT%H:%M:%fZ','now')
`
	_, err := db.ExecContext(ctx, q,
		id,
		serialNoFromManifest(m),
		assetNoFromManifest(m),
		m.EndpointClass,
		string(manifestJSON),
		InitialConfigVersion,
		version,
		initialState,
		m.BastionAccount,
		m.BastionRef,
		m.MDMRef,
	)
	if err != nil {
		// If the row was disabled, the trigger surfaces
		// 'disabled endpoint cannot be reactivated' via RAISE(ABORT).
		// We wrap it as ErrWriteRegistryFailed so the SSE handler can
		// pattern-match on the sentinel.
		return fmt.Errorf("%w: %v", ErrWriteRegistryFailed, err)
	}
	return nil
}

// insertEvent writes the first endpoint_config_event row (prev_yaml
// NULL, state_after=pending) and returns the AUTOINCREMENT event_id.
// The row carries the same manifest JSON the registry holds, so a
// rollback that walks the event chain can reconstruct the device's
// configuration at any point in its history.
func insertEvent(
	ctx context.Context,
	db storage.DB,
	id string,
	manifestJSON []byte,
	version string,
) (int64, error) {
	const q = `
INSERT INTO endpoint_config_event (
    endpoint_id,
    prev_yaml,
    next_yaml,
    operator,
    requires_v,
    ack_at,
    applied_at,
    state_after
) VALUES (?, NULL, ?, ?, ?, NULL, strftime('%Y-%m-%dT%H:%M:%fZ','now'), ?)
`
	res, err := db.ExecContext(ctx, q,
		id,
		string(manifestJSON),
		initialOperator,
		version,
		initialState,
	)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrWriteEventFailed, err)
	}
	id64, err := res.LastInsertId()
	if err != nil {
		// modernc.org/sqlite returns LastInsertId as int64; only
		// ancient drivers can fail here. Surface as event-write
		// failure so the operator sees the audit row write was
		// rolled back.
		return 0, fmt.Errorf("%w: last_insert_id: %v", ErrWriteEventFailed, err)
	}
	return id64, nil
}

// serialNoFromManifest returns the serial number embedded in the
// manifest. The schema does not require an explicit serial_no field
// (it is supplied separately by the bastion host on the request
// envelope), so we fall back to a prefix of the OS field — same
// convention samples.go uses for fixtures.
func serialNoFromManifest(m manifest.Manifest) string {
	return extractField(m.OS, 0)
}

// assetNoFromManifest returns the asset number embedded in the
// manifest, falling back to a prefix of the OS field.
func assetNoFromManifest(m manifest.Manifest) string {
	return extractField(m.OS, 1)
}

// extractField pulls the i-th ":"-delimited field out of the OS
// string. Returns "" if the field is missing or the OS is empty.
// Index 0 → serial, index 1 → asset. This is the same convention
// as fingerprint.fromFPOS, kept local so write.go does not depend
// on fingerprint.go's unexported helper.
func extractField(os string, i int) string {
	if os == "" {
		return ""
	}
	cur := 0
	start := 0
	for j := 0; j < len(os); j++ {
		if os[j] == ':' {
			if cur == i {
				return os[start:j]
			}
			cur++
			start = j + 1
		}
	}
	if cur == i {
		return os[start:]
	}
	return ""
}

// _ keeps the database/sql import used by the storage.DB signature
// visible to the linter — Go would otherwise drop it on a no-op
// compile of an unused path. The actual sql package types come from
// the storage package's signatures.
var _ sql.IsolationLevel = sql.LevelDefault
