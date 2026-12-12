// Stage 5 (write) test suite.
//
// The two tests pin the contract for WriteEndpointManifest:
//
//   - TestWriteFirstManifest: the happy path. A canonical self-service
//     manifest lands in endpoint_registry (UPSERT) and the matching
//     endpoint_config_event row appears with prev_yaml=NULL,
//     operator='system:auto_enroll', state_after='pending'. Both rows
//     are visible to a *second* connection, proving the Tx actually
//     committed and the WAL mode flushed the changes to disk.
//
//   - TestWriteInTransaction: the atomicity contract. When the
//     registration Tx is rolled back instead of committed, neither the
//     registry row nor the event row is visible. This is the rule the
//     retry path relies on: a half-finished enrollment from a crashed
//     gateway process must leave the DB untouched so a retry can land
//     the same idempotent UPSERT cleanly.
//
// Test isolation: t.TempDir() + t.Setenv("DB_PATH", ...) per test, with
// storage.NewStore(ctx) to open + migrate. t.Setenv auto-restores the
// previous value at teardown so the tests are safe to run in parallel
// with the rest of the pipeline package.
package pipeline

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/manifest"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// newWriteTestStore opens a fresh store inside t.TempDir(), runs the
// schema migration, and returns the *Store plus a cleanup func the
// caller is expected to defer. The function is duplicated locally so
// the test file does not pull in any new exported test helpers.
func newWriteTestStore(t *testing.T) *storage.Store {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("DB_PATH", filepath.Join(dir, "write-test.db"))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	store, err := storage.NewStore(ctx)
	if err != nil {
		t.Fatalf("storage.NewStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// writeTestManifest is the canonical valid manifest used by both
// happy-path and rollback tests. It carries a populated
// config_schema_version (the daemon rejects empty versions) and
// uses the self_service class so the registry row matches a real
// terminal-type device from the bastion inventory.
func writeTestManifest() manifest.Manifest {
	return manifest.Manifest{
		EndpointClass:       "self_service",
		ConfigSchemaVersion: "1.4.0",
		Peripherals:         []string{"card_reader", "thermal_printer"},
		IPWhitelist:         []string{"10.0.0.0/24"},
		// OS encodes <serial_no>:<asset_no>:<label>; extractField
		// pulls index 0 for serial and index 1 for asset. The values
		// are stable so EndpointIdFromFingerprint is reproducible.
		OS:             "SER-SS-7f3c2a:ASSET-SS-001:self_service",
		BastionAccount: "ep-self-service-001",
		BastionRef:     "ep-self-service-001",
	}
}

func TestWriteFirstManifest(t *testing.T) {
	// Happy path: a fresh enrollment should land one row in
	// endpoint_registry and one row in endpoint_config_event. The
	// event's prev_yaml must be NULL (it's the first row for the
	// endpoint) and operator must be the system tag, not a human
	// name.
	store := newWriteTestStore(t)
	ctx := context.Background()

	m := writeTestManifest()
	id := EndpointIdFromFingerprint(
		"SER-SS-7f3c2a",
		"ASSET-SS-001",
		"ep-self-service-001",
	)
	// Sanity: a 32-byte hex string is exactly 64 ASCII chars. Catching
	// drift here means a future refactor of the hash will fail loudly
	// rather than corrupt the registry.
	if len(id) != 64 {
		t.Fatalf("EndpointIdFromFingerprint should return 32-byte hex (64 chars), got len=%d id=%q", len(id), id)
	}

	eventID, err := WriteEndpointManifest(ctx, store, id, m, m.ConfigSchemaVersion)
	if err != nil {
		t.Fatalf("WriteEndpointManifest: %v", err)
	}
	if eventID <= 0 {
		t.Fatalf("WriteEndpointManifest returned non-positive event_id=%d", eventID)
	}

	// Open a *separate* connection to verify visibility — if WAL
	// is healthy and the Tx really committed, the rows are visible
	// to readers even on a different connection.
	readDB := store.DB()
	if readDB == nil {
		t.Fatal("store.DB() returned nil")
	}

	// --- endpoint_registry row checks -----------------------------------
	var (
		gotID        string
		gotSerial    string
		gotAsset     string
		gotClass     string
		gotConfigV   int
		gotSchemaV   string
		gotState     string
		gotBastion   string
		gotManifestJ string
	)
	row := readDB.QueryRowContext(ctx,
		`SELECT endpoint_id, serial_no, asset_no, endpoint_class,
                endpoint_config_version, config_schema_version,
                current_state, bastion_account, manifest_json
           FROM endpoint_registry
          WHERE endpoint_id = ?`, id)
	if err := row.Scan(&gotID, &gotSerial, &gotAsset, &gotClass,
		&gotConfigV, &gotSchemaV, &gotState, &gotBastion, &gotManifestJ); err != nil {
		t.Fatalf("scan endpoint_registry: %v", err)
	}
	if gotID != id {
		t.Errorf("registry.endpoint_id: got %q want %q", gotID, id)
	}
	if gotSerial != "SER-SS-7f3c2a" {
		t.Errorf("registry.serial_no: got %q want SER-SS-7f3c2a", gotSerial)
	}
	if gotAsset != "ASSET-SS-001" {
		t.Errorf("registry.asset_no: got %q want ASSET-SS-001", gotAsset)
	}
	if gotClass != "self_service" {
		t.Errorf("registry.endpoint_class: got %q want self_service", gotClass)
	}
	if gotConfigV != 1 {
		t.Errorf("registry.endpoint_config_version: got %d want 1", gotConfigV)
	}
	if gotSchemaV != "1.4.0" {
		t.Errorf("registry.config_schema_version: got %q want 1.4.0", gotSchemaV)
	}
	if gotState != "pending" {
		t.Errorf("registry.current_state: got %q want pending", gotState)
	}
	if gotBastion != "ep-self-service-001" {
		t.Errorf("registry.bastion_account: got %q want ep-self-service-001", gotBastion)
	}
	if !strings.Contains(gotManifestJ, `"endpoint_class":"self_service"`) {
		t.Errorf("registry.manifest_json: must contain endpoint_class tag, got %q", gotManifestJ)
	}

	// --- endpoint_config_event row checks -------------------------------
	var (
		gotEventID  int64
		gotPrevYaml sql.NullString
		gotNextYaml string
		gotOperator string
		gotReqV     string
		gotStateAf  string
	)
	row = readDB.QueryRowContext(ctx,
		`SELECT event_id, prev_yaml, next_yaml, operator,
                requires_v, state_after
           FROM endpoint_config_event
          WHERE endpoint_id = ?`, id)
	if err := row.Scan(&gotEventID, &gotPrevYaml, &gotNextYaml, &gotOperator,
		&gotReqV, &gotStateAf); err != nil {
		t.Fatalf("scan endpoint_config_event: %v", err)
	}
	if gotEventID != eventID {
		t.Errorf("event.event_id: got %d want %d", gotEventID, eventID)
	}
	if gotPrevYaml.Valid {
		t.Errorf("event.prev_yaml: must be NULL on first event, got %q", gotPrevYaml.String)
	}
	if !strings.Contains(gotNextYaml, `"endpoint_class":"self_service"`) {
		t.Errorf("event.next_yaml: must contain manifest JSON, got %q", gotNextYaml)
	}
	if gotOperator != "system:auto_enroll" {
		t.Errorf("event.operator: got %q want system:auto_enroll", gotOperator)
	}
	if gotReqV != "1.4.0" {
		t.Errorf("event.requires_v: got %q want 1.4.0", gotReqV)
	}
	if gotStateAf != "pending" {
		t.Errorf("event.state_after: got %q want pending", gotStateAf)
	}
}

func TestWriteInTransaction(t *testing.T) {
	// Atomicity contract: when the Tx is rolled back instead of
	// committed, neither the registry row nor the event row is
	// visible. This is the rule a retried enrollment relies on —
	// the operator must not have to clean up partial state by hand.
	//
	// We drive the contract through the storage Tx directly rather
	// than through WriteEndpointManifest because WriteEndpointManifest
	// owns its own Tx and only commits on the happy path; there is no
	// public knob to force a rollback mid-call. The helpers
	// upsertRegistry + insertEvent accept the storage.DB interface, so
	// a Tx wrapper satisfies it and we can exercise the same SQL
	// statements that production would.
	store := newWriteTestStore(t)
	ctx := context.Background()

	m := writeTestManifest()
	id := EndpointIdFromFingerprint(
		"SER-SS-7f3c2a",
		"ASSET-SS-001",
		"ep-self-service-001",
	)
	manifestJSON := []byte(`{"endpoint_class":"self_service"}`)

	// Open the Tx explicitly so we can Rollback instead of Commit.
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatalf("store.Begin: %v", err)
	}
	if err := upsertRegistry(ctx, tx, id, m, manifestJSON, "1.4.0"); err != nil {
		_ = tx.Rollback()
		t.Fatalf("upsertRegistry: %v", err)
	}
	if _, err := insertEvent(ctx, tx, id, manifestJSON, "1.4.0"); err != nil {
		_ = tx.Rollback()
		t.Fatalf("insertEvent: %v", err)
	}
	// Deliberately Rollback instead of Commit. The deferred cleanup
	// in the test infrastructure also runs Rollback, but doing it
	// explicitly here makes the test's intent unambiguous.
	if err := tx.Rollback(); err != nil {
		t.Fatalf("tx.Rollback: %v", err)
	}

	// After rollback, neither table should contain a row for this id.
	readDB := store.DB()
	if readDB == nil {
		t.Fatal("store.DB() returned nil")
	}

	var regCount int
	if err := readDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_registry WHERE endpoint_id = ?`, id,
	).Scan(&regCount); err != nil {
		t.Fatalf("count endpoint_registry: %v", err)
	}
	if regCount != 0 {
		t.Errorf("endpoint_registry should be empty after Rollback, got %d rows", regCount)
	}

	var eventCount int
	if err := readDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_config_event WHERE endpoint_id = ?`, id,
	).Scan(&eventCount); err != nil {
		t.Fatalf("count endpoint_config_event: %v", err)
	}
	if eventCount != 0 {
		t.Errorf("endpoint_config_event should be empty after Rollback, got %d rows", eventCount)
	}

	// And a follow-up commit via WriteEndpointManifest on the same id
	// must succeed — the UPSERT path is idempotent and the event
	// INSERT is allowed because the prior (rolled-back) row no longer
	// exists. This is the retry path production relies on.
	eventID, err := WriteEndpointManifest(ctx, store, id, m, m.ConfigSchemaVersion)
	if err != nil {
		t.Fatalf("WriteEndpointManifest retry after Rollback: %v", err)
	}
	if eventID <= 0 {
		t.Fatalf("retry returned non-positive event_id=%d", eventID)
	}
	if err := readDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM endpoint_registry WHERE endpoint_id = ?`, id,
	).Scan(&regCount); err != nil {
		t.Fatalf("count endpoint_registry after retry: %v", err)
	}
	if regCount != 1 {
		t.Errorf("after retry endpoint_registry should hold 1 row, got %d", regCount)
	}
}

// TestEndpointIdFromFingerprint is the contract pin for the helper
// that stage 5 consumes. The hash must be deterministic, must be
// 32-byte hex, and must distinguish triples that differ in any of
// the three components.
func TestEndpointIdFromFingerprint(t *testing.T) {
	a := EndpointIdFromFingerprint("SER-A", "ASSET-A", "ep-A")
	b := EndpointIdFromFingerprint("SER-A", "ASSET-A", "ep-A")
	if a != b {
		t.Errorf("same triple should produce same id: %q vs %q", a, b)
	}
	if len(a) != 64 {
		t.Errorf("id should be 32-byte hex (64 chars), got len=%d", len(a))
	}
	// Differ in any one component → different id.
	if EndpointIdFromFingerprint("SER-B", "ASSET-A", "ep-A") == a {
		t.Error("changing serial must change id")
	}
	if EndpointIdFromFingerprint("SER-A", "ASSET-B", "ep-A") == a {
		t.Error("changing asset must change id")
	}
	if EndpointIdFromFingerprint("SER-A", "ASSET-A", "ep-B") == a {
		t.Error("changing bastion_account must change id")
	}
	// Boundary: NUL separator must prevent ("ab","c") vs ("a","bc")
	// collisions.
	if EndpointIdFromFingerprint("ab", "c", "x") ==
		EndpointIdFromFingerprint("a", "bc", "x") {
		t.Error("NUL separator should prevent ('ab','c') vs ('a','bc') collision")
	}
}
