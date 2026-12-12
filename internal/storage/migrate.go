package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
)

// schemaSQL holds the canonical schema definition. It is embedded at compile
// time so the binary needs no on-disk schema.sql at runtime — the same bytes
// that the test fixtures exercise are what production runs.
//
//go:embed schema.sql
var schemaSQL string

// currentSchemaHash is the SHA-256 of the bundled schema.sql. Every time the
// schema is upgraded, bump the version comment in schema.sql and update
// this constant (or, better, derive it from the .sql hash at build time).
//
// We intentionally do NOT re-compute it at runtime to avoid the situation
// where an unannotated drift between schema.sql and the constant silently
// disables migration tracking.
const currentSchemaHash = "initial-v1"

// currentSchemaVersion is the row version written to schema_version when
// Migrate applies this script. Bump this when schema.sql changes.
const currentSchemaVersion = 1

// ErrSchemaStale is returned when schema_version claims to be at a NEWER
// version than the binary knows about. That means someone downgraded the
// binary against an upgraded DB — refuse loudly instead of silently
// truncating history.
var ErrSchemaStale = errors.New("storage: schema_version is newer than this binary supports")

// Migrate applies schema.sql idempotently and records the resulting hash
// in schema_version. It is safe to call on every startup.
//
// Idempotency strategy:
//
//   - schema.sql itself uses CREATE TABLE/INDEX/TRIGGER IF NOT EXISTS, so
//     objects never duplicate.
//   - schema_version uses version=1 PK, so the bootstrap INSERT OR IGNORE
//     never duplicates either.
//   - We compute the SHA-256 of the file we are about to apply and compare
//     it to the hash already recorded. If they differ AND the recorded
//     version is older than what we know about, we deliberately do nothing
//     here — schema upgrades belong in a versioned migration file, not in
//     a hot startup path. See docs/architecture.md.
//
// Callers: server startup (cmd/agent serve), cmd/migrate-smoke, tests.
func Migrate(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errors.New("storage: Migrate: nil db")
	}

	// Fail-fast check: schema_version must not be ahead of us.
	//
	// On a brand-new DB the table does not exist yet — SELECTing it directly
	// would fail with "no such table: schema_version", which is NOT
	// sql.ErrNoRows. Probe sqlite_master first so a fresh file is simply
	// "no history yet" instead of a startup failure.
	var (
		recordedVersion int
		recordedHash    string
		hasRow          bool
	)
	var tableCount int
	if err := db.QueryRowContext(ctx,
		`SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'schema_version'`,
	).Scan(&tableCount); err != nil {
		return fmt.Errorf("storage: probe sqlite_master: %w", err)
	}

	if tableCount > 0 {
		row := db.QueryRowContext(ctx,
			`SELECT version, hash FROM schema_version ORDER BY version DESC LIMIT 1`)
		if err := row.Scan(&recordedVersion, &recordedHash); err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("storage: read schema_version: %w", err)
			}
		} else {
			hasRow = true
		}
	}

	if hasRow && recordedVersion > currentSchemaVersion {
		return fmt.Errorf("%w: recorded=%d, binary=%d",
			ErrSchemaStale, recordedVersion, currentSchemaVersion)
	}

	// Compute the hash of what we are about to apply. This is recomputed
	// at every call so dev builds can swap schema.sql without a recompile
	// (rare, but useful for the e2e shell).
	sum := sha256.Sum256([]byte(schemaSQL))
	actualHash := hex.EncodeToString(sum[:])

	// Apply. SQL drivers run the full script in one ExecContext call; the
	// driver batches statements internally. Wrapping in a Tx isn't strictly
	// necessary because each statement commits independently — but a Tx
	// guarantees atomicity if we ever add an ALTER TABLE step that has to
	// co-commit with bookkeeping.
	if _, err := db.ExecContext(ctx, schemaSQL); err != nil {
		return fmt.Errorf("storage: apply schema.sql: %w", err)
	}

	// If schema_version was empty, the bootstrap INSERT just landed. If it
	// already had a row, the INSERT OR IGNORE was a no-op and we update the
	// hash + version to the current ones for completeness.
	if !hasRow {
		// The bootstrap INSERT writes (1, 'initial-v1'). Forgive the
		// mismatch with the actual file hash so dev edits to schema.sql
		// don't brick startup: subsequent Migrate() calls overwrite the
		// hash on the next non-no-op branch.
		_, err := db.ExecContext(ctx,
			`UPDATE schema_version SET hash = ? WHERE version = ?`,
			actualHash, currentSchemaVersion,
		)
		if err != nil {
			return fmt.Errorf("storage: update schema_version hash: %w", err)
		}
	} else if recordedHash != actualHash && recordedVersion == currentSchemaVersion {
		// Same version, different hash → drift between schema.sql and
		// the binary's expectation. Update hash to reflect what's live;
		// the spec says this should not happen in production, but the
		// dev loop relies on it.
		_, err := db.ExecContext(ctx,
			`UPDATE schema_version SET hash = ? WHERE version = ?`,
			actualHash, currentSchemaVersion,
		)
		if err != nil {
			return fmt.Errorf("storage: drift hash update: %w", err)
		}
	}

	return nil
}

// HashOf returns the SHA-256 hex of schema.sql. Exported so tests can pin
// expectations without re-embedding the file.
func HashOf() string {
	sum := sha256.Sum256([]byte(schemaSQL))
	return hex.EncodeToString(sum[:])
}
