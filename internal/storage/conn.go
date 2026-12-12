// Package storage owns SQLite migrations, connection, and small helpers.
//
// Why modernc.org/sqlite: a pure-Go driver (no CGO) keeps the build portable
// across Linux/macOS/Windows hosts without a C toolchain. The trade-off is a
// slightly larger binary and a tiny CPU cost on hot-path queries — both
// acceptable for this control-plane service (low QPS, append-heavy).
package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	// Pure-Go SQLite driver; registers itself as "sqlite" in database/sql.
	_ "modernc.org/sqlite"
)

// ErrDBPathMissing is returned by Open when the DB_PATH env var is unset or
// empty. We fail-fast instead of falling back to a default — config drift on
// the database file is one of the easiest ways to corrupt history.
var ErrDBPathMissing = errors.New("storage: DB_PATH environment variable is required")

// ErrDBPathUnwritable is returned when DB_PATH points to a path the process
// cannot create or open read-write. Includes the offending path so an
// operator can diagnose without re-running with strace.
type ErrDBPathUnwritable struct {
	Path string
	Err  error
}

func (e *ErrDBPathUnwritable) Error() string {
	return fmt.Sprintf("storage: DB_PATH %q is not writable: %v", e.Path, e.Err)
}

func (e *ErrDBPathUnwritable) Unwrap() error { return e.Err }

// Open returns a *sql.DB pointed at DB_PATH, with WAL mode + busy timeout
// configured. It does NOT run migrations — call Migrate separately so the
// migration step is observable and idempotent at startup.
//
// Concurrency model:
//
//	PRAGMA journal_mode=WAL          → many readers + one writer concurrently
//	PRAGMA busy_timeout=5000          → wait up to 5s on SQLITE_BUSY instead of
//	                                    failing fast under contention
//	db.SetMaxOpenConns(1)            → serialize writers through a single
//	                                    handle; readers may still pool behind it
//
// SetMaxOpenConns(1) is intentional: this app is dominated by short append
// transactions, and a single write handle gives us deterministic ordering
// of endpoint_registry writes relative to endpoint_config_event writes
// inside a Tx. If we ever need horizontal write scaling, swap to a sharded
// path — not a wider pool — to preserve event ordering.
func Open(ctx context.Context) (*sql.DB, error) {
	path := os.Getenv("DB_PATH")
	if path == "" {
		return nil, ErrDBPathMissing
	}

	// Make sure parent directory exists. SQLite happily creates the .db file
	// itself, but it will refuse if the parent dir is missing — and we want
	// this to "just work" in Docker / k8s where the volume is mounted empty.
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, &ErrDBPathUnwritable{Path: path, Err: err}
		}
	}

	// DSN flags:
	//   _pragma=busy_timeout(5000)   → per-connection busy wait
	//   _pragma=journal_mode(WAL)     → set WAL via driver DSN (also set below
	//                                   for redundancy on platforms that ignore DSN pragmas)
	//   _pragma=synchronous(NORMAL)   → safe with WAL, much faster than FULL
	//   _pragma=foreign_keys(ON)      → enforce REFERENCES in endpoint_config_event
	dsn := fmt.Sprintf(
		"file:%s?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(ON)",
		path,
	)

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("storage: sql.Open: %w", err)
	}

	// Single-writer model: explicitly serialize writes.
	db.SetMaxOpenConns(1)
	// Readers are common (panel, history listing). Give them headroom but
	// don't outnumber writers 1000:1 — that's just memory bloat.
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0) // long-lived; pure-Go driver handles reconnects

	// Belt-and-suspenders PRAGMAs. Setting them on every pooled connection
	// matters: PRAGMA values are per-connection, and modernc's DSN is applied
	// only at Open() time. Future readers via SetMaxOpenConns > 1 would
	// otherwise inherit no pragmas.
	pragmas := []string{
		"PRAGMA journal_mode = WAL",
		"PRAGMA busy_timeout = 5000",
		"PRAGMA synchronous = NORMAL",
		"PRAGMA foreign_keys = ON",
	}
	for _, p := range pragmas {
		if _, err := db.ExecContext(ctx, p); err != nil {
			db.Close()
			return nil, fmt.Errorf("storage: %s: %w", p, err)
		}
	}

	// Ping with the configured context — if DB_PATH is unreadable the open
	// above may have succeeded but the first I/O fails. We don't want that
	// discovered at first query time.
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		db.Close()
		return nil, &ErrDBPathUnwritable{Path: path, Err: err}
	}

	return db, nil
}
