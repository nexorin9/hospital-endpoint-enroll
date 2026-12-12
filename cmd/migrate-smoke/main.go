// Command migrate-smoke is a tiny CLI that proves the storage package's
// migration + WAL configuration actually work end-to-end. It is invoked
// from the Makefile (`make run`) and from CI to give a one-line answer to
// "does the storage layer boot?".
//
// Steps it performs (mirrors Task 3 steps 5 + 6):
//
//  1. Open DB at $DB_PATH (defaults to /tmp/hospital-endpoint-enroll-smoke.db)
//  2. Run Migrate; report row count of endpoint_registry
//  3. Run Migrate a second time; assert idempotency (no extra rows, hash stable)
//  4. WAL concurrency probe: 5 reader goroutines + 1 writer goroutine, count
//     SQLITE_BUSY errors. Expected: 0.
//
// Exit code: 0 on success, 1 on any failure (with a single-line reason on
// stderr). Stdout is structured for log-shipping — see format below.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "migrate-smoke: FAIL: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Resolve a writable DB_PATH. If the env var is unset or empty we
	// pick a deterministic scratch path and MkdirAll its parent — never
	// in $CWD, never in /tmp without first-class justification.
	if os.Getenv("DB_PATH") == "" {
		scratch := filepath.Join(os.TempDir(), "hospital-endpoint-enroll-smoke")
		if err := os.MkdirAll(scratch, 0o755); err != nil {
			return fmt.Errorf("mkdir scratch: %w", err)
		}
		_ = os.Setenv("DB_PATH", filepath.Join(scratch, "smoke.db"))
	}

	slog.Info("migrate-smoke: start",
		slog.String("db_path", os.Getenv("DB_PATH")),
	)

	// --- pass 1: open + migrate + count -------------------------------------
	db, err := storage.Open(ctx)
	if err != nil {
		return fmt.Errorf("open: %w", err)
	}
	defer db.Close()

	if err := storage.Migrate(ctx, db); err != nil {
		return fmt.Errorf("migrate (1st): %w", err)
	}

	rows, err := countRows(ctx, db, "endpoint_registry")
	if err != nil {
		return fmt.Errorf("count after 1st migrate: %w", err)
	}
	if rows != 0 {
		return fmt.Errorf("endpoint_registry should be empty after 1st migrate, got %d", rows)
	}
	fmt.Printf("migrate ok, rows=%d\n", rows)
	hashAfterFirst := storage.HashOf()
	slog.Info("migrate-smoke: first pass complete", slog.Int("rows", rows))

	// --- pass 2: idempotency ----------------------------------------------
	if err := storage.Migrate(ctx, db); err != nil {
		return fmt.Errorf("migrate (2nd): %w", err)
	}
	rows2, err := countRows(ctx, db, "endpoint_registry")
	if err != nil {
		return fmt.Errorf("count after 2nd migrate: %w", err)
	}
	if rows2 != rows {
		return fmt.Errorf("idempotency violated: rows changed %d -> %d", rows, rows2)
	}
	if storage.HashOf() != hashAfterFirst {
		return fmt.Errorf("hash drift between runs: %s -> %s", hashAfterFirst, storage.HashOf())
	}
	fmt.Println("migrate ok, idempotent")

	// --- pass 3: WAL concurrency probe ------------------------------------
	// Insert a sentinel row so the writer actually has work to do under
	// contention. This is the only place migrate-smoke mutates the DB; in
	// production a doctor subcommand or e2e shell would do this instead.
	if err := seedSentinel(ctx, db); err != nil {
		return fmt.Errorf("seed sentinel: %w", err)
	}

	busyCount, err := probeWAL(ctx, db, 5, 200)
	if err != nil {
		return fmt.Errorf("wal probe: %w", err)
	}
	if busyCount > 0 {
		return fmt.Errorf("WAL probe observed %d SQLITE_BUSY errors", busyCount)
	}
	fmt.Printf("migrate ok, wal probe clean (5 readers + 1 writer, busy=%d)\n", busyCount)

	slog.Info("migrate-smoke: all checks passed")
	return nil
}

func countRows(ctx context.Context, db *sql.DB, table string) (int, error) {
	// table name is hard-coded by caller; never accept user input here.
	row := db.QueryRowContext(ctx, "SELECT count(*) FROM "+table)
	var n int
	if err := row.Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

func seedSentinel(ctx context.Context, db *sql.DB) error {
	// The schema permits exactly one sentinel because endpoint_id is PK.
	// Use INSERT OR IGNORE so re-running the smoke (e.g. against the same
	// scratch file) is also a no-op.
	_, err := db.ExecContext(ctx, `
		INSERT OR IGNORE INTO endpoint_registry
			(endpoint_id, serial_no, asset_no, endpoint_class, manifest_json,
			 endpoint_config_version, config_schema_version, current_state,
			 bastion_account, bastion_ref, mdm_ref)
		VALUES
			('smoke-sentinel', 'SN-SMOKE', 'AST-SMOKE', 'self_service',
			 '{"smoke":true}', 1, '1.0.0', 'pending',
			 'h:smoke', 'bastion://smoke', 'mdm://smoke')`,
	)
	return err
}

// probeWAL spawns `readers` concurrent SELECT goroutines + 1 writer
// goroutine and returns the number of SQLITE_BUSY errors observed.
// Each reader takes `iters` SELECTs; the writer takes `iters` INSERTs
// (sentinel will collide; we use the heartbeat_log table to give the
// writer real write work without PK conflicts).
func probeWAL(ctx context.Context, db *sql.DB, readers, iters int) (int, error) {
	var (
		wg       sync.WaitGroup
		busy     atomic.Int64
		errOnce  atomic.Value // string
	)

	recordErr := func(msg string) {
		// First error wins; we don't want a flood of redundant reasons.
		errOnce.CompareAndSwap(nil, msg)
	}

	// Writers
	for w := 0; w < 1; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				if ctx.Err() != nil {
					return
				}
				_, err := db.ExecContext(ctx,
					`INSERT INTO heartbeat_log(endpoint_id, rtt_ms, bastion_status)
					 VALUES (?, ?, 'reachable')`,
					"smoke-sentinel", int64(i),
				)
				if err != nil {
					if isBusy(err) {
						busy.Add(1)
						continue
					}
					recordErr(fmt.Sprintf("writer: %v", err))
					return
				}
			}
		}()
	}

	// Readers
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				if ctx.Err() != nil {
					return
				}
				rows, err := db.QueryContext(ctx,
					`SELECT count(*) FROM endpoint_registry`)
				if err != nil {
					if isBusy(err) {
						busy.Add(1)
						continue
					}
					recordErr(fmt.Sprintf("reader %d: %v", id, err))
					return
				}
				var n int
				if rows.Next() {
					_ = rows.Scan(&n)
				}
				rows.Close()
			}
		}(r)
	}

	wg.Wait()

	if v := errOnce.Load(); v != nil {
		return int(busy.Load()), errors.New(v.(string))
	}
	return int(busy.Load()), nil
}

func isBusy(err error) bool {
	if err == nil {
		return false
	}
	// modernc.org/sqlite returns errors whose .Error() includes "database is locked"
	// or "SQLITE_BUSY" depending on code path. Match on either substring to be
	// driver-agnostic.
	s := err.Error()
	if s == "" {
		return false
	}
	// Use strconv-friendly but allocation-light check.
	if len(s) >= 7 && (s[:7] == "SQLITE_B" || contains(s, "database is locked")) {
		return true
	}
	return false
}

func contains(s, sub string) bool {
	// tiny helper to avoid pulling in strings just for this check
	if len(sub) == 0 {
		return true
	}
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

// silence unused
var _ = strconv.Itoa
