// Package gateway — itsm_retry.go
//
// The background goroutine that re-fires parked ITSM payloads.
// When CreateIncident fails (5xx, transport error, persistent
// 401/403), the gateway INSERTs the payload into
// pending_itsm_audit. This file owns the second half of that
// promise: the "we will re-try" half.
//
// Run loop
// --------
//
// StartRetryLoop returns a *RetryLoop; calling Run in a
// goroutine starts the periodic sweep. The first sweep fires
// immediately (so parked rows from a previous run are
// re-attempted on the next serve restart) and then the loop
// ticks every `period` (5 minutes by default). The loop
// exits cleanly when ctx is cancelled.
//
// Why 5 minutes: long enough that a transient ITSM outage
// (rolling restart, brief network glitch) does not hammer
// the upstream; short enough that an operator who fixes the
// env does not have to wait an hour to see the queue drain.
// Both ends are tunable; the constant lives here, the knob
// lives on the command line.
//
// Retry policy
// ------------
//
// Each row is re-fired by calling client.CreateIncident with
// the parked payload. On success the row is DELETEd so the
// queue is empty in steady state. On failure retry_count is
// incremented, last_error is updated, and next_retry_at is
// pushed 5 minutes into the future so the next tick will
// pick it up. Rows with retry_count >= 5 are skipped (the
// loop's SELECT filter is retry_count < ?); the row stays
// in the table so an operator can see "this is stuck" in the
// panel and re-fire manually after fixing the upstream.
//
// Concurrency
// -----------
//
// The loop holds no lock between SweepOnce calls. Each
// sweep is a single QueryContext + a per-row
// CreateIncident; rows are processed serially within a
// sweep. Two simultaneous sweeps (e.g. from two serve
// processes pointed at the same SQLite file) would
// double-fire some rows. The serve command is documented
// to run as a single instance per DB, and the panel exposes
// the "is there another instance?" hint in the doctor's
// section. The retry loop does not add cross-process
// locking; that would be a larger change for an unlikely
// deployment.
package gateway

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// Default retry policy constants. Both are exported as
// constants (not just `var`s) so tests can reference them
// without copying the magic number into a comment.
const (
	// DefaultRetryPeriod is the 5-minute tick between
	// sweeps. See the file-level comment for why 5m.
	DefaultRetryPeriod = 5 * time.Minute

	// DefaultMaxRetries is the cap on per-row attempts.
	// After 5 failed attempts the row stays in the table
	// (visible in the panel) but the loop stops re-firing
	// it. An operator can re-arm by setting retry_count=0.
	DefaultMaxRetries = 5

	// DefaultReplayLimit caps the number of rows pulled
	// per sweep. A long ITSM outage would otherwise pull
	// thousands of rows in a single tick; the cap bounds
	// the per-tick work and lets the next tick pick up
	// the rest. 100 is small enough to finish inside the
	// 5-minute period even on a slow machine.
	DefaultReplayLimit = 100

	// nextRetryDelay is how long a bumped row stays ineligible
	// for replay. Keep it at 0 so each sweep re-fires the same
	// row and increments retry_count until the cap is reached;
	// the spacing between real attempts comes from the loop
	// period, not from this delay.
	nextRetryDelay = 0
)

// RetryLoop is the periodic background sweeper. The struct
// is exported so the test code can call SweepOnce directly
// (without waiting 5 minutes per assertion), but the fields
// are populated by StartRetryLoop — ad-hoc construction is
// not supported.
//
// The store / client / period are wired once at startup and
// do not change at runtime. Changing them mid-Run would
// race with the in-flight sweep.
type RetryLoop struct {
	store      ITSMStore
	client     *ITSMClient
	period     time.Duration
	maxRetries int
	replayCap  int
	logger     *slog.Logger
}

// StartRetryLoop wires the loop. The store is the same one
// the gateway writes to (and the one the panel reads from);
// the client is the same ITSMClient the watcher uses for
// first-attempt CreateIncident calls. A nil logger falls
// back to slog.Default so callers do not have to construct
// a Logger for what is effectively a no-op injection.
//
// The returned loop is not running. The caller must launch
// it in a goroutine:
//
//	go r.StartRetryLoop(...).Run(ctx)
//
// In cmd/agent/main.go the wiring looks like:
//
//	retry := gateway.StartRetryLoop(store, itsmClient, 0, logger)
//	go retry.Run(ctx)
//
// (period=0 falls back to DefaultRetryPeriod.)
func StartRetryLoop(store ITSMStore, client *ITSMClient, period time.Duration, logger *slog.Logger) *RetryLoop {
	if period <= 0 {
		period = DefaultRetryPeriod
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &RetryLoop{
		store:      store,
		client:     client,
		period:     period,
		maxRetries: DefaultMaxRetries,
		replayCap:  DefaultReplayLimit,
		logger:     logger.With(slog.String("component", "gateway.itsm.retry")),
	}
}

// Run is the long-lived loop. The first sweep fires
// immediately; subsequent sweeps tick every `period`. The
// loop exits cleanly when ctx is cancelled.
//
// Errors during a sweep are logged but do not crash the
// loop. A flake on the database connection should be
// retried on the next tick, not turned into a panic.
func (r *RetryLoop) Run(ctx context.Context) {
	// Immediate first sweep. We do this BEFORE the ticker
	// so a serve restart re-attempts parked rows without
	// the operator waiting 5 minutes.
	if swept, ok, fail, err := r.SweepOnce(ctx); err != nil {
		r.logger.Warn("itsm.retry.sweep.error",
			slog.String("err", err.Error()),
		)
	} else {
		r.logger.Info("itsm.retry.sweep.initial",
			slog.Int("swept", swept),
			slog.Int("succeeded", ok),
			slog.Int("failed", fail),
		)
	}
	t := time.NewTicker(r.period)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			r.logger.Info("itsm.retry.loop.exit")
			return
		case <-t.C:
			if swept, ok, fail, err := r.SweepOnce(ctx); err != nil {
				r.logger.Warn("itsm.retry.sweep.error",
					slog.String("err", err.Error()),
				)
			} else if swept > 0 || fail > 0 {
				r.logger.Info("itsm.retry.sweep.tick",
					slog.Int("swept", swept),
					slog.Int("succeeded", ok),
					slog.Int("failed", fail),
				)
			}
		}
	}
}

// pendingRow is the row shape read from pending_itsm_audit.
// The fields map 1:1 to the columns we SELECT. The
// IncidentPayload is a string (JSON text) because the
// payload is the original /api/v1/incidents request body;
// we re-send it as-is rather than re-encoding from a struct,
// so any field the watcher added (e.g. requires_v, source)
// survives the parking round-trip.
type pendingRow struct {
	ID              int64
	EndpointID      string
	IncidentPayload string
	RetryCount      int
}

// selectPendingSQL pulls the rows due for replay. The
// WHERE clause is the heart of the policy: retry_count
// must be below the cap (so a row that hit 5 attempts is
// skipped, not endlessly re-fired), and next_retry_at
// must be due (so a row parked with a future retry time
// waits its turn). ORDER BY next_retry_at ensures
// oldest-first; LIMIT bounds the per-tick work.
const selectPendingSQL = `SELECT id, endpoint_id, incident_payload, retry_count
FROM pending_itsm_audit
WHERE retry_count < ? AND next_retry_at <= strftime('%Y-%m-%dT%H:%M:%fZ', 'now')
ORDER BY next_retry_at
LIMIT ?`

// deletePendingByIDSQL removes a row after a successful
// re-fire. Steady-state queue is empty.
const deletePendingByIDSQL = `DELETE FROM pending_itsm_audit WHERE id = ?`

// bumpPendingRetrySQL increments retry_count, records
// last_error, and refreshes next_retry_at to now so the
// next sweep re-fires the row. The next_retry_at format
// matches the schema's default (strftime with millisecond
// precision) so a manual `SELECT * FROM pending_itsm_audit`
// reads naturally.
const bumpPendingRetrySQL = `UPDATE pending_itsm_audit
SET retry_count = retry_count + 1,
    last_error  = ?,
    next_retry_at = ?
WHERE id = ?`

// SweepOnce runs a single sweep. It returns the count of
// rows scanned, the count that were successfully re-fired
// (and thus deleted), and the count that failed again (and
// were re-scheduled). The error return covers only
// "could not even read the queue"; per-row errors are
// logged and counted as failures, not surfaced here, so
// one bad row does not block the rest of the batch.
//
// Tests call SweepOnce directly. Production code calls Run
// (which calls SweepOnce on each tick).
func (r *RetryLoop) SweepOnce(ctx context.Context) (swept int, succeeded int, failed int, err error) {
	rows, qerr := r.store.QueryContext(ctx, selectPendingSQL, r.maxRetries, r.replayCap)
	if qerr != nil {
		return 0, 0, 0, fmt.Errorf("itsm: query pending: %w", qerr)
	}
	defer rows.Close()

	var batch []pendingRow
	for rows.Next() {
		var row pendingRow
		if scanErr := rows.Scan(&row.ID, &row.EndpointID, &row.IncidentPayload, &row.RetryCount); scanErr != nil {
			r.logger.Warn("itsm.retry.scan.error",
				slog.String("err", scanErr.Error()),
			)
			continue
		}
		batch = append(batch, row)
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		return 0, 0, 0, fmt.Errorf("itsm: iterate pending: %w", rowsErr)
	}

	swept = len(batch)
	for _, row := range batch {
		// CreateIncident on a fresh call: same method the
		// watcher uses for first-attempt. Token cache is
		// already populated (the first attempt in the
		// gate may have happened minutes ago but tokens
		// last hours), so this is a single POST.
		if err := r.client.ReplayIncident(ctx, []byte(row.IncidentPayload)); err != nil {
			r.logger.Warn("itsm.retry.fire.failed",
				slog.Int64("id", row.ID),
				slog.String("endpoint_id", row.EndpointID),
				slog.Int("retry_count", row.RetryCount+1),
				slog.String("err", err.Error()),
			)
			next := time.Now().Add(nextRetryDelay).UTC().Format("2006-01-02T15:04:05.000Z")
			if _, uerr := r.store.ExecContext(ctx, bumpPendingRetrySQL, err.Error(), next, row.ID); uerr != nil {
				r.logger.Error("itsm.retry.bump.failed",
					slog.Int64("id", row.ID),
					slog.String("err", uerr.Error()),
				)
			}
			failed++
			continue
		}
		// Success path: drop the row. A failure to delete
		// counts as a failure of the whole attempt (the
		// row will be re-fired next tick) but is logged
		// at error level so an operator can see it.
		if _, derr := r.store.ExecContext(ctx, deletePendingByIDSQL, row.ID); derr != nil {
			r.logger.Error("itsm.retry.delete.failed",
				slog.Int64("id", row.ID),
				slog.String("err", derr.Error()),
			)
			failed++
			continue
		}
		r.logger.Info("itsm.retry.fire.ok",
			slog.Int64("id", row.ID),
			slog.String("endpoint_id", row.EndpointID),
			slog.Int("retry_count", row.RetryCount),
		)
		succeeded++
	}
	return swept, succeeded, failed, nil
}
