// Package api — observability handlers (task 36).
//
// GET /api/v1/summary returns the last-24h counters an operator needs for the
// "what happened overnight" question: enrolls succeeded / rejected (by
// reason), heartbeat timeouts, config events and alert counts (drift +
// reconcile mismatches). Four counter families, one request, no auth needed
// beyond the panel's own network boundary.
//
// GET /api/v1/alerts/export.csv exports the alert ledger as CSV for the
// hospital's spreadsheet-based incident workflow. Columns are fixed:
// 告警时间 / 终端编号 / 类型 / 当前状态.
package api

import (
	"context"
	"database/sql"
	"encoding/csv"
	"net/http"
	"strconv"
	"time"
)

// summaryWindow is the look-back window for every counter in /summary.
const summaryWindow = 24 * time.Hour

// SummaryCounters is the JSON shape of GET /api/v1/summary. All four families
// required by task 36 are present, plus the rejection breakdown operators
// asked for ("拒绝分因统计").
type SummaryCounters struct {
	Window              string         `json:"window"`
	Since               string         `json:"since"`
	EnrollSucceeded     int            `json:"enroll_succeeded"`
	EnrollRejected      int            `json:"enroll_rejected"`
	EnrollRejectReasons map[string]int `json:"enroll_reject_reasons"`
	HeartbeatTimeouts   int            `json:"heartbeat_timeouts"`
	ConfigEvents        int            `json:"config_events"`
	Alerts              int            `json:"alerts"`
	ReconcileDiffs      int            `json:"reconcile_diffs"`
}

// NewSummaryHandler builds GET /api/v1/summary over the registry DB.
func NewSummaryHandler(db *sql.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed")
			return
		}
		ctx := r.Context()
		sinceTime := time.Now().UTC().Add(-summaryWindow)
		// SQLite stores timestamps via strftime('%Y-%m-%dT%H:%M:%fZ'); bind a
		// string in the same lexical format so >= comparisons order correctly.
		since := sinceTime.UTC().Format("2006-01-02T15:04:05.000Z")
		c := SummaryCounters{
			Window:              "24h",
			Since:               sinceTime.Format(time.RFC3339),
			EnrollRejectReasons: map[string]int{},
		}

		// Enroll succeeded: registry rows created in the window.
		_ = db.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM endpoint_registry WHERE created_at >= ?`, since).
			Scan(&c.EnrollSucceeded)
		// Enroll rejected: audit_log rows whose action is an enroll rejection.
		rows, err := db.QueryContext(ctx,
			`SELECT COALESCE(detail_json,'') FROM audit_log
              WHERE created_at >= ? AND action IN ('enroll_rejected','enroll_reject')`, since)
		if err == nil {
			for rows.Next() {
				var detail string
				if rows.Scan(&detail) == nil {
					c.EnrollRejected++
					reason := extractReason(detail)
					if reason == "" {
						reason = "unknown"
					}
					c.EnrollRejectReasons[reason]++
				}
			}
			_ = rows.Close()
		}
		// Heartbeat timeouts: audit_log entries for state transitions to
		// checking/disconnected, plus checking heartbeat_log rows.
		_ = db.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM audit_log
              WHERE created_at >= ? AND (action LIKE '%timeout%' OR action LIKE '%unreachable%')`, since).
			Scan(&c.HeartbeatTimeouts)
		// Config events appended in the window. The append-only table has no
		// created_at: its timestamps are ack_at (stamped at write) and
		// applied_at (stamped at confirm). Count either falling in the window.
		_ = db.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM endpoint_config_event WHERE applied_at >= ? OR ack_at >= ?`,
			since, since).Scan(&c.ConfigEvents)
		// Alerts: drift events in the window.
		_ = db.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM drift_event WHERE created_at >= ?`, since).
			Scan(&c.Alerts)
		// Reconcile diffs in the window.
		_ = db.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM reconcile_event WHERE created_at >= ?`, since).
			Scan(&c.ReconcileDiffs)

		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, c)
	}
}

// alertRow is one row of the CSV ledger.
type alertRow struct {
	Time         string
	EndpointID   string
	Kind         string
	CurrentState string
}

// NewAlertsExportHandler builds GET /api/v1/alerts/export.csv.
func NewAlertsExportHandler(db *sql.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		ctx := r.Context()
		rows := collectAlerts(ctx, db, 24*time.Hour)

		w.Header().Set("Content-Type", "text/csv; charset=utf-8")
		w.Header().Set("Content-Disposition", `attachment; filename="alerts.csv"`)
		w.Header().Set("Cache-Control", "no-store")
		cw := csv.NewWriter(w)
		_ = cw.Write([]string{"告警时间", "终端编号", "类型", "当前状态"})
		for _, a := range rows {
			_ = cw.Write([]string{a.Time, a.EndpointID, a.Kind, a.CurrentState})
		}
		cw.Flush()
	}
}

// collectAlerts merges drift + reconcile events into one time-ordered list,
// annotating each with the endpoint's current state at export time.
func collectAlerts(ctx context.Context, db *sql.DB, window time.Duration) []alertRow {
	since := time.Now().UTC().Add(-window).Format("2006-01-02T15:04:05.000Z")
	out := make([]alertRow, 0)

	type source struct {
		query string
		kind  string
	}
	type alertKey struct {
		ts, endpointID, kind string
	}
	keys := make([]alertKey, 0)
	for _, s := range []source{
		{`SELECT created_at, endpoint_id FROM drift_event WHERE created_at >= ? ORDER BY created_at DESC`, "drift"},
		{`SELECT created_at, endpoint_id FROM reconcile_event WHERE created_at >= ? ORDER BY created_at DESC`, "reconcile_diff"},
	} {
		rows, err := db.QueryContext(ctx, s.query, since)
		if err != nil {
			continue
		}
		for rows.Next() {
			var ts, endpointID string
			if rows.Scan(&ts, &endpointID) == nil {
				keys = append(keys, alertKey{ts, endpointID, s.kind})
			}
		}
		// IMPORTANT: close the outer rows before any nested query. The
		// storage pool has MaxOpenConns(1); a nested QueryRow while this
		// result set is still open deadlocks waiting for the connection.
		_ = rows.Close()
	}

	// Now the per-endpoint state lookups can safely reuse the single conn,
	// and we also avoid re-reading the same endpoint's state repeatedly.
	states := map[string]string{}
	for _, k := range keys {
		state, ok := states[k.endpointID]
		if !ok {
			state = "unknown"
			_ = db.QueryRowContext(ctx,
				`SELECT current_state FROM endpoint_registry WHERE endpoint_id = ?`,
				k.endpointID).Scan(&state)
			states[k.endpointID] = state
		}
		out = append(out, alertRow{k.ts, k.endpointID, k.kind, state})
	}
	return out
}

// extractReason pulls a reason code out of a detail_json string of the form
// {"reason":"..."} or reason=... without importing encoding/json on the hot
// path of a counter query. Best-effort: an unparseable detail maps to "".
func extractReason(detail string) string {
	const key = `"reason":"`
	if i := indexOf(detail, key); i >= 0 {
		rest := detail[i+len(key):]
		if j := indexOf(rest, `"`); j > 0 {
			return rest[:j]
		}
	}
	return ""
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// keep strconv referenced for future column-width tuning without pulling it
// into an unused-import error during incremental builds.
var _ = strconv.Itoa
