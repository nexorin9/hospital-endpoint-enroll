// Package api — handlers_history.go
//
// ListHistory streams the audit chain for a single endpoint as
// line-oriented YAML, newest event first. The format is intentionally
// text/YAML (Content-Type: application/x-yaml) — not JSON — so an
// operator can pipe the response straight into `diff` / `grep` /
// `less` during incident response:
//
//	curl -s .../api/v1/endpoints/abc.../history.yaml | less
//	curl -s .../api/v1/endpoints/abc.../history.yaml | grep -A2 disabled
//
// Each event in the chain is one YAML document separated by `---`.
// The fields are stable and match spec §3.2:
//
//	event_id, prev_yaml, next_yaml, operator, requires_v,
//	ack_at, applied_at, state_after
//
// We do NOT emit endpoint_id (it is in the URL) and we do NOT emit
// time.Time in RFC3339Nano for null values — we emit the literal
// string `null` so YAML parsers can round-trip the absence without
// confusion. The whole stream is one Write call so a client that
// cancels mid-read sees a clean EOF rather than a half-written
// document.
package api

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/configevent"
)

// DefaultHistoryLimit caps the streamed event count. Operators usually
// only want the last dozen or so during a live incident; the
// repository keeps the full chain and the spec leaves the door open
// for a future "give me the full chain" endpoint with pagination.
const DefaultHistoryLimit = 50

// MaxHistoryLimit is the hard cap. Larger values trigger 400 so a
// pathological client cannot drag the whole audit log into memory.
const MaxHistoryLimit = 1000

// NewListHistoryHandler streams a YAML view of the audit chain. It
// takes a configevent.HistoryStore (satisfied by *sql.DB, *sql.Tx).
func NewListHistoryHandler(store configevent.HistoryStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed")
			return
		}
		endpointID := strings.TrimSpace(chi.URLParam(r, "id"))
		if endpointID == "" {
			writeJSONError(w, http.StatusBadRequest, "endpoint_id_required")
			return
		}
		limit := DefaultHistoryLimit
		if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n <= 0 {
				writeJSONError(w, http.StatusBadRequest, "invalid_limit")
				return
			}
			if n > MaxHistoryLimit {
				writeJSONError(w, http.StatusBadRequest, "limit_too_large")
				return
			}
			limit = n
		}
		events, err := configevent.ListByEndpoint(r.Context(), store, endpointID, limit)
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, "history_query_failed")
			return
		}
		w.Header().Set("Content-Type", "application/x-yaml; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		// Empty chain is a valid response: 200 with an empty body. The
		// document-start marker is omitted so a parser does not see a
		// stray "---" with nothing after it.
		if len(events) == 0 {
			return
		}
		var b strings.Builder
		for i, evt := range events {
			if i > 0 {
				b.WriteString("---\n")
			}
			b.WriteString(renderEventYAML(evt))
		}
		_, _ = w.Write([]byte(b.String()))
	}
}

// renderEventYAML returns a single YAML document for one event. We
// hand-roll the YAML so the field order is stable and predictable —
// using encoding/json + a json-to-yaml shim would be cute but would
// not give us the same output for every Go version.
func renderEventYAML(evt configevent.EndpointConfigEvent) string {
	var b strings.Builder
	if evt.EventID != nil {
		fmt.Fprintf(&b, "event_id: %d\n", *evt.EventID)
	}
	if evt.PrevYAML != nil {
		b.WriteString("prev_yaml: |\n")
		for _, ln := range strings.Split(*evt.PrevYAML, "\n") {
			fmt.Fprintf(&b, "  %s\n", ln)
		}
	} else {
		b.WriteString("prev_yaml: null\n")
	}
	b.WriteString("next_yaml: |\n")
	for _, ln := range strings.Split(evt.NextYAML, "\n") {
		fmt.Fprintf(&b, "  %s\n", ln)
	}
	b.WriteString("operator: " + yamlQuote(evt.Operator) + "\n")
	b.WriteString("requires_v: " + yamlQuote(evt.RequiresV) + "\n")
	b.WriteString("ack_at: " + renderTimePtr(evt.AckAt) + "\n")
	b.WriteString("applied_at: " + renderTimePtr(evt.AppliedAt) + "\n")
	b.WriteString("state_after: " + yamlQuote(evt.StateAfter) + "\n")
	return b.String()
}

// renderTimePtr writes a time in RFC3339Nano, or the literal "null"
// for a nil pointer.
func renderTimePtr(t *time.Time) string {
	if t == nil {
		return "null"
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// yamlQuote wraps s in double quotes if it contains characters that
// would otherwise be ambiguous (colon, hash, leading space, etc.). It
// is a deliberately minimal subset of YAML 1.2 quoting — the strings
// we emit (operator ids, state names, version numbers) never contain
// quotes or backslashes in practice, but we err on the safe side.
func yamlQuote(s string) string {
	needs := false
	for _, r := range s {
		if r == ':' || r == '#' || r == '"' || r == '\\' || r == '\n' || r == '\t' {
			needs = true
			break
		}
	}
	if !needs && !strings.HasPrefix(s, " ") && !strings.HasPrefix(s, "-") {
		return s
	}
	// Wrap in double quotes; escape backslashes and quotes only.
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`)
	return `"` + r.Replace(s) + `"`
}
