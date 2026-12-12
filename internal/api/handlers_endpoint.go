// Package api — handlers_endpoint.go is the §3 endpoints API surface:
//   - GET  /api/v1/endpoints         list (grouped by current_state)
//   - GET  /api/v1/endpoints/{id}    detail (basic fields + manifest summary)
//   - POST /api/v1/endpoints         trigger a 5-stage enrollment
//
// All three are wired as factory functions so tests can pass in a
// memory-backed *storage.Store and an in-process *Hub without going
// through the long-running Server. The handlers do not touch the
// daemon's process-level knobs (MIN_CONFIG_VERSION, panic log) —
// those live in server.go.
//
// Design constraints (from the spec, validated by the panel's day-1
// workflow):
//
//   - ListEndpoints must not return rows in an arbitrary order. The
//     panel re-renders whenever the SSE stream announces a state
//     change, so a stable per-group order (newest first by
//     updated_at) keeps the UI from "jumping" when a re-query
//     happens during a render.
//   - GetEndpoint must not return the full manifest_json column. The
//     manifest carries the bastion account name and the device's
//     IP whitelist, neither of which the panel needs to render and
//     both of which we don't want a careless audit-log print to
//     leak into screenshot evidence. We summarise (peripheral count,
//     ip count, class) instead.
//   - EnrollEndpoint must surface the 5-step status callback to the
//     SSE Hub so an open panel can render live progress. The fn
//     argument to pipeline.Enroll is exactly the seam we need; we
//     wrap it so the Hub.Publish happens on every step.
package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/pipeline"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

// The five current_state values the state machine (T14) writes. We
// pin them here as a closed set so a typo in a SQL filter or a JSON
// key is a compile error instead of a silent missing-bucket.
const (
	StatePending      = "pending"
	StateConnected    = "connected"
	StateChecking     = "checking"
	StateDisconnected = "disconnected"
	StateDisabled     = "disabled"
)

// allStates is the closed enumeration of current_state values the
// ListEndpoints handler partitions by. Order matches the lifecycle
// (a fresh enroll is "pending"; a confirmed device is "connected").
// The list is the only one we trust when bucketing — anything else
// is bucketed under "other" so a future state we add by accident
// doesn't silently disappear from the panel.
var allStates = []string{
	StatePending,
	StateConnected,
	StateChecking,
	StateDisconnected,
	StateDisabled,
}

// EnrollRequest is the JSON body the panel POSTs to trigger a
// 5-stage enrollment. All four fields are required; missing any of
// them produces a 400 with a per-field message so the operator can
// see what the panel forgot to send. We intentionally do NOT accept
// config_schema_version from the request body — the version comes
// from the manifest the bastion host returns, not the panel, and
// letting the client pin it would defeat the spec §3.5 gate.
type EnrollRequest struct {
	SerialNo       string `json:"serial_no"`
	AssetNo        string `json:"asset_no"`
	BastionAccount string `json:"bastion_account"`
	EndpointClass  string `json:"endpoint_class"`
}

// EnrollResponse is the JSON body returned with 201 Created. The
// endpoint_id is the canonical sha256 hex the daemon will use in
// every subsequent endpoint_config_event row; the panel renders it
// in the success toast so the operator can copy it into an ITSM
// ticket without re-querying the list endpoint.
type EnrollResponse struct {
	EndpointID     string `json:"endpoint_id"`
	SerialNo       string `json:"serial_no"`
	AssetNo        string `json:"asset_no"`
	BastionAccount string `json:"bastion_account"`
	EndpointClass  string `json:"endpoint_class"`
	ConfigVersion  int64  `json:"config_version"`
}

// EndpointSummary is the per-row shape used by both ListEndpoints
// and GetEndpoint's manifest summary. The fields are intentionally
// the minimum the panel needs to render a row: id, identity, class,
// state, last-seen, version. Anything else (the full manifest, the
// bastion account) lives behind GetEndpoint's manifest_summary.
type EndpointSummary struct {
	EndpointID    string `json:"endpoint_id"`
	SerialNo      string `json:"serial_no"`
	AssetNo       string `json:"asset_no"`
	EndpointClass string `json:"endpoint_class"`
	CurrentState  string `json:"current_state"`
	LastSeenAt    string `json:"last_seen_at,omitempty"`
	UpdatedAt     string `json:"updated_at,omitempty"`
}

// EndpointListResponse is the body of GET /api/v1/endpoints.
// "groups" is keyed by the five state names; each value is the
// list of endpoints currently in that state, newest-first by
// updated_at. "total" is the count across all groups (a flat
// "how many do I have right now" number for the panel header).
type EndpointListResponse struct {
	Groups map[string][]EndpointSummary `json:"groups"`
	Total  int                          `json:"total"`
}

// ManifestSummary is the privacy-respecting view of the manifest
// column GetEndpoint returns. We deliberately do NOT serialise the
// full manifest_json back: the bastion account and IP whitelist
// don't belong in a list/detail view, and a screen-share of the
// panel during a meeting is the kind of audit context we don't
// want to leak them into.
type ManifestSummary struct {
	EndpointClass   string `json:"endpoint_class"`
	PeripheralCount int    `json:"peripheral_count"`
	IPCount         int    `json:"ip_count"`
	HasBastion      bool   `json:"has_bastion"`
	HasMDM          bool   `json:"has_mdm"`
}

// EndpointDetailResponse is the body of GET /api/v1/endpoints/{id}.
// All fields are stable; the panel reads current_state to drive
// the state-coloured chip and last_seen_at to drive the "stale
// after N hours" warning.
type EndpointDetailResponse struct {
	EndpointID    string          `json:"endpoint_id"`
	SerialNo      string          `json:"serial_no"`
	AssetNo       string          `json:"asset_no"`
	EndpointClass string          `json:"endpoint_class"`
	CurrentState  string          `json:"current_state"`
	LastSeenAt    string          `json:"last_seen_at,omitempty"`
	UpdatedAt     string          `json:"updated_at,omitempty"`
	CreatedAt     string          `json:"created_at,omitempty"`
	AckAt         string          `json:"ack_at,omitempty"`
	BastionRef    string          `json:"bastion_ref,omitempty"`
	MDMRef        string          `json:"mdm_ref,omitempty"`
	Manifest      ManifestSummary `json:"manifest_summary"`
	ConfigVersion int64           `json:"config_version"`
}

// NewListEndpointsHandler returns the HTTP handler for
// GET /api/v1/endpoints. The handler reads from store; on DB error
// it returns 500 with a stable envelope.
func NewListEndpointsHandler(store *storage.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if store == nil {
			writeJSONError(w, http.StatusInternalServerError, "store_not_configured")
			return
		}

		rows, err := queryEndpointSummaries(r.Context(), store)
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, "db_query_failed")
			return
		}

		groups := make(map[string][]EndpointSummary, len(allStates))
		for _, s := range allStates {
			groups[s] = []EndpointSummary{}
		}
		for _, row := range rows {
			bucket, ok := groups[row.CurrentState]
			if !ok {
				// Unknown future state — keep it visible under a
				// dedicated bucket so a state-machine bug doesn't
				// hide endpoints from the operator.
				bucket = []EndpointSummary{}
			}
			bucket = append(bucket, row)
			groups[row.CurrentState] = bucket
		}

		writeJSON(w, http.StatusOK, EndpointListResponse{
			Groups: groups,
			Total:  len(rows),
		})
	}
}

// NewGetEndpointHandler returns the HTTP handler for
// GET /api/v1/endpoints/{id}. Returns 404 if no row matches the
// supplied id; returns 400 if the id is empty (chi's URLParam
// returns "" for an unmatched route, so the empty branch is
// belt-and-braces against future route changes).
func NewGetEndpointHandler(store *storage.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if store == nil {
			writeJSONError(w, http.StatusInternalServerError, "store_not_configured")
			return
		}
		id := strings.TrimSpace(chi.URLParam(r, "id"))
		if id == "" {
			writeJSONError(w, http.StatusBadRequest, "endpoint_id_required")
			return
		}

		detail, err := queryEndpointDetail(r.Context(), store, id)
		if errors.Is(err, errEndpointNotFound) {
			writeJSONError(w, http.StatusNotFound, "endpoint_not_found")
			return
		}
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, "db_query_failed")
			return
		}
		writeJSON(w, http.StatusOK, detail)
	}
}

// NewEnrollEndpointHandler returns the HTTP handler for
// POST /api/v1/endpoints. The handler validates the body, runs the
// 5-stage pipeline, and emits one SSE event per stage through hub.
// A nil hub is permitted (the handler is still useful in tests that
// only care about the 201 response); the publish branch is the
// no-op in that case.
//
// The 5 SSE events emitted, in stage order:
//
//	"enroll_started"       (before stage 1, so the panel can show
//	                        "started" without waiting on stage 1's
//	                        fingerprint lookup)
//	"reading_fingerprint"  (stage 1 status from pipeline.Enroll)
//	"classified"           (stage 3 status from pipeline.Enroll)
//	"transformed"          (stage 4 status from pipeline.Enroll)
//	"registered"           (stage 5 status, fires before the
//	                        registry write so the panel can render
//	                        "commit pending" immediately)
//
// Stage 2 ("manifest_inferred") is intentionally omitted: the
// panel's UI groups it with stage 1 (one "reading device" spinner)
// and emitting both makes the timeline jitter. The pipeline still
// emits it; the handler just doesn't fan it out.
func NewEnrollEndpointHandler(store *storage.Store, hub *Hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if store == nil {
			writeJSONError(w, http.StatusInternalServerError, "store_not_configured")
			return
		}

		var req EnrollRequest
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			writeJSONError(w, http.StatusBadRequest, "invalid_json_body")
			return
		}
		if strings.TrimSpace(req.SerialNo) == "" {
			writeJSONError(w, http.StatusBadRequest, "serial_no_required")
			return
		}
		if strings.TrimSpace(req.AssetNo) == "" {
			writeJSONError(w, http.StatusBadRequest, "asset_no_required")
			return
		}
		if strings.TrimSpace(req.BastionAccount) == "" {
			writeJSONError(w, http.StatusBadRequest, "bastion_account_required")
			return
		}
		if strings.TrimSpace(req.EndpointClass) == "" {
			writeJSONError(w, http.StatusBadRequest, "endpoint_class_required")
			return
		}

		emit := func(eventType string, data any) {
			if hub == nil {
				return
			}
			hub.Publish(Event{Type: eventType, Data: data})
		}
		emit("enroll_started", map[string]any{
			"serial_no":       req.SerialNo,
			"asset_no":        req.AssetNo,
			"bastion_account": req.BastionAccount,
			"endpoint_class":  req.EndpointClass,
			"ts":              time.Now().UTC().Format(time.RFC3339Nano),
		})

		// pipeline.Enroll calls StatusFn twice per stage (entry and
		// exit). The wire contract is one event per stage, so keep a
		// per-step set and emit only the first callback for each.
		emitted := make(map[string]bool, 5)
		fn := func(step string, ok bool, detail string) error {
			if emitted[step] {
				return nil
			}
			emitted[step] = true
			switch step {
			case pipeline.StatusReadingFingerprint:
				emit("reading_fingerprint", map[string]any{"serial_no": req.SerialNo, "asset_no": req.AssetNo, "ok": ok})
			case pipeline.StatusManifestInferred:
				// absorbed into reading_fingerprint on the wire
			case pipeline.StatusClassified:
				emit("classified", map[string]any{"serial_no": req.SerialNo, "asset_no": req.AssetNo, "endpoint_class": req.EndpointClass, "ok": ok})
			case pipeline.StatusTransformed:
				emit("transformed", map[string]any{"serial_no": req.SerialNo, "asset_no": req.AssetNo, "endpoint_class": req.EndpointClass, "ok": ok})
			case pipeline.StatusRegistered:
				emit("registered", map[string]any{"serial_no": req.SerialNo, "asset_no": req.AssetNo, "ok": ok})
			}
			return nil
		}

		result, err := pipeline.Enroll(
			r.Context(),
			pipeline.EnrollRequest{
				SerialNo:       req.SerialNo,
				AssetNo:        req.AssetNo,
				BastionAccount: req.BastionAccount,
				EndpointClass:  req.EndpointClass,
			},
			pipeline.EnrollOptions{StatusFn: fn},
			store,
		)
		if err != nil {
			emit("enroll_failed", map[string]any{
				"serial_no": req.SerialNo,
				"asset_no":  req.AssetNo,
				"error":     err.Error(),
			})
			writeJSONError(w, http.StatusUnprocessableEntity, "enroll_failed")
			return
		}

		writeJSON(w, http.StatusCreated, EnrollResponse{
			EndpointID:     result.EndpointID,
			SerialNo:       req.SerialNo,
			AssetNo:        req.AssetNo,
			BastionAccount: req.BastionAccount,
			EndpointClass:  req.EndpointClass,
			ConfigVersion:  int64(result.ConfigVersion),
		})
	}
}

// errEndpointNotFound is the package-internal sentinel used by
// queryEndpointDetail to signal "no such row" without leaking the
// underlying sql.ErrNoRows.
var errEndpointNotFound = errors.New("endpoint not found")

// queryEndpointSummaries returns every endpoint in the registry
// ordered newest-first by updated_at. The order is stable: the
// schema's index on (current_state) is not used here (we want a
// single global order, not per-state), so we let SQLite's natural
// rowid walk do its thing on the small table size.
func queryEndpointSummaries(ctx context.Context, store *storage.Store) ([]EndpointSummary, error) {
	const q = `
SELECT endpoint_id, serial_no, asset_no, endpoint_class, current_state, last_seen_at, updated_at
FROM endpoint_registry
ORDER BY updated_at DESC, endpoint_id ASC
`
	rows, err := store.DB().QueryContext(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("query summaries: %w", err)
	}
	defer rows.Close()

	out := make([]EndpointSummary, 0, 32)
	for rows.Next() {
		var s EndpointSummary
		var lastSeen, updated sqlNullString
		if err := rows.Scan(
			&s.EndpointID,
			&s.SerialNo,
			&s.AssetNo,
			&s.EndpointClass,
			&s.CurrentState,
			&lastSeen,
			&updated,
		); err != nil {
			return nil, fmt.Errorf("scan summary: %w", err)
		}
		s.LastSeenAt = lastSeen.value
		s.UpdatedAt = updated.value
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("rows.Err: %w", err)
	}
	return out, nil
}

// queryEndpointDetail returns the full detail for a single row,
// including the privacy-respecting manifest summary. Returns
// errEndpointNotFound (sentinel) when no row matches the supplied
// id; the caller is expected to map that to 404.
func queryEndpointDetail(ctx context.Context, store *storage.Store, id string) (EndpointDetailResponse, error) {
	const q = `
SELECT
    endpoint_id,
    serial_no,
    asset_no,
    endpoint_class,
    current_state,
    last_seen_at,
    updated_at,
    created_at,
    ack_at,
    bastion_ref,
    mdm_ref,
    config_schema_version,
    endpoint_config_version,
    manifest_json
FROM endpoint_registry
WHERE endpoint_id = ?
`
	var d EndpointDetailResponse
	var (
		lastSeen, updated, created, ack sqlNullString
		bastionRef, mdmRef, schemaVer   sqlNullString
		manifestJSON                   sqlNullString
		configVersion                  int64
	)
	err := store.DB().QueryRowContext(ctx, q, id).Scan(
		&d.EndpointID,
		&d.SerialNo,
		&d.AssetNo,
		&d.EndpointClass,
		&d.CurrentState,
		&lastSeen,
		&updated,
		&created,
		&ack,
		&bastionRef,
		&mdmRef,
		&schemaVer,
		&configVersion,
		&manifestJSON,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return EndpointDetailResponse{}, errEndpointNotFound
	}
	if err != nil {
		return EndpointDetailResponse{}, fmt.Errorf("query detail: %w", err)
	}
	d.LastSeenAt = lastSeen.value
	d.UpdatedAt = updated.value
	d.CreatedAt = created.value
	d.AckAt = ack.value
	d.BastionRef = bastionRef.value
	d.MDMRef = mdmRef.value
	d.ConfigVersion = configVersion
	d.Manifest = summariseManifest(manifestJSON.value, d.EndpointClass, bastionRef.value, mdmRef.value)
	_ = schemaVer // schemaVer is recorded on the row but the
	// detail response intentionally doesn't expose it — the panel
	// reads it from the /settings endpoint and joins client-side
	// so a stale cached row can't lie about the version gate.
	return d, nil
}

// summariseManifest builds the privacy-respecting manifest view.
// We deliberately do not parse the full manifest: the panel only
// needs counts and the class, and avoiding json.Unmarshal here
// keeps the hot read path lean. If manifest_json is empty or
// malformed JSON, the summary still returns — empty counts and the
// row's own endpoint_class — so a corrupted row doesn't 500 the
// whole list view.
func summariseManifest(manifestJSON, rowClass, bastionRef, mdmRef string) ManifestSummary {
	summary := ManifestSummary{
		EndpointClass: rowClass,
		HasBastion:    bastionRef != "",
		HasMDM:        mdmRef != "",
	}
	if manifestJSON == "" {
		return summary
	}

	// Count "peripherals" entries by counting "peripherals":[...].
	// We do this with cheap byte-level scanning rather than a full
	// decode so the per-row cost is bounded regardless of payload
	// size. The same applies to "ip_whitelist":[...].
	summary.PeripheralCount = countArrayLen(manifestJSON, "peripherals")
	summary.IPCount = countArrayLen(manifestJSON, "ip_whitelist")
	return summary
}

// countArrayLen returns the number of comma-separated entries in
// the JSON array that follows the key "peripherals" (or
// "ip_whitelist"). It is intentionally not a full JSON parser —
// only used to surface counts in the panel's detail view, where
// "5 peripherals" is enough context to recognise a device class.
// Returns 0 if the key is missing or the array is empty.
func countArrayLen(s, key string) int {
	needle := `"` + key + `":`
	idx := strings.Index(s, needle)
	if idx < 0 {
		return 0
	}
	// Advance past the colon to the opening '['.
	rest := s[idx+len(needle):]
	openIdx := strings.Index(rest, "[")
	if openIdx < 0 {
		return 0
	}
	rest = rest[openIdx+1:]
	closeIdx := strings.Index(rest, "]")
	if closeIdx < 0 {
		return 0
	}
	arr := strings.TrimSpace(rest[:closeIdx])
	if arr == "" {
		return 0
	}
	return strings.Count(arr, ",") + 1
}

// sqlNullString is a tiny nullable-string wrapper that satisfies
// database/sql.Scanner and exposes a plain Go string. We use it
// instead of *string so the call site reads cleanly (no
// dereference-then-check) and so a future "convert NULL to empty"
// rule is one line.
type sqlNullString struct{ value string }

func (n *sqlNullString) Scan(src any) error {
	if src == nil {
		n.value = ""
		return nil
	}
	switch v := src.(type) {
	case string:
		n.value = v
	case []byte:
		n.value = string(v)
	case time.Time:
		// The schema declares the audit/visibility timestamp columns
		// as DATETIME, so drivers may hand them back as time.Time
		// rather than the string produced by the strftime default.
		// Both representations are the same instant; normalise to a
		// stable RFC3339Nano string for the JSON response.
		n.value = v.UTC().Format(time.RFC3339Nano)
	default:
		return fmt.Errorf("sqlNullString: unsupported scan type %T", src)
	}
	return nil
}

// writeJSON encodes v as JSON and writes it with the standard
// envelope (200, application/json, no-store). The Content-Type is
// set with charset so curl --output on Windows doesn't mangle
// Chinese characters the bastion-account field can carry.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// writeJSONError writes a uniform {"error":"<code>"} envelope.
// We use this rather than http.Error so the panel can branch on
// the code field (e.g. "endpoint_not_found" → "device not in
// registry" toast) without parsing the message text.
func writeJSONError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, map[string]string{"error": code})
}
