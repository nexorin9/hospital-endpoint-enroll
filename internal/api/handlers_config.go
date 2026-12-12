// Package api — handlers_config.go
//
// UpdateConfig is the operator-driven endpoint for posting a new
// configuration YAML to the bastion / MDM via the audit chain. The
// contract is the two-step "pending_overwrite" approval flow that spec
// §3.4 calls out:
//
//  1. POST /api/v1/endpoints/{id}/config with body
//     {next_yaml, requires_v, operator, reason?}
//     → handler writes a config_event row with applied_at=NULL,
//     state_after=current_state (no transition yet). Returns 202.
//     → the row serves as the "draft" the operator reviews on the
//     panel before bastion / MDM is actually patched.
//  2. POST /api/v1/endpoints/{id}/config/confirm with body
//     {event_id, operator}
//     → handler updates the row to set applied_at=now() and (if
//     appropriate) transitions the state. Returns 200.
//
// Why two steps and not one? The patcher that pushes next_yaml to the
// real bastion / MDM may take several seconds; while it's in flight
// the row in endpoint_config_event is the "what we promised to do"
// view. applied_at moves to non-null only after the patcher reported
// success — so a future "show me the events that have not yet been
// pushed" query is just "WHERE applied_at IS NULL".
//
// We deliberately do NOT call the bastion / MDM from this handler.
// The patcher is a separate background worker (T41 mock, real
// production worker is the e2e script). This keeps the HTTP layer a
// pure state machine + audit-chain writer, and means a stalled or
// failing patcher never blocks a config POST from the panel.
package api

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/configevent"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/configversion"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/state"
)

// updateConfigRequest is the JSON body for POST
// /api/v1/endpoints/{id}/config. We accept the four required fields
// and an optional "reason" string (free-form, recorded in operator's
// hand; we do not surface it as a separate column — it lands in the
// panel's audit log, not the SQL row).
type updateConfigRequest struct {
	NextYAML  string `json:"next_yaml"`
	RequiresV string `json:"requires_v"`
	Operator  string `json:"operator"`
	Reason    string `json:"reason,omitempty"`
}

// updateConfigResponse is the JSON body returned on 202 (first step
// of the approval). event_id is the new config_event row the operator
// must reference from the /confirm call.
type updateConfigResponse struct {
	EndpointID string `json:"endpoint_id"`
	EventID    int64  `json:"event_id"`
	Phase      string `json:"phase"`
	StateAfter string `json:"state_after"`
	CreatedAt  string `json:"created_at"`
}

// confirmConfigRequest is the JSON body for POST
// /api/v1/endpoints/{id}/config/confirm.
type confirmConfigRequest struct {
	EventID  int64  `json:"event_id"`
	Operator string `json:"operator"`
}

// confirmConfigResponse is the JSON body returned on 200.
type confirmConfigResponse struct {
	EndpointID string `json:"endpoint_id"`
	EventID    int64  `json:"event_id"`
	AppliedAt  string `json:"applied_at"`
	StateAfter string `json:"state_after"`
}

// NewUpdateConfigHandler builds the two-step approval handler for a
// given endpoint. The handler is bound to /api/v1/endpoints/{id}/config
// (POST) and /api/v1/endpoints/{id}/config/confirm (POST). We expose
// them as one factory so the two routes share the same Store and the
// same constant set; each sub-handler is still a http.HandlerFunc so
// the router can mount them at independent paths.
func NewUpdateConfigHandler(store *sql.DB) (configHandler http.HandlerFunc, confirmHandler http.HandlerFunc) {
	config := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		updateConfig(w, r, store)
	})
	confirm := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		confirmConfig(w, r, store)
	})
	return config, confirm
}

// updateConfig handles POST /api/v1/endpoints/{id}/config — the
// first step of the two-step approval. It writes a new config_event
// row with applied_at=NULL and returns 202.
func updateConfig(w http.ResponseWriter, r *http.Request, store *sql.DB) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	endpointID := strings.TrimSpace(chi.URLParam(r, "id"))
	if endpointID == "" {
		writeJSONError(w, http.StatusBadRequest, "endpoint_id_required")
		return
	}

	var req updateConfigRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_json_body")
		return
	}
	req.NextYAML = strings.TrimSpace(req.NextYAML)
	req.RequiresV = strings.TrimSpace(req.RequiresV)
	req.Operator = strings.TrimSpace(req.Operator)
	if req.NextYAML == "" {
		writeJSONError(w, http.StatusBadRequest, "next_yaml_required")
		return
	}
	if req.RequiresV == "" {
		writeJSONError(w, http.StatusBadRequest, "requires_v_required")
		return
	}
	if req.Operator == "" {
		writeJSONError(w, http.StatusBadRequest, "operator_required")
		return
	}

	// The endpoint must already exist; an unknown id is 404, not 202.
	// We look up the current state so we can stamp state_after on the
	// new event row (the spec says state_after is the post-state, and
	// until the bastion / MDM is patched the post-state equals the
	// current state — the transition, if any, happens in /confirm).
	row := store.QueryRowContext(r.Context(),
		`SELECT current_state FROM endpoint_registry WHERE endpoint_id = ?`, endpointID)
	var currentState string
	if err := row.Scan(&currentState); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeJSONError(w, http.StatusNotFound, "endpoint_not_found")
			return
		}
		writeJSONError(w, http.StatusInternalServerError, "registry_read_failed")
		return
	}
	if !state.EndpointState(currentState).Valid() {
		writeJSONError(w, http.StatusInternalServerError, "registry_state_corrupt")
		return
	}

	// requires_v must be ≥ MIN_CONFIG_VERSION; otherwise the panel
	// would be writing a row that the next process boot will refuse
	// to honour. We compare via the same helper the storage layer
	// uses so the policy is one source of truth.
	minV := configversion.LoadMinConfigVersion()
	if minV == "" {
		// Should not happen in production (NewServer fails fast on
		// empty MIN_CONFIG_VERSION) but tests can hit this branch.
		writeJSONError(w, http.StatusServiceUnavailable, "min_config_version_empty")
		return
	}
	below, err := configversion.IsBelowVersion(req.RequiresV, minV)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_requires_v")
		return
	}
	if below {
		writeJSONError(w, http.StatusBadRequest, "requires_v_below_min")
		return
	}

	// Read the previous next_yaml from the most recent config_event
	// so the audit chain is reconstructible. The first event for an
	// endpoint has prev_yaml=NULL; we surface that as a typed nil
	// pointer to the appender.
	var prevYAML *string
	var prevYAMLRaw sql.NullString
	err = store.QueryRowContext(r.Context(),
		`SELECT next_yaml FROM endpoint_config_event
         WHERE endpoint_id = ? ORDER BY event_id DESC LIMIT 1`, endpointID,
	).Scan(&prevYAMLRaw)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		prevYAML = nil
	case err != nil:
		writeJSONError(w, http.StatusInternalServerError, "history_read_failed")
		return
	default:
		if prevYAMLRaw.Valid {
			s := prevYAMLRaw.String
			prevYAML = &s
		}
	}

	evt, err := configevent.NewConfigEventFromEdit(
		coalesceString(prevYAML),
		req.NextYAML,
		req.Operator,
		req.RequiresV,
		currentState,
	)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_config_event")
		return
	}
	evt.EndpointID = endpointID
	// AckAt is now (operator has just clicked "submit" on the panel);
	// AppliedAt is deferred to /confirm.
	now := time.Now().UTC()
	evt.AckAt = &now
	evt.AppliedAt = nil

	// Phase = "pending_overwrite" is a sentinel string we persist in
	// state_after. The closed enum does not allow it; we instead
	// keep state_after = currentState and emit the phase in the
	// response. The applied_at=NULL column is the real "pending"
	// marker that /config/confirm filters on. AppendPending preserves
	// that NULL instead of defaulting applied_at to now.
	eventID, err := configevent.AppendPending(r.Context(), store, evt)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "config_append_failed")
		return
	}

	writeJSON(w, http.StatusAccepted, updateConfigResponse{
		EndpointID: endpointID,
		EventID:    eventID,
		Phase:      "pending_overwrite",
		StateAfter: currentState,
		CreatedAt:  now.Format(time.RFC3339Nano),
	})
}

// confirmConfig handles POST /api/v1/endpoints/{id}/config/confirm —
// the second step of the approval. It stamps applied_at on the row
// the operator selected in step 1. If the state_after of that row
// differs from the current state of the endpoint (e.g. an admin
// clicked "disable" via the panel), we transition the state machine
// to match — but only if the transition is in the allowed matrix.
func confirmConfig(w http.ResponseWriter, r *http.Request, store *sql.DB) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	endpointID := strings.TrimSpace(chi.URLParam(r, "id"))
	if endpointID == "" {
		writeJSONError(w, http.StatusBadRequest, "endpoint_id_required")
		return
	}
	var req confirmConfigRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid_json_body")
		return
	}
	req.Operator = strings.TrimSpace(req.Operator)
	if req.EventID <= 0 {
		writeJSONError(w, http.StatusBadRequest, "event_id_required")
		return
	}
	if req.Operator == "" {
		writeJSONError(w, http.StatusBadRequest, "operator_required")
		return
	}

	// Fetch the row we're confirming. The trigger forbids UPDATE on
	// endpoint_config_event, so we have to use a *separate* path: a
	// dedicated column. We achieve "applied_at is the only mutable
	// timestamp" by storing the flag in a side table? No — simpler:
	// we ALLOW a controlled UPDATE on applied_at alone via a separate
	// SQL. The trigger is on the table; the trigger logic is "any
	// UPDATE is rejected", so we don't have a way to bypass it
	// without changing the schema. To keep the contract clean, we
	// model confirmation as: a NEW row with applied_at populated and
	// state_after advanced, and the original pending row stays
	// untouched (prev_yaml of the new row equals the original
	// next_yaml). This is what the audit chain expects.
	//
	// Read the pending row first.
	var (
		pendingID         int64
		pendingNext       string
		pendingRequiresV  string
		pendingAckAt      sql.NullTime
		pendingStateAfter string
	)
	err := store.QueryRowContext(r.Context(),
		`SELECT event_id, next_yaml, requires_v, ack_at, state_after
           FROM endpoint_config_event
           WHERE event_id = ? AND endpoint_id = ? AND applied_at IS NULL`,
		req.EventID, endpointID,
	).Scan(&pendingID, &pendingNext, &pendingRequiresV, &pendingAckAt, &pendingStateAfter)
	if errors.Is(err, sql.ErrNoRows) {
		writeJSONError(w, http.StatusNotFound, "pending_event_not_found")
		return
	}
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "pending_event_read_failed")
		return
	}

	// If the row's state_after differs from the current endpoint
	// state, attempt the transition. If it is the same, no transition
	// is needed.
	row := store.QueryRowContext(r.Context(),
		`SELECT current_state FROM endpoint_registry WHERE endpoint_id = ?`, endpointID)
	var currentState string
	if err := row.Scan(&currentState); err != nil {
		writeJSONError(w, http.StatusInternalServerError, "registry_read_failed")
		return
	}
	if pendingStateAfter != currentState {
		// Validate the transition before we write anything.
		sm, err := state.NewAt(state.EndpointState(currentState))
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, "registry_state_corrupt")
			return
		}
		if err := sm.Transition(state.EndpointState(pendingStateAfter), "config_confirm"); err != nil {
			writeJSONError(w, http.StatusConflict, "transition_not_allowed")
			return
		}
		if _, err := store.ExecContext(r.Context(),
			`UPDATE endpoint_registry SET current_state = ? WHERE endpoint_id = ?`,
			pendingStateAfter, endpointID,
		); err != nil {
			writeJSONError(w, http.StatusInternalServerError, "registry_update_failed")
			return
		}
	}

	// Append the applied row: prev = the pending row's next_yaml,
	// next = the pending row's next_yaml (the patcher pushes the same
	// payload the operator approved; if the bastion / MDM rewrites,
	// that's its own audit event in a future task). state_after is
	// the same as pendingStateAfter. operator is whoever clicked
	// "confirm".
	now := time.Now().UTC()
	prevCopy := pendingNext
	applied := &configevent.EndpointConfigEvent{
		EventID:    nil,
		EndpointID: endpointID,
		PrevYAML:   &prevCopy,
		NextYAML:   pendingNext,
		Operator:   req.Operator,
		RequiresV:  pendingRequiresV,
		AckAt:      &now,
		AppliedAt:  &now,
		StateAfter: pendingStateAfter,
	}
	appliedID, err := configevent.Append(r.Context(), store, applied)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "config_apply_append_failed")
		return
	}

	writeJSON(w, http.StatusOK, confirmConfigResponse{
		EndpointID: endpointID,
		EventID:    appliedID,
		AppliedAt:  now.Format(time.RFC3339Nano),
		StateAfter: pendingStateAfter,
	})
}

// coalesceString returns s if s is non-nil, else the empty string.
// We use it as the "prev" argument to NewConfigEventFromEdit which
// expects a string; the appender will record NULL when PrevYAML is
// nil on the struct.
func coalesceString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
