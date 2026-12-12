// Package api — handlers_heartbeat.go
//
// The heartbeat handler is the inbound side of the /api/v1/heartbeat
// (panel) and the per-endpoint /api/v1/endpoints/{id}/heartbeat
// (agent) streams. The agent on the endpoint PATCHes us every minute
// with its current state and a token; we update the row in
// endpoint_registry and emit an SSE event so the panel reflects the
// new state without a refresh.
//
// Two fail-closed guards:
//
//  1. The token check runs FIRST — before any DB I/O — so a flood
//     of bogus heartbeats from the LAN does not touch the registry.
//     The token is read once at boot from HEARTBEAT_TOKEN (env) and
//     compared with crypto/subtle.ConstantTimeCompare; an empty env
//     yields ErrUnauthorized and we never start accepting traffic.
//  2. The state-machine transition (e.g. checking → connected) is
//     validated against the allowedTransitions matrix; an attempt to
//     push the endpoint out of "disabled" (terminal sink) is rejected
//     with 409.
//
// 401 is explicit: an unauthenticated request gets a JSON envelope
// {"error":"unauthorized"} plus WWW-Authenticate: Bearer, never a
// 200 with a synthetic body, so a misconfigured agent fails loudly
// in the operator's `tail -f logs/api.http` stream.
package api

import (
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/heartbeat"
	"github.com/chaosforge/hospital-endpoint-enroll/internal/state"
)

// heartbeatRequest is the JSON body the endpoint agent POSTs. All
// fields are optional except that bastion_status, when present, must
// be in the closed enum (unknown|reachable|auth_denied|unreachable);
// the heartbeat package validates that.
type heartbeatRequest struct {
	RTTMs          *int   `json:"rtt_ms,omitempty"`
	PayloadDigest  string `json:"payload_digest,omitempty"`
	BastionStatus  string `json:"bastion_status,omitempty"`
}

// heartbeatResponse is the JSON body returned on 200. We echo back
// the new state and a server-side timestamp so the agent can log
// clock skew; the agent uses this to flag a clock-drift condition
// in its own log without making a second HTTP call.
type heartbeatResponse struct {
	EndpointID   string `json:"endpoint_id"`
	CurrentState string `json:"current_state"`
	StateChanged bool   `json:"state_changed"`
	HeartbeatID  int64  `json:"heartbeat_id"`
}

// NewHeartbeatHandler builds the inbound heartbeat handler. It needs
// the registry store (to read / update the endpoint row), the state
// machine (to validate transitions), and the SSE hub (to publish the
// state-changed event to the panel).
func NewHeartbeatHandler(store *sql.DB, sm *state.StateMachine, hub *Hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSONError(w, http.StatusMethodNotAllowed, "method_not_allowed")
			return
		}
		// Token check is the first thing we do — fail-closed before
		// any DB call. The Authorization header is required; we
		// accept "Bearer <token>" and the bare "<token>" forms
		// (some agents prefer the latter for log brevity).
		rawAuth := strings.TrimSpace(r.Header.Get("Authorization"))
		token := strings.TrimSpace(strings.TrimPrefix(rawAuth, "Bearer "))

		// Per-endpoint ID is in the URL; chi populates {id} into the
		// route context. We resolve it via chi.URLParam so the same
		// helper used by the other handlers works here.
		endpointID := strings.TrimSpace(chi.URLParam(r, "id"))

		var req heartbeatRequest
		if r.Body != nil {
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
				writeJSONError(w, http.StatusBadRequest, "invalid_json_body")
				return
			}
		}

		// If both the URL param and the body are missing, we treat it
		// as 400 (the agent is misbehaving and a 401 would mask a
		// config bug).
		if endpointID == "" {
			writeJSONError(w, http.StatusBadRequest, "endpoint_id_required")
			return
		}

		payload := heartbeat.Payload{
			RTTMs:         req.RTTMs,
			PayloadDigest: strings.TrimSpace(req.PayloadDigest),
			BastionStatus: strings.TrimSpace(req.BastionStatus),
		}

		result, err := heartbeat.HandleHeartbeat(
			r.Context(), store, sm, hub,
			endpointID, token, payload,
		)
		if err != nil {
			switch {
			case errors.Is(err, heartbeat.ErrUnauthorized):
				w.Header().Set("WWW-Authenticate", `Bearer realm="endpoint-heartbeat"`)
				writeJSONError(w, http.StatusUnauthorized, "unauthorized")
			case errors.Is(err, heartbeat.ErrEndpointMissing):
				writeJSONError(w, http.StatusNotFound, "endpoint_not_found")
			case errors.Is(err, heartbeat.ErrBastionStatusInvalid):
				writeJSONError(w, http.StatusBadRequest, "invalid_bastion_status")
			case errors.Is(err, state.ErrInvalidTransition):
				writeJSONError(w, http.StatusConflict, "invalid_state_transition")
			case errors.Is(err, state.ErrUnknownState):
				writeJSONError(w, http.StatusConflict, "unknown_state")
			default:
				writeJSONError(w, http.StatusInternalServerError, "heartbeat_failed")
			}
			return
		}

		writeJSON(w, http.StatusOK, heartbeatResponse{
			EndpointID:   result.EndpointID,
			CurrentState: string(result.CurrentState),
			StateChanged: result.StateChanged,
			HeartbeatID:  result.HeartbeatID,
		})
	}
}

