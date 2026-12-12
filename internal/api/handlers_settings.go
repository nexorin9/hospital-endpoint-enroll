// Package api hosts the HTTP handlers the panel and CLI talk to.
// The settings handler is the lightweight probe the panel hits on
// startup: it returns the MIN_CONFIG_VERSION gate (and a few siblings
// the front-end needs to decide "render index.html or redirect to
// upgrade.html"). It does not touch the DB — the gate is a process-
// level constant, not a per-endpoint value, so there is no reason to
// read it out of SQLite on every request.
package api

import (
	"encoding/json"
	"net/http"
	"os"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/configversion"
)

// SettingsResponse is the JSON body the panel reads at startup. Field
// names are stable (consumed by the JS in internal/panel/static/app.js
// and by the spec §3.5 acceptance test), so do not rename without
// updating both call sites.
type SettingsResponse struct {
	// MinConfigVersion is the gate. Empty string means "no gate
	// configured" — the panel treats that as "no upgrade required"
	// (see app.js). MustLoadMinConfigVersion in the serve command
	// refuses to start the daemon in that case, so an empty value
	// here only ever appears in tests.
	MinConfigVersion string `json:"min_config_version"`

	// ServerTime is the daemon's current wall clock in RFC3339.
	// The panel can use it to detect clock skew on the operator's
	// workstation; not a security check, just a usability hint.
	ServerTime string `json:"server_time"`

	// SchemaVersion is the manifest schema version the daemon was
	// built against (i.e. the version of endpoint_registry fields
	// the daemon knows how to read). Same value the panel's
	// "you speak X, server wants Y" line displays.
	SchemaVersion string `json:"schema_version"`
}

// NewSettingsHandler returns the HTTP handler for
// GET /api/v1/endpoint-registry/settings. It is constructed via a
// factory (rather than a package-level function) so tests can stub
// the time source if we ever need to pin "server_time" for replay
// testing. For now the constructor takes no arguments because the
// default behaviour (clock.Now, LoadMinConfigVersion, hard-coded
// DefaultSchemaVersion) is what the spec calls for.
func NewSettingsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Only GET is allowed; the gate value is a process-level
		// read, not a write. Rejecting other methods keeps the
		// surface honest (a POST that "updates" the gate would
		// be a config drift we don't want to support).
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		body := SettingsResponse{
			MinConfigVersion: configversion.LoadMinConfigVersion(),
			ServerTime:       time.Now().UTC().Format(time.RFC3339),
			SchemaVersion:    configversion.DefaultSchemaVersion,
		}

		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		// No-store: the value is per-process and time-sensitive;
		// intermediate caches must not serve a stale gate to a
		// freshly-restarted daemon.
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		if err := json.NewEncoder(w).Encode(body); err != nil {
			// Headers already written, so the best we can do
			// is log via stderr; the connection will be torn
			// down by the http server. A JSON-encode error
			// here is a programmer bug, not a client error.
			os.Stderr.WriteString("settings: encode response: " + err.Error() + "\n")
		}
	}
}
