// Package gateway — mdm.go
//
// §2 of the "real outbound integrations" surface: the Mobile Device
// Management (终端管理平台) client. The MDM is the hospital's central
// policy plane for every enrolled terminal: it carries the camera
// kill-switch, the USB / peripheral allowlist and the network IP
// allowlist that the bastion 堡垒机 enforces. Whenever the
// endpoint_registry row is touched (fingerprint → manifest →
// classify → transform → write) the next-stage caller invokes
// PatchPolicy to push the new policy to the MDM. The MDM is also
// the source of truth for *which devices exist*: ListDevices is
// invoked by the periodic reconciler (every N minutes, scheduled
// from cmd/agent/main.go) so a manually-edited MDM console entry
// (or a device removed at the MDM side) does not silently
// accumulate in our local endpoint_registry.
//
// Why this client is its own file (not folded into the api package
// or the bastion file): the MDM is one of six real outbound
// integrations the spec §6 integration_surface enumerates. Each
// gateway gets its own file (bamboo.go, mdm.go, itsm.go, llm.go)
// so a code reviewer can see at a glance which systems this
// process talks to, what the credentials are, and how a 401/403 /
// 5xx / timeout surfaces. Mixing them in a single httpclient.go
// would obscure the per-system contract.
//
// Authentication model
// --------------------
// The bearer token is read from MDM_TOKEN at process startup. A
// missing or empty MDM_TOKEN is a deployment error, not a
// fail-open — NewMDMClient returns ErrMDMConfigMissing so the
// serve command fails fast and the operator can fix the env.
// The token is held in memory only; we never log it, never echo
// it back in error messages, and never persist it. Test code uses
// t.Setenv to inject a per-test token so the production env is
// untouched.
//
// Retry policy
// ------------
// We retry transient transport failures (TCP refused, TLS
// handshake error, 5xx, 10s timeout) at most once. We DO NOT
// retry 401 or 403 — the same bearer token will not become
// valid by being re-sent, and silently retrying an auth denial
// is a classic "stuck loop" anti-pattern that hides a
// deployment problem. The watcher and the panel must see the
// auth denial on the first call.
//
// 401/403 surfacing
// -----------------
// 401 and 403 from the MDM both map to ErrMDMAuthDenied. The
// caller's branch on errors.Is(err, ErrMDMAuthDenied) tells the
// panel to flash a red banner on the endpoint card. The error
// message includes the response body's first 256 bytes
// (truncated) so an operator looking at logs/endpoint.log can
// see what the MDM said without spelunking through a packet
// capture. The body is read once and closed; we do not retry
// because the body has already been consumed.
//
// SSE alerting
// ------------
// When an Emitter is wired in, every 401/403 fans out a
// "mdm_auth_denied" event so the panel can update the endpoint
// card without a refresh. The Emitter is optional — direct CLI
// callers (scripts/doctor.sh, the rollback command) can pass
// nil to skip the SSE bus. The emitter interface is the same
// narrow one declared in bamboo.go (one method, event name +
// payload); the panel hub will satisfy both seams.
//
// Reconcile-failure audit
// -----------------------
// The periodic reconciler reads ListDevices and diffs the result
// against endpoint_registry. When the MDM responds with 5xx or
// a transport failure the reconciler cannot compute the diff,
// and a single errant response would otherwise be invisible in
// the audit log. RecordReconcileFailure appends a
// system:mdm_reconcile event to endpoint_config_event with
// state_after == current state (the failure does not move the
// state machine) so the panel can show "MDM unreachable since
// 14:02" without losing the prior connected / checking /
// disconnected / disabled / pending context. The operator
// field is hard-coded to "system:mdm_reconcile"; the row
// documents the system event, not a human action.
package gateway

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/configevent"
)

// ErrMDMConfigMissing is returned by NewMDMClient when the
// MDM_BASE_URL or MDM_TOKEN env var is unset / empty. The serve
// command treats this as fatal: a daemon without an MDM is a
// daemon that cannot push the camera / peripheral / IP policy, so
// a fail-fast at startup beats a panic at the first PatchPolicy
// call.
var ErrMDMConfigMissing = errors.New("mdm: MDM_BASE_URL or MDM_TOKEN is not set")

// ErrMDMAuthDenied is returned by PatchPolicy / ListDevices when
// the MDM responds with 401 or 403. The error message includes a
// sanitised body excerpt (first 256 bytes, token chars replaced)
// so an operator can correlate with the MDM's audit log. We do
// NOT include the bearer token in the error message —
// err.Error() may be written to the panel SSE channel and
// operator-facing logs.
var ErrMDMAuthDenied = errors.New("mdm: 401/403 auth denied (mdm_status=auth_denied)")

// ErrMDMRequest is the generic wrapper for non-2xx responses that
// are not 401/403. Callers branch on errors.Is(err,
// ErrMDMAuthDenied) for the auth case, then fall through to
// this for everything else (5xx, 4xx other than 401/403,
// malformed body, unexpected status).
var ErrMDMRequest = errors.New("mdm: request failed")

// ErrMDMTransport wraps a network-level failure (DNS, TCP, TLS,
// timeout). The error is preserved via %w so the caller can
// inspect the underlying *url.Error or net.OpError if needed.
// The reconciler uses errors.Is(err, ErrMDMTransport) to decide
// whether to call RecordReconcileFailure (yes on transport
// failure, yes on 5xx; the policy is the same: a reconcile
// could not complete).
var ErrMDMTransport = errors.New("mdm: transport error")

// Policy is the JSON body PatchPolicy PATCHes to
// /api/v1/devices/{deviceID}/policy. The three fields are
// the MDM-side enforcement surface for a hospital terminal:
// camera kill-switch (so a self-service kiosk cannot be used
// to photograph patients), peripheral allowlist (only the
// barcode scanner / card reader / thermal printer declared in
// the manifest_json are usable) and IP allowlist (only the
// bastion / LIS / HIS / printer hosts may be reached). The
// MDM parser is permissive about empty lists (an empty
// allowlist means "no restriction") so a freshly-enrolled
// endpoint is always policy-eligible.
type Policy struct {
	CameraDisabled       bool     `json:"camera_disabled"`
	PeripheralsAllowlist []string `json:"peripherals_allowlist"`
	IPWhitelist          []string `json:"ip_whitelist"`
}

// MDMDevice is the row the MDM returns from GET /api/v1/devices.
// EndpointID is the same sha256 hex the local
// endpoint_registry uses; MDMStatus mirrors the four-state
// machine the watcher stamps into heartbeat_log. The
// reconciler diffs on EndpointID + MDMStatus to decide whether
// a row has drifted from the local view.
type MDMDevice struct {
	EndpointID    string `json:"endpoint_id"`
	MDMStatus     string `json:"mdm_status"`
	LastCheckedAt string `json:"last_checked_at,omitempty"`
	Note          string `json:"note,omitempty"`
}

// MDMClient is the Mobile Device Management HTTPS client. The
// struct is exported (so tests can construct an instance with a
// custom BaseURL pointing at an httptest.Server) but the fields
// are deliberately small — callers should use NewMDMClient and
// treat the result as opaque. The HTTPClient and Emitter fields
// are unexported: a production deployment never needs to swap
// them out, and an exported field invites future drift.
type MDMClient struct {
	BaseURL    string
	Token      string
	HTTPClient *http.Client
	Emitter    EventEmitter
	Logger     *slog.Logger
}

// NewMDMClient reads MDM_BASE_URL and MDM_TOKEN from the process
// environment. Both are required: a daemon with one but not the
// other would either fail at the first call (BaseURL set, token
// missing → 401 on every request) or fail at parse time (token
// set, BaseURL missing → invalid URL). We fail-fast here so the
// serve command exits with a clear error rather than serving a
// broken service.
//
// The HTTPClient is built with a 10s per-request timeout (matching
// the spec §6 wire contract) and no shared Transport — each
// request is independent, so an MDM outage for one endpoint does
// not poison the connection pool for the others.
//
// The Logger defaults to slog.Default() when the caller passes
// nil so test code can ignore the seam. Production wiring in
// cmd/agent/main.go will pass a tagged slog.Logger so
// "component=gateway.mdm" lands on every line.
func NewMDMClient(emitter EventEmitter, logger *slog.Logger) (*MDMClient, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("MDM_BASE_URL")), "/")
	token := strings.TrimSpace(os.Getenv("MDM_TOKEN"))
	if baseURL == "" || token == "" {
		return nil, fmt.Errorf("%w: MDM_BASE_URL=%q MDM_TOKEN=%q",
			ErrMDMConfigMissing,
			redactToken(baseURL), redactToken(token),
		)
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &MDMClient{
		BaseURL: baseURL,
		Token:   token,
		HTTPClient: &http.Client{
			Timeout: 10 * time.Second,
		},
		Emitter: emitter,
		Logger:  logger.With(slog.String("component", "gateway.mdm")),
	}, nil
}

// logger returns the configured logger, or slog.Default() when the
// client was constructed directly (as the contract tests do) without
// one. This keeps log calls nil-safe regardless of construction path.
func (c *MDMClient) logger() *slog.Logger {
	if c != nil && c.Logger != nil {
		return c.Logger
	}
	return slog.Default()
}

// PatchPolicy PATCHes the policy to
// {BaseURL}/api/v1/devices/{deviceID}/policy with a Bearer
// token and a 10s per-request timeout. The body is the Policy
// struct serialised as JSON; an empty deviceID is rejected
// pre-flight so we never burn a network roundtrip on a
// malformed request.
//
// Retry policy: 1 retry on transport error / 5xx / 10s
// timeout. 401 and 403 are surfaced as ErrMDMAuthDenied on
// the first call — the same bearer token will not become
// valid by being re-sent.
//
// On 401/403 the Emitter (when wired) receives a
// "mdm_auth_denied" event so the panel can flash the
// endpoint card red. A nil Emitter is tolerated (CLI / test
// paths).
func (c *MDMClient) PatchPolicy(ctx context.Context, deviceID string, p Policy) error {
	if c == nil {
		return fmt.Errorf("mdm: client is nil")
	}
	deviceID = strings.TrimSpace(deviceID)
	if deviceID == "" {
		return fmt.Errorf("mdm: deviceID is required")
	}
	body, err := json.Marshal(p)
	if err != nil {
		return fmt.Errorf("mdm: marshal policy: %w", err)
	}
	endpoint := c.BaseURL + "/api/v1/devices/" + deviceID + "/policy"
	_, _, err = c.doWithRetry(ctx, http.MethodPatch, endpoint, body, "patch_policy")
	if err != nil {
		return err
	}
	c.logger().Info("mdm.patch_policy.ok",
		slog.String("endpoint_id", deviceID),
		slog.Bool("camera_disabled", p.CameraDisabled),
		slog.Int("peripherals_allowlist_n", len(p.PeripheralsAllowlist)),
		slog.Int("ip_whitelist_n", len(p.IPWhitelist)),
	)
	return nil
}

// ListDevices GETs {BaseURL}/api/v1/devices and decodes the
// response into a []MDMDevice. The reconciler uses the result to
// detect drift between the local endpoint_registry and the
// MDM's view (a device removed at the MDM side, a manual
// status override, etc.). An empty slice is a valid response
// (the MDM has zero devices) — we do not treat "empty list"
// as an error because a freshly-provisioned MDM is exactly
// that.
//
// On 401/403 we return ErrMDMAuthDenied. On 5xx / transport
// error after 1 retry we return a wrapped ErrMDMTransport
// or ErrMDMRequest; the reconciler branches on
// errors.Is(err, ErrMDMAuthDenied) for the auth case and
// RecordReconcileFailure for everything else.
func (c *MDMClient) ListDevices(ctx context.Context) ([]MDMDevice, error) {
	if c == nil {
		return nil, fmt.Errorf("mdm: client is nil")
	}
	endpoint := c.BaseURL + "/api/v1/devices"
	body, _, err := c.doWithRetry(ctx, http.MethodGet, endpoint, nil, "list_devices")
	if err != nil {
		return nil, err
	}
	// The MDM may return an empty list (no devices enrolled yet).
	// Treat an empty body as an empty slice so the reconciler
	// can branch on len() instead of nil-vs-non-nil.
	if len(bytes.TrimSpace(body)) == 0 {
		return []MDMDevice{}, nil
	}
	// The MDM may return either a bare top-level array or a paginated
	// envelope object carrying the list under a "devices" key. Both shapes
	// are common in the wild, so accept either rather than coupling the
	// reconciler to one deployment's serialisation choice.
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		var devices []MDMDevice
		if err := json.Unmarshal(trimmed, &devices); err != nil {
			return nil, fmt.Errorf("mdm: decode devices: %w", err)
		}
		return devices, nil
	}
	var envelope struct {
		Devices []MDMDevice `json:"devices"`
	}
	if err := json.Unmarshal(trimmed, &envelope); err != nil {
		return nil, fmt.Errorf("mdm: decode devices: %w", err)
	}
	return envelope.Devices, nil
}

// doWithRetry executes a single HTTP request with at most one
// retry. The retry covers transport errors, 5xx, and 10s
// timeout; 401 / 403 are NOT retried (see file header for the
// rationale). The returned body is the bytes of the *final*
// response (after retry if any) and the status code is the
// final response code.
func (c *MDMClient) doWithRetry(ctx context.Context, method, url string, body []byte, opLabel string) ([]byte, int, error) {
	const maxAttempts = 2 // initial + 1 retry
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		respBody, status, err := c.doOnce(ctx, method, url, body, opLabel, attempt)
		if err == nil {
			return respBody, status, nil
		}
		lastErr = err
		// Do not retry auth denial — same token won't help.
		if errors.Is(err, ErrMDMAuthDenied) {
			return nil, status, err
		}
		// Do not retry client-side 4xx other than 408/429 — the
		// request itself is malformed; retrying just wastes a
		// roundtrip.
		if status >= 400 && status < 500 && status != http.StatusRequestTimeout && status != http.StatusTooManyRequests {
			return nil, status, err
		}
		// On the last attempt, stop; surface the error to caller.
		if attempt == maxAttempts {
			break
		}
		c.logger().Warn("mdm.retry",
			slog.String("op", opLabel),
			slog.Int("attempt", attempt),
			slog.Int("status", status),
			slog.String("err", err.Error()),
		)
	}
	return nil, 0, lastErr
}

// doOnce performs exactly one HTTP request. It returns:
//   - the response body bytes (nil on transport error)
//   - the HTTP status code (0 on transport error)
//   - a sentinel-wrapped error categorising the outcome
//
// Body cap: 1 MiB. A misbehaving MDM that returns megabytes of
// HTML on a 401 page is contained — the cap protects the
// goroutine from being parked on an unbounded read.
func (c *MDMClient) doOnce(ctx context.Context, method, url string, body []byte, opLabel string, attempt int) ([]byte, int, error) {
	var reqBody io.Reader
	if body != nil {
		reqBody = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reqBody)
	if err != nil {
		return nil, 0, fmt.Errorf("mdm: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "hospital-endpoint-enroll/1.0 gateway.mdm")

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		// Transport / DNS / TLS / timeout. The client.Timeout
		// surfaces as a *url.Error whose Timeout() is true; we
		// wrap with ErrMDMTransport so callers can branch on
		// the sentinel.
		c.logger().Warn("mdm.transport.error",
			slog.String("op", opLabel),
			slog.Int("attempt", attempt),
			slog.String("err", err.Error()),
		)
		return nil, 0, fmt.Errorf("%w: %v", ErrMDMTransport, err)
	}
	defer resp.Body.Close()

	// Cap the body to 1 MiB. A 401/403 page from a misconfigured
	// MDM can be arbitrarily large; we only need the first 256
	// bytes for the sanitised error message.
	const maxBody = 1 << 20
	rawBody, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("mdm: read body: %w", err)
	}

	// 401 / 403 → auth denial. We do NOT retry (same token won't
	// help). Emit the SSE alert when the bus is wired so the
	// panel can flash the card red.
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		excerpt := sanitiseBodyExcerpt(rawBody, 256)
		c.logger().Error("mdm.auth.denied",
			slog.String("op", opLabel),
			slog.Int("status", resp.StatusCode),
			slog.String("excerpt", excerpt),
		)
		if c.Emitter != nil {
			emitErr := c.Emitter.Emit("mdm_auth_denied", map[string]any{
				"op":          opLabel,
				"status":      float64(resp.StatusCode),
				"endpoint":    url,
				"mdm_status":  "auth_denied",
				"excerpt":     excerpt,
			})
			if emitErr != nil {
				c.logger().Warn("mdm.emit.failed",
					slog.String("op", opLabel),
					slog.String("err", emitErr.Error()),
				)
			}
		}
		return rawBody, resp.StatusCode, fmt.Errorf("%w: status=%d excerpt=%q",
			ErrMDMAuthDenied, resp.StatusCode, excerpt,
		)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		// Non-2xx, non-401/403. doWithRetry decides whether to
		// retry based on the status class; here we just wrap
		// the error for the caller.
		excerpt := sanitiseBodyExcerpt(rawBody, 256)
		return rawBody, resp.StatusCode, fmt.Errorf("%w: status=%d excerpt=%q",
			ErrMDMRequest, resp.StatusCode, excerpt,
		)
	}

	return rawBody, resp.StatusCode, nil
}

// ReconcileStore is the read+write surface RecordReconcileFailure
// needs. It is the union of RollbackStore (defined in
// configevent/rollback.go) — QueryRowContext for the lookup phase,
// ExecContext for the append phase. *sql.DB, *sql.Tx and
// *storage.Store all satisfy it.
type ReconcileStore interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// reconcileLookupCurrentEventSQL finds the most recent event for
// the endpoint. Its state_after is what the endpoint is *currently*
// sitting on, so it becomes the state_after of the failure row
// (a reconcile failure does not move the state machine).
const reconcileLookupCurrentEventSQL = `SELECT state_after, next_yaml FROM endpoint_config_event
    WHERE endpoint_id = ?
    ORDER BY event_id DESC
    LIMIT 1`

// reconcileLookupRegistrySQL fetches the registry's
// config_schema_version; we stamp it as the failure row's
// requires_v so the chain stays replayable after a future schema
// bump.
const reconcileLookupRegistrySQL = `SELECT config_schema_version FROM endpoint_registry
    WHERE endpoint_id = ?`

// reconcileLookupDefaultStateSQL is the fallback path when the
// endpoint has no events yet (a freshly-enrolled endpoint that
// the MDM has not been able to reconcile with). The registry's
// current_state is the authoritative answer in that case.
const reconcileLookupDefaultStateSQL = `SELECT current_state FROM endpoint_registry
    WHERE endpoint_id = ?`

// SystemMDMReconcileOperator is the literal operator string
// stamped on every reconcile-failure event. The same value is
// also a recognised operator in schema.sql's
// endpoint_config_event.operator comment (see
// internal/storage/schema.sql line 50: "e.g.
// info-tech-alice / system:auto_enroll / system:rollback /
// system:mdm_reconcile"). Constants over magic strings keep
// the audit log greppable.
const SystemMDMReconcileOperator = "system:mdm_reconcile"

// RecordReconcileFailure appends a system:mdm_reconcile event to
// endpoint_config_event so a 5xx / transport failure during the
// periodic MDM reconcile is visible in the audit chain. The
// event's state_after is the *current* state (a reconcile
// failure does not promote or demote the state machine), the
// prev_yaml and next_yaml are the *current* manifest (no
// configuration change happened), and the requires_v is the
// registry's current config_schema_version. The new event_id is
// returned so the reconciler can log it alongside the failure
// cause.
//
// Pre-flight validation:
//
//	store == nil     → ErrMDMReconcileStoreMissing
//	endpointID blank → ErrMDMReconcileEndpointIDMissing
//
// Lookup-phase errors:
//
//	no registry row for endpoint_id → ErrMDMReconcileRegistryMissing
//
// Append-phase errors (from the appender) are wrapped with
// ErrMDMReconcileAppendFailed so the caller can branch on it
// separately from the pre-flight sentinels.
//
// The new event's AppliedAt is stamped as time.Now().UTC() so
// the audit row carries the precise failure instant; AckAt is
// left nil because no human ack is involved in a
// system-initiated reconcile failure.
func (c *MDMClient) RecordReconcileFailure(ctx context.Context, store ReconcileStore, endpointID string) (int64, error) {
	if c == nil {
		return 0, fmt.Errorf("mdm: client is nil")
	}
	if store == nil {
		return 0, ErrMDMReconcileStoreMissing
	}
	endpointID = strings.TrimSpace(endpointID)
	if endpointID == "" {
		return 0, ErrMDMReconcileEndpointIDMissing
	}

	// 1. Find the most recent event's state_after + next_yaml.
	//    If the chain is empty we fall back to the registry's
	//    current_state and a sentinel next_yaml so the row is
	//    still well-formed (the appender requires next_yaml != "").
	var (
		stateAfter string
		nextYAML   string
	)
	if err := store.QueryRowContext(ctx, reconcileLookupCurrentEventSQL, endpointID).Scan(&stateAfter, &nextYAML); err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			return 0, fmt.Errorf("%w: current event lookup: %v", ErrMDMReconcileAppendFailed, err)
		}
		// No events yet — fall back to the registry's current
		// state. This is a real path for freshly-enrolled
		// endpoints whose first reconcile has failed. The
		// nextYAML is a sentinel body that documents the
		// synthetic nature of the row; the next successful
		// reconcile (or the next operator edit) will replace it
		// with a real manifest.
		if err := store.QueryRowContext(ctx, reconcileLookupDefaultStateSQL, endpointID).Scan(&stateAfter); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return 0, fmt.Errorf("%w: endpoint_id=%q has no registry row", ErrMDMReconcileRegistryMissing, endpointID)
			}
			return 0, fmt.Errorf("%w: default state lookup: %v", ErrMDMReconcileAppendFailed, err)
		}
		nextYAML = "# mdm_reconcile_failure (no prior event yet)\n"
	}
	// State-after validation is deferred to NewConfigEventFromEdit
	// (event.go) and Append (appender.go) — both pre-flight
	// against the closed enum and will surface ErrEventInvalid
	// for an unknown value, which we wrap with
	// ErrMDMReconcileAppendFailed below.

	// 2. Find the registry's current config_schema_version.
	var schemaVersion string
	if err := store.QueryRowContext(ctx, reconcileLookupRegistrySQL, endpointID).Scan(&schemaVersion); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, fmt.Errorf("%w: endpoint_id=%q has no registry row", ErrMDMReconcileRegistryMissing, endpointID)
		}
		return 0, fmt.Errorf("%w: schema_version lookup: %v", ErrMDMReconcileAppendFailed, err)
	}

	// 3. Compose the audit row. operator is fixed to
	//    "system:mdm_reconcile" so the chain still shows
	//    the system attribution; the appender's pre-flight
	//    rejects state_after outside the closed enum.
	//    prev_yaml == next_yaml (no configuration change) so a
	//    future reviewer can see the failure is bookkeeping
	//    only, not a config flip.
	now := time.Now().UTC()
	prevYAML := &nextYAML // prev = current; no change
	evt, err := configevent.NewConfigEventFromEdit(
		*prevYAML,
		nextYAML,
		SystemMDMReconcileOperator,
		schemaVersion,
		stateAfter,
	)
	if err != nil {
		return 0, fmt.Errorf("%w: build event: %v", ErrMDMReconcileAppendFailed, err)
	}
	evt.EndpointID = endpointID
	// Reconcile failure is system-initiated; the new event is
	// already "applied" the moment it lands in the chain.
	evt.AppliedAt = &now
	// AckAt stays nil: no human ack is involved in a system
	// reconcile failure.

	// 4. Append. The appender will stamp EventID and return it.
	newID, err := configevent.Append(ctx, store, evt)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrMDMReconcileAppendFailed, err)
	}
	c.logger().Warn("mdm.reconcile.failure.recorded",
		slog.String("endpoint_id", endpointID),
		slog.Int64("event_id", newID),
		slog.String("state_after", stateAfter),
	)
	return newID, nil
}

// Sentinel errors RecordReconcileFailure can return. They
// compose via fmt.Errorf with %w so callers can branch on the
// broad class with errors.Is and on the specifics by reading
// err.Error().
var (
	// ErrMDMReconcileStoreMissing is returned when the caller
	// hands in a nil store. Same rationale as the appender /
	// rollback sentinels.
	ErrMDMReconcileStoreMissing = errors.New("mdm: reconcile: store is required")

	// ErrMDMReconcileEndpointIDMissing is returned when
	// endpoint_id is blank. The SQL queries have no useful
	// default; we prefer a loud failure to silent mismatch.
	ErrMDMReconcileEndpointIDMissing = errors.New("mdm: reconcile: endpoint_id is required")

	// ErrMDMReconcileRegistryMissing is returned when no
	// registry row exists for the endpoint. Without a
	// registry row the FK on endpoint_config_event would
	// reject the INSERT anyway; we surface the pre-condition
	// in user-friendly terms.
	ErrMDMReconcileRegistryMissing = errors.New("mdm: reconcile: endpoint has no registry row")

	// ErrMDMReconcileInvalidState is returned when the
	// current state's value is not in the closed enum.
	// Should not happen for a properly-enrolled endpoint, but
	// we surface it explicitly rather than corrupt the
	// audit chain.
	ErrMDMReconcileInvalidState = errors.New("mdm: reconcile: state_after is not in the closed enum")

	// ErrMDMReconcileAppendFailed wraps any error from the
	// underlying Append call. Callers branch on
	// errors.Is(err, ErrMDMReconcileAppendFailed) and read
	// err.Error() for the SQLite-level cause.
	ErrMDMReconcileAppendFailed = errors.New("mdm: reconcile: append failed")
)
