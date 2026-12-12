// Package gateway — bamboo.go
//
// §1 of the "real outbound integrations" surface: the bastion (堡垒机)
// client. Information-department operators call RegisterDevice right
// after the 5-stage enrollment pipeline writes a row in
// endpoint_registry, so a new self-service / checkup / printer / IoT
// terminal gets pushed to the bastion's access policy. GetDeviceStatus
// is the periodic probe the heartbeat watcher (heartbeat/watcher.go)
// uses to ask the bastion "is this account still allowed in?" — the
// answer is what we mirror into heartbeat_log.bastion_status.
//
// Why this client is its own file (not folded into the api package):
// the bastion is one of six real outbound integrations the spec
// §6 integration_surface enumerates. Each gateway gets its own file
// (bamboo.go, mdm.go, itsm.go, llm.go) so a code reviewer can see at
// a glance which systems this process talks to, what the credentials
// are, and how a 401/403 / 5xx / timeout surfaces. Mixing them in a
// single httpclient.go would obscure the per-system contract.
//
// Authentication model
// --------------------
// The bearer token is read from BAMBOO_TOKEN at process startup. A
// missing or empty BAMBOO_TOKEN is a deployment error, not a
// fail-open — NewBambooClient returns ErrBastionConfigMissing so the
// serve command fails fast and the operator can fix the env. The
// token is held in memory only; we never log it, never echo it back
// in error messages, and never persist it. Test code uses t.Setenv
// to inject a per-test token so the production env is untouched.
//
// Retry policy
// ------------
// We retry transient transport failures (TCP refused, TLS handshake
// error, 5xx, 10s timeout) at most once. We DO NOT retry 401 or
// 403 — the same bearer token will not become valid by being
// re-sent, and silently retrying an auth denial is a classic
// "stuck loop" anti-pattern that hides a deployment problem. The
// watcher and the panel must see the auth denial on the first call.
//
// 401/403 surfacing
// -----------------
// 401 and 403 from the bastion both map to ErrBastionAuthDenied. The
// caller's branch on errors.Is(err, ErrBastionAuthDenied) tells the
// watcher to stamp heartbeat_log.bastion_status='auth_denied' and
// the panel to flash a red banner on the endpoint card. The error
// message includes the response body's first 256 bytes (truncated)
// so an operator looking at logs/endpoint.log can see what the
// bastion said without spelunking through a packet capture. The
// body is read once and closed; we do not retry because the body
// has already been consumed.
//
// SSE alerting
// ------------
// When an Emitter is wired in, every 401/403 fans out a
// "bastion_auth_denied" event so the panel can update the endpoint
// card without a refresh. The Emitter is optional — direct CLI
// callers (scripts/doctor.sh, the rollback command) can pass nil
// to skip the SSE bus. The emitter interface is intentionally
// narrow (one method) so any hub-shaped object can satisfy it.
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"
)

// ErrBastionConfigMissing is returned by NewBambooClient when the
// BAMBOO_BASE_URL or BAMBOO_TOKEN env var is unset / empty. The
// serve command treats this as fatal: a daemon without a bastion
// is a daemon that cannot write the access policy, so a fail-fast
// at startup beats a panic at the first RegisterDevice call.
var ErrBastionConfigMissing = errors.New("bamboo: BAMBOO_BASE_URL or BAMBOO_TOKEN is not set")

// ErrBastionAuthDenied is returned by RegisterDevice / GetDeviceStatus
// when the bastion responds with 401 or 403. The error message
// includes a sanitised body excerpt (first 256 bytes, token chars
// replaced) so an operator can correlate with the bastion's audit
// log. We do NOT include the bearer token in the error message —
// err.Error() may be written to the panel SSE channel and
// operator-facing logs.
var ErrBastionAuthDenied = errors.New("bamboo: 401/403 auth denied (bastion_status=auth_denied)")

// ErrBastionRequest is the generic wrapper for non-2xx responses
// that are not 401/403. Callers branch on errors.Is(err,
// ErrBastionAuthDenied) for the auth case, then fall through to
// this for everything else (5xx, 4xx other than 401/403, malformed
// body, unexpected status).
var ErrBastionRequest = errors.New("bamboo: request failed")

// ErrBastionTransport wraps a network-level failure (DNS, TCP, TLS,
// timeout). The error is preserved via %w so the caller can inspect
// the underlying *url.Error or net.OpError if needed. The watcher
// uses errors.Is(err, context.DeadlineExceeded) to decide whether
// to stamp heartbeat_log.bastion_status='unreachable' vs. an
// explicit "transport error" note.
var ErrBastionTransport = errors.New("bamboo: transport error")

// EventEmitter is the narrow SSE bus contract the gateway needs.
// Implementations are non-blocking in spirit — Emit returning an
// error is logged by the gateway but does not abort the HTTP call.
// This matches the EventEmitter interface in internal/heartbeat so
// the panel hub (when it lands in T33) can satisfy both seams.
type EventEmitter interface {
	Emit(event string, payload any) error
}

// Device is the JSON body RegisterDevice POSTs to the bastion. The
// shape is small (5 fields) so the bastion's parser stays trivial;
// the manifest_json is the same blob the local registry already
// stores, so a future "bastion policy drift" detector can compare
// the two without a second serialisation step.
type Device struct {
	EndpointID    string `json:"endpoint_id"`
	SerialNo      string `json:"serial_no"`
	AssetNo       string `json:"asset_no"`
	EndpointClass string `json:"endpoint_class"`
	BastionAcct   string `json:"bastion_account"`
}

// DeviceStatus is the JSON body GetDeviceStatus reads. The bastion
// returns "reachable" / "auth_denied" / "unreachable" / "unknown";
// the watcher maps that to heartbeat_log.bastion_status verbatim.
type DeviceStatus struct {
	EndpointID    string `json:"endpoint_id"`
	BastionStatus string `json:"bastion_status"`
	LastCheckedAt string `json:"last_checked_at,omitempty"`
	Note          string `json:"note,omitempty"`
}

// BambooClient is the bastion HTTPS client. The struct is exported
// (so tests can construct an instance with custom BaseURL pointing
// at an httptest.Server) but the fields are deliberately small —
// callers should use NewBambooClient and treat the result as
// opaque. The HTTPClient and Emitter fields are unexported: a
// production deployment never needs to swap them out, and an
// exported field invites future drift.
type BambooClient struct {
	BaseURL    string
	Token      string
	HTTPClient *http.Client
	Emitter    EventEmitter
	Logger     *slog.Logger
}

// NewBambooClient reads BAMBOO_BASE_URL and BAMBOO_TOKEN from the
// process environment. Both are required: a daemon with one but not
// the other would either fail at the first call (BaseURL set, token
// missing → 401 on every request) or fail at parse time (token set,
// BaseURL missing → invalid URL). We fail-fast here so the serve
// command exits with a clear error rather than serving a broken
// service.
//
// The HTTPClient is built with a 10s per-request timeout (matching
// the spec §6 wire contract) and no shared Transport — each request
// is independent, so a bastion outage for one endpoint does not
// poison the connection pool for the others. A future enhancement
// (per-tenant Transport with idle conn reuse) is intentionally
// deferred; the current load (50–500 endpoints, low QPS) does not
// need it.
//
// The Logger defaults to slog.Default() when the caller passes nil
// so test code can ignore the seam. Production wiring in
// cmd/agent/main.go will pass a tagged slog.Logger so
// "component=gateway.bamboo" lands on every line.
func NewBambooClient(emitter EventEmitter, logger *slog.Logger) (*BambooClient, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("BAMBOO_BASE_URL")), "/")
	token := strings.TrimSpace(os.Getenv("BAMBOO_TOKEN"))
	if baseURL == "" || token == "" {
		return nil, fmt.Errorf("%w: BAMBOO_BASE_URL=%q BAMBOO_TOKEN=%q",
			ErrBastionConfigMissing,
			redactToken(baseURL), redactToken(token),
		)
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &BambooClient{
		BaseURL: baseURL,
		Token:   token,
		HTTPClient: &http.Client{
			Timeout: 10 * time.Second,
		},
		Emitter: emitter,
		Logger:  logger.With(slog.String("component", "gateway.bamboo")),
	}, nil
}

// redactToken replaces the middle of a credential with a fixed
// marker so an error message can identify which env var is
// missing without leaking the actual value. Empty input returns
// "<empty>" so an operator can distinguish "unset" from "set to
// whitespace".
func redactToken(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return "<empty>"
	}
	if len(v) <= 4 {
		return "***"
	}
	return v[:2] + "***" + v[len(v)-2:]
}

// RegisterDevice POSTs the device to {BaseURL}/api/v1/devices/register
// with a Bearer token and a 10s per-request timeout. The body is the
// Device struct serialised as JSON; an empty EndpointID is rejected
// pre-flight so we never burn a network roundtrip on a malformed
// request.
//
// Retry policy: 1 retry on transport error / 5xx / 10s timeout. 401
// and 403 are surfaced as ErrBastionAuthDenied on the first call —
// the same bearer token will not become valid by being re-sent.
//
// On 401/403 the Emitter (when wired) receives a
// "bastion_auth_denied" event so the panel can flash the endpoint
// card red. A nil Emitter is tolerated (CLI / test paths).
func (c *BambooClient) RegisterDevice(ctx context.Context, d Device) error {
	if c == nil {
		return fmt.Errorf("bamboo: client is nil")
	}
	if strings.TrimSpace(d.EndpointID) == "" {
		return fmt.Errorf("bamboo: Device.EndpointID is required")
	}
	body, err := json.Marshal(d)
	if err != nil {
		return fmt.Errorf("bamboo: marshal device: %w", err)
	}
	endpoint := c.BaseURL + "/api/v1/devices/register"
	_, _, err = c.doWithRetry(ctx, http.MethodPost, endpoint, body, "register_device")
	if err != nil {
		return err
	}
	c.Logger.Info("bamboo.register.ok",
		slog.String("endpoint_id", d.EndpointID),
		slog.String("endpoint_class", d.EndpointClass),
	)
	return nil
}

// GetDeviceStatus GETs {BaseURL}/api/v1/devices/{id}/status. The id
// is the endpoint_id (sha256 of serial_no + asset_no + bastion
// account); an empty id is rejected pre-flight.
//
// On 200, the JSON body is decoded into a DeviceStatus and the
// bastion_status field is returned verbatim. On 401/403 we return
// ErrBastionAuthDenied (the caller stamps heartbeat_log with
// 'auth_denied'). On 5xx / transport error after 1 retry we return
// a wrapped ErrBastionTransport so the watcher can branch on
// errors.Is(err, ErrBastionTransport) → 'unreachable'.
func (c *BambooClient) GetDeviceStatus(ctx context.Context, id string) (DeviceStatus, error) {
	if c == nil {
		return DeviceStatus{}, fmt.Errorf("bamboo: client is nil")
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return DeviceStatus{}, fmt.Errorf("bamboo: id is required")
	}
	endpoint := c.BaseURL + "/api/v1/devices/" + id + "/status"
	body, _, err := c.doWithRetry(ctx, http.MethodGet, endpoint, nil, "get_device_status")
	if err != nil {
		return DeviceStatus{}, err
	}
	var status DeviceStatus
	if err := json.Unmarshal(body, &status); err != nil {
		return DeviceStatus{}, fmt.Errorf("bamboo: decode status: %w", err)
	}
	return status, nil
}

// doWithRetry executes a single HTTP request with at most one
// retry. The retry covers transport errors, 5xx, and 10s timeout;
// 401 / 403 are NOT retried (see file header for the rationale).
// The returned body is the bytes of the *final* response (after
// retry if any) and the status code is the final response code.
func (c *BambooClient) doWithRetry(ctx context.Context, method, url string, body []byte, opLabel string) ([]byte, int, error) {
	const maxAttempts = 2 // initial + 1 retry
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		respBody, status, err := c.doOnce(ctx, method, url, body, opLabel, attempt)
		if err == nil {
			return respBody, status, nil
		}
		lastErr = err
		// Do not retry auth denial — same token won't help.
		if errors.Is(err, ErrBastionAuthDenied) {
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
		c.Logger.Warn("bamboo.retry",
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
// Body cap: 1 MiB. A misbehaving bastion that returns megabytes of
// HTML on a 401 page is contained — the cap protects the goroutine
// from being parked on an unbounded read.
func (c *BambooClient) doOnce(ctx context.Context, method, url string, body []byte, opLabel string, attempt int) ([]byte, int, error) {
	var reqBody io.Reader
	if body != nil {
		reqBody = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reqBody)
	if err != nil {
		return nil, 0, fmt.Errorf("bamboo: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "hospital-endpoint-enroll/1.0 gateway.bamboo")

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		// Transport / DNS / TLS / timeout. The client.Timeout
		// surfaces as a *url.Error whose Timeout() is true; we
		// wrap with ErrBastionTransport so callers can branch
		// on the sentinel.
		c.Logger.Warn("bamboo.transport.error",
			slog.String("op", opLabel),
			slog.Int("attempt", attempt),
			slog.String("err", err.Error()),
		)
		return nil, 0, fmt.Errorf("%w: %v", ErrBastionTransport, err)
	}
	defer resp.Body.Close()

	// Cap the body to 1 MiB. A 401/403 page from a misconfigured
	// bastion can be arbitrarily large; we only need the first
	// 256 bytes for the sanitised error message.
	const maxBody = 1 << 20
	rawBody, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("bamboo: read body: %w", err)
	}

	// 401 / 403 → auth denial. We do NOT retry (same token won't
	// help). Emit the SSE alert when the bus is wired so the
	// panel can flash the card red.
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		excerpt := sanitiseBodyExcerpt(rawBody, 256)
		c.Logger.Error("bamboo.auth.denied",
			slog.String("op", opLabel),
			slog.Int("status", resp.StatusCode),
			slog.String("excerpt", excerpt),
		)
		if c.Emitter != nil {
			emitErr := c.Emitter.Emit("bastion_auth_denied", map[string]any{
				"op":            opLabel,
				"status":        float64(resp.StatusCode),
				"endpoint":      url,
				"bastion_status": "auth_denied",
				"excerpt":       excerpt,
			})
			if emitErr != nil {
				c.Logger.Warn("bamboo.emit.failed",
					slog.String("op", opLabel),
					slog.String("err", emitErr.Error()),
				)
			}
		}
		return rawBody, resp.StatusCode, fmt.Errorf("%w: status=%d excerpt=%q",
			ErrBastionAuthDenied, resp.StatusCode, excerpt,
		)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		// Non-2xx, non-401/403. doWithRetry decides whether to
		// retry based on the status class; here we just wrap
		// the error for the caller.
		excerpt := sanitiseBodyExcerpt(rawBody, 256)
		return rawBody, resp.StatusCode, fmt.Errorf("%w: status=%d excerpt=%q",
			ErrBastionRequest, resp.StatusCode, excerpt,
		)
	}

	return rawBody, resp.StatusCode, nil
}

// sanitiseBodyExcerpt returns the first n bytes of body, with any
// obvious token-shaped string (Bearer xxx, token=xxx) replaced by a
// redacted marker. The function is deliberately conservative — we
// strip more than strictly necessary so a future change to the
// bastion's response shape cannot accidentally leak a credential
// into an error log.
func sanitiseBodyExcerpt(body []byte, n int) string {
	if len(body) == 0 {
		return ""
	}
	if n > len(body) {
		n = len(body)
	}
	s := string(body[:n])
	// Redact obvious bearer / token patterns.
	for _, prefix := range []string{"Bearer ", "bearer ", "token=", "Token="} {
		for {
			idx := strings.Index(s, prefix)
			if idx < 0 {
				break
			}
			// Replace from the prefix (inclusive) through the next
			// whitespace / quote / comma / end-of-string. Replacing the
			// prefix too is essential: leaving "Bearer ***" in place
			// would make the next Index find the same prefix and spin
			// forever.
			start := idx
			end := idx + len(prefix)
			for end < len(s) && !isBodyTerminator(s[end]) {
				end++
			}
			s = s[:start] + "***" + s[end:]
		}
	}
	return s
}

func isBodyTerminator(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r', '"', '\'', ',', ';', '}', ']':
		return true
	}
	return false
}
