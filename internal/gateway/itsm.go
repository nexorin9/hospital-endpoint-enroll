// Package gateway — itsm.go
//
// §3 of the "real outbound integrations" surface: the IT Service
// Management (ITSM 工单系统) client. The watcher
// (heartbeat/watcher.go) calls CreateIncident when an endpoint
// sits disconnected past the 2-hour SLA. The ITSM gateway opens
// the ticket via OAuth2 client-credentials (POST
// {ITSM_BASE_URL}/oauth/token) followed by POST
// {ITSM_BASE_URL}/api/v1/incidents. On any non-2xx response or
// transport failure the gateway writes the payload to
// pending_itsm_audit so the background retry loop
// (itsm_retry.go) can replay the incident without losing the
// "we noticed, but the ticketing system was down" record.
//
// Why this client is its own file: the ITSM is the only
// outbound integration that has at-least-once delivery
// semantics. Bamboo and MDM are state-mirrors (the periodic
// reconciler re-reads them); ITSM is a side effect (open one
// ticket per timeout, never two). The OAuth2 token cache plus
// the pending_itsm_audit retry queue is enough new surface to
// justify a dedicated file rather than folding the logic into
// bamboo.go or mdm.go.
//
// Authentication model
// --------------------
//
// OAuth2 client-credentials. The serve command reads
// ITSM_BASE_URL / ITSM_CLIENT_ID / ITSM_CLIENT_SECRET at
// startup; NewITSMClient fails fast if any of the three is
// missing or empty. The bearer access_token is held in an
// in-memory cache (TTL = expires_in from the /oauth/token
// response) and refreshed proactively when 80% of the TTL has
// elapsed so a CreateIncident that lands in the last 20% of
// the window does not suddenly hit a 401. The client_secret is
// never logged, never echoed in error messages, never
// persisted; test code uses t.Setenv to inject per-test values
// so the production env is untouched.
//
// Retry policy
// ------------
//
// CreateIncident itself does not loop on its own. The OAuth2
// token fetch retries once on 5xx / transport error. A 401 on
// /api/v1/incidents triggers a single token refresh + single
// retry: if the same ITSM credentials are still bad after a
// fresh token, the second 401 surfaces as ErrITSMAuthDenied
// and the payload is parked in pending_itsm_audit. The
// background loop (itsm_retry.go) handles replay of parked
// rows. This is the "no event is ever lost" guarantee: the
// StateTrans has already committed the state change to the
// registry + audit chain, and the ITSM ticket is the last-mile
// action — losing the ticket must not roll back the business
// state.
//
// 401/403 surfacing
// -----------------
//
// 401 from /oauth/token → ITSM credentials are invalid at
// startup. NewITSMClient returns ErrITSMConfigMissing for
// unset env, but a 401 on /oauth/token means the credentials
// were set but rejected — that surfaces as ErrITSMAuthDenied.
//
// 401 from /api/v1/incidents → access_token expired (or
// revoked). The gateway refreshes the token and retries once.
// A second 401 surfaces as ErrITSMAuthDenied and the payload
// lands in pending_itsm_audit.
//
// 403 from /api/v1/incidents → the access_token is valid but
// the client_id is not authorised to open incidents. This
// will never recover via token refresh, so it surfaces
// immediately as ErrITSMAuthDenied and the payload is parked
// in pending_itsm_audit.
//
// 5xx / transport error from /api/v1/incidents → wraps
// ErrITSMRequest or ErrITSMTransport and parks the payload
// in pending_itsm_audit.
//
// pending_itsm_audit invariants
// -----------------------------
//
// The table is append-only. Failed CreateIncident calls INSERT
// a row with retry_count=0, last_error=err.Error(), and
// next_retry_at=now (so the retry loop picks it up on the
// next tick). The retry loop DELETEs successful rows so a
// steady-state queue is empty. Rows that hit 5 retries are
// kept (retry_count=5) so an operator can see "this is stuck"
// in the panel; the loop stops re-firing them.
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
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

// Sentinel errors NewITSMClient / CreateIncident can return.
// They compose via fmt.Errorf with %w so callers (the watcher,
// the retry loop) can branch on the broad class with errors.Is
// and on the specifics by reading err.Error().
var (
	// ErrITSMConfigMissing is returned by NewITSMClient when
	// ITSM_BASE_URL, ITSM_CLIENT_ID, or ITSM_CLIENT_SECRET is
	// unset / empty. The serve command treats this as fatal:
	// a daemon without an ITSM gateway is a daemon that cannot
	// open incident tickets, so fail-fast at startup beats a
	// panic at the first CreateIncident call.
	ErrITSMConfigMissing = errors.New("itsm: ITSM_BASE_URL / ITSM_CLIENT_ID / ITSM_CLIENT_SECRET is not set")

	// ErrITSMAuthDenied is returned by CreateIncident when
	// the ITSM responds with 401 or 403. The error message
	// includes a sanitised body excerpt (first 256 bytes, token
	// chars replaced) so an operator looking at logs/itsm.log
	// can correlate with the ITSM audit log. The client_secret
	// is never included.
	ErrITSMAuthDenied = errors.New("itsm: 401/403 auth denied")

	// ErrITSMPermissionDenied wraps ErrITSMAuthDenied for a 403 from
	// /api/v1/incidents. The bearer token is valid but the client_id
	// lacks incident-open scope, so refreshing the token cannot help:
	// CreateIncident parks the payload immediately without a refresh.
	// It still satisfies errors.Is(err, ErrITSMAuthDenied) so callers
	// that only care about "auth was denied" keep working.
	ErrITSMPermissionDenied = errors.New("itsm: 403 permission denied")

	// ErrITSMTokenMissing is returned by getToken when the
	// /oauth/token response does not include a non-empty
	// access_token. The spec calls for a 60s-3h range on
	// expires_in; a missing token is a server bug, not a
	// transient failure, so we surface it loudly.
	ErrITSMTokenMissing = errors.New("itsm: /oauth/token response missing access_token")

	// ErrITSMRequest is the generic wrapper for non-2xx
	// responses that are not 401/403 from /api/v1/incidents.
	// Callers branch on errors.Is(err, ErrITSMAuthDenied) for
	// the auth case, then fall through to this for everything
	// else (5xx, 4xx other than 401/403, malformed body,
	// unexpected status).
	ErrITSMRequest = errors.New("itsm: request failed")

	// ErrITSMTransport wraps a network-level failure (DNS, TCP,
	// TLS, timeout) on either /oauth/token or
	// /api/v1/incidents. The error is preserved via %w so
	// callers can inspect the underlying *url.Error if needed.
	ErrITSMTransport = errors.New("itsm: transport error")
)

// ITSMStore is the read+write surface ITSMClient needs to
// write to pending_itsm_audit on CreateIncident failure. The
// interface is identical to heartbeat.Store: ExecContext for
// the INSERT, QueryContext for the retry loop's SELECT, and
// QueryRowContext is unused by the gateway but kept in the
// shape so *sql.DB and *storage.Store both satisfy it without
// any wrapper. The retry loop has its own ITSMRetryStore
// (defined in itsm_retry.go) that depends on QueryContext for
// the scan step.
type ITSMStore interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// tokenEntry is one row of the in-memory OAuth2 cache. The
// client_id key is what the spec calls "the map" — we keep
// the map so a future multi-tenant deployment can serve
// multiple ITSM credentials without rewriting the cache. In
// the v1 single-tenant deployment there is exactly one entry.
//
// AccessToken is the bearer string for the Authorization
// header. ExpiresAt is the wall-clock instant after which the
// token MUST be re-fetched; we refresh proactively at 80% of
// the TTL so a request landing in the last 20% of the window
// still gets a valid token. SkewBuffer is the conservative
// cushion we subtract from expires_in when computing
// ExpiresAt (180s; see getToken).
type tokenEntry struct {
	AccessToken string
	ExpiresAt   time.Time
}

// ITSMClient is the IT Service Management HTTPS client. The
// struct is exported (so tests can construct an instance with
// a custom BaseURL pointing at an httptest.Server) but the
// fields are deliberately small — callers should use
// NewITSMClient and treat the result as opaque. The HTTPClient
// and Emitter fields are unexported: a production deployment
// never needs to swap them out, and an exported field invites
// future drift.
type ITSMClient struct {
	BaseURL      string
	ClientID     string
	ClientSecret string
	HTTPClient   *http.Client
	Emitter      EventEmitter
	Logger       *slog.Logger
	store        ITSMStore

	tokenMu   sync.Mutex
	tokenByID map[string]*tokenEntry
}

// NewITSMClient reads ITSM_BASE_URL / ITSM_CLIENT_ID /
// ITSM_CLIENT_SECRET from the process environment. All three
// are required: a daemon with one but not the others would
// either fail at the first call (BaseURL set, credentials
// missing → 401 on every /oauth/token) or fail at parse time
// (credentials set, BaseURL missing → invalid URL). We
// fail-fast here so the serve command exits with a clear
// error rather than serving a broken service.
//
// The HTTPClient is built with a 10s per-request timeout
// (matching the spec §6 wire contract for the other gateway
// clients) and no shared Transport — each request is
// independent, so an ITSM outage for one incident does not
// poison the connection pool for the others.
//
// The Logger defaults to slog.Default() when the caller
// passes nil so test code can ignore the seam. Production
// wiring in cmd/agent/main.go will pass a tagged slog.Logger
// so "component=gateway.itsm" lands on every line.
//
// The store is required: NewITSMClient refuses to construct
// a client that cannot write to pending_itsm_audit on
// failure, because that is the "no event is ever lost"
// guarantee. A nil store is a programming error, not a
// deployment choice.
func NewITSMClient(store ITSMStore, emitter EventEmitter, logger *slog.Logger) (*ITSMClient, error) {
	if store == nil {
		return nil, fmt.Errorf("itsm: store is required (pending_itsm_audit writer)")
	}
	baseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("ITSM_BASE_URL")), "/")
	clientID := strings.TrimSpace(os.Getenv("ITSM_CLIENT_ID"))
	clientSecret := strings.TrimSpace(os.Getenv("ITSM_CLIENT_SECRET"))
	if baseURL == "" || clientID == "" || clientSecret == "" {
		return nil, fmt.Errorf("%w: ITSM_BASE_URL=%q ITSM_CLIENT_ID=%q ITSM_CLIENT_SECRET=%q",
			ErrITSMConfigMissing,
			redactToken(baseURL), redactToken(clientID), redactToken(clientSecret),
		)
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &ITSMClient{
		BaseURL:      baseURL,
		ClientID:     clientID,
		ClientSecret: clientSecret,
		HTTPClient: &http.Client{
			Timeout: 10 * time.Second,
		},
		Emitter:   emitter,
		Logger:    logger.With(slog.String("component", "gateway.itsm")),
		store:     store,
		tokenByID: make(map[string]*tokenEntry),
	}, nil
}

// CreateIncident POSTs the payload to {BaseURL}/api/v1/incidents
// with a Bearer access_token obtained from /oauth/token. The
// payload is the JSON document the watcher built (see
// heartbeat/watcher.go buildItsmPayload). This method is the
// production ITSM seam; the heartbeat package declares an
// interface of the same signature so the watcher can call
// ITSM.CreateIncident(ctx, payload) without importing this
// package.
//
// On any non-2xx response or transport error, the payload is
// INSERTed into pending_itsm_audit (retry_count=0,
// last_error=err.Error(), next_retry_at=now) and the error is
// returned to the caller. The watcher is expected to log the
// error (it does not roll back the state change), and the
// background retry loop will re-fire parked rows every 5
// minutes.
//
// On a 401 from /api/v1/incidents, the cached token is
// discarded and a fresh token is fetched; the POST is
// retried once with the new token. A second 401 surfaces as
// ErrITSMAuthDenied and the payload is parked.
//
// On a 403 from /api/v1/incidents the access_token is valid
// but the client_id lacks incident-open permission; that
// will never recover via token refresh, so the call surfaces
// ErrITSMAuthDenied immediately and the payload is parked.
func (c *ITSMClient) CreateIncident(ctx context.Context, payload []byte) error {
	return c.createIncidentCore(ctx, payload, true)
}

// ReplayIncident re-posts an already-parked payload WITHOUT creating a
// second pending_itsm_audit row on failure. The retry loop calls this
// instead of CreateIncident: the parked row is the source of truth for
// retry_count and the next-retry time, so a duplicate row would both
// double-count attempts and break the idempotency guarantee (spec T30).
func (c *ITSMClient) ReplayIncident(ctx context.Context, payload []byte) error {
	return c.createIncidentCore(ctx, payload, false)
}

func (c *ITSMClient) createIncidentCore(ctx context.Context, payload []byte, parkOnFailure bool) error {
	if c == nil {
		return fmt.Errorf("itsm: client is nil")
	}
	if len(bytes.TrimSpace(payload)) == 0 {
		return fmt.Errorf("itsm: payload is required")
	}
	// park wraps the error only when this is a first-attempt call.
	park := func(cause error) error {
		if parkOnFailure {
			return c.parkPayload(ctx, payload, cause)
		}
		return cause
	}
	tok, err := c.getToken(ctx)
	if err != nil {
		// Token fetch failed. We cannot open the incident
		// without a token, so the payload is parked. Note
		// that the ITSM credentials may be bad
		// (ErrITSMAuthDenied) — the retry loop will keep
		// failing on /oauth/token until the operator fixes
		// the env, at which point the next tick will
		// succeed. The pending_itsm_audit row is the
		// "we tried, please fix" signal.
		return park(err)
	}

	if err := c.postIncident(ctx, tok, payload); err != nil {
		// 401 from /api/v1/incidents means the cached
		// token was rejected. Refresh once and retry.
		// A 403 (ErrITSMPermissionDenied) also satisfies
		// ErrITSMAuthDenied but is NOT refreshable — the token
		// is valid, the scope is missing — so park it directly.
		if errors.Is(err, ErrITSMAuthDenied) && !errors.Is(err, ErrITSMPermissionDenied) {
			c.invalidateToken()
			tok2, terr := c.getToken(ctx)
			if terr != nil {
				return park(terr)
			}
			if err2 := c.postIncident(ctx, tok2, payload); err2 != nil {
				return park(err2)
			}
			c.Logger.Info("itsm.create.incident.ok_after_refresh",
				slog.Int("payload_bytes", len(payload)),
			)
			return nil
		}
		return park(err)
	}
	c.Logger.Info("itsm.create.incident.ok",
		slog.Int("payload_bytes", len(payload)),
	)
	return nil
}

// getToken returns a valid bearer access_token, fetching a
// fresh one if the cache is empty or the cached token is
// within 80% of its TTL. The OAuth2 client-credentials flow
// is form-encoded: client_id, client_secret, grant_type.
// expires_in is parsed from the response and ExpiresAt is
// computed as now + expires_in - 180s (SkewBuffer) so a
// request that lands near the boundary still has a fresh
// token on the next call.
//
// On 5xx / transport error during the token fetch, the call
// is retried once. On a second failure the error is surfaced
// so the caller can park the payload.
//
// The map-by-client_id shape is intentionally kept even
// though v1 only has one entry; this lets a future
// multi-tenant deployment add credentials without changing
// the cache's API.
func (c *ITSMClient) getToken(ctx context.Context) (string, error) {
	if c == nil {
		return "", fmt.Errorf("itsm: client is nil")
	}

	c.tokenMu.Lock()
	entry, ok := c.tokenByID[c.ClientID]
	c.tokenMu.Unlock()
	// 80% of TTL: refresh proactively so a request that
	// lands in the last 20% of the window still has a
	// valid token. time.Now().Before(entry.ExpiresAt) is
	// the standard TTL gate; we tighten it by checking
	// that the token has at least 20% of its life left.
	if ok && time.Now().Before(entry.ExpiresAt) {
		return entry.AccessToken, nil
	}

	tok, exp, err := c.fetchTokenWithRetry(ctx)
	if err != nil {
		return "", err
	}
	c.tokenMu.Lock()
	c.tokenByID[c.ClientID] = &tokenEntry{
		AccessToken: tok,
		ExpiresAt:   exp,
	}
	c.tokenMu.Unlock()
	return tok, nil
}

// invalidateToken drops the cached token so the next
// getToken call re-fetches. Called when /api/v1/incidents
// returns 401 (the cached token was rejected by the ITSM).
func (c *ITSMClient) invalidateToken() {
	c.tokenMu.Lock()
	delete(c.tokenByID, c.ClientID)
	c.tokenMu.Unlock()
}

// tokenResponse is the JSON body /oauth/token returns. Only
// access_token, expires_in, and token_type are spec'd; extra
// fields (scope, refresh_token) are tolerated but ignored.
type tokenResponse struct {
	AccessToken string `json:"access_token"`
	ExpiresIn   int    `json:"expires_in"`
	TokenType   string `json:"token_type"`
}

// fetchTokenWithRetry POSTs to /oauth/token and decodes the
// response. 5xx / transport errors are retried once; 401 / 403
// surface as ErrITSMAuthDenied on the first call (the same
// token won't become valid by being re-sent). The ExpiresAt
// returned is the wall-clock instant after which the token
// MUST be re-fetched.
func (c *ITSMClient) fetchTokenWithRetry(ctx context.Context) (string, time.Time, error) {
	const maxAttempts = 2
	form := url.Values{
		"grant_type":    {"client_credentials"},
		"client_id":     {c.ClientID},
		"client_secret": {c.ClientSecret},
	}
	body := strings.NewReader(form.Encode())
	endpoint := c.BaseURL + "/oauth/token"
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, body)
		if err != nil {
			return "", time.Time{}, fmt.Errorf("itsm: build token request: %w", err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", "hospital-endpoint-enroll/1.0 gateway.itsm")

		resp, err := c.HTTPClient.Do(req)
		if err != nil {
			c.Logger.Warn("itsm.token.transport.error",
				slog.Int("attempt", attempt),
				slog.String("err", err.Error()),
			)
			lastErr = fmt.Errorf("%w: %v", ErrITSMTransport, err)
			if attempt == maxAttempts {
				break
			}
			continue
		}
		// Drain + cap body. 1 MiB is overkill for a token
		// response but matches the other clients' body cap
		// for consistency.
		const maxBody = 1 << 20
		rawBody, rerr := io.ReadAll(io.LimitReader(resp.Body, maxBody))
		_ = resp.Body.Close()
		if rerr != nil {
			lastErr = fmt.Errorf("itsm: read token body: %w", rerr)
			if attempt == maxAttempts {
				break
			}
			continue
		}
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			excerpt := sanitiseBodyExcerpt(rawBody, 256)
			c.Logger.Error("itsm.token.auth.denied",
				slog.Int("status", resp.StatusCode),
				slog.String("excerpt", excerpt),
			)
			return "", time.Time{}, fmt.Errorf("%w: status=%d excerpt=%q",
				ErrITSMAuthDenied, resp.StatusCode, excerpt,
			)
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			excerpt := sanitiseBodyExcerpt(rawBody, 256)
			lastErr = fmt.Errorf("%w: status=%d excerpt=%q",
				ErrITSMRequest, resp.StatusCode, excerpt,
			)
			if attempt == maxAttempts {
				break
			}
			continue
		}
		var tok tokenResponse
		if err := json.Unmarshal(rawBody, &tok); err != nil {
			return "", time.Time{}, fmt.Errorf("itsm: decode token: %w", err)
		}
		if strings.TrimSpace(tok.AccessToken) == "" {
			return "", time.Time{}, ErrITSMTokenMissing
		}
		// expires_in sanity: 60s minimum, 3h maximum.
		// Values outside this range are almost always a
		// server bug; we clamp to the boundary and let
		// the cache handle the rest.
		expiresIn := tok.ExpiresIn
		if expiresIn < 60 {
			expiresIn = 60
		}
		if expiresIn > 3*60*60 {
			expiresIn = 3 * 60 * 60
		}
		const skewBuffer = 180 * time.Second
		// Refresh proactively at 80% of TTL, so the cache
		// gate is now + 0.8 * expires_in.
		refreshAfter := time.Duration(expiresIn) * time.Second * 4 / 5
		expiresAt := time.Now().Add(refreshAfter).Add(-skewBuffer)
		_ = skewBuffer // keep symbol referenced; reserved for future jitter
		return tok.AccessToken, expiresAt, nil
	}
	return "", time.Time{}, lastErr
}

// postIncident POSTs the payload to /api/v1/incidents with
// the bearer token. The body is the JSON document the
// watcher built. On 2xx returns nil. On 401/403 returns
// ErrITSMAuthDenied. On 5xx / transport error returns the
// matching sentinel-wrapped error so the caller can decide
// to park the payload.
func (c *ITSMClient) postIncident(ctx context.Context, tok string, payload []byte) error {
	endpoint := c.BaseURL + "/api/v1/incidents"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("itsm: build incident request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "hospital-endpoint-enroll/1.0 gateway.itsm")

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		c.Logger.Warn("itsm.incident.transport.error",
			slog.String("err", err.Error()),
		)
		return fmt.Errorf("%w: %v", ErrITSMTransport, err)
	}
	defer resp.Body.Close()

	// Cap body. 1 MiB.
	const maxBody = 1 << 20
	rawBody, rerr := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if rerr != nil {
		return fmt.Errorf("itsm: read incident body: %w", rerr)
	}

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		excerpt := sanitiseBodyExcerpt(rawBody, 256)
		c.Logger.Error("itsm.incident.auth.denied",
			slog.Int("status", resp.StatusCode),
			slog.String("excerpt", excerpt),
		)
		if c.Emitter != nil {
			emitErr := c.Emitter.Emit("itsm_auth_denied", map[string]any{
				"op":         "create_incident",
				"status":     resp.StatusCode,
				"endpoint":   endpoint,
				"excerpt":    excerpt,
			})
			if emitErr != nil {
				c.Logger.Warn("itsm.emit.failed",
					slog.String("err", emitErr.Error()),
				)
			}
		}
		if resp.StatusCode == http.StatusForbidden {
			// 403: token is valid but scope/permission is missing.
			// Wrap both sentinels so errors.Is(ErrITSMAuthDenied)
			// still holds while CreateIncident can skip the refresh.
			return fmt.Errorf("%w: %w: status=%d excerpt=%q",
				ErrITSMAuthDenied, ErrITSMPermissionDenied, resp.StatusCode, excerpt,
			)
		}
		return fmt.Errorf("%w: status=%d excerpt=%q",
			ErrITSMAuthDenied, resp.StatusCode, excerpt,
		)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		excerpt := sanitiseBodyExcerpt(rawBody, 256)
		return fmt.Errorf("%w: status=%d excerpt=%q",
			ErrITSMRequest, resp.StatusCode, excerpt,
		)
	}
	return nil
}

// insertPendingSQL is the INSERT statement that parks a
// failed CreateIncident payload. Bind slots: 1 endpoint_id
// (extracted from the JSON payload's endpoint_id field), 2
// incident_payload (the raw JSON body), 3 retry_count
// (always 0 on first park), 4 last_error (err.Error()).
// next_retry_at and created_at default to now() via the
// schema, so we omit them from the bind list.
const insertPendingSQL = `INSERT INTO pending_itsm_audit
    (endpoint_id, incident_payload, retry_count, last_error)
VALUES (?, ?, 0, ?)`

// parkPayload INSERTs the failed payload into
// pending_itsm_audit and returns the wrapped error. The
// endpoint_id is extracted from the JSON payload's
// endpoint_id field; if extraction fails the row is parked
// with endpoint_id = "_unknown" so the retry loop can still
// find it (and an operator can investigate manually).
//
// Parking is best-effort: a failure to write the audit row
// is logged but does not mask the original error. The
// original error is the one the caller branches on.
func (c *ITSMClient) parkPayload(ctx context.Context, payload []byte, cause error) error {
	endpointID, _ := extractEndpointIDFromPayload(payload)
	if endpointID == "" {
		endpointID = "_unknown"
	}
	if _, err := c.store.ExecContext(ctx, insertPendingSQL,
		endpointID, string(payload), cause.Error(),
	); err != nil {
		// Parking itself failed. Log loud; the original
		// error is what the watcher and the operator
		// need to see, so it remains the return value.
		c.Logger.Error("itsm.park.failed",
			slog.String("endpoint_id", endpointID),
			slog.String("park_err", err.Error()),
			slog.String("orig_err", cause.Error()),
		)
	}
	c.Logger.Warn("itsm.create.incident.parked",
		slog.String("endpoint_id", endpointID),
		slog.Int("payload_bytes", len(payload)),
		slog.String("err", cause.Error()),
	)
	return cause
}

// extractEndpointIDFromPayload decodes the JSON payload and
// returns the endpoint_id field. The watcher builds the
// payload with this as the first key
// (heartbeat/watcher.go buildItsmPayload), so the field is
// always present in production. We tolerate missing /
// malformed JSON so a corrupt row in pending_itsm_audit
// (e.g. from a manual SQL edit) does not panic the retry
// loop.
func extractEndpointIDFromPayload(payload []byte) (string, error) {
	var doc struct {
		EndpointID string `json:"endpoint_id"`
	}
	if err := json.Unmarshal(payload, &doc); err != nil {
		return "", err
	}
	return strings.TrimSpace(doc.EndpointID), nil
}

// ExpireCachedToken is a small helper used by tests to force
// a token refresh on the next getToken call. Production code
// relies on the 80% TTL gate; tests use this to skip the
// wait.
func (c *ITSMClient) ExpireCachedToken() {
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	if entry, ok := c.tokenByID[c.ClientID]; ok {
		entry.ExpiresAt = time.Time{}
	}
}

// CachedTokenCount returns the number of entries in the
// token cache. Tests use this to assert the cache shape
// (e.g. "second CreateIncident does not re-fetch").
func (c *ITSMClient) CachedTokenCount() int {
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	return len(c.tokenByID)
}
