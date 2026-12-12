// Package bastion is the deepened bastion (堡垒机) client (T28).
//
// It complements internal/gateway.BambooClient with two behaviours the
// enrollment control plane relies on:
//
//   - Retry policy: at most three attempts, exponential backoff with jitter,
//     ONLY for transient failures (5xx, 429, timeout). A 4xx verdict is
//     authoritative — retrying a 401/404/409 with the same request cannot
//     help and only hides a real configuration or conflict problem.
//   - Token rotation: the bearer token is read from the environment on
//     EVERY attempt, not cached at construction time. An operator rotating
//     BAMBOO_TOKEN takes effect on the very next request without a restart.
//
// Semantic error codes let callers branch with errors.Is without parsing
// status codes or response bodies.
package bastion

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"strings"
	"time"
)

// Semantic error codes. Wrapping uses %w so errors.Is works at call sites.
var (
	ErrConfigMissing = errors.New("bastion: BAMBOO_BASE_URL is required")
	ErrAuthDenied    = errors.New("bastion: auth denied (401/403)")
	ErrNotFound      = errors.New("bastion: device not found (404)")
	ErrConflict      = errors.New("bastion: device conflict (409)")
	ErrTooMany       = errors.New("bastion: rate limited (429)")
	ErrServer        = errors.New("bastion: server error (5xx/timeout)")
)

// Device is the registration body POSTed to the bastion.
type Device struct {
	EndpointID    string `json:"endpoint_id"`
	SerialNo      string `json:"serial_no"`
	AssetNo       string `json:"asset_no"`
	EndpointClass string `json:"endpoint_class"`
	BastionAcct   string `json:"bastion_account"`
}

// Client talks to the bastion HTTP API. TokenEnv names the environment
// variable that holds the bearer token; it defaults to BAMBOO_TOKEN and can
// be overridden in tests to verify rotation without touching the process env.
type Client struct {
	BaseURL    string
	TokenEnv   string
	HTTPClient *http.Client
}

// New reads BAMBOO_BASE_URL from the environment. The token is intentionally
// NOT read here — it is re-read per attempt so rotations are picked up. A
// missing base URL is a deployment error and fails fast.
func New() (*Client, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("BAMBOO_BASE_URL")), "/")
	if baseURL == "" {
		return nil, fmt.Errorf("%w: BAMBOO_BASE_URL is empty", ErrConfigMissing)
	}
	return &Client{
		BaseURL:    baseURL,
		TokenEnv:   "BAMBOO_TOKEN",
		HTTPClient: &http.Client{Timeout: 10 * time.Second},
	}, nil
}

// retryBaseDelay is the base of the exponential backoff. Kept small so the
// test suite stays fast; production retries are rare and a few milliseconds
// of extra latency on a 5xx is negligible next to the 10s request timeout.
var retryBaseDelay = 5 * time.Millisecond

const maxAttempts = 3

// Register POSTs the device to {BaseURL}/api/v1/devices/register. It returns
// nil on 2xx, a semantic error on a non-retryable verdict, or the final
// semantic error after three transient failures.
func (c *Client) Register(ctx context.Context, device Device) error {
	if c == nil {
		return fmt.Errorf("bastion: client is nil")
	}
	if strings.TrimSpace(device.EndpointID) == "" {
		return fmt.Errorf("bastion: Device.EndpointID is required")
	}
	body, err := json.Marshal(device)
	if err != nil {
		return fmt.Errorf("bastion: marshal device: %w", err)
	}
	url := c.BaseURL + "/api/v1/devices/register"
	return c.doWithRetry(ctx, http.MethodPost, url, body)
}

// doWithRetry performs up to maxAttempts requests. Only ErrTooMany (429) and
// ErrServer (5xx/timeout) are retried; every other error is returned on the
// first occurrence. Between attempts it sleeps backoff(attempt) with jitter,
// honouring ctx cancellation.
func (c *Client) doWithRetry(ctx context.Context, method, url string, body []byte) error {
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		_, err := c.doOnce(ctx, method, url, body)
		if err == nil {
			return nil
		}
		lastErr = err
		if !errors.Is(err, ErrTooMany) && !errors.Is(err, ErrServer) {
			return err
		}
		if attempt == maxAttempts-1 {
			break
		}
		select {
		case <-time.After(backoff(attempt)):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return lastErr
}

// backoff returns base * 2^attempt plus a random jitter in [0, base).
func backoff(attempt int) time.Duration {
	base := retryBaseDelay * time.Duration(1<<uint(attempt))
	return base + time.Duration(rand.Int63n(int64(retryBaseDelay)))
}

// doOnce performs exactly one HTTP request with a freshly read bearer token.
func (c *Client) doOnce(ctx context.Context, method, url string, body []byte) (int, error) {
	tokenEnv := c.TokenEnv
	if tokenEnv == "" {
		tokenEnv = "BAMBOO_TOKEN"
	}
	token := strings.TrimSpace(os.Getenv(tokenEnv))
	if token == "" {
		return 0, fmt.Errorf("%w: %s is empty", ErrAuthDenied, tokenEnv)
	}

	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return 0, fmt.Errorf("bastion: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	client := c.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		// Timeouts and transport failures are the transient class we retry.
		return 0, fmt.Errorf("%w: transport: %v", ErrServer, err)
	}
	defer resp.Body.Close()
	// Drain a bounded amount so the connection can be reused.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))

	status := resp.StatusCode
	switch {
	case status >= 200 && status < 300:
		return status, nil
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return status, fmt.Errorf("%w: status=%d", ErrAuthDenied, status)
	case status == http.StatusNotFound:
		return status, fmt.Errorf("%w: status=%d", ErrNotFound, status)
	case status == http.StatusConflict:
		return status, fmt.Errorf("%w: status=%d", ErrConflict, status)
	case status == http.StatusTooManyRequests:
		return status, fmt.Errorf("%w: status=%d", ErrTooMany, status)
	case status >= 500:
		return status, fmt.Errorf("%w: status=%d", ErrServer, status)
	default:
		return status, fmt.Errorf("%w: unexpected status=%d", ErrServer, status)
	}
}
