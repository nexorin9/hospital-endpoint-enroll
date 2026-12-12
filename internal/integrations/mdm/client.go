// Package mdm is the deepened MDM client and periodic reconciler (T29).
//
// Two behaviours matter for the hospital control plane:
//
//   - ListAll follows the MDM's cursor-style pagination until next_page is
//     zero, so a device on page 3 is never silently missed.
//   - Reconcile classifies drift into four distinct kinds. Crucially, a
//     transient platform outage is an ERROR, not a flood of "local_missing"
//     verdicts: ReconcileFromPlatform refuses to diff a failed listing.
package mdm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// Semantic error codes.
var (
	ErrConfigMissing = errors.New("mdm: MDM_BASE_URL is required")
	ErrAuthDenied    = errors.New("mdm: auth denied (401/403)")
	ErrServer        = errors.New("mdm: server error / transport failure")
)

// Client is the MDM HTTP client. TokenEnv names the bearer-token env var
// (default MDM_TOKEN) and is re-read per request to support rotation.
type Client struct {
	BaseURL    string
	TokenEnv   string
	HTTPClient *http.Client
}

// New reads MDM_BASE_URL from the environment; a missing base URL fails fast.
func New() (*Client, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("MDM_BASE_URL")), "/")
	if baseURL == "" {
		return nil, fmt.Errorf("%w: MDM_BASE_URL is empty", ErrConfigMissing)
	}
	return &Client{
		BaseURL:    baseURL,
		TokenEnv:   "MDM_TOKEN",
		HTTPClient: &http.Client{Timeout: 10 * time.Second},
	}, nil
}

// Device is one row from the platform's paginated device list.
type Device struct {
	EndpointID    string `json:"endpoint_id"`
	MDMStatus     string `json:"mdm_status"`
	PolicyVersion string `json:"policy_version"`
	LastCheckedAt string `json:"last_checked_at,omitempty"`
}

type listEnvelope struct {
	Devices  []Device `json:"devices"`
	NextPage int      `json:"next_page"`
}

// maxPages bounds a misbehaving MDM that keeps returning a non-zero next_page.
const maxPages = 10000

// ListAll walks every page of GET /api/v1/devices and returns the flattened
// device list. An empty platform is a valid (empty) result; an unreachable
// platform returns ErrServer / ErrAuthDenied.
func (c *Client) ListAll(ctx context.Context) ([]Device, error) {
	if c == nil {
		return nil, fmt.Errorf("mdm: client is nil")
	}
	baseURL := strings.TrimRight(c.BaseURL, "/")
	all := make([]Device, 0)
	page := 1
	visited := 0
	for page > 0 {
		visited++
		if visited > maxPages {
			return nil, fmt.Errorf("%w: pagination did not terminate", ErrServer)
		}
		url := baseURL + "/api/v1/devices?page=" + strconv.Itoa(page) + "&limit=2"
		body, err := c.doOnce(ctx, url)
		if err != nil {
			return nil, err
		}
		var envelope listEnvelope
		if len(strings.TrimSpace(string(body))) > 0 {
			if err := json.Unmarshal(body, &envelope); err != nil {
				return nil, fmt.Errorf("mdm: decode devices: %w", err)
			}
		}
		all = append(all, envelope.Devices...)
		page = envelope.NextPage
	}
	return all, nil
}

// doOnce performs one GET with a freshly read bearer token.
func (c *Client) doOnce(ctx context.Context, url string) ([]byte, error) {
	tokenEnv := c.TokenEnv
	if tokenEnv == "" {
		tokenEnv = "MDM_TOKEN"
	}
	token := strings.TrimSpace(os.Getenv(tokenEnv))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("mdm: build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")

	client := c.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrServer, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("mdm: read body: %w", err)
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, fmt.Errorf("%w: status=%d", ErrAuthDenied, resp.StatusCode)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("%w: status=%d", ErrServer, resp.StatusCode)
	}
	return body, nil
}

// ReconcileFromPlatform is the safe production entry point: if the platform
// cannot be listed, it returns the error and NO differences. This is what
// prevents a brief MDM outage from being misread as "every local device is
// missing from the platform".
func ReconcileFromPlatform(ctx context.Context, c *Client, local map[string]bool) ([]Difference, error) {
	devices, err := c.ListAll(ctx)
	if err != nil {
		return nil, err
	}
	return Reconcile(ctx, devices, local)
}
