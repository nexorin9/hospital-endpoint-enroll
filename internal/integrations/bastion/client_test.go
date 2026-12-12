package bastion_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/integrations/bastion"
)

var sampleDevice = bastion.Device{
	EndpointID:    "ep-1",
	SerialNo:      "SN-1",
	AssetNo:       "ZC-1",
	EndpointClass: "self_service",
	BastionAcct:   "acct-1",
}

func newClient(t *testing.T, handler http.HandlerFunc) *bastion.Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	t.Setenv("BAMBOO_TOKEN", "test-token")
	return &bastion.Client{
		BaseURL:    server.URL,
		TokenEnv:   "BAMBOO_TOKEN",
		HTTPClient: &http.Client{Timeout: 2 * time.Second},
	}
}

func TestRegisterSuccess200(t *testing.T) {
	var method, path, auth string
	var body bastion.Device
	client := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		method, path, auth = r.Method, r.URL.Path, r.Header.Get("Authorization")
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	})
	if err := client.Register(context.Background(), sampleDevice); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if method != http.MethodPost || path != "/api/v1/devices/register" {
		t.Errorf("unexpected request %s %s", method, path)
	}
	if auth != "Bearer test-token" {
		t.Errorf("unexpected Authorization header %q", auth)
	}
	if body != sampleDevice {
		t.Errorf("body = %+v, want %+v", body, sampleDevice)
	}
}

func TestRegisterAuthDeniedNoRetry(t *testing.T) {
	calls := 0
	client := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusUnauthorized)
	})
	err := client.Register(context.Background(), sampleDevice)
	if !errors.Is(err, bastion.ErrAuthDenied) {
		t.Fatalf("expected ErrAuthDenied, got %v", err)
	}
	if calls != 1 {
		t.Fatalf("4xx must not be retried, got %d calls", calls)
	}
}

func TestRegisterNotFoundAndConflictNoRetry(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		want   error
	}{
		{"not_found", http.StatusNotFound, bastion.ErrNotFound},
		{"conflict", http.StatusConflict, bastion.ErrConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			client := newClient(t, func(w http.ResponseWriter, r *http.Request) {
				calls++
				w.WriteHeader(tc.status)
			})
			err := client.Register(context.Background(), sampleDevice)
			if !errors.Is(err, tc.want) {
				t.Fatalf("status %d: expected %v, got %v", tc.status, tc.want, err)
			}
			if calls != 1 {
				t.Fatalf("status %d must not be retried, got %d calls", tc.status, calls)
			}
		})
	}
}

func TestRegisterTooManyRetriesThenFails(t *testing.T) {
	calls := 0
	client := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusTooManyRequests)
	})
	err := client.Register(context.Background(), sampleDevice)
	if !errors.Is(err, bastion.ErrTooMany) {
		t.Fatalf("expected ErrTooMany, got %v", err)
	}
	if calls != 3 {
		t.Fatalf("429 should be retried up to 3 attempts, got %d", calls)
	}
}

func TestRegisterServerErrorEventuallySucceeds(t *testing.T) {
	calls := 0
	client := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls < 3 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	if err := client.Register(context.Background(), sampleDevice); err != nil {
		t.Fatalf("Register should succeed on third attempt: %v", err)
	}
	if calls != 3 {
		t.Fatalf("expected 3 attempts, got %d", calls)
	}
}

func TestRegisterTimeoutRetries(t *testing.T) {
	calls := 0
	client := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		time.Sleep(120 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	})
	client.HTTPClient.Timeout = 25 * time.Millisecond
	err := client.Register(context.Background(), sampleDevice)
	if !errors.Is(err, bastion.ErrServer) {
		t.Fatalf("timeout should surface as ErrServer, got %v", err)
	}
	if calls != 3 {
		t.Fatalf("timeout should be retried up to 3 attempts, got %d", calls)
	}
}

func TestTokenRotationReadPerRequest(t *testing.T) {
	var mu sync.Mutex
	var auths []string
	client := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		auths = append(auths, r.Header.Get("Authorization"))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	if err := client.Register(context.Background(), sampleDevice); err != nil {
		t.Fatal(err)
	}
	t.Setenv("BAMBOO_TOKEN", "rotated-token")
	if err := client.Register(context.Background(), sampleDevice); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(auths) != 2 || auths[0] != "Bearer test-token" || auths[1] != "Bearer rotated-token" {
		t.Fatalf("token rotation not observed: %v", auths)
	}
}

func TestNewRequiresBaseURL(t *testing.T) {
	t.Setenv("BAMBOO_BASE_URL", "")
	if _, err := bastion.New(); !errors.Is(err, bastion.ErrConfigMissing) {
		t.Fatalf("expected ErrConfigMissing, got %v", err)
	}
	t.Setenv("BAMBOO_BASE_URL", "http://bastion.example")
	client, err := bastion.New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if client.TokenEnv != "BAMBOO_TOKEN" || client.HTTPClient == nil {
		t.Fatalf("unexpected client: %+v", client)
	}
}
