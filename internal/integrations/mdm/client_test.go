package mdm_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/integrations/mdm"
)

func newClient(t *testing.T, handler http.HandlerFunc) *mdm.Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	t.Setenv("MDM_TOKEN", "mdm-token")
	return &mdm.Client{
		BaseURL:    server.URL,
		TokenEnv:   "MDM_TOKEN",
		HTTPClient: &http.Client{Timeout: 2 * time.Second},
	}
}

func TestListAllPaginatesThreePages(t *testing.T) {
	requests := 0
	client := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		requests++
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		if got := r.Header.Get("Authorization"); got != "Bearer mdm-token" {
			t.Errorf("unexpected Authorization %q", got)
		}
		switch page {
		case 1:
			fmt.Fprint(w, `{"devices":[{"endpoint_id":"p1-a","mdm_status":"connected","policy_version":"2.1.0"},{"endpoint_id":"p1-b","mdm_status":"connected","policy_version":"2.1.0"}],"next_page":2}`)
		case 2:
			fmt.Fprint(w, `{"devices":[{"endpoint_id":"p2-a","mdm_status":"checking","policy_version":"2.0.0"},{"endpoint_id":"p2-b","mdm_status":"connected","policy_version":"2.1.0"}],"next_page":3}`)
		case 3:
			fmt.Fprint(w, `{"devices":[{"endpoint_id":"p3-a","mdm_status":"connected","policy_version":"2.1.0"}],"next_page":0}`)
		default:
			t.Errorf("unexpected page %d", page)
		}
	})
	devices, err := client.ListAll(context.Background())
	if err != nil {
		t.Fatalf("ListAll: %v", err)
	}
	if requests != 3 {
		t.Fatalf("expected 3 page requests, got %d", requests)
	}
	if len(devices) != 5 {
		t.Fatalf("expected 5 devices across 3 pages, got %d: %+v", len(devices), devices)
	}
	seen := map[string]bool{}
	for _, d := range devices {
		seen[d.EndpointID] = true
	}
	for _, id := range []string{"p1-a", "p2-a", "p3-a"} {
		if !seen[id] {
			t.Errorf("device %s from a later page was missed", id)
		}
	}
}

func TestListAllServerError(t *testing.T) {
	client := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	if _, err := client.ListAll(context.Background()); !errors.Is(err, mdm.ErrServer) {
		t.Fatalf("expected ErrServer, got %v", err)
	}
}

func TestReconcileFourDifferenceKinds(t *testing.T) {
	devices := []mdm.Device{
		{EndpointID: "extra-1", MDMStatus: "connected", PolicyVersion: "2.1.0"},
		{EndpointID: "drift-1", MDMStatus: "disabled", PolicyVersion: "2.1.0"},
		{EndpointID: "behind-1", MDMStatus: "connected", PolicyVersion: "1.9.0"},
		{EndpointID: "ok-1", MDMStatus: "connected", PolicyVersion: "2.1.0"},
	}
	local := map[string]bool{
		"drift-1":   true,
		"behind-1":  true,
		"ok-1":      true,
		"missing-1": false,
	}
	diffs, err := mdm.Reconcile(context.Background(), devices, local)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	byID := map[string]mdm.Difference{}
	for _, d := range diffs {
		byID[d.EndpointID] = d
	}
	want := map[string]string{
		"extra-1":   mdm.DiffPlatformExtra,
		"drift-1":   mdm.DiffRefDrift,
		"behind-1":  mdm.DiffPolicyBehind,
		"missing-1": mdm.DiffLocalMissing,
	}
	for id, kind := range want {
		got, ok := byID[id]
		if !ok || got.Kind != kind {
			t.Errorf("device %s: got %+v, want kind %s", id, got, kind)
		}
	}
	if _, ok := byID["ok-1"]; ok {
		t.Error("ok-1 should not produce a difference")
	}
	if len(diffs) != 4 {
		t.Fatalf("expected 4 differences, got %d: %+v", len(diffs), diffs)
	}
}

func TestReconcileClean(t *testing.T) {
	devices := []mdm.Device{{EndpointID: "ep-1", MDMStatus: "connected", PolicyVersion: "2.1.0"}}
	diffs, err := mdm.Reconcile(context.Background(), devices, map[string]bool{"ep-1": true})
	if err != nil || len(diffs) != 0 {
		t.Fatalf("clean reconcile: diffs=%+v err=%v", diffs, err)
	}
}

func TestReconcileFromPlatformUnreachableIsNotLocalMissing(t *testing.T) {
	client := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	diffs, err := mdm.ReconcileFromPlatform(context.Background(), client,
		map[string]bool{"ep-once-present": true})
	if err == nil {
		t.Fatal("expected error when platform is unreachable")
	}
	if len(diffs) != 0 {
		t.Fatalf("a transient outage must not be reported as local_missing, got %+v", diffs)
	}
}

func TestNewRequiresBaseURL(t *testing.T) {
	t.Setenv("MDM_BASE_URL", "")
	if _, err := mdm.New(); !errors.Is(err, mdm.ErrConfigMissing) {
		t.Fatalf("expected ErrConfigMissing, got %v", err)
	}
	t.Setenv("MDM_BASE_URL", "http://mdm.example/")
	client, err := mdm.New()
	if err != nil || client.TokenEnv != "MDM_TOKEN" {
		t.Fatalf("New: client=%+v err=%v", client, err)
	}
}
