package api

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/chaosforge/hospital-endpoint-enroll/internal/storage"
)

func obsStore(t *testing.T) *storage.Store {
	t.Helper()
	t.Setenv("DB_PATH", t.TempDir()+"/obs.db")
	s, err := storage.NewStore(context.Background())
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// T36 TestSummaryCounters: GET /api/v1/summary returns all four counter
// families and reflects rows actually written to the registry.
func TestSummaryCounters(t *testing.T) {
	s := obsStore(t)
	t.Setenv("MIN_CONFIG_VERSION", "1.0.0")
	h := NewSummaryHandler(s.DB())

	// Seed one endpoint so enroll_succeeded == 1.
	ctx := context.Background()
	_, _, err := s.UpsertEndpoint(ctx, storage.EndpointRecord{
		EndpointID:          strings.Repeat("a", 64),
		SerialNo:            "SN-OBS-1",
		AssetNo:             "ZC-OBS-1",
		EndpointClass:       "self_service",
		ManifestJSON:        `{}`,
		ConfigSchemaVersion: "1.0.0",
		CurrentState:        "pending",
		BastionAccount:      "ops-obs",
		BastionRef:          "bastion://obs",
		MDMRef:              "mdm://obs",
	})
	if err != nil {
		t.Fatalf("seed endpoint: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/summary", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, field := range []string{
		`"enroll_succeeded"`, `"enroll_rejected"`, `"heartbeat_timeouts"`,
		`"config_events"`, `"alerts"`, `"reconcile_diffs"`, `"window":"24h"`,
	} {
		if !strings.Contains(body, field) {
			t.Errorf("summary body missing %s: %s", field, body)
		}
	}
	if !strings.Contains(body, `"enroll_succeeded":1`) {
		t.Errorf("enroll_succeeded should be 1: %s", body)
	}
}

// T36 TestRequestLogSkipsSSELonglived: the request-log middleware must NOT
// emit a line for the long-lived SSE stream, but must log a normal request.
func TestRequestLogSkipsSSELonglived(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	// SSE path: no log line.
	rec1 := httptest.NewRecorder()
	slogRequestMiddleware(logger)(inner).ServeHTTP(rec1,
		httptest.NewRequest(http.MethodGet, "/api/v1/events", nil))
	if buf.Len() != 0 {
		t.Errorf("SSE path produced a log line: %s", buf.String())
	}

	// Normal path: one log line with component tag and latency.
	rec2 := httptest.NewRecorder()
	slogRequestMiddleware(logger)(inner).ServeHTTP(rec2,
		httptest.NewRequest(http.MethodGet, "/api/v1/endpoints", nil))
	line := buf.String()
	if !strings.Contains(line, `"component":"api.request"`) {
		t.Errorf("normal request log missing component tag: %s", line)
	}
	if !strings.Contains(line, `"latency_ms"`) {
		t.Errorf("normal request log missing latency_ms: %s", line)
	}
}

// TestAlertsExportCSV checks the CSV ledger has the four required columns
// and includes a seeded drift event with the endpoint's current state.
func TestAlertsExportCSV(t *testing.T) {
	s := obsStore(t)
	ctx := context.Background()
	now := time.Now().UTC().Format("2006-01-02T15:04:05.000Z")
	_, err := s.ExecContext(ctx,
		`INSERT INTO endpoint_registry
          (endpoint_id,serial_no,asset_no,endpoint_class,manifest_json,
           endpoint_config_version,config_schema_version,current_state,
           bastion_account,bastion_ref,mdm_ref)
          VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
		strings.Repeat("b", 64), "SN-ALERT", "ZC-ALERT", "checkup", `{}`,
		1, "1.0.0", "disconnected", "ops", "bastion://x", "mdm://x")
	if err != nil {
		t.Fatalf("seed registry: %v", err)
	}
	_, err = s.ExecContext(ctx,
		`INSERT INTO drift_event (endpoint_id,expected,actual,created_at) VALUES (?,?,?,?)`,
		strings.Repeat("b", 64), "connected", "disconnected", now)
	if err != nil {
		t.Fatalf("seed drift: %v", err)
	}

	h := NewAlertsExportHandler(s.DB())
	req := httptest.NewRequest(http.MethodGet, "/api/v1/alerts/export.csv", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{"告警时间", "终端编号", "类型", "当前状态", "drift", "disconnected"} {
		if !strings.Contains(body, want) {
			t.Errorf("CSV missing %q:\n%s", want, body)
		}
	}
}
