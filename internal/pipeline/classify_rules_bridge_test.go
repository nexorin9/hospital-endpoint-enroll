package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestDefaultRulesCoverAllClasses(t *testing.T) {
	if len(DefaultRules) < 12 {
		t.Fatalf("len(DefaultRules) = %d, want >= 12", len(DefaultRules))
	}
	seenID := map[string]bool{}
	byClass := map[string]int{}
	for _, r := range DefaultRules {
		if r.ID == "" || r.Feature == "" {
			t.Errorf("rule missing ID/Feature: %+v", r)
		}
		if seenID[r.ID] {
			t.Errorf("duplicate rule ID %q", r.ID)
		}
		seenID[r.ID] = true
		if r.Confidence < 0 || r.Confidence > 1 {
			t.Errorf("rule %s confidence = %v, want [0,1]", r.ID, r.Confidence)
		}
		byClass[r.EndpointClass]++
	}
	for _, class := range []string{ClassSelfService, ClassCheckup, ClassPrint, ClassIoT} {
		if byClass[class] == 0 {
			t.Errorf("DefaultRules has no rule for class %s", class)
		}
	}
}

func TestClassifyWithRuleListTableDriven(t *testing.T) {
	cases := []struct {
		name      string
		periphs   []string
		rules     []Rule
		wantClass string
		wantCode  string
		wantErr   error
		minConf   int
	}{
		{
			name: "strong checkup evidence", periphs: []string{"otoscope:SAMPLE"},
			wantClass: ClassCheckup, minConf: 90,
		},
		{
			name: "single printer", periphs: []string{"printer:thermal"},
			wantClass: ClassPrint, minConf: 90,
		},
		{
			name: "iot gateway", periphs: []string{"gateway:ble"},
			wantClass: ClassIoT, minConf: 90,
		},
		{
			name: "self service kiosk", periphs: []string{"card-reader:id", "touchscreen:32", "receipt:80"},
			wantClass: ClassSelfService, minConf: 60,
		},
		{
			name: "low confidence display only", periphs: []string{"display:lcd"},
			wantClass: ClassUnknown, wantCode: ReasonCodeBridgeLowConfidence,
			wantErr: ErrLowConfidence,
		},
		{
			name: "no evidence", periphs: []string{"mystery:widget"},
			wantClass: ClassUnknown, wantCode: ReasonCodeBridgeLowConfidence,
			wantErr: ErrLowConfidence,
		},
		{
			name: "tie is a class conflict", periphs: []string{"printer:x", "card-reader:y"},
			wantClass: ClassUnknown, wantCode: ReasonCodeBridgeClassConflict,
			wantErr: ErrClassConflict,
		},
		{
			name: "empty rules fall back to defaults", periphs: []string{"ecg:12lead"}, rules: nil,
			wantClass: ClassCheckup, minConf: 90,
		},
		{
			name: "custom rule table", periphs: []string{"my-feature:v1"},
			rules:     []Rule{{ID: "X1", Feature: "my-feature", EndpointClass: ClassIoT, Strategy: StrategyMDM, Confidence: 0.9}},
			wantClass: ClassIoT, minConf: 90,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, code, err := ClassifyWithRuleList(tc.periphs, tc.rules)
			if got == nil {
				t.Fatal("classification is nil")
			}
			if got.EndpointClass != tc.wantClass {
				t.Errorf("EndpointClass = %q, want %q (reason: %s)", got.EndpointClass, tc.wantClass, got.Reason)
			}
			if code != tc.wantCode {
				t.Errorf("reasonCode = %q, want %q", code, tc.wantCode)
			}
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if got.Strategy == StrategyManualReview {
					t.Errorf("successful classification should not be manual_review: %+v", got)
				}
			} else if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want errors.Is(_, %v)", err, tc.wantErr)
			}
			if got.Confidence < tc.minConf {
				t.Errorf("Confidence = %d, want >= %d", got.Confidence, tc.minConf)
			}
		})
	}
}

func TestClassifierReviewWritesManualReviewRow(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	c := NewRuleClassifier(nil)

	cases := []struct {
		name       string
		endpointID string
		code       string
		detail     string
	}{
		{"plain text detail", "ep-low", ReasonCodeBridgeLowConfidence, "display only, need physical check"},
		{"json detail passed through", "ep-conflict", ReasonCodeBridgeClassConflict, `{"scores":{"print":0.7,"self_service":0.7}}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := c.Review(ctx, store, tc.endpointID, tc.code, tc.detail); err != nil {
				t.Fatalf("Review: %v", err)
			}
			var code, detail, version string
			if err := store.DB().QueryRowContext(ctx, `
				SELECT reason_code, detail_json, rule_version
				FROM manual_review WHERE endpoint_id = ? ORDER BY id DESC LIMIT 1`, tc.endpointID).
				Scan(&code, &detail, &version); err != nil {
				t.Fatalf("read manual_review: %v", err)
			}
			if code != tc.code {
				t.Errorf("reason_code = %q, want %q", code, tc.code)
			}
			if !json.Valid([]byte(detail)) {
				t.Errorf("detail_json is not valid JSON: %q", detail)
			}
			if !strings.Contains(detail, tc.detail) {
				t.Errorf("detail_json %q lost original detail %q", detail, tc.detail)
			}
			if version != c.Version {
				t.Errorf("rule_version = %q, want %q", version, c.Version)
			}
		})
	}
}

func TestClassifierReviewValidatesInputs(t *testing.T) {
	c := NewRuleClassifier(nil)
	ctx := context.Background()
	if err := c.Review(ctx, nil, "ep", ReasonCodeBridgeLowConfidence, "x"); err == nil {
		t.Error("Review with nil store should fail")
	}
	for _, tc := range []struct{ id, code string }{
		{"", ReasonCodeBridgeLowConfidence},
		{"ep", ""},
	} {
		store := newTestStore(t)
		if err := c.Review(ctx, store, tc.id, tc.code, "x"); err == nil {
			t.Errorf("Review(id=%q, code=%q) should fail", tc.id, tc.code)
		}
	}
}
