package pipeline

import (
	"testing"
)

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func loadTestClassifyTable(t *testing.T) *ClassifyRuleTable {
	t.Helper()
	path := ResolveRulesPath("endpoint_classify.yaml")
	tbl, err := LoadClassifyRuleTable(path)
	if err != nil {
		t.Fatalf("LoadClassifyRuleTable(%s): %v", path, err)
	}
	return tbl
}

func classifyManifest(peripherals ...string) *EndpointManifest {
	return &EndpointManifest{Fields: map[string]any{"peripherals": peripherals}}
}

// ---------------------------------------------------------------------------
// T18 proof: TestClassifyRuleTableCovers — 四类命中 + 规则条数 + 覆盖
// ---------------------------------------------------------------------------

func TestClassifyRuleTableCovers(t *testing.T) {
	tbl := loadTestClassifyTable(t)
	if len(tbl.Rules) < 12 {
		t.Fatalf("规则条数 %d < 12", len(tbl.Rules))
	}
	for _, class := range ValidEndpointClasses {
		n := 0
		for _, r := range tbl.Rules {
			if !r.PolicyOnly && r.EndpointClass == class {
				n++
			}
		}
		if n == 0 {
			t.Fatalf("类别 %s 没有任何规则覆盖", class)
		}
	}

	cases := []struct {
		name       string
		peripheral string
		wantClass  string
		wantStrat  string
	}{
		{"self_service", "self_payment:PAY-1", ClassSelfService, StrategyBastion},
		{"checkup", "otoscope:OTO-1", ClassCheckup, StrategyBastion},
		{"print", "printer:PRN-1", ClassPrint, StrategyDirect},
		{"iot", "gateway:GW-1", ClassIoT, StrategyMDM},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := tbl.Classify("ep-"+tc.name, classifyManifest(tc.peripheral))
			if res.Decision != DecisionAccepted {
				t.Fatalf("Decision=%q ReasonCode=%q Reason=%q", res.Decision, res.ReasonCode, res.Reason)
			}
			if res.EndpointClass != tc.wantClass {
				t.Errorf("EndpointClass=%q want %q", res.EndpointClass, tc.wantClass)
			}
			if res.Strategy != tc.wantStrat {
				t.Errorf("Strategy=%q want %q", res.Strategy, tc.wantStrat)
			}
			if res.Confidence01 < tbl.MinConfidence {
				t.Errorf("Confidence01=%.2f below threshold %.2f", res.Confidence01, tbl.MinConfidence)
			}
			if res.ManualReview {
				t.Errorf("accepted result must not be manual_review")
			}
			if res.RuleVersion == "" {
				t.Errorf("RuleVersion is empty")
			}
		})
	}
}

// ---------------------------------------------------------------------------
// T18 proof: 低置信度拒绝（单一弱证据 0.45 < 0.6）
// ---------------------------------------------------------------------------

func testClassifyLowConfidenceRejected(t *testing.T) {
	tbl := loadTestClassifyTable(t)
	res := tbl.Classify("ep-weak", classifyManifest("generic_display:DISP-1"))
	if res.Decision != DecisionRejected {
		t.Fatalf("Decision=%q want rejected", res.Decision)
	}
	if res.ReasonCode != ReasonCodeLowConfidence {
		t.Errorf("ReasonCode=%q want %q", res.ReasonCode, ReasonCodeLowConfidence)
	}
	if !res.ManualReview {
		t.Errorf("low-confidence result must be flagged manual_review")
	}
	if res.EndpointClass != ClassUnknown || res.Strategy != StrategyManualReview {
		t.Errorf("rejected result class/strategy=%q/%q want unknown/manual_review",
			res.EndpointClass, res.Strategy)
	}
	if res.Confidence01 >= tbl.MinConfidence {
		t.Errorf("Confidence01=%.2f should be below %.2f", res.Confidence01, tbl.MinConfidence)
	}
	if res.Reason == "" {
		t.Errorf("reason must be human-readable, not empty")
	}
}

func TestClassifyLowConfidenceRejected(t *testing.T) { testClassifyLowConfidenceRejected(t) }

// 匹配 -run 'ClassifyRule|Policy|Rules' 过滤器的别名，确保过滤运行时覆盖该场景。
func TestClassifyRuleLowConfidenceRejected(t *testing.T) { testClassifyLowConfidenceRejected(t) }

// 字段缺失 / 类型错误也属于不可分类，同样拒绝且不进后续段。
func TestClassifyRuleMissingOrBadField(t *testing.T) {
	tbl := loadTestClassifyTable(t)
	for _, tc := range []struct {
		name string
		m    *EndpointManifest
	}{
		{"nil", nil},
		{"missing", &EndpointManifest{Fields: map[string]any{}}},
		{"bad-type", &EndpointManifest{Fields: map[string]any{"peripherals": 42}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := tbl.Classify("ep-bad", tc.m)
			if res.Decision != DecisionRejected || res.ReasonCode != ReasonCodeBadInput {
				t.Errorf("Decision=%q ReasonCode=%q want rejected/%s",
					res.Decision, res.ReasonCode, ReasonCodeBadInput)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// T18 proof: 互斥冲突拒绝
// ---------------------------------------------------------------------------

func testClassifyConflictRejected(t *testing.T) {
	tbl := loadTestClassifyTable(t)
	// self_payment(self_service) + printer(print) 是规则表中的互斥对。
	res := tbl.Classify("ep-conflict", classifyManifest(
		"self_payment:PAY-1", "printer:PRN-1", "camera:CAM-1"))
	if res.Decision != DecisionRejected {
		t.Fatalf("Decision=%q want rejected", res.Decision)
	}
	if res.ReasonCode != ReasonCodeClassConflict {
		t.Errorf("ReasonCode=%q want %q", res.ReasonCode, ReasonCodeClassConflict)
	}
	if !res.ManualReview {
		t.Errorf("conflict result must be flagged manual_review")
	}
	if res.EndpointClass != ClassUnknown || res.Strategy != StrategyManualReview {
		t.Errorf("conflict class/strategy=%q/%q want unknown/manual_review",
			res.EndpointClass, res.Strategy)
	}
}

func TestClassifyConflictRejected(t *testing.T) { testClassifyConflictRejected(t) }

func TestClassifyRuleConflictRejected(t *testing.T) { testClassifyConflictRejected(t) }

// ---------------------------------------------------------------------------
// 灰度分流稳定 + ratio 边界
// ---------------------------------------------------------------------------

func TestClassifyRuleGraySplitStable(t *testing.T) {
	tbl := loadTestClassifyTable(t)

	g := *tbl // 只改比例，复用索引
	g.GrayRatio = 0.5
	ids := []string{"ep-001", "ep-002", "ep-100", "ep-abc", "ep-zzz", "终端-01"}
	for _, id := range ids {
		b1 := g.GrayBucket(id)
		b2 := g.GrayBucket(id)
		if b1 != b2 {
			t.Errorf("GrayBucket(%q) unstable: %v vs %v", id, b1, b2)
		}
		if b1 < 0 || b1 >= 1 {
			t.Errorf("GrayBucket(%q)=%v out of [0,1)", id, b1)
		}
		if got := g.InGray(id); got != (b1 < 0.5) {
			t.Errorf("InGray(%q)=%v, bucket=%.4f", id, got, b1)
		}
	}

	zero := *tbl
	zero.GrayRatio = 0
	one := *tbl
	one.GrayRatio = 1
	for _, id := range ids {
		if zero.InGray(id) {
			t.Errorf("ratio=0 but %q in gray", id)
		}
		if !one.InGray(id) {
			t.Errorf("ratio=1 but %q not in gray", id)
		}
	}

	// 灰度标记随裁决结果返回，供主 agent 做版本路由。
	res := g.Classify("ep-001", classifyManifest("self_payment:PAY-1"))
	if res.InGray != g.InGray("ep-001") {
		t.Errorf("result.InGray=%v want %v", res.InGray, g.InGray("ep-001"))
	}
}

// ---------------------------------------------------------------------------
// T18 proof: 版本化（rule_version 随结果落盘且重载后一致）
// ---------------------------------------------------------------------------

func TestClassifyRuleVersionPinned(t *testing.T) {
	tbl := loadTestClassifyTable(t)
	want := "1.2.0"
	if tbl.Version() != want {
		t.Fatalf("table version=%q want %q", tbl.Version(), want)
	}

	res := tbl.Classify("ep-version", classifyManifest("self_payment:PAY-1"))
	if res.RuleVersion != want {
		t.Errorf("result.RuleVersion=%q want %q", res.RuleVersion, want)
	}

	reloaded, err := LoadClassifyRuleTable(ResolveRulesPath("endpoint_classify.yaml"))
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if reloaded.Version() != want || reloaded.Version() != tbl.Version() {
		t.Errorf("version not stable across reload: %q vs %q", reloaded.Version(), tbl.Version())
	}

	// 被拒绝的结果也必须携带版本，便于 config_event / manual_review 落盘。
	rej := tbl.Classify("ep-version-rej", classifyManifest("generic_display:DISP-1"))
	if rej.RuleVersion != want {
		t.Errorf("rejected result.RuleVersion=%q want %q", rej.RuleVersion, want)
	}
}

// ---------------------------------------------------------------------------
// 便捷入口（默认表）冒烟
// ---------------------------------------------------------------------------

func TestClassifyRuleDefaultTableEntry(t *testing.T) {
	res := ClassifyWithRules("ep-default", classifyManifest("sensor:S-1"))
	if res.Decision != DecisionAccepted || res.EndpointClass != ClassIoT {
		t.Errorf("default table result decision/class=%q/%q", res.Decision, res.EndpointClass)
	}
}
