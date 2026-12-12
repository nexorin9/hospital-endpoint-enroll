package policy

import (
	"os"
	"strings"
	"testing"
)

func loadTestPolicy(t *testing.T) *PolicyDocument {
	t.Helper()
	path := ResolvePolicyPath("hospital_policy.yaml")
	d, err := LoadPolicy(path)
	if err != nil {
		t.Fatalf("LoadPolicy(%s): %v", path, err)
	}
	return d
}

// ---------------------------------------------------------------------------
// 三类必写规则齐备 + 条数
// ---------------------------------------------------------------------------

func TestPolicyMandatoryRulesPresent(t *testing.T) {
	d := loadTestPolicy(t)
	if len(d.Rules) < 8 {
		t.Fatalf("院规条数 %d < 8", len(d.Rules))
	}
	cats := map[string]bool{}
	ids := map[string]bool{}
	for _, r := range d.Rules {
		cats[r.Category] = true
		ids[r.ID] = true
	}
	for _, c := range []string{"camera", "medicare_prepos", "egress_whitelist"} {
		if !cats[c] {
			t.Errorf("缺少必写规则类别 %q", c)
		}
	}
	for _, id := range []string{"P01", "P04", "P05", "P07"} {
		if !ids[id] {
			t.Errorf("缺少必写规则 %s", id)
		}
	}
}

// ---------------------------------------------------------------------------
// T24 proof: 科室不同意开摄像头 → deny，理由为院内可读文案
// ---------------------------------------------------------------------------

func TestPolicyDenyCameraInWard(t *testing.T) {
	d := loadTestPolicy(t)
	ctx := map[string]any{
		"department":    map[string]any{"name": "内科病房", "camera_approved": false},
		"config":        map[string]any{"camera_enabled": true},
		"endpoint_class": "self_service",
	}
	dec := d.Guard(ctx)
	if dec.Action != ActionDeny {
		t.Fatalf("Action=%q want deny (decision=%+v)", dec.Action, dec)
	}
	if dec.RuleID != "P01" {
		t.Errorf("RuleID=%q want P01 (deny 优先于 require_ack/allow)", dec.RuleID)
	}
	if !strings.Contains(dec.Reason, "内科病房") || !strings.Contains(dec.Reason, "摄像头") {
		t.Errorf("理由应含科室名与摄像头语义, got %q", dec.Reason)
	}
	if strings.Contains(dec.Reason, "stack") || strings.Contains(dec.Reason, "panic") {
		t.Errorf("理由不应是错误堆栈: %q", dec.Reason)
	}
}

// ---------------------------------------------------------------------------
// T24 proof: 医保前置机填写读卡器地址 → require_ack
// ---------------------------------------------------------------------------

func TestPolicyRequireAckForReadCard(t *testing.T) {
	d := loadTestPolicy(t)
	ctx := map[string]any{
		"terminal_role": "medicare_prepos",
		"config":        map[string]any{"medicare_reader_addr": "10.99.1.5:9000"},
	}
	dec := d.Guard(ctx)
	if dec.Action != ActionRequireAck {
		t.Fatalf("Action=%q want require_ack (decision=%+v)", dec.Action, dec)
	}
	if dec.RuleID != "P05" {
		t.Errorf("RuleID=%q want P05", dec.RuleID)
	}
	if !strings.Contains(dec.Reason, "医保前置机") {
		t.Errorf("理由应含医保前置机语义, got %q", dec.Reason)
	}

	// 非医保前置机填写同一字段 → deny（P04）
	bad := map[string]any{
		"terminal_role": "self_service",
		"config":        map[string]any{"medicare_reader_addr": "10.99.1.5:9000"},
	}
	denied := d.Guard(bad)
	if denied.Action != ActionDeny || denied.RuleID != "P04" {
		t.Errorf("非医保前置机填写读卡器地址应被 P04 deny, got %+v", denied)
	}
}

// ---------------------------------------------------------------------------
// allow / deny / require_ack 三类动作
// ---------------------------------------------------------------------------

func TestPolicyActionsAllowDenyRequireAck(t *testing.T) {
	d := loadTestPolicy(t)
	cases := []struct {
		name       string
		ctx        map[string]any
		wantAction string
		wantRule   string
	}{
		{
			name: "allow-inside-whitelist",
			ctx: map[string]any{
				"endpoint_class": "self_service",
				"config":         map[string]any{"egress_allowlist": []string{"10.1.2.3"}},
			},
			wantAction: ActionAllow,
			wantRule:   "P09",
		},
		{
			name: "deny-outside-whitelist",
			ctx: map[string]any{
				"endpoint_class": "self_service",
				"config":         map[string]any{"egress_allowlist": []string{"8.8.8.8"}},
			},
			wantAction: ActionDeny,
			wantRule:   "P07",
		},
		{
			name: "require-ack-prepos-segment",
			ctx: map[string]any{
				"terminal_role": "medicare_prepos",
				"config":        map[string]any{"egress_target": "10.99.7.8"},
			},
			wantAction: ActionRequireAck,
			wantRule:   "P06",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dec := d.Guard(tc.ctx)
			if dec.Action != tc.wantAction || dec.RuleID != tc.wantRule {
				t.Errorf("Action/RuleID=%q/%q want %q/%q (reason=%q)",
					dec.Action, dec.RuleID, tc.wantAction, tc.wantRule, dec.Reason)
			}
			if dec.Reason == "" {
				t.Errorf("reason must not be empty")
			}
		})
	}
}

// ---------------------------------------------------------------------------
// 三类必写规则的边界场景
// ---------------------------------------------------------------------------

func TestPolicyDenyEgressOutsideWhitelist(t *testing.T) {
	d := loadTestPolicy(t)
	// 混合列表：只要有一个越界地址即 deny。
	dec := d.Guard(map[string]any{
		"config": map[string]any{"egress_allowlist": []string{"10.0.0.1", "192.168.1.1", "1.1.1.1"}},
	})
	if dec.Action != ActionDeny || dec.RuleID != "P07" {
		t.Fatalf("混合白名单越界应 deny, got %+v", dec)
	}
	if !strings.Contains(dec.Reason, "白名单") {
		t.Errorf("理由应说明院内白名单, got %q", dec.Reason)
	}
}

func TestPolicyAllowInsideWhitelist(t *testing.T) {
	d := loadTestPolicy(t)
	dec := d.Guard(map[string]any{
		"config": map[string]any{"egress_allowlist": []string{"10.1.2.3", "172.16.5.6", "192.168.9.9"}},
	})
	if dec.Action != ActionAllow {
		t.Fatalf("全部落在院内网段应 allow, got %+v", dec)
	}
}

func TestPolicyFaceUploadDenied(t *testing.T) {
	d := loadTestPolicy(t)
	dec := d.Guard(map[string]any{
		"config":         map[string]any{"camera_face_upload": true},
		"endpoint_class": "print",
	})
	if dec.Action != ActionDeny || dec.RuleID != "P10" {
		t.Fatalf("人脸上传应被 P10 deny, got %+v", dec)
	}
}

// ---------------------------------------------------------------------------
// 字段缺失行为：条件不命中 → 默认放行；neq 缺失视为"不等"
// ---------------------------------------------------------------------------

func TestPolicyMissingFieldsBehavior(t *testing.T) {
	d := loadTestPolicy(t)

	// 完全空上下文：没有任何 eq/in/contains 条件成立 → 默认 allow，不 panic。
	dec := d.Guard(map[string]any{})
	if dec.Action != ActionAllow {
		t.Errorf("空上下文应默认放行, got %+v", dec)
	}
	if dec.Code != PolicyCodeDefault {
		t.Errorf("空上下文 Code=%q want %q", dec.Code, PolicyCodeDefault)
	}
	if dec.RuleID != "" {
		t.Errorf("默认裁决不应带 rule_id, got %q", dec.RuleID)
	}
	if dec.Reason == "" {
		t.Errorf("默认裁决也应有可读理由")
	}

	// nil 上下文同样安全。
	if got := d.Guard(nil); got.Action != ActionAllow {
		t.Errorf("nil 上下文应默认放行, got %+v", got)
	}

	// terminal_role 缺失但填写了医保读卡器地址：neq 缺失→true，exists→true ⇒ P04 deny。
	dec2 := d.Guard(map[string]any{
		"config": map[string]any{"medicare_reader_addr": "10.99.1.5"},
	})
	if dec2.Action != ActionDeny || dec2.RuleID != "P04" {
		t.Errorf("字段缺失时 neq 应保守判真并触发 P04, got %+v", dec2)
	}
}

// ---------------------------------------------------------------------------
// T24 proof: 版本号 + 回滚到上一版规则文件
// ---------------------------------------------------------------------------

func TestPolicyVersionRollback(t *testing.T) {
	d := loadTestPolicy(t)
	want := "2.1.0"
	if d.Version() != want {
		t.Fatalf("policy version=%q want %q", d.Version(), want)
	}
	if PolicyVersion() != want {
		t.Errorf("PolicyVersion()=%q want %q", PolicyVersion(), want)
	}

	ctx := map[string]any{
		"department": map[string]any{"name": "外科", "camera_approved": false},
		"config":     map[string]any{"camera_enabled": true},
	}
	if dec := d.Guard(ctx); dec.PolicyVersion != want {
		t.Errorf("decision.PolicyVersion=%q want %q", dec.PolicyVersion, want)
	}

	// 回滚：把文件版本改成上一版后重新解析，裁决仍正确且携带旧版本号。
	path := ResolvePolicyPath("hospital_policy.yaml")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	oldRaw := strings.Replace(string(raw), `"policy_version": "2.1.0"`, `"policy_version": "2.0.9"`, 1)
	if oldRaw == string(raw) {
		t.Fatal("无法在规则文件中定位 policy_version 以模拟回滚")
	}
	oldDoc, err := ParsePolicy([]byte(oldRaw))
	if err != nil {
		t.Fatalf("ParsePolicy(old): %v", err)
	}
	if oldDoc.Version() != "2.0.9" {
		t.Errorf("old version=%q want 2.0.9", oldDoc.Version())
	}
	dec := oldDoc.Guard(ctx)
	if dec.PolicyVersion != "2.0.9" {
		t.Errorf("rolled-back decision version=%q want 2.0.9", dec.PolicyVersion)
	}
	if dec.Action != ActionDeny {
		t.Errorf("回滚后规则语义应保持一致(仍 deny), got %+v", dec)
	}
}

// ---------------------------------------------------------------------------
// 包级 Guard 便捷入口
// ---------------------------------------------------------------------------

func TestPolicyPackageGuardEntry(t *testing.T) {
	dec := Guard(map[string]any{
		"config": map[string]any{"camera_face_upload": true},
	})
	if dec.Action != ActionDeny || dec.RuleID != "P10" {
		t.Errorf("package Guard=%+v", dec)
	}
}
