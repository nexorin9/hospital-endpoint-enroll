package configversion

import (
	"errors"
	"strings"
	"testing"
)

// TestSolverCaretTildeRange 是 T21 的核心表驱动用例：覆盖精确 / ^ / ~ /
// 区间 / 逗号并列 / 空格并列 / 两段版本 / v 前缀等 ≥12 条约束表达式，
// 每条都断言「应满足」与「不应满足」两侧，避免实现退化成永远 true。
func TestSolverCaretTildeRange(t *testing.T) {
	cases := []struct {
		constraint string
		yes        []string
		no         []string
	}{
		{constraint: "1.2.3", yes: []string{"1.2.3"}, no: []string{"1.2.4", "1.3.0"}},
		{constraint: "=1.2.3", yes: []string{"1.2.3"}, no: []string{"1.2.2"}},
		{constraint: "^1.2.0", yes: []string{"1.2.0", "1.9.9"}, no: []string{"1.1.9", "2.0.0"}},
		{constraint: "^0.2.3", yes: []string{"0.2.3", "0.2.9"}, no: []string{"0.3.0", "1.0.0"}},
		{constraint: "^0.0.3", yes: []string{"0.0.3"}, no: []string{"0.0.4", "0.1.0"}},
		{constraint: "~1.2.3", yes: []string{"1.2.3", "1.2.9"}, no: []string{"1.3.0", "1.1.9"}},
		{constraint: ">=1.0.0 <2.0.0", yes: []string{"1.0.0", "1.9.9"}, no: []string{"0.9.9", "2.0.0"}},
		{constraint: ">= 1.0.0, < 2.0.0", yes: []string{"1.0.0", "1.5.0"}, no: []string{"0.9.9", "2.0.0"}},
		{constraint: ">=1.0.0", yes: []string{"1.0.0", "3.2.1"}, no: []string{"0.9.9"}},
		{constraint: "<2.0.0", yes: []string{"1.9.9", "0.1.0"}, no: []string{"2.0.0", "2.0.1"}},
		{constraint: "1.4", yes: []string{"1.4.0"}, no: []string{"1.4.9", "1.5.0"}},
		{constraint: "v1.2.3", yes: []string{"1.2.3"}, no: []string{"1.2.4"}},
		{constraint: ">=1.2.3 <=1.2.3", yes: []string{"1.2.3"}, no: []string{"1.2.4"}},
	}

	for _, tc := range cases {
		t.Run(tc.constraint, func(t *testing.T) {
			c, err := ParseConstraint(tc.constraint)
			if err != nil {
				t.Fatalf("ParseConstraint(%q): %v", tc.constraint, err)
			}
			for _, v := range tc.yes {
				if !c.Satisfies(v) {
					t.Errorf("constraint %q should satisfy %q", tc.constraint, v)
				}
			}
			for _, v := range tc.no {
				if c.Satisfies(v) {
					t.Errorf("constraint %q should NOT satisfy %q", tc.constraint, v)
				}
			}
		})
	}
}

// TestSolverRejectsMalformed 验证三类错误码互不相同、且哨兵可被 errors.Is
// 命中：空串、非法语法、预发布标识。
func TestSolverRejectsMalformed(t *testing.T) {
	cases := []struct {
		name     string
		input    string
		wantCode string
		wantErr  error
	}{
		{name: "empty", input: "", wantCode: CONSTRAINT_EMPTY, wantErr: ErrConstraintEmpty},
		{name: "whitespace", input: "   ", wantCode: CONSTRAINT_EMPTY, wantErr: ErrConstraintEmpty},
		{name: "non-numeric", input: ">=abc", wantCode: CONSTRAINT_MALFORMED, wantErr: ErrConstraintMalformed},
		{name: "too-many-parts", input: "1.2.3.4", wantCode: CONSTRAINT_MALFORMED, wantErr: ErrConstraintMalformed},
		{name: "dangling-operator", input: ">=", wantCode: CONSTRAINT_MALFORMED, wantErr: ErrConstraintMalformed},
		{name: "prerelease", input: "1.0.0-rc1", wantCode: CONSTRAINT_PRERELEASE, wantErr: ErrConstraintPrerelease},
		{name: "prerelease-after-caret", input: "^1.2.0-beta", wantCode: CONSTRAINT_PRERELEASE, wantErr: ErrConstraintPrerelease},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseConstraint(tc.input)
			if err == nil {
				t.Fatalf("ParseConstraint(%q) unexpectedly succeeded", tc.input)
			}
			if got := ErrorCode(err); got != tc.wantCode {
				t.Errorf("ErrorCode(%q) = %q, want %q (err=%v)", tc.input, got, tc.wantCode, err)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("ParseConstraint(%q) err=%v does not wrap %v", tc.input, err, tc.wantErr)
			}
		})
	}
}

// TestSolverReportsMissingFields 验证跨 2 个大版本（1.x → 3.x）的终端拿到
// 非空 missingFields，且 MIN_CONFIG_VERSION 下限会否决「看似满足约束」
// 的旧版本。
func TestSolverReportsMissingFields(t *testing.T) {
	t.Setenv(EnvKey, "3.0.0")

	compatible, missing, hints := Solve(">=3.0.0", "1.0.0")
	if compatible {
		t.Fatalf("Solve(>=3.0.0, 1.0.0) compatible=true, want false (below MIN_CONFIG_VERSION)")
	}
	if len(missing) == 0 {
		t.Fatalf("Solve(>=3.0.0, 1.0.0) missingFields is empty; cross 2 majors must report fields")
	}
	if len(hints) != 2 {
		t.Fatalf("Solve hints len=%d, want 2 (1→2→3), hints=%+v", len(hints), hints)
	}
	if hints[0].FromVersion != "1.0.0" || hints[0].ToVersion != "2.0.0" ||
		hints[1].FromVersion != "2.0.0" || hints[1].ToVersion != "3.0.0" {
		t.Errorf("migration path = %q→%q→%q, want 1.0.0→2.0.0→3.0.0",
			hints[0].FromVersion, hints[0].ToVersion, hints[1].ToVersion)
	}
	joined := strings.Join(missing, ",")
	for _, want := range []string{"device_cert_fingerprint", "endpoint_attestation"} {
		if !strings.Contains(joined, want) {
			t.Errorf("missingFields=%v does not contain %q", missing, want)
		}
	}

	// 满足约束且不低于下限时应直接判定兼容，不产生迁移提示。
	compatible, missing, hints = Solve("^3.0.0", "3.2.0")
	if !compatible || len(missing) != 0 || len(hints) != 0 {
		t.Errorf("Solve(^3.0.0, 3.2.0) = (%v, %v, %v), want (true, empty, empty)",
			compatible, missing, hints)
	}
}

// TestMigrationMatrixPathExists 断言静态降级矩阵中的逐段路径可被查到，
// 且 BuildMigrationHints 会在矩阵之外按次版本逐段推进（不跳步）。
func TestMigrationMatrixPathExists(t *testing.T) {
	hints, missing := BuildMigrationHints(semver{major: 1, minor: 0}, semver{major: 1, minor: 2})
	if len(hints) != 2 {
		t.Fatalf("BuildMigrationHints(1.0→1.2) len=%d, want 2", len(hints))
	}
	if hints[0].FromVersion != "1.0.0" || hints[0].ToVersion != "1.1.0" {
		t.Errorf("step0 = %q→%q, want 1.0.0→1.1.0", hints[0].FromVersion, hints[0].ToVersion)
	}
	if len(hints[0].AddFields) == 0 || hints[0].AddFields[0] != "peripherals_whitelist" {
		t.Errorf("step0 AddFields=%v, want peripherals_whitelist", hints[0].AddFields)
	}
	if !strings.Contains(strings.Join(missing, ","), "camera_enabled") {
		t.Errorf("missing=%v does not contain camera_enabled", missing)
	}

	// from >= to 时无需迁移。
	hints, missing = BuildMigrationHints(semver{major: 2, minor: 0}, semver{major: 1, minor: 0})
	if len(hints) != 0 || len(missing) != 0 {
		t.Errorf("BuildMigrationHints(2.0→1.0) = (%v, %v), want empty", hints, missing)
	}
}

// TestVersionBelowMinErrorCode 验证 VERSION_BELOW_MIN 是独立错误码，
// 不会和 CONSTRAINT_* 混淆。
func TestVersionBelowMinErrorCode(t *testing.T) {
	err := VersionBelowMin("1.0.0", "1.4.0")
	if got := ErrorCode(err); got != VERSION_BELOW_MIN {
		t.Errorf("ErrorCode = %q, want %q", got, VERSION_BELOW_MIN)
	}
	if !errors.Is(err, ErrVersionBelowMin) {
		t.Errorf("VersionBelowMin error does not wrap ErrVersionBelowMin: %v", err)
	}
	if !strings.Contains(err.Error(), "1.4.0") {
		t.Errorf("VersionBelowMin error %q does not mention the required version", err.Error())
	}
}
