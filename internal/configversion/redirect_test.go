package configversion

import (
	"os"
	"testing"
)

// TestNeedsUpgrade 覆盖 T7 的三种关键状态：低于下限 → 需要升级；等于 /
// 高于下限 → 不需要；MIN_CONFIG_VERSION 未配置（空）→ 无门槛。
func TestNeedsUpgrade(t *testing.T) {
	cases := []struct {
		name    string
		min     string
		current string
		want    bool
	}{
		{name: "below-min", min: "1.4.0", current: "1.3.0", want: true},
		{name: "equal-min", min: "1.4.0", current: "1.4.0", want: false},
		{name: "above-min", min: "1.4.0", current: "2.0.0", want: false},
		{name: "major-below", min: "2.0.0", current: "1.9.9", want: true},
		{name: "empty-min-no-gate", min: "", current: "0.0.1", want: false},
		{name: "invalid-current-is-not-upgrade", min: "1.4.0", current: "not-a-version", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(EnvKey, tc.min)
			if got := NeedsUpgrade(tc.current); got != tc.want {
				t.Errorf("NeedsUpgrade(%q) with min=%q = %v, want %v",
					tc.current, tc.min, got, tc.want)
			}
		})
	}
}

// TestNeedsUpgradeUnsetEnv 用真正 unset（而非 t.Setenv("")）确认空 env
// 也走「无门槛」分支，不会误判成需要升级。
func TestNeedsUpgradeUnsetEnv(t *testing.T) {
	prev, had := os.LookupEnv(EnvKey)
	t.Cleanup(func() {
		if had {
			_ = os.Setenv(EnvKey, prev)
		} else {
			_ = os.Unsetenv(EnvKey)
		}
	})
	_ = os.Unsetenv(EnvKey)
	if NeedsUpgrade("1.0.0") {
		t.Fatal("NeedsUpgrade with MIN_CONFIG_VERSION unset = true, want false")
	}
}

// TestRedirectHint 断言升级提示的四个字段齐全且取值正确，
// 并核对 426 语义常量。
func TestRedirectHint(t *testing.T) {
	t.Setenv(EnvKey, "1.4.0")
	hint := RedirectHint("1.3.0")
	if hint["upgrade_required"] != true {
		t.Errorf("upgrade_required=%v, want true", hint["upgrade_required"])
	}
	if hint["current"] != "1.3.0" {
		t.Errorf("current=%v, want 1.3.0", hint["current"])
	}
	if hint["min_required"] != "1.4.0" {
		t.Errorf("min_required=%v, want 1.4.0", hint["min_required"])
	}
	if hint["upgrade_url"] != "/upgrade.html" {
		t.Errorf("upgrade_url=%v, want /upgrade.html", hint["upgrade_url"])
	}
	if len(hint) != 4 {
		t.Errorf("hint has %d fields, want 4: %v", len(hint), hint)
	}

	if StatusUpgradeRequired != 426 {
		t.Errorf("StatusUpgradeRequired=%d, want 426", StatusUpgradeRequired)
	}

	// 无需升级时 upgrade_required 为 false，其余字段仍完整。
	t.Setenv(EnvKey, "1.4.0")
	okHint := RedirectHint("1.4.0")
	if okHint["upgrade_required"] != false || okHint["upgrade_url"] != "/upgrade.html" {
		t.Errorf("RedirectHint on up-to-date client = %v", okHint)
	}
}
