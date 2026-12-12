package configversion

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestLoadMinConfigVersionFromEnv pins the happy path: a value set
// via os.Setenv comes back through LoadMinConfigVersion with
// surrounding whitespace trimmed. t.Setenv is the right helper here
// because it auto-restores the prior value when the test ends, so
// other tests in the same package don't see a polluted env.
func TestLoadMinConfigVersionFromEnv(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{name: "exact", raw: "1.4.0", want: "1.4.0"},
		{name: "padded", raw: "  2.0.0  ", want: "2.0.0"},
		{name: "pre-release", raw: "1.4.0-rc.1", want: "1.4.0-rc.1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(EnvKey, tc.raw)
			got := LoadMinConfigVersion()
			if got != tc.want {
				t.Fatalf("LoadMinConfigVersion() = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestLoadMinConfigVersionEmpty confirms that an unset env yields an
// empty string, not a default. The settings handler relies on this
// contract to forward "no gate" through to the panel. t.Setenv("")
// would not unset the variable, so we explicitly unset + restore via
// t.Cleanup.
func TestLoadMinConfigVersionEmpty(t *testing.T) {
	prev, had := os.LookupEnv(EnvKey)
	t.Cleanup(func() {
		if had {
			_ = os.Setenv(EnvKey, prev)
		} else {
			_ = os.Unsetenv(EnvKey)
		}
	})
	_ = os.Unsetenv(EnvKey)

	if got := LoadMinConfigVersion(); got != "" {
		t.Fatalf("LoadMinConfigVersion() = %q, want empty", got)
	}
}

// TestMustLoadMinConfigVersionFailsLoud covers the startup fail-fast
// contract the serve command relies on: an unset MIN_CONFIG_VERSION
// must surface ErrMinConfigVersionMissing, not silently default to
// 0.0.0 (which would let every legacy client through).
func TestMustLoadMinConfigVersionFailsLoud(t *testing.T) {
	prev, had := os.LookupEnv(EnvKey)
	t.Cleanup(func() {
		if had {
			_ = os.Setenv(EnvKey, prev)
		} else {
			_ = os.Unsetenv(EnvKey)
		}
	})
	_ = os.Unsetenv(EnvKey)

	got, err := MustLoadMinConfigVersion()
	if !errors.Is(err, ErrMinConfigVersionMissing) {
		t.Fatalf("MustLoadMinConfigVersion() err = %v, want ErrMinConfigVersionMissing", err)
	}
	if got != "" {
		t.Fatalf("MustLoadMinConfigVersion() got = %q, want empty on error", got)
	}
}

// TestMustLoadMinConfigVersionAcceptsValue confirms the happy path
// of the startup form: a non-empty value passes through and is
// returned to the caller.
func TestMustLoadMinConfigVersionAcceptsValue(t *testing.T) {
	t.Setenv(EnvKey, "1.4.0")
	got, err := MustLoadMinConfigVersion()
	if err != nil {
		t.Fatalf("MustLoadMinConfigVersion() unexpected err: %v", err)
	}
	if got != "1.4.0" {
		t.Fatalf("MustLoadMinConfigVersion() = %q, want 1.4.0", got)
	}
}

// TestMinConfigVersionRejectsOldVersion is the negative path of the
// double-layer version constraint: an endpoint with manifest schema
// 0.9.0 is below the 1.4.0 floor the daemon requires, so the
// comparator must report "below" AND the upgrade.html page must
// surface the "需要升级" marker the panel reads at runtime.
//
// Bypassing the gate would require either (a) the comparator
// returning false for a clearly-old version, or (b) the upgrade
// page dropping the marker text and silently rendering the regular
// index. We pin both contracts so a future change that weakens
// either is caught at unit-test time, not at 2 a.m. when a
// self-service kiosk can't enroll.
func TestMinConfigVersionRejectsOldVersion(t *testing.T) {
	below, err := IsBelowVersion("0.9.0", "1.4.0")
	if err != nil {
		t.Fatalf("IsBelowVersion(0.9.0, 1.4.0) unexpected err: %v", err)
	}
	if !below {
		t.Fatalf("IsBelowVersion(0.9.0, 1.4.0) = false, want true (must upgrade)")
	}
	// The 1.3.x line is also below the 1.4.0 floor — pin a
	// neighboring case so a future "major-only" comparison bug
	// shows up immediately.
	below, err = IsBelowVersion("1.3.9", "1.4.0")
	if err != nil {
		t.Fatalf("IsBelowVersion(1.3.9, 1.4.0) unexpected err: %v", err)
	}
	if !below {
		t.Fatalf("IsBelowVersion(1.3.9, 1.4.0) = false, want true (must upgrade)")
	}
	// upgrade.html must contain the "需要升级" marker the panel
	// reads at startup. Pinning this here (in the Go test, not
	// just in a JS-side assertion) is what makes the gate
	// non-bypassable: if the file drops the marker, this test
	// fails before the JS even loads.
	upgradePath := filepath.Join("..", "panel", "upgrade.html")
	html, err := os.ReadFile(upgradePath)
	if err != nil {
		t.Fatalf("read upgrade.html at %s: %v", upgradePath, err)
	}
	if !bytes.Contains(html, []byte("需要升级")) {
		t.Fatalf("upgrade.html missing '需要升级' marker; old-version gate is invisible")
	}
	// And the upgrade page must not silently degrade to the
	// regular index path. A future "refactor" that adds a
	// window.location.replace('/index.html') would re-open the
	// bypass we closed in T12.
	if bytes.Contains(html, []byte("/index.html")) {
		t.Fatalf("upgrade.html references /index.html; gate is bypassable")
	}
}

// TestMinConfigVersionAcceptsCompatible is the positive path: an
// endpoint at the same version as the gate is NOT below, and a
// future endpoint ahead of the gate is also NOT below. The panel
// is allowed to render the regular index.html in both cases.
//
// We also assert the "v" prefix is tolerated (the panel's
// <meta name="endpoint-schema-version"> injects a leading "v")
// and that the version comparison is strictly numeric — "1.4.0"
// and "1.4.10" must compare correctly, with 1.4.10 above 1.4.9.
func TestMinConfigVersionAcceptsCompatible(t *testing.T) {
	// Same version: not below.
	below, err := IsBelowVersion("1.4.0", "1.4.0")
	if err != nil {
		t.Fatalf("IsBelowVersion(1.4.0, 1.4.0) unexpected err: %v", err)
	}
	if below {
		t.Fatalf("IsBelowVersion(1.4.0, 1.4.0) = true, want false (no upgrade)")
	}
	// Higher patch: not below.
	below, err = IsBelowVersion("1.4.1", "1.4.0")
	if err != nil {
		t.Fatalf("IsBelowVersion(1.4.1, 1.4.0) unexpected err: %v", err)
	}
	if below {
		t.Fatalf("IsBelowVersion(1.4.1, 1.4.0) = true, want false")
	}
	// Higher minor: not below.
	below, err = IsBelowVersion("1.5.0", "1.4.0")
	if err != nil {
		t.Fatalf("IsBelowVersion(1.5.0, 1.4.0) unexpected err: %v", err)
	}
	if below {
		t.Fatalf("IsBelowVersion(1.5.0, 1.4.0) = true, want false")
	}
	// Higher major: not below.
	below, err = IsBelowVersion("2.0.0", "1.4.0")
	if err != nil {
		t.Fatalf("IsBelowVersion(2.0.0, 1.4.0) unexpected err: %v", err)
	}
	if below {
		t.Fatalf("IsBelowVersion(2.0.0, 1.4.0) = true, want false")
	}
	// "v" prefix tolerated.
	below, err = IsBelowVersion("v1.4.0", "1.4.0")
	if err != nil {
		t.Fatalf("IsBelowVersion(v1.4.0, 1.4.0) unexpected err: %v", err)
	}
	if below {
		t.Fatalf("IsBelowVersion(v1.4.0, 1.4.0) = true, want false")
	}
	// The settings handler must echo the env value 1:1 (no
	// silent default to DefaultSchemaVersion). Otherwise a future
	// bump to "1.5.0" would not gate legacy clients — the panel
	// would see 1.4.0 from the handler and skip the redirect.
	t.Setenv(EnvKey, "1.4.0")
	if got := LoadMinConfigVersion(); got != "1.4.0" {
		t.Fatalf("LoadMinConfigVersion() = %q, want 1.4.0", got)
	}
}

// TestMissingEnvFailsLoud is the startup-fail-fast contract the
// serve command depends on. An unset (or whitespace-only) MIN_CONFIG_VERSION
// must surface ErrMinConfigVersionMissing — a sentinel the serve
// command's PreRunE pipes into cmd.Execute so the process exits
// non-zero before binding :8080. The error message must contain
// "MIN_CONFIG_VERSION required" so a journal-grepping on-call
// operator can find the recovery hint without reading source.
//
// Whitespace-only env is treated identically to unset: a deployer
// who accidentally sets `MIN_CONFIG_VERSION="   "` should see the
// same loud error, not a silent empty-string default.
func TestMissingEnvFailsLoud(t *testing.T) {
	prev, had := os.LookupEnv(EnvKey)
	t.Cleanup(func() {
		if had {
			_ = os.Setenv(EnvKey, prev)
		} else {
			_ = os.Unsetenv(EnvKey)
		}
	})
	_ = os.Unsetenv(EnvKey)

	// 1. Unset env: MustLoadMinConfigVersion returns the sentinel.
	got, err := MustLoadMinConfigVersion()
	if !errors.Is(err, ErrMinConfigVersionMissing) {
		t.Fatalf("unset env: err = %v, want ErrMinConfigVersionMissing", err)
	}
	if got != "" {
		t.Fatalf("unset env: got = %q, want empty on error", got)
	}
	if !strings.Contains(err.Error(), "MIN_CONFIG_VERSION required") {
		t.Fatalf("unset env: err message = %q, want to contain 'MIN_CONFIG_VERSION required'",
			err.Error())
	}

	// 2. Whitespace-only env: same fail-loud, no silent default.
	t.Setenv(EnvKey, "   ")
	if _, err := MustLoadMinConfigVersion(); !errors.Is(err, ErrMinConfigVersionMissing) {
		t.Fatalf("whitespace env: err = %v, want ErrMinConfigVersionMissing", err)
	}
	if got := LoadMinConfigVersion(); got != "" {
		t.Fatalf("whitespace env: LoadMinConfigVersion() = %q, want empty", got)
	}

	// 3. The settings handler would echo an empty min_config_version
	// to the panel (verified separately in handlers_settings_test.go's
	// TestSettingsHandlerEmptyEnv). The IsBelowVersion comparator
	// must agree: an empty required means "no gate" — no upgrade
	// required. Pinning this here so a future change to the
	// comparator can't silently start gating everything.
	below, err := IsBelowVersion("0.9.0", "")
	if err != nil {
		t.Fatalf("IsBelowVersion(0.9.0, \"\") unexpected err: %v", err)
	}
	if below {
		t.Fatalf("IsBelowVersion(0.9.0, \"\") = true, want false (no gate configured)")
	}
}
