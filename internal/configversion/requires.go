// Package configversion owns the "double-layer version constraint" that
// gates the panel: the daemon's own MIN_CONFIG_VERSION (env-driven,
// fail-fast at startup) and each endpoint's persisted
// config_schema_version (read from endpoint_registry). Together they make
// sure an out-of-date terminal cannot interact with the panel through
// a stale UI shell, which is the ollama reference pattern
// (`app/ui/app/src/routes/index.tsx` `Route.beforeLoad` + `redirect`).
//
// Layer 1 (this file): MIN_CONFIG_VERSION, the env variable that names
// the minimum manifest schema version a panel client must speak. It is
// read once at startup; missing/empty is a fail-fast error because a
// silent default ("treat as 0.0.0") would let every legacy client
// through, defeating the whole point of the gate.
//
// Layer 2 lives in the storage write path and is enforced on the
// writeManifest SQL transaction (see internal/pipeline/write.go +
// requires_test.go for the other half of the constraint).
package configversion

import (
	"errors"
	"os"
	"strconv"
	"strings"
)

// EnvKey is the env var the daemon reads at startup. It is exported so
// the serve command's flag/env docs and the settings handler tests can
// reference a single source of truth.
const EnvKey = "MIN_CONFIG_VERSION"

// DefaultSchemaVersion is the manifest schema version this daemon was
// built against. The settings handler echoes it back so the panel can
// show "you speak X, server wants Y" without another round-trip.
const DefaultSchemaVersion = "1.4.0"

// ErrMinConfigVersionMissing is returned by MustLoadMinConfigVersion
// when MIN_CONFIG_VERSION is unset or empty. The serve command wires
// this into cmd.Execute so the process exits non-zero at startup —
// better to refuse to bind 8080 than to silently accept every legacy
// client that walks in.
var ErrMinConfigVersionMissing = errors.New(
	"configversion: MIN_CONFIG_VERSION required (environment variable is unset or empty)",
)

// LoadMinConfigVersion returns the raw value of MIN_CONFIG_VERSION,
// trimmed of surrounding whitespace. Empty string means "unset". This
// is the form the settings handler echoes back to the panel; the
// startup-time fail-fast lives behind MustLoadMinConfigVersion below.
//
// We deliberately do NOT default to "0.0.0" or to
// DefaultSchemaVersion here: those would silently weaken the gate
// (every legacy client passes 0.0.0 comparison) or make the variable
// a no-op. Empty on miss is the only honest answer.
func LoadMinConfigVersion() string {
	return strings.TrimSpace(os.Getenv(EnvKey))
}

// MustLoadMinConfigVersion is the startup-time fail-fast form. The
// serve command calls it from its PreRunE so a missing/empty value
// aborts the process before binding the listener. Returning the
// sentinel (rather than os.Exit) keeps the function testable.
//
// Whitespace-only env values are also rejected: a deployer who
// accidentally sets `MIN_CONFIG_VERSION="   "` should see the same
// loud error as someone who never set it at all.
func MustLoadMinConfigVersion() (string, error) {
	v := LoadMinConfigVersion()
	if v == "" {
		return "", ErrMinConfigVersionMissing
	}
	return v, nil
}

// ErrInvalidVersion is returned by IsBelowVersion when either
// operand cannot be parsed as "MAJOR.MINOR[.PATCH]". A malformed
// version is a programming error (env is checked at startup;
// manifest fields are checked at write time), not a runtime
// condition — callers should treat it as a hard failure.
var ErrInvalidVersion = errors.New(
	"configversion: invalid version (expected MAJOR.MINOR[.PATCH])",
)

// IsBelowVersion reports whether `current` is strictly less than
// `required` under the schema gate semantics. Both arguments are
// parsed as "MAJOR.MINOR[.PATCH]"; a leading "v" is tolerated;
// pre-release tags are ignored (the gate is a floor, not a full
// semver constraint). Returns ErrInvalidVersion on a malformed
// operand.
//
// "No gate" semantics: an empty `required` means "no upgrade
// required" (returns false, no error). The settings handler
// returns "" to the panel when MIN_CONFIG_VERSION is unset, and
// the panel JS (internal/panel/static/app.js) treats that as
// "no upgrade required". The Go and JS paths MUST agree.
//
// This function is the server-side mirror of the panel's
// isBelow() helper. The server-side check is what makes the gate
// non-bypassable: even if an operator hand-crafts a request or
// patches the JS, the settings endpoint and the manifest write
// path both compare versions with this function, so an
// out-of-date terminal cannot enroll a new manifest or get past
// the upgrade.html redirect via API calls alone.
func IsBelowVersion(current, required string) (bool, error) {
	curMaj, curMin, err := parseSchemaVersion(current)
	if err != nil {
		return false, err
	}
	reqMaj, reqMin, err := parseSchemaVersion(required)
	if err != nil {
		return false, err
	}
	// No gate configured. Mirror app.js: empty required => no upgrade.
	if reqMaj == 0 && reqMin == 0 {
		return false, nil
	}
	if curMaj != reqMaj {
		return curMaj < reqMaj, nil
	}
	return curMin < reqMin, nil
}

// parseSchemaVersion splits "vMAJOR.MINOR[.PATCH]" into numeric
// components. Empty input returns (0, 0, nil) — the "no version
// yet" sentinel that the gate treats as "no upgrade required"
// (matching the panel's isBelow).
func parseSchemaVersion(v string) (int, int, error) {
	if v == "" {
		return 0, 0, nil
	}
	v = strings.TrimSpace(v)
	v = strings.TrimPrefix(v, "v")
	parts := strings.Split(v, ".")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, 0, ErrInvalidVersion
	}
	maj, err := strconv.Atoi(parts[0])
	if err != nil || maj < 0 {
		return 0, 0, ErrInvalidVersion
	}
	min, err := strconv.Atoi(parts[1])
	if err != nil || min < 0 {
		return 0, 0, ErrInvalidVersion
	}
	return maj, min, nil
}
