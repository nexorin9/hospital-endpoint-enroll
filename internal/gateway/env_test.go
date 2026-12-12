package gateway

import (
	"os"
	"testing"
)

// These small env helpers are shared by the gateway tests. They exist so a
// test can save/restore an env var without leaking state into sibling tests
// (the gateway constructors read credentials straight from the process env).

// lookupEnv returns the env value and whether the key was set.
func lookupEnv(key string) (string, bool) {
	return os.LookupEnv(key)
}

// setEnv sets key=value, returning an error compatible with os.Setenv.
func setEnv(key, value string) error {
	return os.Setenv(key, value)
}

// unsetEnv removes key, returning an error compatible with os.Unsetenv.
func unsetEnv(key string) error {
	return os.Unsetenv(key)
}

// setEnvOrUnset restores key to value when had=true, or removes it otherwise.
func setEnvOrUnset(key, value string, had bool) {
	if had {
		_ = os.Setenv(key, value)
	} else {
		_ = os.Unsetenv(key)
	}
}

// setEnvForTest sets key for the duration of the test and restores it after.
func setEnvForTest(t *testing.T, key, value string) {
	t.Helper()
	prev, had := os.LookupEnv(key)
	t.Cleanup(func() { setEnvOrUnset(key, prev, had) })
	_ = os.Setenv(key, value)
}
