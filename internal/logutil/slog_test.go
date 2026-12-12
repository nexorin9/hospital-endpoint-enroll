package logutil

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

// T36 TestLogComponentTag: every line emitted via WithComponent carries a
// "component" field with the component's value, so grep can reconstruct the
// pipeline→state→configevent→api chain.
func TestLogComponentTag(t *testing.T) {
	var buf bytes.Buffer
	base := New(&buf, "INFO")
	for _, c := range []Component{
		ComponentPipeline, ComponentState, ComponentConfigEvent, ComponentAPI,
	} {
		WithComponent(base, c).Info("write", slog.String("endpoint", "ep-test"))
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("log lines = %d, want 4:\n%s", len(lines), buf.String())
	}
	for i, want := range []Component{
		ComponentPipeline, ComponentState, ComponentConfigEvent, ComponentAPI,
	} {
		var m map[string]any
		if err := json.Unmarshal([]byte(lines[i]), &m); err != nil {
			t.Fatalf("line %d not JSON: %v (%s)", i, err, lines[i])
		}
		if got, _ := m["component"].(string); got != string(want) {
			t.Errorf("line %d component = %q, want %q", i, got, want)
		}
		if got, _ := m["endpoint"].(string); got != "ep-test" {
			t.Errorf("line %d endpoint = %q", i, got)
		}
	}
}

// T36 TestSecretsNotLogged: Redact masks credential values wherever they
// appear, keeping the key so operators still know which field leaked.
func TestSecretsNotLogged(t *testing.T) {
	s := "GET /x?token=SECRET123&api_key=KEY456 head: client_secret=ABC"
	out := Redact(s)
	for _, needle := range []string{"SECRET123", "KEY456", "ABC"} {
		if strings.Contains(out, needle) {
			t.Errorf("Redact leaked %q: %s", needle, out)
		}
	}
	for _, keep := range []string{"token=", "api_key=", "client_secret="} {
		if !strings.Contains(out, keep) {
			t.Errorf("Redact removed key %q: %s", keep, out)
		}
	}
}

func TestParseLevel(t *testing.T) {
	cases := map[string]slog.Level{
		"DEBUG": slog.LevelDebug,
		"warn":  slog.LevelWarn,
		"ERROR": slog.LevelError,
		"":      slog.LevelInfo,
		"typo":  slog.LevelInfo,
	}
	for in, want := range cases {
		if got := ParseLevel(in); got != want {
			t.Errorf("ParseLevel(%q) = %v, want %v", in, got, want)
		}
	}
}
