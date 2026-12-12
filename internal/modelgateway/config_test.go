package modelgateway

import (
	"strings"
	"testing"
	"time"
)

func TestLoadConfigHappy(t *testing.T) {
	t.Setenv("LLM_BASE_URL", "http://10.0.5.21:8080/v1")
	t.Setenv("LLM_API_KEY", "sk-test-abc123")
	t.Setenv("LLM_MODEL", "qwen2.5-14b-instruct")
	t.Setenv("LLM_TIMEOUT", "8s")

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig happy: unexpected error: %v", err)
	}
	if cfg.BaseURL != "http://10.0.5.21:8080/v1" {
		t.Errorf("BaseURL mismatch: got %q", cfg.BaseURL)
	}
	if cfg.APIKey != "sk-test-abc123" {
		t.Errorf("APIKey mismatch: got %q", cfg.APIKey)
	}
	if cfg.Model != "qwen2.5-14b-instruct" {
		t.Errorf("Model mismatch: got %q", cfg.Model)
	}
	if cfg.Timeout != 8*time.Second {
		t.Errorf("Timeout mismatch: got %v want 8s", cfg.Timeout)
	}
	if !cfg.Configured() {
		t.Error("Configured() should be true for fully-populated Config")
	}
}

func TestLoadConfigDefaultTimeout(t *testing.T) {
	t.Setenv("LLM_BASE_URL", "http://10.0.5.21:8080/v1")
	t.Setenv("LLM_API_KEY", "sk-test")
	t.Setenv("LLM_MODEL", "qwen2.5")
	// LLM_TIMEOUT unset

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Timeout != DefaultTimeout {
		t.Errorf("default Timeout mismatch: got %v want %v", cfg.Timeout, DefaultTimeout)
	}
	if cfg.Timeout != 5*time.Second {
		t.Errorf("DefaultTimeout constant should be 5s, got %v", cfg.Timeout)
	}
}

func TestLoadConfigUnparseableTimeoutFallsBackToDefault(t *testing.T) {
	t.Setenv("LLM_BASE_URL", "http://x")
	t.Setenv("LLM_API_KEY", "k")
	t.Setenv("LLM_MODEL", "m")
	t.Setenv("LLM_TIMEOUT", "not-a-duration")

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("unparseable timeout must not be fatal: %v", err)
	}
	if cfg.Timeout != DefaultTimeout {
		t.Errorf("unparseable timeout should fall back to default, got %v", cfg.Timeout)
	}
}

func TestLoadConfigMissingBaseURL(t *testing.T) {
	t.Setenv("LLM_BASE_URL", "")
	t.Setenv("LLM_API_KEY", "k")
	t.Setenv("LLM_MODEL", "m")

	_, err := LoadConfig()
	if err == nil {
		t.Fatal("expected error when LLM_BASE_URL is empty")
	}
	if !errorIs(err, ErrLLMNotConfigured) {
		t.Errorf("expected ErrLLMNotConfigured, got %v", err)
	}
}

func TestLoadConfigMissingAPIKey(t *testing.T) {
	t.Setenv("LLM_BASE_URL", "http://x")
	t.Setenv("LLM_API_KEY", "")
	t.Setenv("LLM_MODEL", "m")

	_, err := LoadConfig()
	if err == nil {
		t.Fatal("expected error when LLM_API_KEY is empty")
	}
	if !errorIs(err, ErrLLMNotConfigured) {
		t.Errorf("expected ErrLLMNotConfigured, got %v", err)
	}
}

func TestLoadConfigMissingModel(t *testing.T) {
	t.Setenv("LLM_BASE_URL", "http://x")
	t.Setenv("LLM_API_KEY", "k")
	t.Setenv("LLM_MODEL", "")

	_, err := LoadConfig()
	if err == nil {
		t.Fatal("expected error when LLM_MODEL is empty")
	}
	if !errorIs(err, ErrLLMNotConfigured) {
		t.Errorf("expected ErrLLMNotConfigured, got %v", err)
	}
}

func TestLoadConfigBlankTreatedAsMissing(t *testing.T) {
	// whitespace-only env values must behave the same as empty
	t.Setenv("LLM_BASE_URL", "   ")
	t.Setenv("LLM_API_KEY", "\t")
	t.Setenv("LLM_MODEL", "  ")

	_, err := LoadConfig()
	if !errorIs(err, ErrLLMNotConfigured) {
		t.Errorf("blank env values should be ErrLLMNotConfigured, got %v", err)
	}
}

func TestLoadConfigAllMissing(t *testing.T) {
	// belt-and-suspenders: when nothing is set, error must be ErrLLMNotConfigured
	t.Setenv("LLM_BASE_URL", "")
	t.Setenv("LLM_API_KEY", "")
	t.Setenv("LLM_MODEL", "")

	_, err := LoadConfig()
	if !errorIs(err, ErrLLMNotConfigured) {
		t.Errorf("expected ErrLLMNotConfigured, got %v", err)
	}
}

func TestConfigStringRedactsAPIKey(t *testing.T) {
	cfg := Config{
		BaseURL: "http://10.0.5.21:8080/v1",
		APIKey:  "sk-secret-very-private",
		Model:   "qwen2.5-14b",
		Timeout: 5 * time.Second,
	}
	s := cfg.String()

	if strings.Contains(s, "sk-secret-very-private") {
		t.Errorf("Config.String() must NOT contain API key; got %q", s)
	}
	if !strings.Contains(s, "***") {
		t.Errorf("Config.String() must contain redaction marker; got %q", s)
	}
	if !strings.Contains(s, "http://10.0.5.21:8080/v1") {
		t.Errorf("Config.String() should keep BaseURL visible; got %q", s)
	}
	if !strings.Contains(s, "qwen2.5-14b") {
		t.Errorf("Config.String() should keep Model visible; got %q", s)
	}
}

func TestConfigConfiguredWhenPartial(t *testing.T) {
	// Configured() must require ALL three — no partial credit
	cases := []struct {
		name string
		c    Config
		want bool
	}{
		{"all blank", Config{}, false},
		{"only base", Config{BaseURL: "x"}, false},
		{"only key", Config{APIKey: "k"}, false},
		{"only model", Config{Model: "m"}, false},
		{"base+key", Config{BaseURL: "x", APIKey: "k"}, false},
		{"base+model", Config{BaseURL: "x", Model: "m"}, false},
		{"key+model", Config{APIKey: "k", Model: "m"}, false},
		{"all three", Config{BaseURL: "x", APIKey: "k", Model: "m"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.c.Configured(); got != tc.want {
				t.Errorf("Configured() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestLoadConfigTimeoutSubSecond(t *testing.T) {
	// LLM_TIMEOUT="500ms" should parse and be respected
	t.Setenv("LLM_BASE_URL", "http://x")
	t.Setenv("LLM_API_KEY", "k")
	t.Setenv("LLM_MODEL", "m")
	t.Setenv("LLM_TIMEOUT", "500ms")

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Timeout != 500*time.Millisecond {
		t.Errorf("sub-second timeout not honoured: got %v", cfg.Timeout)
	}
}

// errorIs is a tiny shim so we can avoid importing "errors" repeatedly and
// keep the diff against testify-style helpers obvious.
func errorIs(err, target error) bool {
	for e := err; e != nil; {
		if e == target {
			return true
		}
		type unwrapper interface{ Unwrap() error }
		if u, ok := e.(unwrapper); ok {
			e = u.Unwrap()
			continue
		}
		return false
	}
	return false
}
