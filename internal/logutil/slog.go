// Package logutil centralises structured logging for the whole service.
//
// Task 36 requires that every write path is greppable into a complete chain
// within 5 seconds (`grep component=pipeline ...`). That only works if all
// components share one slog configuration: JSON handler, a LOG_LEVEL knob and
// a mandatory `component` field. This package provides exactly those three
// primitives so each component calls logutil.Logger("pipeline") instead of
// hand-rolling its own slog.New.
package logutil

import (
	"io"
	"log/slog"
	"os"
	"strings"
)

// Component is the set of fields operators grep for when reconstructing "who
// changed what, and why". Keep values short, stable and lower-case: they are
// part of the log contract, not free-form labels.
type Component string

const (
	ComponentPipeline     Component = "pipeline"
	ComponentState        Component = "state"
	ComponentConfigEvent  Component = "configevent"
	ComponentHeartbeat    Component = "heartbeat"
	ComponentIntegrations Component = "integrations"
	ComponentModelGateway Component = "modelgateway"
	ComponentAPI          Component = "api"
	ComponentPanel        Component = "panel"
)

// EnvKeyLogLevel is the environment variable that controls the minimum level.
const EnvKeyLogLevel = "LOG_LEVEL"

// ParseLevel maps a case-insensitive LOG_LEVEL value to a slog.Level. Unknown
// or empty values fall back to INFO — a typo must not silence the service.
func ParseLevel(v string) slog.Level {
	switch strings.ToUpper(strings.TrimSpace(v)) {
	case "DEBUG":
		return slog.LevelDebug
	case "WARN", "WARNING":
		return slog.LevelWarn
	case "ERROR":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// NewHandler builds the shared JSON handler writing to w at the level named by
// levelName. JSON (not text) is deliberate: the deployment's log pipeline
// parses structured fields, and a human can still grep a component name.
func NewHandler(w io.Writer, levelName string) *slog.JSONHandler {
	if w == nil {
		w = io.Discard
	}
	return slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: ParseLevel(levelName),
	})
}

// New builds a *slog.Logger with the shared handler.
func New(w io.Writer, levelName string) *slog.Logger {
	return slog.New(NewHandler(w, levelName))
}

// FromEnv builds the process-wide logger from LOG_LEVEL, writing to stderr.
func FromEnv() *slog.Logger {
	return New(os.Stderr, os.Getenv(EnvKeyLogLevel))
}

// WithComponent returns a logger carrying a `component` attribute. Every
// structured line emitted through it can be selected with
// `grep '"component":"pipeline"' logs/*.log`.
func WithComponent(base *slog.Logger, c Component) *slog.Logger {
	if base == nil {
		base = slog.Default()
	}
	return base.With(slog.String("component", string(c)))
}

// Logger is a convenience combining New + WithComponent for callers that want
// an independent logger bound to a component.
func Logger(base *slog.Logger, c Component) *slog.Logger {
	return WithComponent(base, c)
}

// Redact returns a copy of s with common secret-bearing query/header patterns
// masked. It is provided so handlers can scrub attacker-controlled strings
// before they reach a log line; the request logger itself never logs bodies,
// but free-form error text can still carry a token (e.g. a URL in an http
// error). Applied defensively at the boundary.
func Redact(s string) string {
	// A token that follows token= / key= / secret= up to a delimiter. We mask
	// the value, not the key, so the log still shows which credential leaked.
	for _, key := range []string{"token", "api_key", "apikey", "secret", "client_secret", "password"} {
		s = redactKV(s, key+"=")
		s = redactKV(s, key+":")
	}
	return s
}

func redactKV(s, prefix string) string {
	// Linear scan with an explicit cursor. Replacing only the value (and
	// keeping the prefix) means the prefix is still present afterwards; a
	// plain Index loop would find it again forever. Advancing past the
	// redaction marker avoids that trap.
	lower := strings.ToLower(s)
	var out strings.Builder
	pos := 0
	for {
		i := strings.Index(lower[pos:], prefix)
		if i < 0 {
			out.WriteString(s[pos:])
			break
		}
		i += pos
		start := i + len(prefix)
		end := start
		for end < len(s) {
			c := s[end]
			if c == '&' || c == ' ' || c == '"' || c == ',' || c == '\n' || c == '\t' {
				break
			}
			end++
		}
		out.WriteString(s[pos:start])
		if end > start {
			out.WriteString("***REDACTED***")
		}
		pos = end
	}
	return out.String()
}
