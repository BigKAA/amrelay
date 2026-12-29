// Package logging builds the application logger: slog with a JSON or text
// handler on stdout. Secret values are removed from the message and every
// string attribute BEFORE serialization, so escaping cannot hide them, and
// the output stream is additionally filtered as defense in depth.
package logging

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sort"
	"strings"
)

// New builds the application logger.
//
// Output goes to stdout in format ("json" or "text") at the given level
// ("debug", "info", "warn" or "error"). Every occurrence of a non-empty
// secret value is replaced by "***" in the message and in string attribute
// values. At construction the logger warns once about how many secrets are
// shorter than 8 characters: they are still redacted (safety first), but
// they also over-redact unrelated values such as port numbers.
func New(level, format string, secrets []string) *slog.Logger {
	return newWithWriter(os.Stdout, level, format, secrets)
}

// newWithWriter is the testable core of New.
func newWithWriter(w io.Writer, level, format string, secrets []string) *slog.Logger {
	prepared := prepareSecrets(secrets)
	// The writer-level filter stays as defense in depth: it also catches
	// text that never passes through attributes.
	redactor := &redactWriter{w: w, secrets: prepared}
	opts := &slog.HandlerOptions{Level: parseLevel(level)}
	var next slog.Handler
	if strings.EqualFold(format, "text") {
		next = slog.NewTextHandler(redactor, opts)
	} else {
		next = slog.NewJSONHandler(redactor, opts)
	}
	logger := slog.New(&redactHandler{secrets: prepared, next: next})
	if short := countShortSecrets(prepared); short > 0 {
		// Never name the values: only their number.
		logger.Warn("some configured secrets are shorter than 8 characters and over-redact unrelated log values",
			"secrets_shorter_than_8_chars", short)
	}
	return logger
}

// prepareSecrets drops empty values and duplicates and orders the rest
// longest-first, so a secret that is a prefix of another one cannot destroy
// the longer pattern.
func prepareSecrets(secrets []string) []string {
	seen := make(map[string]bool, len(secrets))
	out := make([]string, 0, len(secrets))
	for _, s := range secrets {
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return len(out[i]) > len(out[j]) })
	return out
}

// countShortSecrets counts secrets shorter than 8 characters.
func countShortSecrets(secrets []string) int {
	n := 0
	for _, s := range secrets {
		if len(s) < 8 {
			n++
		}
	}
	return n
}

// redactHandler wraps a slog.Handler and rewrites the message and every
// string attribute value through the secret replacement before the record
// reaches serialization. This is where JSON escaping would otherwise hide a
// secret from a byte-level replacement.
type redactHandler struct {
	next    slog.Handler
	secrets []string // longest-first, deduplicated
}

func (h *redactHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h *redactHandler) Handle(ctx context.Context, r slog.Record) error {
	rebuilt := slog.NewRecord(r.Time, r.Level, h.redact(r.Message), r.PC)
	r.Attrs(func(a slog.Attr) bool {
		rebuilt.AddAttrs(h.redactAttr(a))
		return true
	})
	return h.next.Handle(ctx, rebuilt)
}

func (h *redactHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	redacted := make([]slog.Attr, len(attrs))
	for i, a := range attrs {
		redacted[i] = h.redactAttr(a)
	}
	return &redactHandler{secrets: h.secrets, next: h.next.WithAttrs(redacted)}
}

func (h *redactHandler) WithGroup(name string) slog.Handler {
	return &redactHandler{secrets: h.secrets, next: h.next.WithGroup(name)}
}

// redact replaces every secret occurrence with "***".
func (h *redactHandler) redact(s string) string {
	for _, secret := range h.secrets {
		if strings.Contains(s, secret) {
			s = strings.ReplaceAll(s, secret, "***")
		}
	}
	return s
}

// redactAttr redacts string values, group members, error strings and the
// textual form of arbitrary values; clean non-string values keep their type.
// LogValuer values are resolved first: their produced string would otherwise
// be formatted by the handler without redaction.
func (h *redactHandler) redactAttr(a slog.Attr) slog.Attr {
	value := a.Value.Resolve()
	switch value.Kind() {
	case slog.KindString:
		return slog.String(a.Key, h.redact(value.String()))
	case slog.KindGroup:
		members := value.Group()
		redacted := make([]slog.Attr, len(members))
		for i, m := range members {
			redacted[i] = h.redactAttr(m)
		}
		return slog.Attr{Key: a.Key, Value: slog.GroupValue(redacted...)}
	case slog.KindAny:
		switch v := value.Any().(type) {
		case string:
			return slog.String(a.Key, h.redact(v))
		case error:
			return slog.String(a.Key, h.redact(v.Error()))
		default:
			// Handlers render arbitrary values through fmt; redact that
			// textual form. Untouched values keep their original type.
			s := fmt.Sprint(v)
			if redacted := h.redact(s); redacted != s {
				return slog.String(a.Key, redacted)
			}
		}
	}
	return slog.Attr{Key: a.Key, Value: value}
}

// parseLevel maps a configured level name to slog.Level, defaulting to info.
func parseLevel(level string) slog.Level {
	switch strings.ToLower(level) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// redactWriter replaces every occurrence of a known secret value with "***"
// on the finished output as defense in depth.
//
// slog handlers emit one fully buffered line per record in a single Write
// call, so a record is never split mid-secret.
type redactWriter struct {
	w       io.Writer
	secrets []string // longest-first, deduplicated
}

func (r *redactWriter) Write(p []byte) (int, error) {
	out := p
	for _, secret := range r.secrets {
		if bytes.Contains(out, []byte(secret)) {
			out = bytes.ReplaceAll(out, []byte(secret), []byte("***"))
		}
	}
	if _, err := r.w.Write(out); err != nil {
		return 0, err
	}
	return len(p), nil
}
