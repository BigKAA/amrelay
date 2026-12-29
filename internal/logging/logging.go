// Package logging builds the application logger: slog with a JSON or text
// handler on stdout, wrapped in a writer that removes known secret values
// from every record before it leaves the process.
package logging

import (
	"bytes"
	"io"
	"log/slog"
	"os"
	"strings"
)

// New builds the application logger.
//
// Output goes to stdout in format ("json" or "text") at the given level
// ("debug", "info", "warn" or "error"). Every occurrence of a non-empty
// secret value is replaced by "***" before the record is written.
func New(level, format string, secrets []string) *slog.Logger {
	return newWithWriter(os.Stdout, level, format, secrets)
}

// newWithWriter is the testable core of New.
func newWithWriter(w io.Writer, level, format string, secrets []string) *slog.Logger {
	opts := &slog.HandlerOptions{Level: parseLevel(level)}
	redactor := &redactWriter{w: w, secrets: secrets}
	var handler slog.Handler
	if strings.EqualFold(format, "text") {
		handler = slog.NewTextHandler(redactor, opts)
	} else {
		handler = slog.NewJSONHandler(redactor, opts)
	}
	return slog.New(handler)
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

// redactWriter replaces every occurrence of a known secret value with "***".
//
// slog handlers emit one fully buffered line per record in a single Write
// call, so a record cannot be split in the middle of a secret.
type redactWriter struct {
	w       io.Writer
	secrets []string
}

func (r *redactWriter) Write(p []byte) (int, error) {
	out := p
	for _, secret := range r.secrets {
		if secret == "" {
			continue
		}
		if bytes.Contains(out, []byte(secret)) {
			out = bytes.ReplaceAll(out, []byte(secret), []byte("***"))
		}
	}
	if _, err := r.w.Write(out); err != nil {
		return 0, err
	}
	return len(p), nil
}
