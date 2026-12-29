// Tests for the structured logger and its secret redaction.
package logging

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func TestJSONOutputHasLevelAndMessage(t *testing.T) {
	var buf bytes.Buffer
	logger := newWithWriter(&buf, "info", "json", nil)
	logger.Info("relay delivered", "target", "billing")

	line := buf.String()
	var record map[string]any
	if err := json.Unmarshal([]byte(line), &record); err != nil {
		t.Fatalf("output is not a single JSON object: %v; output:\n%s", err, line)
	}
	if record["msg"] != "relay delivered" {
		t.Errorf("msg = %v, want %q", record["msg"], "relay delivered")
	}
	if record["level"] != "INFO" {
		t.Errorf("level = %v, want INFO", record["level"])
	}
	if record["target"] != "billing" {
		t.Errorf("target = %v, want billing", record["target"])
	}
}

func TestTextOutputHasLevelAndMessage(t *testing.T) {
	var buf bytes.Buffer
	logger := newWithWriter(&buf, "info", "text", nil)
	logger.Info("relay delivered")

	out := buf.String()
	if !strings.Contains(out, "level=INFO") {
		t.Errorf("text output %q does not contain level=INFO", out)
	}
	if !strings.Contains(out, "relay delivered") {
		t.Errorf("text output %q does not contain the message", out)
	}
}

func TestSecretRedaction(t *testing.T) {
	var buf bytes.Buffer
	logger := newWithWriter(&buf, "info", "json", []string{"super-secret-value", ""})
	logger.Info("sending with key", "key", "super-secret-value", "other", "safe")

	out := buf.String()
	if strings.Contains(out, "super-secret-value") {
		t.Fatalf("log output leaked the secret:\n%s", out)
	}
	if !strings.Contains(out, "***") {
		t.Fatalf("log output does not contain the *** marker:\n%s", out)
	}
	if !strings.Contains(out, "safe") {
		t.Fatalf("non-secret attributes must survive redaction:\n%s", out)
	}
}

func TestSecretRedactionInTextFormat(t *testing.T) {
	var buf bytes.Buffer
	logger := newWithWriter(&buf, "debug", "text", []string{"hunter2"})
	logger.Debug("auth attempt", "password", "hunter2")

	out := buf.String()
	if strings.Contains(out, "hunter2") {
		t.Fatalf("text log output leaked the secret:\n%s", out)
	}
	if !strings.Contains(out, "***") {
		t.Fatalf("text log output does not contain the *** marker:\n%s", out)
	}
}

// A secret containing characters that JSON escapes (quotes, backslashes)
// must still be redacted: redaction happens on the values before the
// handler serializes them, not on the finished line.
func TestSecretWithQuotesAndBackslash(t *testing.T) {
	secret := `p@ss"word\path`
	var buf bytes.Buffer
	logger := newWithWriter(&buf, "info", "json", []string{secret})
	logger.Info("auth attempt", "key", secret)

	out := buf.String()
	if strings.Contains(out, secret) {
		t.Fatalf("log output leaked the secret with quotes:\n%s", out)
	}
	if strings.Contains(out, `p@ss\"word`) {
		t.Fatalf("log output leaked the escaped form of the secret:\n%s", out)
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(out), &record); err != nil {
		t.Fatalf("output is not valid JSON after redaction: %v; output:\n%s", err, out)
	}
	if record["key"] != "***" {
		t.Fatalf("key attribute = %v, want ***", record["key"])
	}
}

func TestSecretWithQuotesAndBackslashTextFormat(t *testing.T) {
	secret := `p@ss"word\path`
	var buf bytes.Buffer
	logger := newWithWriter(&buf, "info", "text", []string{secret})
	logger.Info("auth attempt", "key", secret)

	out := buf.String()
	if strings.Contains(out, secret) {
		t.Fatalf("text log output leaked the secret with quotes:\n%s", out)
	}
	if !strings.Contains(out, "key=***") {
		t.Fatalf("text log output does not contain key=***:\n%s", out)
	}
}

// A secret that is a prefix of another one must not destroy the longer
// pattern: replacements run longest-first, so qa-key never cuts qa-key-extra
// short and leaves -extra visible.
func TestPrefixSecretsAreAppliedLongestFirst(t *testing.T) {
	var buf bytes.Buffer
	logger := newWithWriter(&buf, "info", "json", []string{"qa-key", "qa-key-extra"})
	logger.Info("keys", "full", "qa-key-extra", "short", "qa-key")

	out := buf.String()
	if strings.Contains(out, "extra") {
		t.Fatalf("prefix redaction destroyed the longer secret and left its tail:\n%s", out)
	}
	if !strings.Contains(out, `"full":"***"`) {
		t.Fatalf("longer secret is not fully redacted:\n%s", out)
	}
	if !strings.Contains(out, `"short":"***"`) {
		t.Fatalf("shorter secret is not redacted:\n%s", out)
	}
}

// Short secrets are still redacted (safety first), but the constructor warns
// once about how many secrets are shorter than 8 characters, without ever
// naming their values.
func TestShortSecretsWarnWithoutValues(t *testing.T) {
	var buf bytes.Buffer
	logger := newWithWriter(&buf, "info", "json", []string{
		"8081", "dup-secret", "dup-secret", "a-long-enough-secret",
	})
	logger.Info("listening", "addr", "[::]:8081", "note", "safe")

	out := buf.String()
	if strings.Contains(out, "8081") {
		t.Fatalf("log output leaked or echoed the short secret:\n%s", out)
	}
	if !strings.Contains(out, `"addr":"[::]:***"`) {
		t.Fatalf("short secret is not redacted inside values:\n%s", out)
	}
	if !strings.Contains(out, "shorter than 8") {
		t.Fatalf("constructor warning about short secrets is missing:\n%s", out)
	}
	if !strings.Contains(out, `"secrets_shorter_than_8_chars":1`) {
		t.Fatalf("warning must count short secrets after deduplication (want 1):\n%s", out)
	}
	if !strings.Contains(out, "safe") {
		t.Fatalf("unrelated attributes must survive:\n%s", out)
	}
}

func TestLevelFiltering(t *testing.T) {
	var buf bytes.Buffer
	logger := newWithWriter(&buf, "warn", "json", nil)
	logger.Info("not logged")
	logger.Warn("logged")

	out := buf.String()
	if strings.Contains(out, "not logged") {
		t.Errorf("info record must be filtered at warn level:\n%s", out)
	}
	if !strings.Contains(out, "logged") {
		t.Errorf("warn record must pass at warn level:\n%s", out)
	}
}

func TestGroupAndWithAttrsAreRedacted(t *testing.T) {
	var buf bytes.Buffer
	base := newWithWriter(&buf, "info", "json", []string{"sticky-secret"})
	logger := base.With(slog.String("preset", "sticky-secret"), slog.Group("grp", slog.String("inner", "sticky-secret")))
	logger.Info("nested", "direct", "sticky-secret")

	out := buf.String()
	if strings.Contains(out, "sticky-secret") {
		t.Fatalf("preformatted or grouped attributes leaked the secret:\n%s", out)
	}
	if !strings.Contains(out, `"direct":"***"`) {
		t.Fatalf("record attribute is not redacted:\n%s", out)
	}
	if !strings.Contains(out, `"inner":"***"`) {
		t.Fatalf("group member is not redacted:\n%s", out)
	}
}

func TestNewReturnsWorkingLogger(t *testing.T) {
	// New must accept any configured level/format without panicking. The
	// fake secret is long on purpose: a short secret would redact ordinary
	// characters across the whole record.
	for _, format := range []string{"json", "text"} {
		for _, level := range []string{"debug", "info", "warn", "error"} {
			logger := New(level, format, []string{"unused-long-secret"})
			if logger == nil {
				t.Fatalf("New(%s, %s) returned nil", level, format)
			}
			logger.Info("smoke")
		}
	}
}

// A LogValuer resolves lazily at serialization time; redaction must resolve
// the value first, otherwise the produced string bypasses the replacement.
// The secret contains a quote on purpose: the escaped form would also slip
// past the byte-level output filter, so only pre-serialization redaction
// catches it.
type secretLogValuer struct{ v string }

func (s secretLogValuer) LogValue() slog.Value { return slog.StringValue(s.v) }

func TestLogValuerValuesAreRedacted(t *testing.T) {
	var buf bytes.Buffer
	logger := newWithWriter(&buf, "info", "json", []string{`lazy"secret`})
	logger.Info("lazy", "token", secretLogValuer{v: `lazy"secret`})

	out := buf.String()
	if strings.Contains(out, `lazy"secret`) || strings.Contains(out, `lazy\"secret`) {
		t.Fatalf("LogValuer value leaked:\n%s", out)
	}
	if !strings.Contains(out, `"token":"***"`) {
		t.Fatalf("resolved LogValuer is not redacted:\n%s", out)
	}
}

// Arbitrary Any values are formatted by the handlers through fmt; if their
// textual form carries a secret, the attribute must be replaced by the
// redacted string. Untouched values keep their original type.
type configSummary struct{ Token string }

func TestArbitraryAnyValuesAreRedacted(t *testing.T) {
	var buf bytes.Buffer
	logger := newWithWriter(&buf, "info", "json", []string{"struct-secret"})
	logger.Info("snapshot", "config", configSummary{Token: "struct-secret"}, "attempts", 3)

	out := buf.String()
	if strings.Contains(out, "struct-secret") {
		t.Fatalf("arbitrary value leaked its secret:\n%s", out)
	}
	if !strings.Contains(out, `"config":"{***}"`) {
		t.Fatalf("arbitrary value is not redacted in its fmt form:\n%s", out)
	}
	if !strings.Contains(out, `"attempts":3`) {
		t.Fatalf("a clean non-string value must keep its type:\n%s", out)
	}
}
