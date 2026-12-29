// Tests for the structured logger and its secret redaction writer.
package logging

import (
	"bytes"
	"encoding/json"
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
