// Redaction sweep across secret shapes (section 7): no log record produced
// from an error text containing a secret carries the value, neither raw nor
// JSON-escaped, in either the JSON or the text handler. This complements
// logging_test.go, which pins individual escaping cases: here every shape a
// configured secret can have runs through the same sweep.
package logging

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// TestSecretShapesNeverReachTheOutput runs one error record per secret shape
// through both handlers and asserts the value never appears in the output.
func TestSecretShapesNeverReachTheOutput(t *testing.T) {
	secrets := []string{
		"ak-live-3f9b7c2d4e5f",        // keep api key
		"sup3r-secret-password-8842",  // target basic auth password
		"tok_bearer_7f3a9b2c1d5e6a",   // target bearer token
		"drain-header-value-557799",   // custom header value
		"api-bearer-token-value-2211", // api auth token
		`back\slash"quote"value-01`,   // characters JSON escaping changes
		"tab\tand newline\nvalue-02",  // control characters JSON escaping changes
		"file-secret-value-4411",      // resolved from a *_file secret
		"line-one-secret-6677",        // one line of a tokens_file secret
	}
	formats := []string{"json", "text"}

	for _, format := range formats {
		t.Run(format, func(t *testing.T) {
			var out bytes.Buffer
			logger := newWithWriter(&out, "debug", format, secrets)

			for _, secret := range secrets {
				logger.Error("upstream request failed",
					"error", errors.New("connection to keep using "+secret+" dropped"))
				logger.Warn("header carried a secret",
					"value", "header X-Drain-Key: "+secret)
			}

			got := out.String()
			if !strings.Contains(got, "upstream request failed") {
				t.Fatalf("the records are missing from the output:\n%s", got)
			}
			for _, secret := range secrets {
				// Raw form.
				if strings.Contains(got, secret) {
					t.Errorf("output carries the secret %q raw:\n%s", secret, got)
				}
				// JSON-escaped form: what json.Marshal produces for the value,
				// without the surrounding quotes.
				escaped, err := json.Marshal(secret)
				if err != nil {
					t.Fatalf("marshal %q: %v", secret, err)
				}
				escapedForm := strings.Trim(string(escaped), `"`)
				if escapedForm != secret && strings.Contains(got, escapedForm) {
					t.Errorf("output carries the secret %q JSON-escaped as %q:\n%s", secret, escapedForm, got)
				}
			}
			// The replacement marker is there instead of the values.
			if !strings.Contains(got, "***") {
				t.Errorf("output carries no *** replacement marker:\n%s", got)
			}
		})
	}
}

// The message attribute carries the secret as often as the attributes do
// (error texts flow into the message of some call sites): both paths are
// swept together.
func TestSecretShapesNeverReachTheMessage(t *testing.T) {
	secret := "message-shape-secret-9900"
	var out bytes.Buffer
	logger := newWithWriter(&out, "info", "json", []string{secret})

	logger.Error("keep send failed with " + secret + " inside the message")

	got := out.String()
	if strings.Contains(got, secret) {
		t.Errorf("output carries the message secret %q:\n%s", secret, got)
	}
	escaped, err := json.Marshal(secret)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if escapedForm := strings.Trim(string(escaped), `"`); escapedForm != secret && strings.Contains(got, escapedForm) {
		t.Errorf("output carries the message secret escaped as %q:\n%s", escapedForm, got)
	}
	if !strings.Contains(got, "***") {
		t.Errorf("output carries no *** replacement marker:\n%s", got)
	}
}
