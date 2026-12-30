// Tests for the silence API types: silence id validation, the UpstreamError
// rendering, and the extraction of the error message from an Alertmanager
// error body (JSON shape, 500 character cap, control character stripping,
// non-JSON bodies).
package alertmanager

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestValidSilenceID(t *testing.T) {
	tests := []struct {
		name string
		id   string
		want bool
	}{
		{name: "alertmanager hex id", id: "0e1f2c3d-4e5f-6a7b-8c9d-0e1f2c3d4e5f", want: true},
		{name: "bare hex id", id: "abc123", want: true},
		{name: "uppercase and dash", id: "AbC-XyZ-9", want: true},
		{name: "empty", id: "", want: false},
		{name: "slash injection", id: "abc/../../alerts", want: false},
		{name: "query injection", id: "abc?x=1", want: false},
		{name: "space", id: "abc def", want: false},
		{name: "underscore is not allowed", id: "abc_def", want: false},
		{name: "65 characters", id: strings.Repeat("a", 65), want: false},
		{name: "64 characters", id: strings.Repeat("a", 64), want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ValidSilenceID(tt.id); got != tt.want {
				t.Errorf("ValidSilenceID(%q) = %v, want %v", tt.id, got, tt.want)
			}
		})
	}
}

func TestUpstreamErrorMessage(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "json error object",
			body: `{"error":"silence not found","status":"error"}`,
			want: "silence not found",
		},
		{
			name: "json without error field",
			body: `{"status":"error"}`,
			want: "",
		},
		{
			name: "empty error string",
			body: `{"error":""}`,
			want: "",
		},
		{
			name: "html error page",
			body: `<html><body>502 Bad Gateway</body></html>`,
			want: "",
		},
		{
			name: "plain text body",
			body: "internal server error",
			want: "",
		},
		{
			name: "empty body",
			body: "",
			want: "",
		},
		{
			name: "control characters are stripped",
			body: `{"error":"line1\nline2\ttab"}`,
			want: "line1line2tab",
		},
		{
			name: "capped at 500 runes",
			body: `{"error":"` + strings.Repeat("x", 600) + `"}`,
			want: strings.Repeat("x", 500),
		},
		{
			name: "cap counts runes not bytes",
			body: `{"error":"` + strings.Repeat("ж", 600) + `"}`,
			want: strings.Repeat("ж", 500),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := upstreamMessage([]byte(tt.body)); got != tt.want {
				t.Errorf("upstreamMessage() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestUpstreamErrorRendering(t *testing.T) {
	withMessage := &UpstreamError{StatusCode: 400, Message: "bad matchers"}
	if got, want := withMessage.Error(), "alertmanager: unexpected status 400: bad matchers"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	withoutMessage := &UpstreamError{StatusCode: 503}
	if got, want := withoutMessage.Error(), "alertmanager: unexpected status 503"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

func TestMatcherAndSilenceJSONRoundTrip(t *testing.T) {
	// The JSON shapes are pinned: the facade forwards Alertmanager bodies
	// byte-for-byte, but the typed calls and the silence API build their own
	// payloads, and the fork's Keep provider decodes them.
	const payload = `{"matchers":[{"name":"alertname","value":"DiskFull","isRegex":false}],` +
		`"startsAt":"2026-01-01T00:00:00Z","endsAt":"2026-01-02T00:00:00Z",` +
		`"createdBy":"ops","comment":"planned maintenance"}`
	post, err := unmarshalJSON[PostSilence](payload)
	if err != nil {
		t.Fatalf("decode PostSilence: %v", err)
	}
	if len(post.Matchers) != 1 || post.Matchers[0].Name != "alertname" ||
		post.Matchers[0].Value != "DiskFull" || post.Matchers[0].IsRegex {
		t.Errorf("matchers decoded wrong: %+v", post.Matchers)
	}
	if post.CreatedBy != "ops" || post.Comment != "planned maintenance" {
		t.Errorf("author fields decoded wrong: %+v", post)
	}

	const silencePayload = `{"id":"abc-123","matchers":[{"name":"team","value":"ops","isRegex":true}],` +
		`"startsAt":"2026-01-01T00:00:00Z","endsAt":"2026-01-02T00:00:00Z",` +
		`"createdBy":"ops","comment":"c","status":{"state":"active"}}`
	silence, err := unmarshalJSON[Silence](silencePayload)
	if err != nil {
		t.Fatalf("decode Silence: %v", err)
	}
	if silence.ID != "abc-123" || silence.Status.State != "active" || !silence.Matchers[0].IsRegex {
		t.Errorf("silence decoded wrong: %+v", silence)
	}
}

// unmarshalJSON is a generic helper for the round-trip tests above.
func unmarshalJSON[T any](payload string) (T, error) {
	var out T
	err := json.Unmarshal([]byte(payload), &out)
	return out, err
}
