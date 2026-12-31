// Tests for the sanitized transport error rendering: the query of the
// upstream URL never reaches the text, the path and the cause stay, control
// characters are stripped and the text is capped.
package alertmanager

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestTransportErrorTextDropsQuery(t *testing.T) {
	query := "v=" + strings.Repeat("q", 8000)
	cause := errors.New("dial tcp 10.0.0.1:9093: connect: connection refused")
	err := &url.Error{Op: "Get", URL: "http://10.0.0.1:9093/api/v2/alerts?" + query, Err: cause}

	got := TransportErrorText(err)
	if strings.Contains(got, strings.Repeat("q", 100)) {
		t.Fatalf("TransportErrorText() = %q, want the query kept out", got)
	}
	if !strings.HasPrefix(got, "Get http://10.0.0.1:9093/api/v2/alerts: ") {
		t.Errorf("TransportErrorText() = %q, want the method, scheme, host and path", got)
	}
	if !strings.Contains(got, cause.Error()) {
		t.Errorf("TransportErrorText() = %q, want the cause kept", got)
	}
}

func TestTransportErrorTextShapes(t *testing.T) {
	tests := []struct {
		name  string
		err   error
		want  string
		notIn []string
	}{
		{
			name: "nil error",
			err:  nil,
			want: "",
		},
		{
			name: "bare non url error keeps its text",
			err:  errors.New("alertmanager: cannot parse request path"),
			want: "alertmanager: cannot parse request path",
		},
		{
			name:  "wrapped url error under a policy wrap",
			err:   fmt.Errorf("%w: %w", ErrAllDown, &url.Error{Op: "Post", URL: "https://am.example:9093/api/v2/silences?secret=1", Err: errors.New("dial refused")}),
			want:  "Post https://am.example:9093/api/v2/silences: dial refused",
			notIn: []string{"secret=1"},
		},
		{
			name:  "userinfo and fragment are dropped too",
			err:   &url.Error{Op: "Delete", URL: "https://user:secret@am.example:9093/api/v2/silence/s1#frag", Err: errors.New("boom")},
			want:  "Delete https://am.example:9093/api/v2/silence/s1: boom",
			notIn: []string{"secret"},
		},
		{
			name: "control characters stripped",
			err:  errors.New("line one\nline two\ttab\rCR"),
			want: "line oneline twotabCR",
		},
		{
			name: "unparsable url keeps the query-free raw form",
			err:  &url.Error{Op: "Get", URL: "http://am.example:9093/api/v2/alerts?x=1\x07", Err: errors.New("boom")},
			want: "Get http://am.example:9093/api/v2/alerts: boom",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := TransportErrorText(tt.err)
			if got != tt.want {
				t.Errorf("TransportErrorText() = %q, want %q", got, tt.want)
			}
			for _, forbidden := range tt.notIn {
				if strings.Contains(got, forbidden) {
					t.Errorf("TransportErrorText() = %q leaks %q", got, forbidden)
				}
			}
		})
	}
}

func TestTransportErrorTextCap(t *testing.T) {
	long := strings.Repeat("ж", 500)
	err := &url.Error{Op: "Get", URL: "http://am.example:9093/api/v2/alerts", Err: errors.New(long)}

	got := TransportErrorText(err)
	if runeCount := len([]rune(got)); runeCount != maxTransportErrorChars {
		t.Errorf("TransportErrorText() carries %d runes, want the cap of %d", runeCount, maxTransportErrorChars)
	}
	if !strings.HasPrefix(got, "Get http://am.example:9093/api/v2/alerts: ") {
		t.Errorf("TransportErrorText() = %q, want the prefix intact under the cap", got)
	}
}

// TestAlertsAllDownErrorKeepsURLErrorInChain pins the error chain of an
// all-down poll against real transport failures: Alerts wraps the first
// endpoint error with %w, so the *url.Error stays reachable through
// errors.As and TransportErrorText - the text that reaches the 502 bodies
// of the non-owner silence lookups and the logs - drops the query, in which
// the configured filter value travels.
func TestAlertsAllDownErrorKeepsURLErrorInChain(t *testing.T) {
	const filter = `team="ops"`
	c := mustClient(t, Options{
		URLs:    []string{deadURL(t), deadURL(t)},
		Timeout: 2 * time.Second,
		Filter:  filter,
	})
	_, err := c.Alerts(context.Background())
	if !errors.Is(err, ErrAllDown) {
		t.Fatalf("Alerts error = %v, want ErrAllDown", err)
	}
	var ue *url.Error
	if !errors.As(err, &ue) {
		t.Fatalf("Alerts error = %v, want it to unwrap to *url.Error, so TransportErrorText can drop the query", err)
	}

	rendered := TransportErrorText(err)
	if strings.Contains(rendered, "?") {
		t.Errorf("TransportErrorText() = %q, want the query kept out", rendered)
	}
	for _, forbidden := range []string{filter, "filter="} {
		if strings.Contains(rendered, forbidden) {
			t.Errorf("TransportErrorText() = %q leaks %q", rendered, forbidden)
		}
	}
	if !strings.HasPrefix(rendered, "Get ") {
		t.Errorf("TransportErrorText() = %q, want the method of the url.Error as the prefix", rendered)
	}
	if !strings.Contains(rendered, alertsPath) {
		t.Errorf("TransportErrorText() = %q, want the request path kept", rendered)
	}
}
