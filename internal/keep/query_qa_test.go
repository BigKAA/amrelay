// QA tests complementing query_test.go: hostile provider ids (NUL byte, lone
// surrogate), a server that echoes garbage paging fields, a Content-Type the
// client must ignore, an API key echoed back by the server (no error path may
// print it) and valid JSON whose results field has the wrong type.
package keep

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// TestQACELProviderIDWithNULAndSurrogate pins the CEL escaping for the two
// provider id shapes the plain tests miss: an embedded NUL byte (a raw NUL
// inside the CEL string would truncate the expression in C-adjacent stacks)
// and a lone UTF-16 surrogate carried as invalid UTF-8 bytes. Both must be
// escaped so no raw control or invalid byte reaches the CEL string, and both
// must survive the JSON round-trip of the request body.
func TestQACELProviderIDWithNULAndSurrogate(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		id   string
	}{
		{"nul byte", "prov\x00id"},
		{"lone surrogate", "prov\xed\xa0\x80"}, // U+D800 encoded as 3 raw bytes
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cel := ActiveAlertsCEL(tc.id)
			for i := 0; i < len(cel); i++ {
				if cel[i] < 0x20 {
					t.Fatalf("CEL %q carries a raw control byte at %d", cel, i)
				}
			}
			if !strings.Contains(cel, ` && status in ["firing", "suppressed", "acknowledged"]`) {
				t.Fatalf("CEL %q lost the status membership", cel)
			}
			// The CEL travels inside the request body: escaping that breaks
			// JSON would break every request for such an id.
			body, err := json.Marshal(queryRequest{CEL: cel, Limit: 1, Offset: 0})
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			var back queryRequest
			if err := json.Unmarshal(body, &back); err != nil {
				t.Fatalf("round-trip failed: %v (body %s)", err, body)
			}
			if back.CEL != cel {
				t.Fatalf("CEL changed across the round-trip: %q -> %q", cel, back.CEL)
			}
		})
	}
}

// qaWindowServer is a query endpoint that decodes every request and answers
// with the body produced by answer; it records the paging windows received.
type qaWindowServer struct {
	srv     *httptest.Server
	mu      sync.Mutex
	windows []queryRequest
}

func newQAWindowServer(t *testing.T, answer func(req queryRequest) (int, string)) *qaWindowServer {
	t.Helper()
	q := &qaWindowServer{}
	q.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req queryRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		q.mu.Lock()
		q.windows = append(q.windows, req)
		q.mu.Unlock()
		status, body := answer(req)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(q.srv.Close)
	return q
}

func (q *qaWindowServer) recorded() []queryRequest {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]queryRequest(nil), q.windows...)
}

// qaAlertEntry renders one minimal alert DTO with the given fingerprint.
func qaAlertEntry(fp string) string {
	return `{"fingerprint":"` + fp + `","status":"firing","labels":{"alertname":"A"},"annotations":{},"startsAt":"2026-01-01T12:00:00Z","endsAt":null}`
}

// qaFPS builds count distinct fingerprints with the given prefix.
func qaFPS(prefix string, count int) []string {
	out := make([]string, 0, count)
	for i := 0; i < count; i++ {
		out = append(out, prefix+strconv.Itoa(i))
	}
	return out
}

// TestQAEchoedPagingFieldsAreIgnored pins that ActiveAlerts pages by its own
// window and never trusts the echoed limit/offset: a server that answers
// correct results and count but garbage echoed paging fields still gets a
// well-formed page sequence, and the fetch stops by the count rule.
func TestQAEchoedPagingFieldsAreIgnored(t *testing.T) {
	t.Parallel()
	// The echoed limit and offset are deliberately nonsense; only the results
	// array and the count are meaningful.
	garbagePage := func(fps []string) string {
		var b strings.Builder
		b.WriteString(`{"limit":7,"offset":999999,"count":2000,"results":[`)
		for i, fp := range fps {
			if i > 0 {
				b.WriteString(",")
			}
			b.WriteString(qaAlertEntry(fp))
		}
		b.WriteString("]}")
		return b.String()
	}
	q := newQAWindowServer(t, func(req queryRequest) (int, string) {
		if req.Offset == 0 {
			return http.StatusOK, garbagePage(qaFPS("fp-a-", 1000))
		}
		return http.StatusOK, garbagePage(qaFPS("fp-b-", 1000))
	})
	c := mustQueryClient(t, q.srv.URL, "")

	alerts, err := c.ActiveAlerts(context.Background(), "prov-1")
	if err != nil {
		t.Fatalf("ActiveAlerts: %v", err)
	}

	if len(alerts) != 2000 {
		t.Fatalf("alerts = %d, want 2000", len(alerts))
	}
	windows := q.recorded()
	if len(windows) != 2 {
		t.Fatalf("requests = %d, want 2", len(windows))
	}
	if windows[0].Limit != 1000 || windows[0].Offset != 0 || windows[1].Limit != 1000 || windows[1].Offset != 1000 {
		t.Fatalf("paging windows = %+v, want 1000/0 then 1000/1000 (the client's own window)", windows)
	}
}

// TestQAContentTypeIgnored pins that the client decodes the answer body no
// matter what Content-Type the server declares: a Keep behind a proxy that
// answers text/plain must keep working.
func TestQAContentTypeIgnored(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte(`{"limit":1000,"offset":0,"count":1,"results":[` + qaAlertEntry("fp-1") + `]}`))
	}))
	t.Cleanup(srv.Close)
	c := mustQueryClient(t, srv.URL, "")

	page, err := c.QueryAlerts(context.Background(), ActiveAlertsCEL("prov-1"), 1000, 0)
	if err != nil {
		t.Fatalf("QueryAlerts: %v", err)
	}
	if len(page.Results) != 1 || page.Results[0].Fingerprint != "fp-1" {
		t.Fatalf("page = %+v, want one alert fp-1 decoded despite text/plain", page)
	}
}

// TestQAAPIKeyEchoStaysOutOfErrors pins the secret discipline when the server
// echoes the API key back: a successful page carrying the key inside an
// annotation decodes normally, and a decode failure of such a body produces
// an error text without the key or any body content.
func TestQAAPIKeyEchoStaysOutOfErrors(t *testing.T) {
	t.Parallel()

	t.Run("success path decodes the echoed key", func(t *testing.T) {
		t.Parallel()
		q := newQueryServer(t, func(int) (int, string) {
			return http.StatusOK, `{"limit":1000,"offset":0,"count":1,"results":[` +
				`{"fingerprint":"fp-echo-1","status":"firing","labels":{"alertname":"A"},` +
				`"annotations":{"note":"` + testAPIKey + `"},"startsAt":null,"endsAt":null}]}`
		})
		c := mustQueryClient(t, q.srv.URL, "")
		alerts, err := c.ActiveAlerts(context.Background(), "prov-1")
		if err != nil {
			t.Fatalf("ActiveAlerts: %v", err)
		}
		if len(alerts) != 1 || alerts[0].Annotations["note"] != testAPIKey {
			t.Fatalf("alerts = %+v, want the echoed annotation decoded", alerts)
		}
	})

	t.Run("decode failure names no key and no body", func(t *testing.T) {
		t.Parallel()
		q := newQueryServer(t, func(int) (int, string) {
			// Valid JSON, wrong type, and the API key inside the body: only
			// the JSON problem may surface.
			return http.StatusOK, `{"results": 42, "echo": "` + testAPIKey + `"}`
		})
		c := mustQueryClient(t, q.srv.URL, "")
		err := queryOne(t, c, ActiveAlertsCEL("prov-1"))
		if err == nil {
			t.Fatal("QueryAlerts succeeded on a wrong-type results field, want a decode error")
		}
		if !strings.Contains(err.Error(), "decode query answer") {
			t.Errorf("err = %v, want a decode error", err)
		}
		if strings.Contains(err.Error(), testAPIKey) {
			t.Errorf("err text %q leaks the api key echoed by the server", err.Error())
		}
		if strings.Contains(err.Error(), "echo") || strings.Contains(err.Error(), "42") {
			t.Errorf("err text %q leaks body content: %v", err, fmt.Sprint(err))
		}
	})
}
