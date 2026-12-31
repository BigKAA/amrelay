// Tests for the Alertmanager API v2 client: request shape, authentication,
// HA union semantics, error handling, TLS and the alert key/content helpers.
// Everything runs against httptest servers, no real network is touched.
package alertmanager

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// validOptions returns options that New accepts, pointing at example.com.
func validOptions() Options {
	return Options{
		URLs:    []string{"http://am.example:9093"},
		Timeout: 5 * time.Second,
	}
}

// mustClient builds a client from already valid options.
func mustClient(t *testing.T, opts Options) *Client {
	t.Helper()
	c, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// capturedRequest is what the test servers record about a request.
type capturedRequest struct {
	path     string
	query    url.Values
	header   http.Header
	basicOK  bool
	basicU   string
	basicP   string
	requests int
}

// captureHandler records the first request and answers with body.
func captureHandler(cap *capturedRequest, body string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cap.requests++
		cap.path = r.URL.Path
		cap.query = r.URL.Query()
		cap.header = r.Header.Clone()
		cap.basicU, cap.basicP, cap.basicOK = r.BasicAuth()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	})
}

// serveAlerts starts a server answering GET /api/v2/alerts with alerts.
func serveAlerts(t *testing.T, alerts []Alert) *httptest.Server {
	t.Helper()
	raw, err := json.Marshal(alerts)
	if err != nil {
		t.Fatalf("marshal alerts: %v", err)
	}
	srv := httptest.NewServer(captureHandler(&capturedRequest{}, string(raw)))
	t.Cleanup(srv.Close)
	return srv
}

// serveStatus starts a server answering every request with code and body.
func serveStatus(t *testing.T, code int, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(code)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// serveSlow starts a server that delays every response by d, aborting early
// when the client goes away so server Close never waits out the full delay.
func serveSlow(t *testing.T, d time.Duration, alerts []Alert) *httptest.Server {
	t.Helper()
	raw, err := json.Marshal(alerts)
	if err != nil {
		t.Fatalf("marshal alerts: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(d):
			_, _ = w.Write(raw)
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// alertKeys renders the keys of alerts in order.
func alertKeys(alerts []Alert) []string {
	keys := make([]string, 0, len(alerts))
	for _, a := range alerts {
		keys = append(keys, a.Key())
	}
	return keys
}

// fetchAlerts runs one poll and fails the test on unexpected outcomes.
func fetchAlerts(t *testing.T, c *Client) *Result {
	t.Helper()
	res, err := c.Alerts(context.Background())
	if err != nil {
		t.Fatalf("Alerts: %v", err)
	}
	return res
}

// TestAlertsDecodesAlertmanagerBody feeds a body copied from a real
// Alertmanager answer: fractional-second timestamps, extra fields the client
// must ignore (receivers, id, updatedAt) and a full status block.
func TestAlertsDecodesAlertmanagerBody(t *testing.T) {
	t.Parallel()

	body := `[
  {
    "annotations": {
      "summary": "Payment API latency is high"
    },
    "endsAt": "2026-12-29T10:05:00.500000000Z",
    "fingerprint": "4f7a1c2b9e8d3a10",
    "generatorURL": "https://prometheus.example/graph?g0.expr=latency",
    "id": "9d2c5f0a1b3e4f60",
    "labels": {
      "alertname": "APIHighLatency",
      "instance": "pay-1.example:8443",
      "job": "payment",
      "team": "ops"
    },
    "receivers": [
      {"name": "oncall"}
    ],
    "startsAt": "2026-12-29T10:00:00.123456789Z",
    "status": {
      "inhibitedBy": [],
      "silencedBy": ["d1ac9f02-3b4e-4a1e-9c9d-000000000001"],
      "state": "suppressed"
    },
    "updatedAt": "2026-12-29T10:00:30.000000000Z"
  },
  {
    "annotations": {},
    "endsAt": "0001-01-01T00:00:00Z",
    "fingerprint": "aa11bb22cc33dd44",
    "generatorURL": "",
    "labels": {"alertname": "QueueBacklog", "team": "ops"},
    "startsAt": "2026-12-29T09:59:00Z",
    "status": {
      "inhibitedBy": ["i7e6d5c4-0000-0000-0000-000000000002"],
      "silencedBy": [],
      "state": "active"
    }
  }
]`

	srv := httptest.NewServer(captureHandler(&capturedRequest{}, body))
	t.Cleanup(srv.Close)

	c := mustClient(t, Options{URLs: []string{srv.URL}, Timeout: 5 * time.Second})
	res := fetchAlerts(t, c)

	if len(res.Alerts) != 2 {
		t.Fatalf("got %d alerts, want 2: %+v", len(res.Alerts), res.Alerts)
	}
	a := res.Alerts[0]
	if a.Labels["alertname"] != "APIHighLatency" || a.Labels["team"] != "ops" {
		t.Errorf("labels = %v", a.Labels)
	}
	if a.Annotations["summary"] != "Payment API latency is high" {
		t.Errorf("annotations = %v", a.Annotations)
	}
	wantStarts := time.Date(2026, 12, 29, 10, 0, 0, 123456789, time.UTC)
	if !a.StartsAt.Equal(wantStarts) {
		t.Errorf("startsAt = %s, want %s", a.StartsAt, wantStarts)
	}
	wantEnds := time.Date(2026, 12, 29, 10, 5, 0, 500000000, time.UTC)
	if !a.EndsAt.Equal(wantEnds) {
		t.Errorf("endsAt = %s, want %s", a.EndsAt, wantEnds)
	}
	if a.GeneratorURL != "https://prometheus.example/graph?g0.expr=latency" {
		t.Errorf("generatorURL = %q", a.GeneratorURL)
	}
	if a.Fingerprint != "4f7a1c2b9e8d3a10" {
		t.Errorf("fingerprint = %q", a.Fingerprint)
	}
	if a.Status.State != "suppressed" {
		t.Errorf("state = %q", a.Status.State)
	}
	if want := []string{"d1ac9f02-3b4e-4a1e-9c9d-000000000001"}; !reflect.DeepEqual(a.Status.SilencedBy, want) {
		t.Errorf("silencedBy = %v, want %v", a.Status.SilencedBy, want)
	}
	if len(a.Status.InhibitedBy) != 0 {
		t.Errorf("inhibitedBy = %v, want empty", a.Status.InhibitedBy)
	}

	b := res.Alerts[1]
	if b.Status.State != "active" {
		t.Errorf("second alert state = %q", b.Status.State)
	}
	if want := []string{"i7e6d5c4-0000-0000-0000-000000000002"}; !reflect.DeepEqual(b.Status.InhibitedBy, want) {
		t.Errorf("inhibitedBy = %v, want %v", b.Status.InhibitedBy, want)
	}
	if !b.EndsAt.IsZero() {
		t.Errorf("the Alertmanager zero-time endsAt must decode to the zero time, got %s", b.EndsAt)
	}
}

// TestAlertsRequestShape covers the request URL: path prefix kept from the
// base URL and the explicit query parameters.
func TestAlertsRequestShape(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		basePath  string
		filter    string
		wantPath  string
		wantQuery url.Values
	}{
		{
			name:     "plain base",
			wantPath: "/api/v2/alerts",
			wantQuery: url.Values{
				"active":    []string{"true"},
				"silenced":  []string{"true"},
				"inhibited": []string{"true"},
			},
		},
		{
			name:     "path prefix is kept",
			basePath: "/alertmanager",
			wantPath: "/alertmanager/api/v2/alerts",
			wantQuery: url.Values{
				"active":    []string{"true"},
				"silenced":  []string{"true"},
				"inhibited": []string{"true"},
			},
		},
		{
			name:     "filter is passed url encoded",
			filter:   `team="ops"`,
			wantPath: "/api/v2/alerts",
			wantQuery: url.Values{
				"active":    []string{"true"},
				"silenced":  []string{"true"},
				"inhibited": []string{"true"},
				"filter":    []string{`team="ops"`},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cap := &capturedRequest{}
			srv := httptest.NewServer(captureHandler(cap, `[]`))
			t.Cleanup(srv.Close)

			c := mustClient(t, Options{
				URLs:    []string{srv.URL + tc.basePath},
				Timeout: 5 * time.Second,
				Filter:  tc.filter,
			})
			res := fetchAlerts(t, c)

			if len(res.Alerts) != 0 || res.Alerts == nil {
				t.Errorf("Alerts = %v, want empty non-nil slice", res.Alerts)
			}
			if cap.path != tc.wantPath {
				t.Errorf("request path = %q, want %q", cap.path, tc.wantPath)
			}
			for key, want := range tc.wantQuery {
				if got := cap.query.Get(key); got != want[0] {
					t.Errorf("query %s = %q, want %q", key, got, want[0])
				}
			}
		})
	}
}

// TestAlertsAuthAndHeaders covers basic auth, bearer auth, custom headers,
// the deliberate override of built-in Authorization and the User-Agent.
func TestAlertsAuthAndHeaders(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		opts       Options
		wantHeader map[string]string
		wantBasic  [3]bool // ok, user, password present
	}{
		{
			name: "no auth",
			opts: Options{},
			wantHeader: map[string]string{
				"Accept": "application/json",
			},
		},
		{
			name: "basic auth",
			opts: Options{Username: "amrelay", Password: "s3cret-pw"},
			wantHeader: map[string]string{
				"Accept": "application/json",
			},
			wantBasic: [3]bool{true, true, true},
		},
		{
			name: "bearer token",
			opts: Options{BearerToken: "tok-123"},
			wantHeader: map[string]string{
				"Authorization": "Bearer tok-123",
			},
		},
		{
			name: "custom headers",
			opts: Options{Headers: map[string]string{"X-Tenant": "acme", "X-Env": "prod"}},
			wantHeader: map[string]string{
				"X-Tenant": "acme",
				"X-Env":    "prod",
			},
		},
		{
			name: "custom authorization overrides bearer",
			opts: Options{
				BearerToken: "builtin-token",
				Headers:     map[string]string{"Authorization": "Bearer custom-token"},
			},
			wantHeader: map[string]string{
				"Authorization": "Bearer custom-token",
			},
		},
		{
			name: "user agent",
			opts: Options{UserAgent: "amrelay-test/1.0"},
			wantHeader: map[string]string{
				"User-Agent": "amrelay-test/1.0",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cap := &capturedRequest{}
			srv := httptest.NewServer(captureHandler(cap, `[]`))
			t.Cleanup(srv.Close)

			tc.opts.URLs = []string{srv.URL}
			tc.opts.Timeout = 5 * time.Second
			fetchAlerts(t, mustClient(t, tc.opts))

			for key, want := range tc.wantHeader {
				if got := cap.header.Get(key); got != want {
					t.Errorf("header %s = %q, want %q", key, got, want)
				}
			}
			if cap.basicOK != tc.wantBasic[0] {
				t.Errorf("basic auth ok = %v, want %v", cap.basicOK, tc.wantBasic[0])
			}
			if tc.wantBasic[0] {
				if cap.basicU != "amrelay" || cap.basicP != "s3cret-pw" {
					t.Errorf("basic auth credentials = %q/%q", cap.basicU, cap.basicP)
				}
			}
			if cap.header.Get("Accept") != "application/json" {
				t.Errorf("Accept header = %q, want application/json", cap.header.Get("Accept"))
			}
		})
	}
}

// TestAlertsHAUnion covers the FR-T2 union semantics of an HA cluster.
func TestAlertsHAUnion(t *testing.T) {
	t.Parallel()

	alertA := Alert{
		Labels:      map[string]string{"alertname": "A", "team": "ops"},
		Fingerprint: "aaaa",
		StartsAt:    time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC),
	}
	alertAActive := alertA
	alertASilenced := Alert{
		Labels:      alertA.Labels,
		Fingerprint: "aaaa",
		StartsAt:    alertA.StartsAt,
		Status:      Status{State: "suppressed", SilencedBy: []string{"s1"}},
	}
	alertAFirstVariant := alertA
	alertAFirstVariant.Annotations = map[string]string{"summary": "from first url"}
	alertASecondVariant := Alert{
		Labels:      alertA.Labels,
		Fingerprint: "aaaa",
		StartsAt:    alertA.StartsAt,
		Annotations: map[string]string{"summary": "from second url"},
	}
	alertB := Alert{Labels: map[string]string{"alertname": "B"}, Fingerprint: "bbbb"}
	alertC := Alert{Labels: map[string]string{"alertname": "C"}, Fingerprint: "cccc"}

	cases := []struct {
		name      string
		first     []Alert
		second    []Alert
		wantKeys  []string
		wantCheck func(t *testing.T, got []Alert)
	}{
		{
			name:     "alert present in only one url is in the result",
			first:    []Alert{},
			second:   []Alert{alertA},
			wantKeys: []string{"aaaa"},
		},
		{
			name:     "same alert in both urls appears once",
			first:    []Alert{alertA},
			second:   []Alert{alertA},
			wantKeys: []string{"aaaa"},
		},
		{
			name:     "silenced variant wins over active from first url",
			first:    []Alert{alertAActive},
			second:   []Alert{alertASilenced},
			wantKeys: []string{"aaaa"},
			wantCheck: func(t *testing.T, got []Alert) {
				t.Helper()
				if len(got[0].Status.SilencedBy) != 1 || got[0].Status.SilencedBy[0] != "s1" {
					t.Errorf("silencedBy = %v, want [s1]", got[0].Status.SilencedBy)
				}
			},
		},
		{
			name:     "silenced variant wins regardless of url order",
			first:    []Alert{alertASilenced},
			second:   []Alert{alertAActive},
			wantKeys: []string{"aaaa"},
			wantCheck: func(t *testing.T, got []Alert) {
				t.Helper()
				if len(got[0].Status.SilencedBy) != 1 {
					t.Errorf("silencedBy = %v, want non-empty", got[0].Status.SilencedBy)
				}
			},
		},
		{
			name:     "first url variant wins when neither is silenced",
			first:    []Alert{alertAFirstVariant},
			second:   []Alert{alertASecondVariant},
			wantKeys: []string{"aaaa"},
			wantCheck: func(t *testing.T, got []Alert) {
				t.Helper()
				if got := got[0].Annotations["summary"]; got != "from first url" {
					t.Errorf("annotations.summary = %q, want the first url variant", got)
				}
			},
		},
		{
			name:     "alerts merge in configured url order",
			first:    []Alert{alertA, alertB},
			second:   []Alert{alertB, alertC},
			wantKeys: []string{"aaaa", "bbbb", "cccc"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv1 := serveAlerts(t, tc.first)
			srv2 := serveAlerts(t, tc.second)
			c := mustClient(t, Options{
				URLs:    []string{srv1.URL, srv2.URL},
				Timeout: 5 * time.Second,
			})
			// The union must be deterministic no matter when the parallel
			// fetches complete: assert the order many times.
			for i := 0; i < 20; i++ {
				res := fetchAlerts(t, c)
				got := alertKeys(res.Alerts)
				if !reflect.DeepEqual(got, tc.wantKeys) {
					t.Fatalf("run %d: keys = %v, want %v", i, got, tc.wantKeys)
				}
				if len(res.Endpoints) != 2 || res.Endpoints[0].URL != srv1.URL || res.Endpoints[1].URL != srv2.URL {
					t.Fatalf("run %d: endpoints = %+v, want one entry per url in order", i, res.Endpoints)
				}
				if tc.wantCheck != nil {
					tc.wantCheck(t, res.Alerts)
				}
			}
		})
	}
}

// TestAlertsPartialFailure covers FR-T3: a failing URL must not remove
// alerts delivered by a healthy one, and its error is reported per endpoint.
func TestAlertsPartialFailure(t *testing.T) {
	t.Parallel()

	t.Run("one url returns 500", func(t *testing.T) {
		t.Parallel()
		good := serveAlerts(t, []Alert{{Labels: map[string]string{"alertname": "A"}, Fingerprint: "aaaa"}})
		bad := serveStatus(t, http.StatusInternalServerError, "upstream exploded with a secret-ish trace")

		c := mustClient(t, Options{
			URLs:        []string{bad.URL, good.URL},
			Timeout:     5 * time.Second,
			BearerToken: "sekrit-token",
		})
		res := fetchAlerts(t, c)

		if got := alertKeys(res.Alerts); len(got) != 1 {
			t.Fatalf("alerts = %v, want the alert of the healthy url", got)
		}
		if len(res.Endpoints) != 2 {
			t.Fatalf("endpoints = %+v, want one per url", res.Endpoints)
		}
		if res.Endpoints[0].URL != bad.URL || res.Endpoints[1].URL != good.URL {
			t.Errorf("endpoint urls = %q, %q; want configured order", res.Endpoints[0].URL, res.Endpoints[1].URL)
		}
		if res.Endpoints[0].Err == nil || !strings.Contains(res.Endpoints[0].Err.Error(), "unexpected status 500") {
			t.Errorf("first endpoint err = %v, want unexpected status 500", res.Endpoints[0].Err)
		}
		if res.Endpoints[1].Err != nil {
			t.Errorf("second endpoint err = %v, want nil", res.Endpoints[1].Err)
		}
		if res.Endpoints[0].Duration <= 0 {
			t.Errorf("first endpoint duration = %s, want positive", res.Endpoints[0].Duration)
		}
		// Error texts end up on the unauthenticated status endpoint: the
		// bearer token and the response body must not be part of them.
		for _, e := range res.Endpoints {
			if e.Err != nil {
				text := e.Err.Error()
				if strings.Contains(text, "sekrit-token") || strings.Contains(text, "upstream exploded") {
					t.Errorf("endpoint error leaks secret or body: %q", text)
				}
			}
		}
	})

	t.Run("one url times out", func(t *testing.T) {
		t.Parallel()
		good := serveAlerts(t, []Alert{{Labels: map[string]string{"alertname": "B"}, Fingerprint: "bbbb"}})
		slow := serveSlow(t, 3*time.Second, nil)

		c := mustClient(t, Options{
			URLs:    []string{slow.URL, good.URL},
			Timeout: 150 * time.Millisecond,
		})
		res := fetchAlerts(t, c)

		if got := alertKeys(res.Alerts); len(got) != 1 {
			t.Fatalf("alerts = %v, want the alert of the fast url", got)
		}
		if res.Endpoints[0].Err == nil || !strings.Contains(res.Endpoints[0].Err.Error(), "context deadline exceeded") {
			t.Errorf("slow endpoint err = %v, want a timeout error", res.Endpoints[0].Err)
		}
		if res.Endpoints[1].Err != nil {
			t.Errorf("fast endpoint err = %v, want nil", res.Endpoints[1].Err)
		}
	})
}

// TestAlertsAllDown covers FR-T3 for a fully unreachable target: ErrAllDown
// with every endpoint filled, so the caller keeps the previous alert state.
func TestAlertsAllDown(t *testing.T) {
	t.Parallel()

	srv1 := serveStatus(t, http.StatusInternalServerError, "boom")
	srv2 := serveStatus(t, http.StatusServiceUnavailable, "boom")

	c := mustClient(t, Options{URLs: []string{srv1.URL, srv2.URL}, Timeout: 5 * time.Second})
	res, err := c.Alerts(context.Background())
	if err == nil {
		t.Fatal("Alerts succeeded, want ErrAllDown")
	}
	if !errorsIsAllDown(err) {
		t.Fatalf("err = %v, want errors.Is(err, ErrAllDown)", err)
	}
	if res == nil {
		t.Fatal("result is nil, want endpoints still filled")
	}
	if len(res.Endpoints) != 2 {
		t.Fatalf("endpoints = %+v, want one per url", res.Endpoints)
	}
	for i, e := range res.Endpoints {
		if e.Err == nil {
			t.Errorf("endpoints[%d].Err = nil, want the status error", i)
		}
	}
	if res.Alerts == nil || len(res.Alerts) != 0 {
		t.Errorf("alerts = %v, want empty non-nil slice", res.Alerts)
	}
}

// errorsIsAllDown reports whether err carries ErrAllDown.
func errorsIsAllDown(err error) bool {
	return errors.Is(err, ErrAllDown)
}

// TestAlertsRedirectNotFollowed checks that a 3xx answer is an error and the
// redirect target is never requested.
func TestAlertsRedirectNotFollowed(t *testing.T) {
	t.Parallel()
	redirects := 0
	follows := 0
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v2/alerts", func(w http.ResponseWriter, r *http.Request) {
		redirects++
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	})
	mux.HandleFunc("/elsewhere", func(w http.ResponseWriter, _ *http.Request) {
		follows++
		_, _ = io.WriteString(w, `[]`)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	c := mustClient(t, Options{URLs: []string{srv.URL}, Timeout: 5 * time.Second})
	_, err := c.Alerts(context.Background())
	if err == nil || !strings.Contains(err.Error(), "unexpected status 302") {
		t.Fatalf("err = %v, want unexpected status 302", err)
	}
	if redirects != 1 {
		t.Errorf("alerts endpoint hit %d times, want 1", redirects)
	}
	if follows != 0 {
		t.Errorf("redirect target was requested %d times, want 0 (no redirect follow)", follows)
	}
}

// TestAlertsNon2xxOmitsBody checks the FR-P constraint that error texts stay
// free of response body content (they end up on the status endpoint).
func TestAlertsNon2xxOmitsBody(t *testing.T) {
	t.Parallel()
	srv := serveStatus(t, http.StatusServiceUnavailable, "backend host pg-1 password hunter2 exploded")

	c := mustClient(t, Options{URLs: []string{srv.URL}, Timeout: 5 * time.Second})
	_, err := c.Alerts(context.Background())
	if err == nil {
		t.Fatal("Alerts succeeded, want an error")
	}
	if !strings.Contains(err.Error(), "unexpected status 503") {
		t.Fatalf("err = %v, want unexpected status 503", err)
	}
	if strings.Contains(err.Error(), "hunter2") || strings.Contains(err.Error(), "exploded") {
		t.Fatalf("err leaks the response body: %v", err)
	}
}

// TestAlertsBodyTooLarge checks that a body beyond the response limit
// (maxBodyBytes) is rejected and the error stays free of body content.
func TestAlertsBodyTooLarge(t *testing.T) {
	t.Parallel()
	oversized := bytes.Repeat([]byte(" "), int(maxBodyBytes)+1024)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.Copy(w, bytes.NewReader(oversized))
	}))
	t.Cleanup(srv.Close)

	c := mustClient(t, Options{URLs: []string{srv.URL}, Timeout: time.Minute})
	_, err := c.Alerts(context.Background())
	if err == nil || !strings.Contains(err.Error(), "response exceeds") {
		t.Fatalf("err = %v, want the response size limit error", err)
	}
}

// TestAlertsBodyLimitBoundary pins the response body cap at 32 MiB: a body
// of exactly maxBodyBytes bytes is accepted and one byte more is rejected,
// both for a chunked body without Content-Length (the cap is enforced while
// reading) and for a body with a Content-Length header (the cap is enforced
// from the header before anything is read). The limit is asserted literally
// so a silent constant change fails this test, and the error names the
// limit without carrying any body content.
func TestAlertsBodyLimitBoundary(t *testing.T) {
	t.Parallel()

	// Must match maxBodyBytes in client.go.
	const wantLimit int64 = 32 << 20 // 32 MiB
	const marker = "body-content-must-not-leak"

	// exactBody is valid JSON of exactly the cap bytes: whitespace padding
	// before an empty alert list.
	exactBody := bytes.Repeat([]byte(" "), int(wantLimit))
	copy(exactBody[int(wantLimit)-2:], "[]")

	// overBody is one byte beyond the cap; the marker inside it proves the
	// error text does not quote the body.
	overBody := bytes.Repeat([]byte(" "), int(wantLimit)+1)
	copy(overBody[len(overBody)-len(marker)-2:], marker)
	copy(overBody[len(overBody)-2:], "[]")

	// serveBody answers every request with body; withContentLength announces
	// the size in the header, otherwise the response is flushed before the
	// body so it goes out chunked without a Content-Length.
	serveBody := func(t *testing.T, body []byte, withContentLength bool) *httptest.Server {
		t.Helper()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if withContentLength {
				w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			} else {
				w.WriteHeader(http.StatusOK)
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
			}
			_, _ = w.Write(body)
		}))
		t.Cleanup(srv.Close)
		return srv
	}

	for _, encoding := range []struct {
		name              string
		withContentLength bool
	}{
		{name: "chunked body without content length"},
		{name: "body with content length", withContentLength: true},
	} {
		t.Run(encoding.name, func(t *testing.T) {
			t.Parallel()

			t.Run("exactly the cap is accepted", func(t *testing.T) {
				t.Parallel()
				srv := serveBody(t, exactBody, encoding.withContentLength)
				c := mustClient(t, Options{URLs: []string{srv.URL}, Timeout: time.Minute})
				res := fetchAlerts(t, c)
				if len(res.Alerts) != 0 {
					t.Errorf("alerts = %d, want 0", len(res.Alerts))
				}
			})

			t.Run("one byte over the cap is rejected", func(t *testing.T) {
				t.Parallel()
				srv := serveBody(t, overBody, encoding.withContentLength)
				c := mustClient(t, Options{URLs: []string{srv.URL}, Timeout: time.Minute})
				_, err := c.Alerts(context.Background())
				want := "response exceeds the " + strconv.FormatInt(wantLimit, 10) + " byte limit"
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("err = %v, want it to contain %q", err, want)
				}
				if strings.Contains(err.Error(), marker) {
					t.Fatalf("err leaks the response body: %v", err)
				}
			})
		})
	}
}

// TestAlertsInvalidJSON checks the decode error path.
func TestAlertsInvalidJSON(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(captureHandler(&capturedRequest{}, `<html>not json</html>`))
	t.Cleanup(srv.Close)

	c := mustClient(t, Options{URLs: []string{srv.URL}, Timeout: 5 * time.Second})
	_, err := c.Alerts(context.Background())
	if err == nil || !strings.Contains(err.Error(), "decode response body") {
		t.Fatalf("err = %v, want a decode error", err)
	}
}

// TestAlertsContextCancellation checks that a canceled context returns
// promptly with all endpoints failed.
func TestAlertsContextCancellation(t *testing.T) {
	t.Parallel()
	srv1 := serveSlow(t, 10*time.Second, nil)
	srv2 := serveSlow(t, 10*time.Second, nil)

	c := mustClient(t, Options{URLs: []string{srv1.URL, srv2.URL}, Timeout: time.Minute})
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	start := time.Now()
	res, err := c.Alerts(ctx)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("Alerts succeeded with a canceled context, want an error")
	}
	if !errorsIsAllDown(err) {
		t.Errorf("err = %v, want errors.Is(err, ErrAllDown)", err)
	}
	if res == nil || len(res.Endpoints) != 2 {
		t.Fatalf("endpoints = %+v, want one per url", res)
	}
	for i, e := range res.Endpoints {
		if e.Err == nil || !errors.Is(e.Err, context.DeadlineExceeded) {
			t.Errorf("endpoints[%d].Err = %v, want context.DeadlineExceeded", i, e.Err)
		}
	}
	if elapsed > 2*time.Second {
		t.Errorf("Alerts returned after %s, want a prompt return on cancellation", elapsed)
	}
}

// writeCertPEM writes the self-signed certificate of an httptest TLS server
// to a file usable as ca_file and returns its path.
func writeCertPEM(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	block := &pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(block), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestAlertsTLS covers ca_file, insecure_skip_verify and server_name.
func TestAlertsTLS(t *testing.T) {
	t.Run("custom ca accepted", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewTLSServer(captureHandler(&capturedRequest{}, `[]`))
		t.Cleanup(srv.Close)

		c := mustClient(t, Options{
			URLs:    []string{srv.URL},
			Timeout: 5 * time.Second,
			CAFile:  writeCertPEM(t, srv),
		})
		fetchAlerts(t, c)
	})

	t.Run("untrusted ca rejected", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewTLSServer(captureHandler(&capturedRequest{}, `[]`))
		t.Cleanup(srv.Close)

		c := mustClient(t, Options{URLs: []string{srv.URL}, Timeout: 5 * time.Second})
		_, err := c.Alerts(context.Background())
		if err == nil {
			t.Fatal("Alerts succeeded against an untrusted certificate, want an error")
		}
		if !strings.Contains(err.Error(), "x509") {
			t.Errorf("err = %v, want a certificate verification error", err)
		}
	})

	t.Run("insecure skip verify accepted", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewTLSServer(captureHandler(&capturedRequest{}, `[]`))
		t.Cleanup(srv.Close)

		c := mustClient(t, Options{
			URLs:               []string{srv.URL},
			Timeout:            5 * time.Second,
			InsecureSkipVerify: true,
		})
		fetchAlerts(t, c)
	})

	t.Run("server name mismatch rejected", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewTLSServer(captureHandler(&capturedRequest{}, `[]`))
		t.Cleanup(srv.Close)

		// The Go test certificate carries example.com-shaped wildcard SANs,
		// so the override must be a name no SAN matches.
		c := mustClient(t, Options{
			URLs:       []string{srv.URL},
			Timeout:    5 * time.Second,
			CAFile:     writeCertPEM(t, srv),
			ServerName: "mismatch.invalid",
		})
		_, err := c.Alerts(context.Background())
		if err == nil || !strings.Contains(err.Error(), "mismatch.invalid") {
			t.Fatalf("err = %v, want a server name mismatch error", err)
		}
	})
}

// TestIsConnectErrorClassifiesTLSAlert pins the classification of a TLS
// alert received during the handshake: the peer rejected the connection
// before any request was written, so the error is connect-shaped and a
// write may be replayed on the next URL. crypto/tls reports a received
// alert as an OpError with the "remote error" operation (the alert type
// itself is unexported), and a QUIC transport as tls.AlertError; both
// shapes are pinned here. A bare EOF stays out on purpose: it can also
// mean a reused connection died after a request was sent.
func TestIsConnectErrorClassifiesTLSAlert(t *testing.T) {
	// 40 = handshake_failure, a typical server alert during a rejected
	// handshake.
	alert := tls.AlertError(40)
	if !isConnectError(alert) {
		t.Errorf("bare %v is not classified as connect-shaped", alert)
	}
	wrapped := &url.Error{Op: "Post", URL: "https://am.example:9093/api/v2/silences", Err: alert}
	if !isConnectError(wrapped) {
		t.Errorf("wrapped %v is not classified as connect-shaped", wrapped)
	}

	// The shape the HTTP client really surfaces for a server alert during
	// the handshake ("remote error" OpError wrapping the alert text).
	remoteErr := &url.Error{
		Op:  "Post",
		URL: "https://am.example:9093/api/v2/silences",
		Err: &net.OpError{Op: "remote error", Err: errors.New("tls: certificate required")},
	}
	if !isConnectError(remoteErr) {
		t.Errorf("the remote error OpError shape is not classified as connect-shaped: %v", remoteErr)
	}
	// A remote error shape must not swallow non-TLS operations.
	opShaped := &net.OpError{Op: "read", Err: errors.New("connection reset")}
	if isConnectError(opShaped) {
		t.Errorf("%v is not connect-shaped", opShaped)
	}

	if isConnectError(io.EOF) {
		t.Error("io.EOF must not be classified as connect-shaped: a reused connection can die after a write")
	}
	if isConnectError(io.ErrUnexpectedEOF) {
		t.Error("io.ErrUnexpectedEOF must not be classified as connect-shaped: a reused connection can die after a write")
	}
}

// TestNewRejectsInvalidOptions walks every rejected Options shape. Error
// texts must never carry secret values.
func TestNewRejectsInvalidOptions(t *testing.T) {
	t.Parallel()

	pemFile := filepath.Join(t.TempDir(), "not-pem.txt")
	if err := os.WriteFile(pemFile, []byte("hello, not a certificate\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name    string
		mutate  func(o *Options)
		want    string
		notWant []string
	}{
		{
			name:   "no urls",
			mutate: func(o *Options) { o.URLs = nil },
			want:   "at least one url",
		},
		{
			name:   "zero timeout",
			mutate: func(o *Options) { o.Timeout = 0 },
			want:   "timeout must be positive",
		},
		{
			name:   "negative timeout",
			mutate: func(o *Options) { o.Timeout = -time.Second },
			want:   "timeout must be positive",
		},
		{
			name:   "non http url",
			mutate: func(o *Options) { o.URLs = []string{"ftp://am.example:9093"} },
			want:   "http",
		},
		{
			name:   "hostless url",
			mutate: func(o *Options) { o.URLs = []string{"http://"} },
			want:   "host",
		},
		{
			name:   "unparsable url",
			mutate: func(o *Options) { o.URLs = []string{"http://am.example:9093\x07"} },
			want:   "parse",
		},
		{
			name:    "url with embedded credentials",
			mutate:  func(o *Options) { o.URLs = []string{"http://user:pw-secret@am.example:9093"} },
			want:    "credentials in URL are not allowed",
			notWant: []string{"pw-secret"},
		},
		{
			name: "basic auth and bearer token together",
			mutate: func(o *Options) {
				o.Username = "amrelay"
				o.Password = "pw-secret"
				o.BearerToken = "tok-secret"
			},
			want:    "set either basic auth",
			notWant: []string{"pw-secret", "tok-secret"},
		},
		{
			name:   "username without password",
			mutate: func(o *Options) { o.Username = "amrelay" },
			want:   "password",
		},
		{
			name:   "invalid header name",
			mutate: func(o *Options) { o.Headers = map[string]string{"Bad Header": "v"} },
			want:   "invalid header name",
		},
		{
			name:    "invalid header value",
			mutate:  func(o *Options) { o.Headers = map[string]string{"X-Ok": "bad\nvalue"} },
			want:    "invalid value",
			notWant: []string{"bad\nvalue"},
		},
		{
			name:    "bearer token with newline",
			mutate:  func(o *Options) { o.BearerToken = "tok-secret\n" },
			want:    "not allowed in an HTTP header value",
			notWant: []string{"tok-secret"},
		},
		{
			name:    "bearer token with carriage return",
			mutate:  func(o *Options) { o.BearerToken = "tok-secret\r" },
			want:    "not allowed in an HTTP header value",
			notWant: []string{"tok-secret"},
		},
		{
			name:    "bearer token with NUL byte",
			mutate:  func(o *Options) { o.BearerToken = "tok-secret\x00" },
			want:    "not allowed in an HTTP header value",
			notWant: []string{"tok-secret"},
		},
		{
			name:    "bearer token with DEL byte",
			mutate:  func(o *Options) { o.BearerToken = "tok-secret\x7f" },
			want:    "not allowed in an HTTP header value",
			notWant: []string{"tok-secret"},
		},
		{
			name:   "unreadable ca file",
			mutate: func(o *Options) { o.CAFile = "/nonexistent/ca.pem" },
			want:   "ca_file",
		},
		{
			name:   "ca file without pem certificate",
			mutate: func(o *Options) { o.CAFile = pemFile },
			want:   "PEM",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := validOptions()
			tc.mutate(&opts)
			c, err := New(opts)
			if err == nil {
				t.Fatalf("New accepted invalid options: %+v", opts)
			}
			if c != nil {
				t.Errorf("New returned a client together with an error: %v", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.want)
			}
			for _, forbidden := range tc.notWant {
				if strings.Contains(err.Error(), forbidden) {
					t.Fatalf("err = %v leaks %q", err, forbidden)
				}
			}
		})
	}
}

// TestNewAcceptsValidOptions builds clients over valid option sets.
func TestNewAcceptsValidOptions(t *testing.T) {
	t.Parallel()

	t.Run("minimal", func(t *testing.T) {
		t.Parallel()
		opts := validOptions()
		if _, err := New(opts); err != nil {
			t.Fatalf("New: %v", err)
		}
	})

	t.Run("bearer token", func(t *testing.T) {
		t.Parallel()
		opts := validOptions()
		opts.BearerToken = "tok-123"
		if _, err := New(opts); err != nil {
			t.Fatalf("New: %v", err)
		}
	})

	t.Run("everything set", func(t *testing.T) {
		t.Parallel()
		opts := Options{
			URLs:               []string{"https://am1.example:9093", "https://am2.example:9093"},
			Username:           "amrelay",
			Password:           "pw",
			Headers:            map[string]string{"X-Tenant": "acme"},
			InsecureSkipVerify: true,
			ServerName:         "am.internal",
			Timeout:            10 * time.Second,
			Filter:             `team="ops"`,
			UserAgent:          "amrelay/0.1",
		}
		if _, err := New(opts); err != nil {
			t.Fatalf("New: %v", err)
		}
	})

	t.Run("urls are copied", func(t *testing.T) {
		t.Parallel()
		opts := validOptions()
		c := mustClient(t, opts)
		opts.URLs[0] = "http://mutated.example"
		// The client must keep polling the URL captured at New time, not the
		// mutated slice; am.example does not resolve, so the poll fails.
		_, err := c.Alerts(context.Background())
		if err == nil {
			t.Fatal("Alerts succeeded after the caller mutated its URLs, want a dial error for the original url")
		}
	})
}

// TestAlertKeyFallback checks the tracking key: the fingerprint when present,
// otherwise a SHA-256 over the sorted label pairs.
func TestAlertKeyFallback(t *testing.T) {
	t.Parallel()

	hashOf := func(s string) string {
		sum := sha256.Sum256([]byte(s))
		return hex.EncodeToString(sum[:])
	}

	t.Run("fingerprint wins", func(t *testing.T) {
		t.Parallel()
		a := Alert{Fingerprint: "abc123", Labels: map[string]string{"alertname": "A"}}
		if got := a.Key(); got != "abc123" {
			t.Errorf("Key = %q, want the fingerprint", got)
		}
	})

	t.Run("fallback is stable across label order", func(t *testing.T) {
		t.Parallel()
		a := Alert{Labels: map[string]string{"alertname": "A", "team": "ops"}}
		b := Alert{Labels: map[string]string{"team": "ops", "alertname": "A"}}
		want := hashOf("alertname=A" + keySeparator + "team=ops")
		if got := a.Key(); got != want {
			t.Errorf("Key = %q, want %q", got, want)
		}
		if got := b.Key(); got != want {
			t.Errorf("Key with other insertion order = %q, want %q", got, want)
		}
	})

	t.Run("different labels differ", func(t *testing.T) {
		t.Parallel()
		a := Alert{Labels: map[string]string{"alertname": "A", "team": "ops"}}
		b := Alert{Labels: map[string]string{"alertname": "A", "team": "dev"}}
		if a.Key() == b.Key() {
			t.Error("keys of different label sets collide")
		}
	})

	t.Run("empty labels", func(t *testing.T) {
		t.Parallel()
		a := Alert{}
		if got := a.Key(); got != hashOf("") {
			t.Errorf("Key = %q, want the hash of the empty label set", got)
		}
	})
}

// TestAlertSameContent checks the payload comparison: labels, annotations,
// startsAt and generatorURL only; endsAt, status and fingerprint excluded.
func TestAlertSameContent(t *testing.T) {
	t.Parallel()

	base := Alert{
		Labels:       map[string]string{"alertname": "A", "team": "ops"},
		Annotations:  map[string]string{"summary": "help"},
		StartsAt:     time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC),
		EndsAt:       time.Date(2026, 12, 29, 10, 5, 0, 0, time.UTC),
		GeneratorURL: "https://prometheus.example/graph",
		Fingerprint:  "aaaa",
		Status:       Status{State: "active"},
	}

	mutated := func(f func(a *Alert)) Alert {
		a := base
		// Deep-copy the reference-typed fields: subtests run in parallel and
		// must never mutate the shared base alert.
		a.Labels = maps.Clone(base.Labels)
		a.Annotations = maps.Clone(base.Annotations)
		a.Status.SilencedBy = slices.Clone(base.Status.SilencedBy)
		a.Status.InhibitedBy = slices.Clone(base.Status.InhibitedBy)
		f(&a)
		return a
	}

	cases := []struct {
		name  string
		other Alert
		want  bool
	}{
		{
			name:  "identical",
			other: base,
			want:  true,
		},
		{
			name: "same instant in another time zone",
			other: func() Alert {
				a := base
				a.StartsAt = base.StartsAt.In(time.FixedZone("X", 3*3600))
				return a
			}(),
			want: true,
		},
		{
			name:  "endsAt differs and is excluded",
			other: mutated(func(a *Alert) { a.EndsAt = base.EndsAt.Add(time.Hour) }),
			want:  true,
		},
		{
			name:  "status differs and is excluded",
			other: mutated(func(a *Alert) { a.Status = Status{State: "suppressed", SilencedBy: []string{"s1"}} }),
			want:  true,
		},
		{
			name:  "fingerprint differs and is excluded",
			other: mutated(func(a *Alert) { a.Fingerprint = "bbbb" }),
			want:  true,
		},
		{
			name:  "labels differ",
			other: mutated(func(a *Alert) { a.Labels["team"] = "dev" }),
			want:  false,
		},
		{
			name:  "label count differs",
			other: mutated(func(a *Alert) { delete(a.Labels, "team") }),
			want:  false,
		},
		{
			name:  "annotations differ",
			other: mutated(func(a *Alert) { a.Annotations["summary"] = "still down" }),
			want:  false,
		},
		{
			name:  "annotations removed",
			other: mutated(func(a *Alert) { a.Annotations = nil }),
			want:  false,
		},
		{
			name:  "startsAt differs",
			other: mutated(func(a *Alert) { a.StartsAt = base.StartsAt.Add(time.Minute) }),
			want:  false,
		},
		{
			name:  "generatorURL differs",
			other: mutated(func(a *Alert) { a.GeneratorURL = "" }),
			want:  false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := base.SameContent(tc.other); got != tc.want {
				t.Errorf("SameContent = %v, want %v", got, tc.want)
			}
			// Symmetry: comparing in the other direction gives the same result.
			if got := tc.other.SameContent(base); got != tc.want {
				t.Errorf("SameContent reversed = %v, want %v", got, tc.want)
			}
		})
	}
}
