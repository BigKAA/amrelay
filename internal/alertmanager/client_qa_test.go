// QA tests complementing client_test.go: filter byte-fidelity (FR-T5),
// tolerant decoding of odd response bodies, secret-free error texts for every
// failure kind (section 7) and the scale timing of the union merge
// (5000 alerts per target). Each test names the specification point it pins.
package alertmanager

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

// TestFilterArrivesByteIdentical pins FR-T5 for filter values with characters
// that need URL encoding: quotes, spaces, a backslash, &, =, comma and
// non-ASCII letters must arrive at the Alertmanager as one filter parameter
// with the exact configured bytes.
func TestFilterArrivesByteIdentical(t *testing.T) {
	t.Parallel()

	filter := `team="ops & prod",note=~"back\\slash",owner="значение"`

	rawQuery := ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawQuery = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(srv.Close)

	c := mustClient(t, Options{URLs: []string{srv.URL}, Timeout: 5 * time.Second, Filter: filter})
	fetchAlerts(t, c)

	// Decoded form: exactly one filter parameter carrying the original bytes.
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		t.Fatalf("RawQuery %q does not parse: %v", rawQuery, err)
	}
	if got := values["filter"]; len(got) != 1 || got[0] != filter {
		t.Fatalf("filter on the wire = %q (%d values), want one value byte-identical to %q", got, len(got), filter)
	}
	// Raw form: & and = inside the value must stay percent-encoded, so the
	// filter cannot bleed into sibling query parameters.
	if !strings.Contains(rawQuery, "%26") {
		t.Errorf("RawQuery %q keeps & unencoded; the filter value can bleed into other parameters", rawQuery)
	}
	if strings.Count(rawQuery, "filter=") != 1 {
		t.Errorf("RawQuery %q contains more than one filter parameter", rawQuery)
	}
}

// TestDecodeOddBodies pins the decoding contract for response bodies outside
// the happy path: null labels, a null status block, an alert without a status
// key at all, unknown fields, timestamps with and without fractional seconds
// and an endsAt in the past. The report point: a past endsAt is stored as-is
// and never treated as a resolution signal (resolution is poll-count based in
// the state package).
func TestDecodeOddBodies(t *testing.T) {
	t.Parallel()

	body := `[
	  {
	    "labels": null,
	    "annotations": null,
	    "startsAt": "2026-01-01T12:00:00Z",
	    "endsAt": "2020-01-01T00:00:00Z",
	    "fingerprint": "fp-null",
	    "unknownField": {"nested": [1, 2, {"deep": true}]},
	    "status": null
	  },
	  {
	    "labels": {"alertname": "Fractional"},
	    "annotations": {},
	    "startsAt": "2026-01-01T12:00:00.25Z",
	    "endsAt": "0001-01-01T00:00:00Z",
	    "fingerprint": "fp-frac"
	  },
	  {
	    "labels": {"alertname": "NoStatus"},
	    "annotations": {},
	    "startsAt": "2026-01-01T12:00:00Z",
	    "endsAt": "2026-01-01T13:00:00.000001Z",
	    "fingerprint": "fp-nostatus"
	  }
	]`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)

	c := mustClient(t, Options{URLs: []string{srv.URL}, Timeout: 5 * time.Second})
	res := fetchAlerts(t, c)

	if len(res.Alerts) != 3 {
		t.Fatalf("got %d alerts, want 3: %+v", len(res.Alerts), res.Alerts)
	}

	a := res.Alerts[0]
	if a.Labels != nil {
		t.Errorf("null labels decoded as %v, want a nil map", a.Labels)
	}
	if a.Annotations != nil {
		t.Errorf("null annotations decoded as %v, want a nil map", a.Annotations)
	}
	if a.Status.State != "" || a.Status.SilencedBy != nil || a.Status.InhibitedBy != nil {
		t.Errorf("null status block decoded as %+v, want the zero Status", a.Status)
	}
	if got := a.Key(); got != "fp-null" {
		t.Errorf("Key() = %q with nil labels, want the fingerprint (no panic on nil maps)", got)
	}
	wantPast := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	if !a.EndsAt.Equal(wantPast) {
		t.Errorf("past endsAt = %s, want stored as-is %s (resolution is never derived from it)", a.EndsAt, wantPast)
	}

	b := res.Alerts[1]
	if !b.StartsAt.Equal(time.Date(2026, 1, 1, 12, 0, 0, 250_000_000, time.UTC)) {
		t.Errorf("fractional startsAt = %s, want .25s precision preserved", b.StartsAt)
	}
	if !b.EndsAt.IsZero() {
		t.Errorf("zero-time endsAt = %s, want the zero time", b.EndsAt)
	}

	d := res.Alerts[2]
	if d.Status.State != "" {
		t.Errorf("missing status key decoded as %+v, want the zero Status", d.Status)
	}
	if !d.EndsAt.Equal(time.Date(2026, 1, 1, 13, 0, 0, 1000, time.UTC)) {
		t.Errorf("microsecond endsAt = %s, want .000001s precision preserved", d.EndsAt)
	}
}

// TestDecodeInvalidUTF8Annotation documents how a response body with invalid
// UTF-8 inside an annotation is treated: encoding/json coerces the invalid
// bytes to U+FFFD and the poll must succeed rather than fail the URL.
func TestDecodeInvalidUTF8Annotation(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// 0xFF is never valid UTF-8, also not inside a quoted JSON string.
		_, _ = w.Write([]byte(`[{"labels":{"alertname":"Utf8"},"annotations":{"note":"bad ` + "\xff" + ` byte"},"startsAt":"2026-01-01T12:00:00Z","fingerprint":"fp-utf8"}]`))
	}))
	t.Cleanup(srv.Close)

	c := mustClient(t, Options{URLs: []string{srv.URL}, Timeout: 5 * time.Second})
	res := fetchAlerts(t, c)

	if len(res.Alerts) != 1 {
		t.Fatalf("got %d alerts, want 1 (the poll must not fail on invalid UTF-8)", len(res.Alerts))
	}
	note := res.Alerts[0].Annotations["note"]
	if !strings.ContainsRune(note, '\ufffd') {
		t.Errorf("annotation %q does not contain U+FFFD; encoding/json coerces invalid UTF-8 to the replacement rune", note)
	}
}

// qaBearerSecret and qaHeaderSecret are fake secret values used to prove that
// no failure mode of the client ever leaks configured secrets into error
// texts (section 7 of the specification).
const (
	qaBearerSecret = "qa-bearer-secret-9999"
	qaHeaderSecret = "qa-header-secret-9999"
)

// TestAlertsErrorsCarryNoSecrets walks every failure kind with a client that
// carries a bearer token and a custom header secret: connection refused,
// timeout, HTTP 500, a redirect, an invalid body and a bad TLS certificate.
// None of the secret values may appear in the returned error text.
func TestAlertsErrorsCarryNoSecrets(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		timeout time.Duration
		server  func(t *testing.T) string
	}{
		{
			name:    "connection refused",
			timeout: 2 * time.Second,
			server: func(t *testing.T) string {
				t.Helper()
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatalf("reserve port: %v", err)
				}
				port := ln.Addr().(*net.TCPAddr).Port
				_ = ln.Close() // the port is free again: connecting is refused
				return fmt.Sprintf("http://127.0.0.1:%d", port)
			},
		},
		{
			name:    "timeout",
			timeout: 60 * time.Millisecond,
			server: func(t *testing.T) string {
				t.Helper()
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					select {
					case <-time.After(2 * time.Second):
					case <-r.Context().Done():
					}
				}))
				t.Cleanup(srv.Close)
				return srv.URL
			},
		},
		{
			name:    "http 500",
			timeout: 2 * time.Second,
			server: func(t *testing.T) string {
				t.Helper()
				return serveStatus(t, http.StatusInternalServerError, "boom "+qaBearerSecret).URL
			},
		},
		{
			name:    "redirect",
			timeout: 2 * time.Second,
			server: func(t *testing.T) string {
				t.Helper()
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, "/elsewhere", http.StatusFound)
				}))
				t.Cleanup(srv.Close)
				return srv.URL
			},
		},
		{
			name:    "invalid body",
			timeout: 2 * time.Second,
			server: func(t *testing.T) string {
				t.Helper()
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					_, _ = w.Write([]byte("<html>" + qaHeaderSecret + "</html>"))
				}))
				t.Cleanup(srv.Close)
				return srv.URL
			},
		},
		{
			name:    "bad tls certificate",
			timeout: 2 * time.Second,
			server: func(t *testing.T) string {
				t.Helper()
				srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					_, _ = w.Write([]byte(`[]`))
				}))
				t.Cleanup(srv.Close)
				return srv.URL
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			target := tc.server(t)
			c := mustClient(t, Options{
				URLs:        []string{target},
				Timeout:     tc.timeout,
				BearerToken: qaBearerSecret,
				Headers:     map[string]string{"X-Qa-Token": qaHeaderSecret},
			})
			_, err := c.Alerts(context.Background())
			if err == nil {
				t.Fatalf("Alerts succeeded against %s, want an error", tc.name)
			}
			text := err.Error()
			if strings.Contains(text, qaBearerSecret) {
				t.Errorf("error text leaks the bearer token: %q", text)
			}
			if strings.Contains(text, qaHeaderSecret) {
				t.Errorf("error text leaks the header value: %q", text)
			}
		})
	}
}

// TestUnionAlertsScaleTiming pins the scale budget of the HA union merge at
// the top of the operating range (5000 active alerts per target, two cluster
// members): one merge must finish far below one poll interval, whatever the
// machine. The ceiling is deliberately generous; the numbers are reported for
// the QA record, not asserted tightly. The test stays serial: AllocsPerRun
// needs GOMAXPROCS 1 and the timing numbers must not fight other tests.
func TestUnionAlertsScaleTiming(t *testing.T) {
	const count = 5000
	alerts := make([]Alert, 0, count)
	for i := 0; i < count; i++ {
		alerts = append(alerts, Alert{
			Labels:      map[string]string{"alertname": fmt.Sprintf("Scale%04d", i), "instance": "web-1", "team": "ops"},
			Annotations: map[string]string{"summary": "summary text for alert " + fmt.Sprint(i)},
			Fingerprint: fmt.Sprintf("fp-%04d", i),
		})
	}
	perURL := [][]Alert{alerts, cloneAlerts(alerts)}

	start := time.Now()
	merged := unionAlerts(perURL)
	elapsed := time.Since(start)
	if len(merged) != count {
		t.Fatalf("union of two identical 5000-alert sets = %d alerts, want %d", len(merged), count)
	}
	const ceiling = 5 * time.Second
	if elapsed > ceiling {
		t.Errorf("unionAlerts over 2x%d alerts took %s, want under %s", count, elapsed, ceiling)
	}
	t.Logf("unionAlerts over 2x%d alerts took %s (ceiling %s)", count, elapsed, ceiling)

	allocs := testing.AllocsPerRun(3, func() { _ = unionAlerts(perURL) })
	t.Logf("unionAlerts allocates about %.0f objects per merge", allocs)
}

// cloneAlerts deep-copies the reference-typed fields so two URLs never share
// maps (the merge must not depend on shared state).
func cloneAlerts(in []Alert) []Alert {
	out := make([]Alert, len(in))
	for i, a := range in {
		a.Labels = cloneMap(a.Labels)
		a.Annotations = cloneMap(a.Annotations)
		out[i] = a
	}
	return out
}

func cloneMap(in map[string]string) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
