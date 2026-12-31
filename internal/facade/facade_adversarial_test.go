// Adversarial tests for the facade: path tricks (trailing slash, double
// slash, encoded traversal and slashes in silence ids, uppercase paths,
// hostile target names) never reach the upstream, the metric label space
// stays bounded, caller identity headers never leak, the 1 MiB body cap is
// exact, chunked bodies survive, odd upstream statuses (100/204/304/418) are
// handled without hangs or body corruption, concurrent requests stay
// correct, and a hung upstream is bounded by the client timeout.
package facade

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/limit"
	"github.com/BigKAA/amrelay/internal/poller"
	"github.com/BigKAA/amrelay/internal/state"
)

// callNoRedirect performs one request without following redirects, so a
// mux-level redirect is observed as it is answered.
func callNoRedirect(t *testing.T, url, method, path, body string) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequest(method, url+path, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, path, err)
	}
	client := &http.Client{
		Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read answer of %s %s: %v", method, path, err)
	}
	return resp.StatusCode, resp.Header, string(raw)
}

// TestFacadePathTricksNeverReachAlertmanager pins that every path trick
// either stays in the facade's own error answers or is redirected to the
// canonical path by the mux - in no case does the upstream receive a request
// shaped by the caller's input.
func TestFacadePathTricksNeverReachAlertmanager(t *testing.T) {
	hs := newHarness(t)
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"upstream":"answer"}`
	})

	cases := []struct {
		name      string
		method    string
		path      string
		want      []int // acceptable status codes
		jsonShape bool  // the answer must be the facade's JSON error shape
	}{
		{name: "trailing slash on alerts", method: http.MethodGet, path: "/am/billing/api/v2/alerts/", want: []int{http.StatusNotFound}, jsonShape: true},
		{name: "double slash", method: http.MethodGet, path: "/am/billing/api/v2//alerts", want: []int{http.StatusMovedPermanently}},
		{name: "uppercase API segment", method: http.MethodGet, path: "/am/billing/API/v2/status", want: []int{http.StatusNotFound}, jsonShape: true},
		// /AM/ does not match the /am/ catch-all either: the mux answers its
		// own plain 404, which is still a 404 with nothing forwarded.
		{name: "uppercase am segment", method: http.MethodGet, path: "/AM/billing/api/v2/status", want: []int{http.StatusNotFound}},
		{name: "encoded dot-dot silence id", method: http.MethodGet, path: "/am/billing/api/v2/silence/..%2f..%2fstatus", want: []int{http.StatusBadRequest}},
		{name: "encoded dot-dot silence id on delete", method: http.MethodDelete, path: "/am/billing/api/v2/silence/..%2f..%2fstatus", want: []int{http.StatusBadRequest}},
		{name: "encoded slash in silence id", method: http.MethodDelete, path: "/am/billing/api/v2/silence/a%2Fb", want: []int{http.StatusBadRequest}},
		{name: "encoded dot-dot short form", method: http.MethodDelete, path: "/am/billing/api/v2/silence/%2e%2e%2fstatus", want: []int{http.StatusBadRequest}},
		{name: "invalid target uppercase", method: http.MethodGet, path: "/am/UPPER/api/v2/status", want: []int{http.StatusNotFound}},
		{name: "invalid target dots", method: http.MethodGet, path: "/am/a..b/api/v2/status", want: []int{http.StatusNotFound}},
		{name: "invalid target 70 chars", method: http.MethodGet, path: "/am/" + strings.Repeat("a", 70) + "/api/v2/status", want: []int{http.StatusNotFound}},
		{name: "target with slash", method: http.MethodGet, path: "/am/a/b/api/v2/status", want: []int{http.StatusNotFound}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := hs.am.requests(http.MethodGet, "/api/v2/status")
			beforeAlerts := hs.am.requests(http.MethodGet, "/api/v2/alerts")
			beforeSilence := hs.am.requests(http.MethodDelete, "/api/v2/silence/")

			code, header, body := callNoRedirect(t, hs.url, tc.method, tc.path, "")
			accepted := false
			for _, want := range tc.want {
				if code == want {
					accepted = true
				}
			}
			if !accepted {
				t.Fatalf("status = %d with body %q, want one of %v", code, body, tc.want)
			}
			if code == http.StatusMovedPermanently {
				if loc := header.Get("Location"); !strings.HasPrefix(loc, "/am/billing/api/v2/") || strings.Contains(loc, "//") {
					t.Errorf("redirect Location = %q, want the canonical path without the trick", loc)
				}
			}
			if code == http.StatusBadRequest {
				var decoded struct {
					Error string `json:"error"`
				}
				if err := json.Unmarshal([]byte(body), &decoded); err != nil || decoded.Error != errorInvalidID {
					t.Errorf("body = %q, want the invalid silence id error", body)
				}
			}
			if code == http.StatusNotFound && tc.jsonShape {
				var decoded struct {
					Error string `json:"error"`
				}
				if err := json.Unmarshal([]byte(body), &decoded); err != nil || (decoded.Error != errorNotFound && decoded.Error != errorUnknownTarget) {
					t.Errorf("body = %q, want a facade JSON 404 shape", body)
				}
			}

			// The trick never shaped an upstream request: nothing was
			// forwarded at all.
			after := hs.am.requests(http.MethodGet, "/api/v2/status")
			afterAlerts := hs.am.requests(http.MethodGet, "/api/v2/alerts")
			afterSilence := hs.am.requests(http.MethodDelete, "/api/v2/silence/")
			if len(after) != len(before) || len(afterAlerts) != len(beforeAlerts) || len(afterSilence) != len(beforeSilence) {
				t.Errorf("the tricked path reached Alertmanager: status %d->%d, alerts %d->%d, silence %d->%d",
					len(before), len(after), len(beforeAlerts), len(afterAlerts), len(beforeSilence), len(afterSilence))
			}
		})
	}
}

// TestFacadeEncodedTraversalCannotChangeTheUpstreamPath pins the deeper
// defense: even though the mux hands an encoded traversal to the silence
// route as the id value, the id validation stops it before Forward builds a
// URL.
func TestFacadeEncodedTraversalCannotChangeTheUpstreamPath(t *testing.T) {
	hs := newHarness(t)
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{}`
	})

	for _, id := range []string{"..%2f..%2fstatus", "..%2falerts", "a%2Fb", "%2e%2e", "abc%00def", "a%20b"} {
		code, _, body := callNoRedirect(t, hs.url, http.MethodDelete, "/am/billing/api/v2/silence/"+id, "")
		if code != http.StatusBadRequest {
			t.Errorf("id %q: status = %d, want 400", id, code)
			continue
		}
		var decoded struct {
			Error string `json:"error"`
		}
		if err := json.Unmarshal([]byte(body), &decoded); err != nil || decoded.Error != errorInvalidID {
			t.Errorf("id %q: body = %q, want %q", id, body, errorInvalidID)
		}
	}
	// None of the hostile ids produced a DELETE against Alertmanager.
	if sent := hs.am.requests(http.MethodDelete, "/api/v2/silence"); len(sent) != 0 {
		t.Errorf("upstream saw %d DELETEs, want 0", len(sent))
	}
}

// TestFacadeMetricLabelsBoundedForHostileTargets pins that hostile target
// names are recorded under the fixed "unknown" label: the metric label space
// cannot be grown by a caller.
func TestFacadeMetricLabelsBoundedForHostileTargets(t *testing.T) {
	hs := newHarness(t)
	hostile := []string{
		"/am/UPPER/api/v2/status",
		"/am/a..b/api/v2/status",
		"/am/" + strings.Repeat("a", 70) + "/api/v2/status",
		"/am/" + strings.Repeat("b", 100) + "/api/v2/status",
	}
	for _, path := range hostile {
		if code, _, _ := callNoRedirect(t, hs.url, http.MethodGet, path, ""); code != http.StatusNotFound {
			t.Errorf("%s: status = %d, want 404", path, code)
		}
	}
	series := facadeSeries(t, hs.reg)
	for key := range series {
		for _, name := range []string{"UPPER", "a..b", strings.Repeat("a", 70), strings.Repeat("b", 100)} {
			if strings.Contains(key, name) {
				t.Errorf("metric series %q carries a hostile target name", key)
			}
		}
	}
	if series["unknown|GET|status|404"] != float64(len(hostile)) {
		t.Errorf("series = %v, want all four hostile requests under the unknown label", series)
	}
}

// TestFacadeMethodLabelBounded pins that a wrong method on a facade path is
// recorded under the constant "other" method label: the routes are
// method-less patterns, so an unbounded label would let any caller create a
// series per arbitrary method token.
func TestFacadeMethodLabelBounded(t *testing.T) {
	hs := newHarness(t)
	code, _, body := call(t, hs.url, "PATCH", "/am/billing/api/v2/status", "", nil)
	if code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d (%q), want 405", code, body)
	}

	series := facadeSeries(t, hs.reg)
	if series["billing|other|status|405"] != 1 {
		t.Errorf("series = %v, want exactly one series under the other method label", series)
	}
	for key := range series {
		if strings.Contains(key, "PATCH") {
			t.Errorf("metric series %q carries the raw bogus method token", key)
		}
	}
}

// TestFacadeCallerHeadersNeverForwardedExtended pins the identity headers the
// earlier header test does not cover: a duplicated Authorization header (two
// header lines), X-Real-IP and Proxy-Authorization never reach Alertmanager.
func TestFacadeCallerHeadersNeverForwardedExtended(t *testing.T) {
	hs := newHarness(t)
	header := http.Header{}
	header.Set("Authorization", "Basic dXNlcjpwYXNz")
	header.Add("Authorization", "Bearer second-token")
	header.Set("X-Real-IP", "203.0.113.9")
	header.Set("Proxy-Authorization", "Basic cHJveHk6cGFzcw==")
	header.Set("Cookie", "session=second")

	if code, _, _ := call(t, hs.url, http.MethodGet, "/am/billing/api/v2/status", "", header); code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	sent := hs.am.requests(http.MethodGet, "/api/v2/status")
	if len(sent) != 1 {
		t.Fatalf("upstream requests = %d, want 1", len(sent))
	}
	for _, name := range []string{"Authorization", "X-Real-IP", "Proxy-Authorization", "Cookie"} {
		if got := sent[0].header.Values(name); len(got) != 0 {
			t.Errorf("the caller's %s header reached Alertmanager: %v", name, got)
		}
	}
}

// TestFacadeBodyLimitBoundary pins the cap exactly: a body of exactly
// maxForwardBodyBytes is forwarded byte-for-byte, one byte more is answered
// 413 and never reaches Alertmanager.
func TestFacadeBodyLimitBoundary(t *testing.T) {
	hs := newHarness(t)
	hs.am.setScript(func(_ *http.Request, body []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"s"}`
	})

	// exactly 1 MiB: {"comment":"<x*...>"} with the whole body at the cap.
	const prefix = `{"comment":"`
	const suffix = `"}` // keeps the arithmetic explicit
	xs := maxForwardBodyBytes - len(prefix) - len(suffix)
	exact := prefix + strings.Repeat("x", xs) + suffix
	if len(exact) != maxForwardBodyBytes {
		t.Fatalf("built body length = %d, want exactly %d", len(exact), maxForwardBodyBytes)
	}
	code, _, body := call(t, hs.url, http.MethodPost, "/am/billing/api/v2/silences", exact, nil)
	if code != http.StatusOK {
		t.Fatalf("a body of exactly the cap: status = %d, want 200", code)
	}
	if !strings.Contains(body, `"silenceID":"s"`) {
		t.Errorf("answer = %q, want the upstream answer passed through", body)
	}
	sent := hs.am.requests(http.MethodPost, "/api/v2/silences")
	if len(sent) != 1 || sent[0].body != exact {
		t.Errorf("upstream body mismatch: got %d bytes, want the exact 1 MiB body", len(sent[0].body))
	}

	// one byte more: rejected before the upstream.
	over := prefix + strings.Repeat("x", xs+1) + suffix
	code, _, answer := call(t, hs.url, http.MethodPost, "/am/billing/api/v2/silences", over, nil)
	if code != http.StatusRequestEntityTooLarge {
		t.Fatalf("a body one byte over the cap: status = %d, want 413", code)
	}
	var decoded struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal([]byte(answer), &decoded); err != nil || decoded.Error != errorTooLarge {
		t.Errorf("body = %q, want %q", answer, errorTooLarge)
	}
	if sent := hs.am.requests(http.MethodPost, "/api/v2/silences"); len(sent) != 1 {
		t.Errorf("the oversized body reached Alertmanager, upstream POSTs = %d, want still 1", len(sent))
	}
}

// TestFacadeChunkedBodyForwarded pins that a chunked request body (no
// Content-Length) is accepted and fully forwarded: the facade buffers the
// body under the cap and re-sends it, so the upstream receives the complete
// content.
func TestFacadeChunkedBodyForwarded(t *testing.T) {
	hs := newHarness(t)
	hs.am.setScript(func(_ *http.Request, _ []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"chunked"}`
	})

	const body = `{"matchers":[{"name":"alertname","value":"DiskFull"}],"createdBy":"qa","comment":"chunked"}`
	req, err := http.NewRequest(http.MethodPost, hs.url+"/am/billing/api/v2/silences", io.NopCloser(strings.NewReader(body)))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("chunked POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	sent := hs.am.requests(http.MethodPost, "/api/v2/silences")
	if len(sent) != 1 {
		t.Fatalf("upstream POSTs = %d, want 1", len(sent))
	}
	if sent[0].body != body {
		t.Errorf("upstream body = %q, want the full chunked body re-sent", sent[0].body)
	}
}

// TestFacadeUpstreamOddStatuses pins the handling of upstream answers
// outside the usual 200/4xx: a 100-continue followed by 200 forwards the
// final answer, 204 passes through without a body, 304 is a redirect and
// never a forward (502 with the fixed text), and 418 passes through with
// Alertmanager's own body.
func TestFacadeUpstreamOddStatuses(t *testing.T) {
	newWeirdHarness := func(t *testing.T, handler http.HandlerFunc) *harness {
		t.Helper()
		srv := httptest.NewServer(handler)
		t.Cleanup(srv.Close)
		target := config.Target{
			Name:         "weird",
			URLs:         []string{srv.URL},
			Timeout:      config.Duration{Duration: 2 * time.Second},
			PollInterval: config.Duration{Duration: time.Hour},
		}
		return newHarness(t, target)
	}

	t.Run("100 continue then 200", func(t *testing.T) {
		hs := newWeirdHarness(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusContinue)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"after":"continue"}`))
		})
		code, _, body := call(t, hs.url, http.MethodGet, "/am/weird/api/v2/status", "", nil)
		if code != http.StatusOK {
			t.Fatalf("status = %d, want 200 after the informational response", code)
		}
		if !strings.Contains(body, `"after":"continue"`) {
			t.Errorf("body = %q, want the final answer body", body)
		}
	})

	t.Run("204 no content", func(t *testing.T) {
		hs := newWeirdHarness(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		})
		code, _, body := call(t, hs.url, http.MethodGet, "/am/weird/api/v2/status", "", nil)
		if code != http.StatusNoContent {
			t.Fatalf("status = %d, want 204 passed through", code)
		}
		if body != "" {
			t.Errorf("body = %q, want empty", body)
		}
	})

	t.Run("304 not modified is a redirect", func(t *testing.T) {
		hs := newWeirdHarness(t, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotModified)
		})
		code, _, body := call(t, hs.url, http.MethodGet, "/am/weird/api/v2/status", "", nil)
		if code != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502: a 3xx is never a forward", code)
		}
		if !strings.Contains(body, errorUnreachable) {
			t.Errorf("body = %q, want the fixed unreachable text", body)
		}
	})

	t.Run("418 teapot passes through", func(t *testing.T) {
		hs := newWeirdHarness(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTeapot)
			_, _ = w.Write([]byte(`{"error":"short and stout"}`))
		})
		code, header, body := call(t, hs.url, http.MethodGet, "/am/weird/api/v2/status", "", nil)
		if code != http.StatusTeapot {
			t.Fatalf("status = %d, want 418 passed through", code)
		}
		if body != `{"error":"short and stout"}` {
			t.Errorf("body = %q, want the upstream body byte-for-byte", body)
		}
		if got := header.Get("Content-Type"); got != "application/json" {
			t.Errorf("Content-Type = %q, want the upstream content type", got)
		}
	})
}

// TestFacadeRawQueryByteExact pins that hostile or unusual raw queries are
// forwarded unchanged: an encoded double slash, an encoded CRLF sequence and
// an 8000 character value arrive at Alertmanager with the same bytes.
func TestFacadeRawQueryByteExact(t *testing.T) {
	hs := newHarness(t)
	var raw string
	hs.am.setScript(func(r *http.Request, _ []byte) (int, string) {
		raw = r.URL.RawQuery
		return http.StatusOK, `[]`
	})

	cases := []string{
		"x=%2F%2Fevil",
		"p=%0d%0aevil",
		"v=" + strings.Repeat("q", 8000),
		"a=1&b=2&v=" + strings.Repeat("w", 100),
	}
	for _, query := range cases {
		t.Run(query[:min(len(query), 24)], func(t *testing.T) {
			code, _, body := call(t, hs.url, http.MethodGet, "/am/billing/api/v2/alerts?"+query, "", nil)
			if code != http.StatusOK {
				t.Fatalf("status = %d, want 200 (body %q)", code, body)
			}
			if raw != query {
				t.Errorf("upstream raw query = %q, want %q byte-for-byte", raw, query)
			}
		})
	}
}

// TestFacadeConcurrentRequests pins that 20 concurrent requests against one
// target all receive their own forwarded answer without interference (run
// under -race).
func TestFacadeConcurrentRequests(t *testing.T) {
	hs := newHarness(t)
	hs.am.setScript(func(r *http.Request, _ []byte) (int, string) {
		return http.StatusOK, `{"seq":"ok"}`
	})

	const goroutines = 20
	var wg sync.WaitGroup
	errs := make([]error, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			code, _, body := call(t, hs.url, http.MethodGet, "/am/billing/api/v2/status", "", nil)
			if code != http.StatusOK || !strings.Contains(body, `"seq":"ok"`) {
				errs[g] = fmt.Errorf("goroutine %d: (%d, %q)", g, code, body)
			}
		}(g)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Error(err)
		}
	}
	if sent := hs.am.requests(http.MethodGet, "/api/v2/status"); len(sent) != goroutines {
		t.Errorf("upstream requests = %d, want %d", len(sent), goroutines)
	}
}

// TestFacadeConcurrentForwardsBounded pins the concurrency bound: of
// limit.MaxConcurrentForwards+1 concurrent requests against a slow upstream,
// exactly limit.MaxConcurrentForwards reach it and one is answered 503 at
// once; after they finish the next request passes.
func TestFacadeConcurrentForwardsBounded(t *testing.T) {
	var mu sync.Mutex
	inFlight := 0
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		inFlight++
		mu.Unlock()
		select {
		case <-release:
		case <-r.Context().Done():
		}
		mu.Lock()
		inFlight--
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(upstream.Close)
	target := config.Target{
		Name:         "bounded",
		URLs:         []string{upstream.URL},
		Timeout:      config.Duration{Duration: 10 * time.Second},
		PollInterval: config.Duration{Duration: time.Hour},
	}
	hs := newHarness(t, target)

	requests := limit.MaxConcurrentForwards + 1
	results := make(chan int, requests)
	for range requests {
		go func() {
			code, _, _ := call(t, hs.url, http.MethodGet, "/am/bounded/api/v2/status", "", nil)
			results <- code
		}()
	}

	// Wait until the upstream is at full width: all slots are held.
	waitUntil(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return inFlight == limit.MaxConcurrentForwards
	})

	// Exactly one request is answered 503 while the upstream stays
	// saturated; no other request finishes in that window.
	saturated := true
	deadline := time.Now().Add(2 * time.Second)
	for saturated && time.Now().Before(deadline) {
		select {
		case code := <-results:
			if code != http.StatusServiceUnavailable {
				t.Fatalf("the over-limit request answered %d, want 503", code)
			}
			saturated = false
		default:
			time.Sleep(10 * time.Millisecond)
		}
	}
	if saturated {
		t.Fatal("no over-limit answer while the upstream was saturated")
	}
	select {
	case code := <-results:
		t.Fatalf("a second request finished while the upstream was saturated: %d", code)
	default:
	}

	// Release: every forwarded request completes, the slots free up, and the
	// next request passes.
	close(release)
	for i := 0; i < requests-1; i++ {
		if code := <-results; code != http.StatusOK {
			t.Errorf("forwarded request answered %d, want 200", code)
		}
	}
	if code, _, _ := call(t, hs.url, http.MethodGet, "/am/bounded/api/v2/status", "", nil); code != http.StatusOK {
		t.Errorf("a request after the burst answered %d, want 200", code)
	}
	if series := facadeSeries(t, hs.reg); series["bounded|GET|status|503"] != 1 {
		t.Errorf("series = %v, want the single 503 counted", series)
	}
}

// waitUntil polls cond until it holds or the timeout passes.
func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition never held within the timeout")
}

// TestFacadeHungUpstreamBoundedByTimeout pins that a target whose
// Alertmanager never answers is bounded by the target's client timeout: the
// facade answers 502 well before the handler could hang forever.
func TestFacadeHungUpstreamBoundedByTimeout(t *testing.T) {
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	t.Cleanup(slow.Close)
	target := config.Target{
		Name:         "slow",
		URLs:         []string{slow.URL},
		Timeout:      config.Duration{Duration: 300 * time.Millisecond},
		PollInterval: config.Duration{Duration: time.Hour},
	}
	hs := newHarness(t, target)

	start := time.Now()
	code, _, body := call(t, hs.url, http.MethodGet, "/am/slow/api/v2/status", "", nil)
	elapsed := time.Since(start)

	if code != http.StatusBadGateway {
		t.Errorf("status = %d, want 502", code)
	}
	var decoded struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal([]byte(body), &decoded); err != nil || decoded.Error != errorUnreachable {
		t.Errorf("body = %q, want %q", body, errorUnreachable)
	}
	if elapsed > 2500*time.Millisecond {
		t.Errorf("the hung upstream held the request for %s, want a 502 bounded by the 300ms timeout", elapsed)
	}
}

// TestFacadeSlowBodyReadDeadline pins that a client which sends the headers
// of a forwarded POST and then stalls is answered 400 within the body read
// deadline instead of holding the handler goroutine forever. The deadline
// comes from Options.BodyReadTimeout; the short value goes through the
// options, there is no package-level knob left.
func TestFacadeSlowBodyReadDeadline(t *testing.T) {
	hs := newHarnessWithFacadeOptions(t, func(o *Options) {
		o.BodyReadTimeout = 150 * time.Millisecond
	})

	host := hs.url[len("http://"):]
	conn, err := net.Dial("tcp", host)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	// Declare a body longer than what is sent: the read stalls until the
	// deadline, the request was never completed by the client.
	request := "POST /am/billing/api/v2/silences HTTP/1.1\r\n" +
		"Host: " + host + "\r\n" +
		"Content-Type: application/json\r\n" +
		"Content-Length: 1000\r\n\r\n"
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatalf("write request: %v", err)
	}

	start := time.Now()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	raw, err := io.ReadAll(conn)
	elapsed := time.Since(start)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("read answer: %v", err)
	}
	answer := string(raw)
	if !strings.Contains(answer, "400 Bad Request") || !strings.Contains(answer, "cannot read the request body") {
		t.Fatalf("answer = %q, want 400 with the body read failure", answer)
	}
	if elapsed > 2500*time.Millisecond {
		t.Errorf("the stalled body held the request for %s, want an answer within the deadline", elapsed)
	}
}

// TestFacadeTransportFailureLogKeepsQueryOutOfIt pins the Warn log of a
// transport failure: it names the method, the path and the sanitized cause,
// but never the forwarded raw query, however long the caller made it.
func TestFacadeTransportFailureLogKeepsQueryOutOfIt(t *testing.T) {
	dead := deadURL(t)
	offline := config.Target{
		Name:         "offline",
		URLs:         []string{dead},
		Timeout:      config.Duration{Duration: 300 * time.Millisecond},
		PollInterval: config.Duration{Duration: time.Hour},
	}
	cfg := &config.Config{Mode: state.ModeFork, ResolveAfter: 2, Targets: []config.Target{offline}}
	reg := prometheus.NewRegistry()
	logs := &syncBuffer{}
	p, err := poller.New(poller.Options{Config: cfg, Registry: reg, Logger: testLogger()})
	if err != nil {
		t.Fatalf("poller.New: %v", err)
	}
	h, err := New(Options{Poller: p, Registry: reg, Logger: newSlogJSON(logs)})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	mux := http.NewServeMux()
	h.Mount(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	query := "v=" + strings.Repeat("q", 8000)
	code, _, body := call(t, srv.URL, http.MethodGet, "/am/offline/api/v2/alerts?"+query, "", nil)
	if code != http.StatusBadGateway {
		t.Fatalf("status = %d (%q), want 502", code, body)
	}
	if strings.Contains(body, strings.Repeat("q", 100)) {
		t.Errorf("502 body %q carries the query", body)
	}

	captured := logs.String()
	if strings.Contains(captured, strings.Repeat("q", 100)) {
		t.Errorf("the forward failure log carries the query: %s", captured)
	}
	if !strings.Contains(captured, "/api/v2/alerts") {
		t.Errorf("the forward failure log misses the path: %s", captured)
	}
	if !strings.Contains(captured, "dial tcp") {
		t.Errorf("the forward failure log misses the cause: %s", captured)
	}
}
