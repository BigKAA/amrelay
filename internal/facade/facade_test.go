// Tests for the facade route table and forwarding: every allowed path and
// method is forwarded with the same raw query and body, everything else
// under /am/ answers the JSON 404, wrong methods answer 405 with Allow,
// unknown targets and unreachable Alertmanagers are told apart, and the
// upstream answer - including its error bodies - passes through unchanged.
package facade

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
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

// capturedRequest is one request the stub saw.
type capturedRequest struct {
	method string
	path   string
	query  url.Values
	header http.Header
	body   string
}

// amStub emulates one Alertmanager with a scriptable answer per request.
type amStub struct {
	srv    *httptest.Server
	mu     sync.Mutex
	answer func(r *http.Request, body []byte) (int, string)
	reqs   []capturedRequest
}

func newAMStub(t *testing.T, answer func(r *http.Request, body []byte) (int, string)) *amStub {
	t.Helper()
	s := &amStub{answer: answer}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.reqs = append(s.reqs, capturedRequest{
			method: r.Method,
			path:   r.URL.Path,
			query:  r.URL.Query(),
			header: r.Header.Clone(),
			body:   string(raw),
		})
		fn := s.answer
		s.mu.Unlock()
		code, out := http.StatusOK, `{}`
		if fn != nil {
			code, out = fn(r, raw)
			if code == 0 {
				code = http.StatusOK
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = w.Write([]byte(out))
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *amStub) setScript(answer func(r *http.Request, body []byte) (int, string)) {
	s.mu.Lock()
	s.answer = answer
	s.mu.Unlock()
}

func (s *amStub) url() string { return s.srv.URL }

func (s *amStub) requests(method, path string) []capturedRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]capturedRequest, 0, len(s.reqs))
	for _, r := range s.reqs {
		if r.method == method && r.path == path {
			out = append(out, r)
		}
	}
	return out
}

// deadURL returns a base URL whose server is already closed, so every dial
// fails with connection refused.
func deadURL(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(http.NotFound))
	target := srv.URL
	srv.Close()
	return target
}

// harness wires the facade under test to a real poller driven by the stub.
type harness struct {
	am     *amStub
	poller *poller.Poller
	reg    *prometheus.Registry
	url    string // the mounted facade
}

// newHarness builds a fork-mode poller with one target "billing" against a
// fresh stub, plus any extra targets, and mounts the facade on a server.
func newHarness(t *testing.T, extra ...config.Target) *harness {
	return newHarnessWithFacadeOptions(t, nil, extra...)
}

// newHarnessWithFacadeOptions is newHarness with facade Options tweaks
// applied before the handler is built (test knobs: the body read timeout).
func newHarnessWithFacadeOptions(t *testing.T, apply func(*Options), extra ...config.Target) *harness {
	t.Helper()
	am := newAMStub(t, nil)
	target := config.Target{
		Name:         "billing",
		URLs:         []string{am.url()},
		Timeout:      config.Duration{Duration: 2 * time.Second},
		PollInterval: config.Duration{Duration: time.Hour},
	}
	cfg := &config.Config{
		Mode:         state.ModeFork,
		ResolveAfter: 2,
		Targets:      append([]config.Target{target}, extra...),
	}
	reg := prometheus.NewRegistry()
	p, err := poller.New(poller.Options{Config: cfg, Registry: reg, Logger: testLogger()})
	if err != nil {
		t.Fatalf("poller.New: %v", err)
	}
	opts := Options{Poller: p, Registry: reg, Logger: testLogger(), Limiter: limit.New(limit.MaxConcurrentForwards)}
	if apply != nil {
		apply(&opts)
	}
	h, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	mux := http.NewServeMux()
	h.Mount(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &harness{am: am, poller: p, reg: reg, url: srv.URL}
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(&strings.Builder{}, nil))
}

// call sends one request to the mounted facade with the given headers.
func call(t *testing.T, url, method, path, body string, header http.Header) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequest(method, url+path, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, path, err)
	}
	for key, values := range header {
		for _, value := range values {
			req.Header.Add(key, value)
		}
	}
	resp, err := http.DefaultClient.Do(req)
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

// facadeSeries reads the facade request counter values into a map keyed by
// target|method|route|code.
func facadeSeries(t *testing.T, reg *prometheus.Registry) map[string]float64 {
	t.Helper()
	out := map[string]float64{}
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != MetricRequestsTotal {
			continue
		}
		for _, m := range family.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			out[labels["target"]+"|"+labels["method"]+"|"+labels["route"]+"|"+labels["code"]] = m.GetCounter().GetValue()
		}
	}
	return out
}

func TestFacadeRouteTableForwardsRequests(t *testing.T) {
	hs := newHarness(t)
	const silenceBody = `{"matchers":[{"name":"alertname","value":"DiskFull","isRegex":false}],"createdBy":"ops","comment":"c"}`
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"upstream":"answer"}`
	})

	routes := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/am/billing/api/v2/alerts?active=true&silenced=false", ""},
		{http.MethodGet, "/am/billing/api/v2/silences?state=active&sort=name", ""},
		{http.MethodPost, "/am/billing/api/v2/silences", silenceBody},
		{http.MethodGet, "/am/billing/api/v2/silence/sil-42?q=1", ""},
		{http.MethodDelete, "/am/billing/api/v2/silence/sil-42", ""},
		{http.MethodGet, "/am/billing/api/v2/status?extended=true", ""},
	}
	for _, rt := range routes {
		t.Run(rt.method+" "+rt.path, func(t *testing.T) {
			code, _, body := call(t, hs.url, rt.method, rt.path, rt.body, nil)
			if code != http.StatusOK {
				t.Fatalf("status = %d, want 200", code)
			}
			if strings.TrimSpace(body) != `{"upstream":"answer"}` {
				t.Errorf("body = %q, want the upstream body byte-for-byte", body)
			}
		})
	}

	// Every route reached Alertmanager with its method, path and raw query.
	forwarded := []struct {
		method string
		path   string
		query  string
	}{
		{http.MethodGet, "/api/v2/alerts", "active=true&silenced=false"},
		{http.MethodGet, "/api/v2/silences", "sort=name&state=active"},
		{http.MethodPost, "/api/v2/silences", ""},
		{http.MethodGet, "/api/v2/silence/sil-42", "q=1"},
		{http.MethodDelete, "/api/v2/silence/sil-42", ""},
		{http.MethodGet, "/api/v2/status", "extended=true"},
	}
	for _, want := range forwarded {
		sent := hs.am.requests(want.method, want.path)
		// The audited delete prefetches the silence first, so the GET of
		// /api/v2/silence/sil-42 is answered twice: once by its own route,
		// once by the prefetch of the DELETE route.
		wantCount := 1
		if want.method == http.MethodGet && want.path == "/api/v2/silence/sil-42" {
			wantCount = 2
		}
		if len(sent) != wantCount {
			t.Errorf("upstream %s %s saw %d requests, want %d", want.method, want.path, len(sent), wantCount)
			continue
		}
		if got := sent[0].query.Encode(); got != want.query {
			t.Errorf("upstream %s %s query = %q, want %q", want.method, want.path, got, want.query)
		}
	}
	if sent := hs.am.requests(http.MethodPost, "/api/v2/silences"); len(sent) == 1 && sent[0].body != silenceBody {
		t.Errorf("forwarded create body = %q, want %q", sent[0].body, silenceBody)
	}

	// The route table counted every forwarded request under its labels.
	series := facadeSeries(t, hs.reg)
	for _, key := range []string{
		"billing|GET|alerts|200",
		"billing|GET|silences|200",
		"billing|POST|silences|200",
		"billing|GET|silence|200",
		"billing|DELETE|silence|200",
		"billing|GET|status|200",
	} {
		if series[key] != 1 {
			t.Errorf("facade series %q = %v, want 1", key, series[key])
		}
	}
}

func TestFacadeUnknownPathsAnswerNotFound(t *testing.T) {
	hs := newHarness(t)
	for _, path := range []string{
		"/am/billing/api/v2/other",
		"/am/billing/api/v2/",
		"/am/billing/other",
		"/am/billing",
		"/am/",
	} {
		code, _, body := call(t, hs.url, http.MethodGet, path, "", nil)
		if code != http.StatusNotFound {
			t.Errorf("%s: status = %d, want 404", path, code)
			continue
		}
		var decoded struct {
			Error string `json:"error"`
		}
		if err := json.Unmarshal([]byte(body), &decoded); err != nil || decoded.Error != errorNotFound {
			t.Errorf("%s: body = %q, want the not found error shape", path, body)
		}
	}
	// Unrouted paths are not counted in the facade metric.
	if series := facadeSeries(t, hs.reg); len(series) != 0 {
		t.Errorf("unrouted paths produced metric series %v, want none", series)
	}
	// Paths outside /am/ are not the facade's business: the mux answers its
	// own plain 404 (FR-S8 keeps /am/* registered in fork mode only, and
	// nothing else lives on the API port yet).
	code, _, body := call(t, hs.url, http.MethodGet, "/api/v2/status", "", nil)
	if code != http.StatusNotFound || strings.Contains(body, "error") {
		t.Errorf("outside /am/: (%d, %q), want the mux's plain 404", code, body)
	}
}

func TestFacadeWrongMethodAnswersJSON405(t *testing.T) {
	hs := newHarness(t)
	tests := []struct {
		method string
		path   string
		allow  string
	}{
		{http.MethodPost, "/am/billing/api/v2/alerts", http.MethodGet},
		{http.MethodDelete, "/am/billing/api/v2/silences", "GET, POST"},
		{http.MethodPut, "/am/billing/api/v2/silences", "GET, POST"},
		{http.MethodPost, "/am/billing/api/v2/silence/sil-1", "GET, DELETE"},
		{http.MethodPost, "/am/billing/api/v2/status", http.MethodGet},
	}
	for _, tt := range tests {
		t.Run(tt.method+" "+tt.path, func(t *testing.T) {
			code, header, body := call(t, hs.url, tt.method, tt.path, "{}", nil)
			if code != http.StatusMethodNotAllowed {
				t.Fatalf("status = %d, want 405", code)
			}
			if got := header.Get("Allow"); got != tt.allow {
				t.Errorf("Allow = %q, want %q", got, tt.allow)
			}
			var decoded struct {
				Error string `json:"error"`
			}
			if err := json.Unmarshal([]byte(body), &decoded); err != nil || decoded.Error != errorMethod {
				t.Errorf("body = %q, want the method error shape", body)
			}
		})
	}
}

func TestFacadeUnknownTarget(t *testing.T) {
	hs := newHarness(t)
	code, _, body := call(t, hs.url, http.MethodGet, "/am/ghost/api/v2/status", "", nil)
	if code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", code)
	}
	var decoded struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal([]byte(body), &decoded); err != nil || decoded.Error != errorUnknownTarget {
		t.Errorf("body = %q, want %q", body, errorUnknownTarget)
	}
	// A hostile name outside the target name pattern is recorded as unknown.
	call(t, hs.url, http.MethodGet, "/am/BAD..NAME/api/v2/status", "", nil)
	series := facadeSeries(t, hs.reg)
	if series["ghost|GET|status|404"] != 1 {
		t.Errorf("series for ghost = %v, want 1", series)
	}
	if series["unknown|GET|status|404"] != 1 {
		t.Errorf("series for the hostile name = %v, want the unknown label", series)
	}
}

func TestFacadeUnreachableTarget(t *testing.T) {
	dead := deadURL(t)
	offline := config.Target{
		Name:         "offline",
		URLs:         []string{dead},
		Timeout:      config.Duration{Duration: 300 * time.Millisecond},
		PollInterval: config.Duration{Duration: time.Hour},
	}
	hs := newHarness(t, offline)

	code, _, body := call(t, hs.url, http.MethodGet, "/am/offline/api/v2/status", "", nil)
	if code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", code)
	}
	var decoded struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal([]byte(body), &decoded); err != nil || decoded.Error != errorUnreachable {
		t.Errorf("body = %q, want %q", body, errorUnreachable)
	}
	if series := facadeSeries(t, hs.reg); series["offline|GET|status|502"] != 1 {
		t.Errorf("series = %v, want the 502 counted", series)
	}
}

func TestFacadeUpstreamErrorPassesThrough(t *testing.T) {
	hs := newHarness(t)
	const amBody = `{"error":"no silence with this id","status":"error"}`
	hs.am.setScript(func(r *http.Request, _ []byte) (int, string) {
		return http.StatusNotFound, amBody
	})

	code, header, body := call(t, hs.url, http.MethodDelete, "/am/billing/api/v2/silence/sil-gone", "", nil)
	if code != http.StatusNotFound {
		t.Fatalf("status = %d, want Alertmanager's 404 passed through", code)
	}
	if body != amBody {
		t.Errorf("body = %q, want Alertmanager's body byte-for-byte", body)
	}
	if got := header.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want the upstream content type", got)
	}

	// A 5xx passes through the same way.
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusBadGateway, `{"error":"upstream overloaded"}`
	})
	code, _, body = call(t, hs.url, http.MethodGet, "/am/billing/api/v2/silences", "", nil)
	if code != http.StatusBadGateway || body != `{"error":"upstream overloaded"}` {
		t.Errorf("5xx = (%d, %q), want the upstream answer passed through", code, body)
	}
}

func TestFacadeRedirectIsUnreachable(t *testing.T) {
	hs := newHarness(t)
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusFound, `<html>elsewhere</html>`
	})
	code, _, body := call(t, hs.url, http.MethodGet, "/am/billing/api/v2/status", "", nil)
	if code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502 for a redirect", code)
	}
	if strings.Contains(body, "elsewhere") {
		t.Errorf("body = %q, want the fixed unreachable text, not the redirect body", body)
	}
}

func TestFacadePostBodyTooLarge(t *testing.T) {
	hs := newHarness(t)
	blob := strings.Repeat("x", 1<<20) // the body stays over the cap
	body := `{"comment":"` + blob + `"}`
	code, _, answer := call(t, hs.url, http.MethodPost, "/am/billing/api/v2/silences", body, nil)
	if code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", code)
	}
	var decoded struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal([]byte(answer), &decoded); err != nil || decoded.Error != errorTooLarge {
		t.Errorf("body = %q, want %q", answer, errorTooLarge)
	}
	// The oversized body never reached Alertmanager.
	if sent := hs.am.requests(http.MethodPost, "/api/v2/silences"); len(sent) != 0 {
		t.Errorf("oversized POST reached Alertmanager %d times, want 0", len(sent))
	}
}

func TestFacadeInvalidSilenceID(t *testing.T) {
	hs := newHarness(t)
	code, _, body := call(t, hs.url, http.MethodDelete, "/am/billing/api/v2/silence/abc..def", "", nil)
	if code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", code)
	}
	var decoded struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal([]byte(body), &decoded); err != nil || decoded.Error != errorInvalidID {
		t.Errorf("body = %q, want %q", body, errorInvalidID)
	}
	if sent := hs.am.requests(http.MethodDelete, "/api/v2/silence/abc..def"); len(sent) != 0 {
		t.Errorf("the invalid id reached Alertmanager %d times, want 0", len(sent))
	}
}

func TestFacadeCallerHeadersNeverForwarded(t *testing.T) {
	hs := newHarness(t)
	header := http.Header{}
	header.Set("Authorization", "Bearer caller-token")
	header.Set("Cookie", "session=caller-session")
	header.Set("X-Forwarded-For", "10.9.9.9")
	header.Set("X-Custom-Thing", "whatever")

	if code, _, _ := call(t, hs.url, http.MethodGet, "/am/billing/api/v2/status", "", header); code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	sent := hs.am.requests(http.MethodGet, "/api/v2/status")
	if len(sent) != 1 {
		t.Fatalf("upstream requests = %d, want 1", len(sent))
	}
	for _, name := range []string{"Authorization", "Cookie", "X-Forwarded-For", "X-Custom-Thing"} {
		if got := sent[0].header.Get(name); got != "" {
			t.Errorf("the caller's %s header reached Alertmanager: %q", name, got)
		}
	}
}

// TestFacadeNewRejectsBadOptions pins the option validation of the facade
// constructor: a negative body read timeout is rejected by name, and the
// poller stays required.
func TestFacadeNewRejectsBadOptions(t *testing.T) {
	if _, err := New(Options{BodyReadTimeout: -time.Second}); err == nil || !strings.Contains(err.Error(), "must not be negative") {
		t.Errorf("negative body read timeout error = %v, want a rejection naming it", err)
	}
	if _, err := New(Options{}); err == nil || !strings.Contains(err.Error(), "poller is required") {
		t.Errorf("nil poller error = %v, want the poller requirement", err)
	}
}

// TestFacadeRequestsFamilyHiddenUntilFirstRequest pins the lazy exposition
// of the facade request counter: the target x method x route x code label
// space is created on first use, so a handler that has answered nothing yet
// emits no amrelay_facade_requests_total output at all. The end-to-end QA
// stand observed exactly this on a fresh container: the family appears in
// /metrics only after the first forwarded request.
func TestFacadeRequestsFamilyHiddenUntilFirstRequest(t *testing.T) {
	hs := newHarness(t)
	families, err := hs.reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() == MetricRequestsTotal {
			t.Errorf("%s is exposed before the first request, want no output until a series is created", mf.GetName())
		}
	}
}
