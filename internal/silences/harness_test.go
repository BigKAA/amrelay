// Shared test harness of the silence API: an Alertmanager stub that serves
// alerts and scripted silence answers, a real poller running against it,
// and the handler under test with its own registry and log capture.
package silences

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/config"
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

// amStub emulates one Alertmanager: GET /api/v2/alerts answers with the
// current alert list; every other request goes through the scriptable
// answer function (nil means 200 with an empty JSON object). Every request
// is recorded for the assertions.
type amStub struct {
	srv    *httptest.Server
	mu     sync.Mutex
	alerts []alertmanager.Alert
	answer func(r *http.Request, body []byte) (int, string)
	reqs   []capturedRequest
}

func newAMStub(t *testing.T) *amStub {
	t.Helper()
	s := &amStub{}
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
		if r.Method == http.MethodGet && r.URL.Path == "/api/v2/alerts" {
			alerts := s.alerts
			s.mu.Unlock()
			if alerts == nil {
				alerts = []alertmanager.Alert{}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(alerts)
			return
		}
		answer := s.answer
		s.mu.Unlock()
		code, out := http.StatusOK, `{}`
		if answer != nil {
			code, out = answer(r, raw)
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

// setScript pins the answer of every non-alerts request.
func (s *amStub) setScript(answer func(r *http.Request, body []byte) (int, string)) {
	s.mu.Lock()
	s.answer = answer
	s.mu.Unlock()
}

func (s *amStub) setAlerts(alerts ...alertmanager.Alert) {
	s.mu.Lock()
	s.alerts = alerts
	s.mu.Unlock()
}

func (s *amStub) url() string { return s.srv.URL }

// requests returns the recorded requests with the given method and path.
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

// harness wires the handler under test to a real poller driven by the stub.
type harness struct {
	am     *amStub
	poller *poller.Poller
	h      *Handler
	close  func()
}

// newHarnessWithTargets builds a fork-mode poller with one target "billing"
// against a fresh stub, plus any extra targets. Labels may be nil. The
// poller is NOT started; tests start it with start().
func newHarnessWithTargets(t *testing.T, labels map[string]string, extra ...config.Target) *harness {
	t.Helper()
	am := newAMStub(t)
	target := config.Target{
		Name:         "billing",
		URLs:         []string{am.url()},
		Timeout:      config.Duration{Duration: 2 * time.Second},
		PollInterval: config.Duration{Duration: 20 * time.Millisecond},
		Labels:       labels,
	}
	cfg := &config.Config{
		Mode:         state.ModeFork,
		ResolveAfter: 2,
		Targets:      append([]config.Target{target}, extra...),
	}
	p, err := poller.New(poller.Options{Config: cfg, Logger: testLogger()})
	if err != nil {
		t.Fatalf("poller.New: %v", err)
	}
	h, err := New(Options{Poller: p, Logger: testLogger(), Now: func() time.Time { return testNow }})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return &harness{am: am, poller: p, h: h, close: func() {}}
}

// start runs the poller loop and returns a stop function.
func (h *harness) start(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.poller.Run(ctx)
	}()
	h.close = func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("poller did not stop within 5s")
		}
	}
	t.Cleanup(h.close)
}

// waitAlerts waits until the target's published snapshot satisfies cond.
func waitAlerts(t *testing.T, p *poller.Poller, target string, cond func([]alertmanager.Alert) bool) []alertmanager.Alert {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		alerts, ok := p.Alerts(target)
		if ok && cond(alerts) {
			return alerts
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("alert snapshot of %q never satisfied the condition", target)
	return nil
}

// waitState waits until the named target's published state is want.
func (h *harness) waitState(t *testing.T, target, want string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, s := range h.poller.Statuses() {
			if s.Target == target && targetState(s) == want {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("target %q never reached state %q", target, want)
}

// testNow is the fixed clock of the handler tests.
var testNow = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

// mkAlert builds one alert with the given fingerprint and optional silence
// ids.
func mkAlert(fingerprint string, silenced ...string) alertmanager.Alert {
	a := alertmanager.Alert{
		Labels:      map[string]string{"alertname": "HighErrorRate", "instance": fingerprint},
		Annotations: map[string]string{"summary": "summary " + fingerprint},
		StartsAt:    testNow.Add(-time.Hour),
		Fingerprint: fingerprint,
		Status:      alertmanager.Status{State: "active"},
	}
	if len(silenced) > 0 {
		a.Status.SilencedBy = silenced
	}
	return a
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil))
}
