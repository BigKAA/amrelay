// QA tests complementing poller_test.go: HA gossip lag through the whole
// poller (FR-T2 + FR-P4), flapping alerts (FR-P4), slow polls that outlast
// the interval (FR-P1), the snapshot during the first in-flight poll
// (FR-O5, FR-O1), cancellation while an Events callback is running, and the
// secret-free guarantee for Statuses() and captured logs across every
// failure kind (section 7). Alertmanagers are emulated with httptest
// servers; Alertmanager stub scripts pin which answer each poll sees.
package poller

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/state"
)

// TestHAGossipLagVariantUnion pins FR-T2 end to end through the poller: the
// union of two HA members decides which variant of one alert reaches the
// tracker. The silenced variant wins over the active one, and with two
// non-silenced variants the first configured URL wins.
func TestHAGossipLagVariantUnion(t *testing.T) {
	t.Run("silenced variant wins in fork mode", func(t *testing.T) {
		urlA := newStubAM(t)
		activeFromA := mkAlert("fp-1")
		activeFromA.Annotations = map[string]string{"summary": "from-url-a"}
		urlA.setScript(scriptStep{alerts: []alertmanager.Alert{activeFromA}})
		urlB := newStubAM(t)
		silencedFromB := mkAlert("fp-1", "sil-1")
		silencedFromB.Annotations = map[string]string{"summary": "from-url-b"}
		urlB.setScript(scriptStep{alerts: []alertmanager.Alert{silencedFromB}})

		rec := &eventRecorder{}
		target := testTarget("ha", time.Minute, urlA.url(), urlB.url())
		p, err := New(Options{Config: testConfig(state.ModeFork, 2, target), Events: rec.callback})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		stop := runPoller(t, p)
		defer stop()

		batches := rec.waitBatches(t, 1)
		batch := batches[0].events
		if len(batch) != 1 || batch[0].Status != state.StatusSuppressed {
			t.Fatalf("batch = %+v, want one suppressed event: the silenced variant must win the union", batch)
		}
		if len(batch[0].Alert.Status.SilencedBy) == 0 {
			t.Errorf("event alert = %+v, want the silenced variant from url B", batch[0].Alert)
		}
		if got := batch[0].Alert.Annotations["summary"]; got != "from-url-b" {
			t.Errorf("event annotations = %q, want the silenced variant payload from url B", got)
		}
	})

	t.Run("first url order wins without a silence", func(t *testing.T) {
		urlA := newStubAM(t)
		fromA := mkAlert("fp-1")
		fromA.Annotations = map[string]string{"summary": "from-url-a"}
		urlA.setScript(scriptStep{alerts: []alertmanager.Alert{fromA}})
		urlB := newStubAM(t)
		fromB := mkAlert("fp-1")
		fromB.Annotations = map[string]string{"summary": "from-url-b"}
		urlB.setScript(scriptStep{alerts: []alertmanager.Alert{fromB}})

		rec := &eventRecorder{}
		target := testTarget("ha", time.Minute, urlA.url(), urlB.url())
		p, err := New(Options{Config: testConfig(state.ModeClassic, 2, target), Events: rec.callback})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		stop := runPoller(t, p)
		defer stop()

		batches := rec.waitBatches(t, 1)
		batch := batches[0].events
		if len(batch) != 1 || batch[0].Status != state.StatusFiring {
			t.Fatalf("batch = %+v, want one firing event", batch)
		}
		if got := batch[0].Alert.Annotations["summary"]; got != "from-url-a" {
			t.Errorf("event annotations = %q, want the first configured url variant", got)
		}
	})
}

// TestHAGossipLagResolvesExactlyAfterResolveAfter pins FR-T2 + FR-P4
// together: an alert present only on url A (url B lags behind) stays present,
// and once it is absent from both URLs it resolves exactly after
// resolve_after consecutive successful polls - not earlier.
func TestHAGossipLagResolvesExactlyAfterResolveAfter(t *testing.T) {
	urlA := newStubAM(t)
	urlB := newStubAM(t)
	urlA.setScript(
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}}, // poll 1: present on A only
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}}, // poll 2: still present on A only
		scriptStep{alerts: []alertmanager.Alert{}},                // poll 3: absent everywhere, miss 1
		scriptStep{alerts: []alertmanager.Alert{}},                // poll 4 and on: miss 2 resolves
	)
	urlB.setScript(
		scriptStep{alerts: []alertmanager.Alert{}}, // url B never has the alert (gossip lag)
	)

	rec := &eventRecorder{}
	clock := newStepClock()
	target := testTarget("ha", 15*time.Millisecond, urlA.url(), urlB.url())
	p, err := New(Options{Config: testConfig(state.ModeFork, 2, target), Events: rec.callback, Now: clock.Now})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	batches := rec.waitBatches(t, 2)
	firing := batches[0].events
	if len(firing) != 1 || firing[0].Status != state.StatusFiring || firing[0].Alert.Key() != "fp-1" {
		t.Fatalf("first batch = %+v, want one firing event for fp-1 (present on one url of two)", firing)
	}
	if !firing[0].DetectedAt.Equal(baseTime.Add(1 * time.Minute)) {
		t.Fatalf("firing DetectedAt = %s, want the poll 1 time", firing[0].DetectedAt)
	}

	resolved := batches[1].events
	if len(resolved) != 1 || resolved[0].Status != state.StatusResolved || resolved[0].Alert.Key() != "fp-1" {
		t.Fatalf("resolved batch = %+v, want one resolved event for fp-1", resolved)
	}
	// Poll 3 is the first poll without the alert anywhere (miss 1, no event);
	// the resolution belongs to poll 4, the second consecutive miss.
	if !resolved[0].DetectedAt.Equal(baseTime.Add(7 * time.Minute)) {
		t.Fatalf("resolved DetectedAt = %s, want the poll 4 time %s (resolve_after 2 consecutive absent polls)",
			resolved[0].DetectedAt, baseTime.Add(7*time.Minute))
	}

	stop()
	if n := rec.count(); n != 2 {
		t.Fatalf("event batches = %d, want 2 (no event after the gossip-lag polls in between)", n)
	}
}

// TestFlappingAlertNeverResolvesUntilSettled pins FR-P4 against flapping: an
// alert that alternates present/absent every poll resets the countdown on
// every return and never produces a resolved event; once it settles absent,
// it resolves exactly after resolve_after polls.
func TestFlappingAlertNeverResolvesUntilSettled(t *testing.T) {
	stub := newStubAM(t)
	stub.setScript(
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}}, // poll 1: appears
		scriptStep{alerts: []alertmanager.Alert{}},                // poll 2: flap, miss 1
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}}, // poll 3: back, countdown reset
		scriptStep{alerts: []alertmanager.Alert{}},                // poll 4: flap, miss 1
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}}, // poll 5: back again
		scriptStep{alerts: []alertmanager.Alert{}},                // poll 6: settles absent, miss 1
		scriptStep{alerts: []alertmanager.Alert{}},                // poll 7 and on: miss 2 resolves
	)

	rec := &eventRecorder{}
	clock := newStepClock()
	target := testTarget("billing", 15*time.Millisecond, stub.url())
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, target), Events: rec.callback, Now: clock.Now})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	batches := rec.waitBatches(t, 2)
	if len(batches[0].events) != 1 || batches[0].events[0].Status != state.StatusFiring {
		t.Fatalf("first batch = %+v, want one firing event", batches[0].events)
	}
	resolved := batches[1].events
	if len(resolved) != 1 || resolved[0].Status != state.StatusResolved || resolved[0].Alert.Key() != "fp-1" {
		t.Fatalf("second batch = %+v, want one resolved event for fp-1", resolved)
	}
	// Polls 2 to 6 flap; the resolution belongs to poll 7, the second
	// consecutive successful poll without the alert.
	if !resolved[0].DetectedAt.Equal(baseTime.Add(13 * time.Minute)) {
		t.Fatalf("resolved DetectedAt = %s, want the poll 7 time %s (flapping must not resolve earlier)",
			resolved[0].DetectedAt, baseTime.Add(13*time.Minute))
	}

	stop()
	if n := rec.count(); n != 2 {
		t.Fatalf("event batches = %d, want 2: a flapping alert must never emit resolved events", n)
	}
}

// TestSlowPollDoesNotOverlap pins FR-P1 when a poll outlasts the poll
// interval: the target goroutine never runs two polls at once, no panic
// happens, and the metrics stay consistent with the served requests.
func TestSlowPollDoesNotOverlap(t *testing.T) {
	var (
		inflight    atomic.Int64
		maxInflight atomic.Int64
		requests    atomic.Int64
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		cur := inflight.Add(1)
		for {
			old := maxInflight.Load()
			if cur <= old || maxInflight.CompareAndSwap(old, cur) {
				break
			}
		}
		// Outlast two full ticker periods: a naive goroutine-per-tick design
		// would overlap polls. Honor cancellation so an abandoned request
		// stops counting as in flight: without it, a client-side timeout
		// under load leaves the handler sleeping with the counter held, and
		// the next tick's poll makes maxInflight read 2 - a measurement
		// artifact, since polls cannot overlap (one goroutine, sequential
		// polls).
		timer := time.NewTimer(80 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-r.Context().Done():
		}
		inflight.Add(-1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(srv.Close)

	reg := prometheus.NewPedanticRegistry()
	target := testTarget("slowpoll", 20*time.Millisecond, srv.URL)
	p, err := New(Options{
		Config:   testConfig(state.ModeClassic, 2, target),
		Registry: reg,
		// Keep the default logger quiet: the test is about metric
		// bookkeeping, not about log output.
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if requests.Load() >= 5 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if requests.Load() < 5 {
		t.Fatalf("stub served only %d requests within 5s, want at least 5", requests.Load())
	}

	// While still running: a completed poll must carry the full slow wall
	// time. Checked before stop(), because the final poll is the one cancelled
	// by the stop itself and would overwrite the snapshot duration.
	waitStatus(t, p, "slowpoll", func(s Status) bool {
		return s.LastDuration >= 80*time.Millisecond && s.ConsecutiveFailures == 0
	})
	stop()

	if got := maxInflight.Load(); got != 1 {
		t.Fatalf("max concurrent in-flight polls = %d, want 1 (polls of one target never overlap)", got)
	}

	// Metrics consistency: one record per completed poll, whatever the
	// outcome, so compare the sum over the whole poll_total family, not the
	// success series alone. The poll in flight when stop() cancels the
	// context is shutdown, not an outage, and is not recorded
	// (TestCancelDuringInFlightPollRecordsNothing); polls never overlap, so
	// at most the one in-flight poll is missing from the sums.
	var polls, durationCount float64
	consistent := false
	for i := 0; i < 100 && !consistent; i++ {
		polls = sumPollTotal(t, reg)
		durationCount = sampleValue(t, reg, MetricPollDurationSeconds, map[string]string{"target": "slowpoll"})
		if durationCount == polls && polls+1 >= float64(requests.Load()) && polls <= float64(requests.Load()) {
			consistent = true
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !consistent {
		t.Fatalf("metrics not consistent: requests=%d poll_total_sum=%v duration_count=%v (want duration_count == poll_total_sum and at most one unrecorded in-flight poll)",
			requests.Load(), polls, durationCount)
	}

	// The snapshot after stop() belongs to the poll cancelled by the stop
	// itself, so nothing is asserted on it here: the completed-poll duration
	// was asserted above and the metric sums cover the bookkeeping.
}

// TestSnapshotDuringFirstInFlightPoll pins FR-O5 and FR-O1 before the first
// poll completes: while the very first request is still in flight the
// snapshot must show the unknown URL state and amrelay_up must stay 0.
func TestSnapshotDuringFirstInFlightPoll(t *testing.T) {
	arrived := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case arrived <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(srv.Close)

	reg := prometheus.NewPedanticRegistry()
	target := testTarget("first", time.Minute, srv.URL)
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, target), Registry: reg})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("the poller never reached the Alertmanager")
	}

	// The request is in flight; nothing has been recorded yet.
	s := findStatus(t, p, "first")
	if s.Up || !s.LastPoll.IsZero() || s.LastError != "" || s.ConsecutiveFailures != 0 {
		t.Fatalf("status during the first poll = %+v, want the zero state", s)
	}
	if len(s.URLs) != 1 || s.URLs[0].State != URLUnknown {
		t.Fatalf("urls during the first poll = %+v, want the unknown state", s.URLs)
	}
	if v := sampleValue(t, reg, MetricUp, map[string]string{"target": "first"}); v != 0 {
		t.Fatalf("amrelay_up during the first poll = %v, want 0", v)
	}

	close(release)
	waitStatus(t, p, "first", func(s Status) bool { return s.Up && !s.LastPoll.IsZero() })
	if v := sampleValue(t, reg, MetricUp, map[string]string{"target": "first"}); v != 1 {
		t.Fatalf("amrelay_up after the first poll completed = %v, want 1", v)
	}
}

// TestCancelDuringEventsCallbackReturnsAndLeaksNothing pins the shutdown
// contract when the context is cancelled while an Events callback is still
// running: Run returns only after the callback finishes, no further polls
// happen afterwards, and no goroutines leak.
func TestCancelDuringEventsCallbackReturnsAndLeaksNothing(t *testing.T) {
	stub := newStubAM(t)
	stub.setAlerts(mkAlert("fp-1"))

	inCallback := make(chan struct{}, 1)
	release := make(chan struct{})
	var batches atomic.Int64
	events := func(_ string, batch []state.Event) {
		batches.Add(int64(len(batch)))
		inCallback <- struct{}{}
		select {
		case <-release:
		case <-time.After(2 * time.Second):
		}
	}

	target := testTarget("billing", time.Minute, stub.url())
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, target), Events: events})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		p.Run(ctx)
		close(done)
	}()

	select {
	case <-inCallback:
	case <-time.After(5 * time.Second):
		t.Fatal("the Events callback never started")
	}

	// Let the first poll settle so the HTTP transport and stub server
	// goroutines of the poll exist before the baseline is sampled.
	time.Sleep(150 * time.Millisecond)
	runtime.GC()
	baseline := runtime.NumGoroutine()

	cancel()
	close(release)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return within 3s of cancellation and callback completion")
	}
	if n := batches.Load(); n != 1 {
		t.Fatalf("events delivered = %d, want 1", n)
	}

	// No further polls after Run returned.
	before := stub.requests()
	time.Sleep(150 * time.Millisecond)
	if after := stub.requests(); after != before {
		t.Fatalf("requests grew from %d to %d after Run returned", before, after)
	}

	// Goroutine leak check with retries: workers finishing their exit may
	// linger for a few microseconds after Run unblocked.
	deadline := time.Now().Add(2 * time.Second)
	for {
		if runtime.NumGoroutine() <= baseline {
			buf := make([]byte, 1<<20)
			buf = buf[:runtime.Stack(buf, true)]
			if !strings.Contains(string(buf), "poller.(*targetWorker)") &&
				!strings.Contains(string(buf), "poller.(*Poller).Run") {
				break
			}
		}
		if !time.Now().Before(deadline) {
			buf := make([]byte, 1<<20)
			buf = buf[:runtime.Stack(buf, true)]
			t.Fatalf("goroutines leaked after Run returned (baseline %d, now %d):\n%s", baseline, runtime.NumGoroutine(), buf)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// sumPollTotal sums the values of every amrelay_poll_total sample in the
// registry across all outcome series.
func sumPollTotal(t *testing.T, reg *prometheus.Registry) float64 {
	t.Helper()
	var sum float64
	for _, mf := range gatherFamilies(t, reg) {
		if mf.GetName() != MetricPollTotal {
			continue
		}
		for _, m := range mf.GetMetric() {
			if m.GetCounter() != nil {
				sum += m.GetCounter().GetValue()
			}
		}
	}
	return sum
}

// Fake secret values used to prove that no failure mode leaks configured
// secrets into the status snapshot or the logs (section 7).
const (
	qaBasicUser     = "qa-user"
	qaBasicPassword = "qa-password-secret-9999"
	qaBearerToken   = "qa-bearer-secret-9999"
	qaHeaderName    = "X-Qa-Client-Secret"
	qaHeaderValue   = "qa-header-value-secret-9999"
)

// fanoutHandler forwards every record to inner handlers (JSON and text
// buffers in the secrets test). It deliberately applies no redaction: the
// product code must never log secrets in the first place, without relying on
// the logging package safety net.
type fanoutHandler struct {
	inner []slog.Handler
}

func (h *fanoutHandler) Enabled(ctx context.Context, level slog.Level) bool {
	for _, in := range h.inner {
		if in.Enabled(ctx, level) {
			return true
		}
	}
	return false
}

func (h *fanoutHandler) Handle(ctx context.Context, r slog.Record) error {
	for _, in := range h.inner {
		if err := in.Handle(ctx, r.Clone()); err != nil {
			return err
		}
	}
	return nil
}

func (h *fanoutHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	out := &fanoutHandler{}
	for _, in := range h.inner {
		out.inner = append(out.inner, in.WithAttrs(attrs))
	}
	return out
}

func (h *fanoutHandler) WithGroup(name string) slog.Handler {
	out := &fanoutHandler{}
	for _, in := range h.inner {
		out.inner = append(out.inner, in.WithGroup(name))
	}
	return out
}

// TestSecretsNeverReachStatusesOrLogs is the section 7 adversarial sweep:
// targets carrying a password (or bearer token) and a custom header value run
// against every failure kind - connection refused, timeout, HTTP 500,
// redirect, invalid body, bad TLS - and none of the secret values may appear
// in Statuses() error texts or in captured JSON/text log output. The 500 case
// additionally proves the secrets were genuinely on the wire.
func TestSecretsNeverReachStatusesOrLogs(t *testing.T) {
	// Connection refused: a reserved and immediately closed port.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	refusedPort := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	refusedURL := fmt.Sprintf("http://127.0.0.1:%d", refusedPort)

	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(slow.Close)

	var lastAuth atomic.Value // last Authorization header seen by the 500 stub
	server500 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastAuth.Store(r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(server500.Close)

	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}))
	t.Cleanup(redirect.Close)

	invalid := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("<html>not json</html>"))
	}))
	t.Cleanup(invalid.Close)

	badTLS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`[]`))
	}))
	// The rejected client handshakes would log TLS errors through the default
	// ErrorLog; the rejections are the point of this stub.
	badTLS.Config.ErrorLog = log.New(io.Discard, "", 0)
	t.Cleanup(badTLS.Close)

	cases := []struct {
		name    string
		url     string
		timeout time.Duration
		on500   bool
	}{
		{name: "connection refused", url: refusedURL, timeout: 2 * time.Second},
		{name: "timeout", url: slow.URL, timeout: 60 * time.Millisecond},
		{name: "http 500", url: server500.URL, timeout: 2 * time.Second, on500: true},
		{name: "redirect", url: redirect.URL, timeout: 2 * time.Second},
		{name: "invalid body", url: invalid.URL, timeout: 2 * time.Second},
		{name: "bad tls", url: badTLS.URL, timeout: 2 * time.Second},
	}

	allSecrets := []string{qaBasicPassword, qaBearerToken, qaHeaderValue}

	for _, tc := range cases {
		for _, auth := range []string{"basic", "bearer"} {
			t.Run(auth+"/"+tc.name, func(t *testing.T) {
				var jsonBuf, textBuf bytes.Buffer
				logger := slog.New(&fanoutHandler{inner: []slog.Handler{
					slog.NewJSONHandler(&jsonBuf, &slog.HandlerOptions{Level: slog.LevelDebug}),
					slog.NewTextHandler(&textBuf, &slog.HandlerOptions{Level: slog.LevelDebug}),
				}})

				target := testTarget("sectarget", 30*time.Millisecond, tc.url)
				target.Timeout = config.Duration{Duration: tc.timeout}
				switch auth {
				case "basic":
					target.Username = qaBasicUser
					target.Password = qaBasicPassword
				case "bearer":
					target.BearerToken = qaBearerToken
				}
				target.Headers = map[string]string{qaHeaderName: qaHeaderValue}

				p, err := New(Options{
					Config: testConfig(state.ModeFork, 2, target),
					Logger: logger,
				})
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				stop := runPoller(t, p)
				defer stop()

				s := waitStatus(t, p, "sectarget", func(s Status) bool { return s.ConsecutiveFailures >= 1 })
				if s.Up || s.ConsecutiveFailures < 1 || s.LastError == "" {
					t.Fatalf("status = %+v, want the target reported down with a last error", s)
				}
				if len(s.URLs) != 1 || s.URLs[0].State != URLDown || s.URLs[0].Error == "" {
					t.Fatalf("url status = %+v, want down with an error text", s.URLs)
				}

				leak := func(text, where string) {
					t.Helper()
					for _, secret := range allSecrets {
						if strings.Contains(text, secret) {
							t.Errorf("%s leaks the secret %q: %q", where, secret, text)
						}
					}
				}
				leak(s.LastError, "Statuses() LastError")
				leak(s.URLs[0].Error, "Statuses() URL error")
				leak(jsonBuf.String(), "JSON log")
				leak(textBuf.String(), "text log")

				if tc.on500 {
					hdr, _ := lastAuth.Load().(string)
					switch auth {
					case "basic":
						if !strings.HasPrefix(hdr, "Basic ") {
							t.Errorf("the 500 stub saw Authorization %q, want a Basic header: the secret never reached the wire", hdr)
						}
					case "bearer":
						if hdr != "Bearer "+qaBearerToken {
							t.Errorf("the 500 stub saw Authorization %q, want the bearer token: the secret never reached the wire", hdr)
						}
					}
					if got := jsonBuf.String(); !strings.Contains(got, "unexpected status 500") {
						t.Errorf("JSON log %q does not contain the 500 failure record", got)
					}
				}
			})
		}
	}
}

// TestEventsBatchDecodesAlertsThroughPoller is a small sanity QA check that a
// poll whose body carries the odd shapes of TestDecodeOddBodies (null labels,
// null status) flows through the poller into events without a panic.
func TestEventsBatchDecodesOddAlerts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[
		  {"labels": null, "annotations": null, "startsAt": "2026-01-01T12:00:00Z",
		   "endsAt": "2020-01-01T00:00:00Z", "fingerprint": "fp-null", "status": null},
		  {"labels": {"alertname": "NoStatus"}, "startsAt": "2026-01-01T12:00:00Z", "fingerprint": "fp-nostatus"}
		]`))
	}))
	t.Cleanup(srv.Close)

	rec := &eventRecorder{}
	target := testTarget("odd", time.Minute, srv.URL)
	p, err := New(Options{Config: testConfig(state.ModeFork, 2, target), Events: rec.callback})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	batches := rec.waitBatches(t, 1)
	batch := batches[0].events
	if len(batch) != 2 {
		t.Fatalf("batch = %+v, want one event per odd alert", batch)
	}
	for _, e := range batch {
		if e.Status != state.StatusFiring {
			t.Errorf("event status = %q, want firing (null status and missing status classify as firing)", e.Status)
		}
	}
	s := waitStatus(t, p, "odd", func(s Status) bool { return s.Firing == 2 })
	if s.Suppressed != 0 {
		t.Fatalf("Suppressed = %d, want 0", s.Suppressed)
	}
}
