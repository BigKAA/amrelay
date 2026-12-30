// Tests for the per-target poller: first poll immediacy, event batches,
// HA partial and full outage behavior (FR-T2, FR-T3), the missing countdown,
// refresh re-sends, snapshot semantics, metrics and shutdown. Alertmanagers
// are emulated with httptest servers; no real network is touched.
package poller

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/state"
)

// baseTime is the fixed instant the test clock builds on.
var baseTime = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

// mkAlert builds one alert with the given fingerprint and optional silence
// ids (a non-empty silencedBy classifies the alert as suppressed in fork
// mode).
func mkAlert(fingerprint string, silenced ...string) alertmanager.Alert {
	a := alertmanager.Alert{
		Labels:      map[string]string{"alertname": "HighErrorRate", "instance": fingerprint},
		Annotations: map[string]string{"summary": "summary " + fingerprint},
		StartsAt:    baseTime,
		Fingerprint: fingerprint,
		Status:      alertmanager.Status{State: "active"},
	}
	if len(silenced) > 0 {
		a.Status.SilencedBy = silenced
	}
	return a
}

// stubAM emulates one Alertmanager URL: a switchable alert list, a switchable
// failure status, an optional per-request script and a request counter.
type stubAM struct {
	srv    *httptest.Server
	mu     sync.Mutex
	alerts []alertmanager.Alert
	code   int          // 0 and 200 answer 200 with the alert list
	script []scriptStep // when set, request n (1-based) answers with step n
	ua     string       // last User-Agent header seen
	reqs   atomic.Int64
}

// scriptStep is the canned answer for one request number. code 0 means 200.
type scriptStep struct {
	code   int
	alerts []alertmanager.Alert
}

func newStubAM(t *testing.T) *stubAM {
	t.Helper()
	s := &stubAM{}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := s.reqs.Add(1)
		s.mu.Lock()
		code, alerts := s.code, s.alerts
		if len(s.script) > 0 {
			step := s.script[len(s.script)-1] // requests beyond the script repeat the last step
			if int(n) <= len(s.script) {
				step = s.script[n-1]
			}
			code, alerts = step.code, step.alerts
		}
		if v := r.Header.Get("User-Agent"); v != "" {
			s.ua = v
		}
		s.mu.Unlock()
		if code != 0 && code != http.StatusOK {
			w.WriteHeader(code)
			return
		}
		if alerts == nil {
			alerts = []alertmanager.Alert{}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(alerts)
	}))
	t.Cleanup(s.srv.Close)
	return s
}

// setScript pins the answer of every request number: step n (1-based) answers
// request n; requests beyond the script repeat the last step. With a script
// the poller test no longer races the real-time ticker: which poll sees which
// answer is fixed, only its wall-clock timing moves.
func (s *stubAM) setScript(steps ...scriptStep) {
	s.mu.Lock()
	s.script = steps
	s.mu.Unlock()
}

func (s *stubAM) url() string { return s.srv.URL }

func (s *stubAM) setAlerts(alerts ...alertmanager.Alert) {
	s.mu.Lock()
	s.alerts = alerts
	s.mu.Unlock()
}

// setCode forces the status code of every following response; 0 restores the
// normal 200 answer.
func (s *stubAM) setCode(code int) {
	s.mu.Lock()
	s.code = code
	s.mu.Unlock()
}

func (s *stubAM) requests() int64 { return s.reqs.Load() }

// userAgent returns the last User-Agent header the stub saw.
func (s *stubAM) userAgent() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ua
}

// testConfig builds a configuration the way config.Load + Validate +
// applyDefaults leave it: mode and resolve_after set, per-target intervals
// and timeouts filled.
func testConfig(mode string, resolveAfter int, targets ...config.Target) *config.Config {
	return &config.Config{
		Mode:         mode,
		ResolveAfter: resolveAfter,
		Targets:      targets,
	}
}

// testTarget builds a target pointing at the given URLs with the given poll
// interval and a bounded timeout.
func testTarget(name string, interval time.Duration, urls ...string) config.Target {
	return config.Target{
		Name:         name,
		URLs:         urls,
		Timeout:      config.Duration{Duration: 2 * time.Second},
		PollInterval: config.Duration{Duration: interval},
	}
}

// runPoller starts Run in the background and returns a stop function that
// cancels the context and waits for Run to return.
func runPoller(t *testing.T, p *Poller) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.Run(ctx)
	}()
	return func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("poller did not stop within 5s after cancellation")
		}
	}
}

// findStatus returns the current snapshot of the named target.
func findStatus(t *testing.T, p *Poller, name string) Status {
	t.Helper()
	for _, s := range p.Statuses() {
		if s.Target == name {
			return s
		}
	}
	t.Fatalf("target %q not found in %+v", name, p.Statuses())
	return Status{}
}

// waitStatus waits until the snapshot of the named target satisfies cond and
// returns it.
func waitStatus(t *testing.T, p *Poller, name string, cond func(Status) bool) Status {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, s := range p.Statuses() {
			if s.Target == name && cond(s) {
				return s
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("target %q did not reach the expected state within 5s; last statuses: %+v", name, p.Statuses())
	return Status{}
}

// waitRequests waits until the stub has served at least n requests.
func waitRequests(t *testing.T, s *stubAM, n int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if s.requests() >= n {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("stub served only %d requests within 5s, want at least %d", s.requests(), n)
}

// recordedBatch is one batch delivered to the Events callback.
type recordedBatch struct {
	target string
	events []state.Event
}

// eventRecorder collects the batches of the Events callback.
type eventRecorder struct {
	mu      sync.Mutex
	batches []recordedBatch
}

func (r *eventRecorder) callback(target string, batch []state.Event) {
	events := make([]state.Event, len(batch))
	copy(events, batch)
	r.mu.Lock()
	r.batches = append(r.batches, recordedBatch{target: target, events: events})
	r.mu.Unlock()
}

func (r *eventRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.batches)
}

func (r *eventRecorder) all() []recordedBatch {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]recordedBatch(nil), r.batches...)
}

// waitBatches waits until at least n batches arrived and returns all of them.
func (r *eventRecorder) waitBatches(t *testing.T, n int) []recordedBatch {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if r.count() >= n {
			return r.all()
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("only %d event batches arrived within 5s, want at least %d", r.count(), n)
	return nil
}

// sampleValue returns the value of the sample with the given metric name and
// label set; for histograms it returns the sample count.
func sampleValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	for _, mf := range gatherFamilies(t, reg) {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if !sameLabels(m.GetLabel(), labels) {
				continue
			}
			switch {
			case m.GetCounter() != nil:
				return m.GetCounter().GetValue()
			case m.GetGauge() != nil:
				return m.GetGauge().GetValue()
			case m.GetHistogram() != nil:
				return float64(m.GetHistogram().GetSampleCount())
			}
		}
	}
	t.Fatalf("metric %s with labels %v not found in the registry", name, labels)
	return 0
}

// seriesCount returns the number of collected samples of one metric family.
func seriesCount(t *testing.T, reg *prometheus.Registry, name string) int {
	t.Helper()
	n, err := testutil.GatherAndCount(reg, name)
	if err != nil {
		t.Fatalf("count samples of %s: %v", name, err)
	}
	return n
}

// hasSeries reports whether a sample with the exact metric name and label
// set exists in the registry.
func hasSeries(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) bool {
	t.Helper()
	for _, mf := range gatherFamilies(t, reg) {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if sameLabels(m.GetLabel(), labels) {
				return true
			}
		}
	}
	return false
}

func gatherFamilies(t *testing.T, reg *prometheus.Registry) []*dto.MetricFamily {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	return families
}

func sameLabels(actual []*dto.LabelPair, want map[string]string) bool {
	if len(actual) != len(want) {
		return false
	}
	for _, l := range actual {
		if l.GetValue() != want[l.GetName()] {
			return false
		}
	}
	return true
}

// captureHandler records slog records so tests can assert the lifecycle logs.
type captureHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	h.records = append(h.records, r)
	h.mu.Unlock()
	return nil
}

func (h *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *captureHandler) WithGroup(string) slog.Handler { return h }

// has reports whether a record with the level and message was logged.
func (h *captureHandler) has(level slog.Level, msg string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.records {
		if r.Level == level && r.Message == msg {
			return true
		}
	}
	return false
}

// stepClock advances by one minute on every call: one poll calls it twice
// (start and end), so each poll moves the clock two steps and poll n starts
// at baseTime + (2n-1) minutes.
type stepClock struct {
	mu      sync.Mutex
	current time.Time
	step    time.Duration
}

func newStepClock() *stepClock {
	return &stepClock{current: baseTime, step: time.Minute}
}

func (c *stepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.current = c.current.Add(c.step)
	return c.current
}

func TestNewRejectsInvalidOptions(t *testing.T) {
	stub := newStubAM(t)
	missingCA := filepath.Join(t.TempDir(), "missing.pem")

	newTarget := func(mutate func(*config.Target)) *config.Config {
		target := testTarget("t1", 15*time.Millisecond, stub.url())
		mutate(&target)
		return testConfig(state.ModeClassic, 2, target)
	}

	cases := []struct {
		name       string
		config     *config.Config
		wantErr    string
		wantTarget bool // the error must name the target
	}{
		{
			name:    "unknown mode",
			config:  testConfig("mirror", 2, testTarget("t1", 15*time.Millisecond, stub.url())),
			wantErr: `unknown mode "mirror"`,
		},
		{
			name:    "resolve_after below 1",
			config:  testConfig(state.ModeClassic, 0, testTarget("t1", 15*time.Millisecond, stub.url())),
			wantErr: "resolve_after must be at least 1",
		},
		{
			name: "target without urls",
			config: newTarget(func(tg *config.Target) {
				tg.URLs = nil
			}),
			wantErr:    "at least one url is required",
			wantTarget: true,
		},
		{
			name:       "target with a non-http url",
			config:     testConfig(state.ModeClassic, 2, testTarget("t1", 15*time.Millisecond, "ftp://am.example:9093")),
			wantErr:    `url "ftp://am.example:9093" must be http or https`,
			wantTarget: true,
		},
		{
			name: "target with a missing ca file",
			config: newTarget(func(tg *config.Target) {
				tg.CAFile = missingCA
			}),
			wantErr:    "ca_file",
			wantTarget: true,
		},
		{
			name:       "target without a poll interval",
			config:     testConfig(state.ModeClassic, 2, testTarget("t1", 0, stub.url())),
			wantErr:    "poll_interval must be positive",
			wantTarget: true,
		},
		{
			name: "target with a zero timeout",
			config: newTarget(func(tg *config.Target) {
				tg.Timeout = config.Duration{}
			}),
			wantErr:    "timeout must be positive",
			wantTarget: true,
		},
		{
			name: "basic auth without a password",
			config: newTarget(func(tg *config.Target) {
				tg.Username = "ops"
			}),
			wantErr:    "username requires a password",
			wantTarget: true,
		},
		{
			name: "invalid header name",
			config: newTarget(func(tg *config.Target) {
				tg.Headers = map[string]string{"Bad Header": "x"}
			}),
			wantErr:    `invalid header name "Bad Header"`,
			wantTarget: true,
		},
		{
			name: "unknown label conflict policy",
			config: newTarget(func(tg *config.Target) {
				tg.Labels = map[string]string{"team": "ops"}
				tg.LabelConflict = "replace"
			}),
			wantErr:    `unknown conflict policy "replace"`,
			wantTarget: true,
		},
	}

	if _, err := New(Options{}); err == nil || !strings.Contains(err.Error(), "config is required") {
		t.Fatalf("New without config: error = %v, want a config-required error", err)
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(Options{Config: tc.config})
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("New error = %v, want it to contain %q", err, tc.wantErr)
			}
			if tc.wantTarget && !strings.Contains(err.Error(), `target "t1"`) {
				t.Errorf("error %v does not name the target", err)
			}
		})
	}
}

func TestNewZeroTargetsWaitsForContext(t *testing.T) {
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2)})
	if err != nil {
		t.Fatalf("New with zero targets: %v", err)
	}
	if sts := p.Statuses(); len(sts) != 0 {
		t.Fatalf("Statuses with zero targets = %d entries, want 0", len(sts))
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		p.Run(ctx)
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("Run returned before the context was done")
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after the context was done")
	}
}

func TestSnapshotBeforeFirstPoll(t *testing.T) {
	stub := newStubAM(t)
	reg := prometheus.NewPedanticRegistry()
	target := testTarget("t1", time.Minute, stub.url())
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, target), Registry: reg})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	sts := p.Statuses()
	if len(sts) != 1 {
		t.Fatalf("Statuses = %d entries, want 1", len(sts))
	}
	s := sts[0]
	if s.Target != "t1" || s.Up || !s.LastPoll.IsZero() || s.LastDuration != 0 ||
		s.LastError != "" || s.ConsecutiveFailures != 0 || s.Firing != 0 || s.Suppressed != 0 {
		t.Fatalf("pre-first-poll status = %+v, want the zero state with a known target", s)
	}
	if len(s.URLs) != 1 || s.URLs[0].URL != stub.url() || s.URLs[0].State != URLUnknown || s.URLs[0].Error != "" {
		t.Fatalf("pre-first-poll urls = %+v, want one unknown URL", s.URLs)
	}
	if v := sampleValue(t, reg, MetricUp, map[string]string{"target": "t1"}); v != 0 {
		t.Fatalf("amrelay_up before the first poll = %v, want 0", v)
	}
}

func TestFirstPollImmediateAndMetrics(t *testing.T) {
	stub := newStubAM(t)
	stub.setAlerts(mkAlert("fp-1"))
	reg := prometheus.NewPedanticRegistry()
	rec := &eventRecorder{}
	// A minute interval keeps the poll count deterministic: only the
	// immediate first poll happens during the test.
	target := testTarget("billing", time.Minute, stub.url())
	p, err := New(Options{
		Config:    testConfig(state.ModeClassic, 2, target),
		Registry:  reg,
		Events:    rec.callback,
		UserAgent: "amrelay/test",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	s := waitStatus(t, p, "billing", func(s Status) bool { return !s.LastPoll.IsZero() && s.Firing == 1 })
	if !s.Up || s.URLs[0].State != URLUp || s.URLs[0].Error != "" {
		t.Fatalf("first poll urls = %+v, want one up URL without error", s.URLs)
	}
	if s.LastDuration <= 0 {
		t.Fatalf("LastDuration = %s, want the wall time of the poll", s.LastDuration)
	}
	if s.ConsecutiveFailures != 0 || s.LastError != "" || s.Suppressed != 0 {
		t.Fatalf("first poll status = %+v, want a clean successful poll", s)
	}

	if v := sampleValue(t, reg, MetricPollTotal, map[string]string{"target": "billing", "result": ResultSuccess}); v != 1 {
		t.Fatalf("amrelay_poll_total{result=success} = %v, want 1", v)
	}
	if v := sampleValue(t, reg, MetricUp, map[string]string{"target": "billing"}); v != 1 {
		t.Fatalf("amrelay_up = %v, want 1", v)
	}
	if v := sampleValue(t, reg, MetricPollDurationSeconds, map[string]string{"target": "billing"}); v != 1 {
		t.Fatalf("amrelay_poll_duration_seconds_count = %v, want 1", v)
	}
	if n := seriesCount(t, reg, MetricPollTotal); n != 1 {
		t.Fatalf("amrelay_poll_total has %d series, want exactly the success series", n)
	}

	expected := "# HELP " + MetricUp + " 1 when at least one URL of the target answered in the last poll, otherwise 0 (0 before the first poll).\n" +
		"# TYPE " + MetricUp + " gauge\n" +
		`amrelay_up{target="billing"} 1` + "\n"
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expected), MetricUp); err != nil {
		t.Errorf("amrelay_up rendering: %v", err)
	}

	batches := rec.waitBatches(t, 1)
	if len(batches) != 1 || batches[0].target != "billing" {
		t.Fatalf("event batches = %+v, want one batch from billing", batches)
	}
	batch := batches[0].events
	if len(batch) != 1 || batch[0].Status != state.StatusFiring || batch[0].Alert.Key() != "fp-1" {
		t.Fatalf("event batch = %+v, want one firing event for fp-1", batch)
	}
	if ua := stub.userAgent(); ua != "amrelay/test" {
		t.Fatalf("User-Agent = %q, want amrelay/test", ua)
	}

	stop()
	if n := rec.count(); n != 1 {
		t.Fatalf("event batches after stop = %d, want 1 (unchanged alerts emit nothing)", n)
	}
}

// With the stepped clock every poll has a fixed start time: poll n starts at
// baseTime + (2n-1) minutes, whatever the wall-clock pacing of the ticker.
// The scripted stub pins which answer each poll sees, so the poll that
// produced an event is identified by its DetectedAt.
func TestAlertResolvesAfterCountdown(t *testing.T) {
	stub := newStubAM(t)
	stub.setScript(
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}}, // poll 1: the alert appears
		scriptStep{alerts: []alertmanager.Alert{}},                // poll 2: first missing poll
		scriptStep{alerts: []alertmanager.Alert{}},                // poll 3 and on: second missing poll resolves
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
	firing := batches[0].events
	if len(firing) != 1 || firing[0].Status != state.StatusFiring || firing[0].Alert.Key() != "fp-1" {
		t.Fatalf("first batch = %+v, want one firing event for fp-1", firing)
	}
	if !firing[0].DetectedAt.Equal(baseTime.Add(1 * time.Minute)) {
		t.Fatalf("firing DetectedAt = %s, want the poll 1 time %s", firing[0].DetectedAt, baseTime.Add(1*time.Minute))
	}

	// resolve_after 2: exactly two successful polls without the alert pass
	// before the resolved event (poll 3); one missing poll (poll 2) emits
	// nothing.
	resolved := batches[1].events
	if len(resolved) != 1 || resolved[0].Status != state.StatusResolved || resolved[0].Alert.Key() != "fp-1" {
		t.Fatalf("resolved batch = %+v, want one resolved event for fp-1", resolved)
	}
	if !resolved[0].DetectedAt.Equal(baseTime.Add(5 * time.Minute)) {
		t.Fatalf("resolved DetectedAt = %s, want the poll 3 time %s (two missing polls)", resolved[0].DetectedAt, baseTime.Add(5*time.Minute))
	}
	if !resolved[0].Alert.EndsAt.Equal(baseTime.Add(5 * time.Minute)) {
		t.Fatalf("resolved EndsAt = %s, want the poll 3 time %s", resolved[0].Alert.EndsAt, baseTime.Add(5*time.Minute))
	}

	stop()
	if n := rec.count(); n != 2 {
		t.Fatalf("event batches after stop = %d, want 2 (the missing poll between them emits nothing)", n)
	}
}

func TestSingleBatchContainsFiringAndResolved(t *testing.T) {
	stub := newStubAM(t)
	stub.setScript(
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}}, // poll 1: fp-1 appears
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-2")}}, // poll 2 and on: fp-1 gone, fp-2 appears
	)
	rec := &eventRecorder{}
	clock := newStepClock()
	// resolve_after 1: the alert missing from one successful poll is
	// resolved at once, in the same batch as the new alert's firing event.
	target := testTarget("billing", 15*time.Millisecond, stub.url())
	p, err := New(Options{Config: testConfig(state.ModeClassic, 1, target), Events: rec.callback, Now: clock.Now})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	batches := rec.waitBatches(t, 2)
	batch := batches[1].events
	if len(batch) != 2 {
		t.Fatalf("batch = %+v, want one firing and one resolved event in one slice", batch)
	}
	if batch[0].Status != state.StatusFiring || batch[0].Alert.Key() != "fp-2" {
		t.Fatalf("batch[0] = %+v, want the firing event of fp-2 first", batch[0])
	}
	if batch[1].Status != state.StatusResolved || batch[1].Alert.Key() != "fp-1" {
		t.Fatalf("batch[1] = %+v, want the resolved event of fp-1 second", batch[1])
	}
	for _, e := range batch {
		if !e.DetectedAt.Equal(baseTime.Add(3 * time.Minute)) {
			t.Fatalf("event DetectedAt = %s, want the poll 2 time %s (one cycle, one batch)", e.DetectedAt, baseTime.Add(3*time.Minute))
		}
	}

	stop()
	if n := rec.count(); n != 2 {
		t.Fatalf("event batches after stop = %d, want 2", n)
	}
}

func TestSilenceClassificationByMode(t *testing.T) {
	for _, tc := range []struct {
		mode           string
		wantStatus     string
		wantFiring     int
		wantSuppressed int
	}{
		{mode: state.ModeClassic, wantStatus: state.StatusFiring, wantFiring: 1, wantSuppressed: 0},
		{mode: state.ModeFork, wantStatus: state.StatusSuppressed, wantFiring: 0, wantSuppressed: 1},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			stub := newStubAM(t)
			stub.setAlerts(mkAlert("fp-1", "sil-1"))
			rec := &eventRecorder{}
			target := testTarget("billing", time.Minute, stub.url())
			p, err := New(Options{Config: testConfig(tc.mode, 2, target), Events: rec.callback})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			stop := runPoller(t, p)
			defer stop()

			batches := rec.waitBatches(t, 1)
			if len(batches[0].events) != 1 || batches[0].events[0].Status != tc.wantStatus {
				t.Fatalf("batch = %+v, want one %s event", batches[0].events, tc.wantStatus)
			}
			waitStatus(t, p, "billing", func(s Status) bool {
				return s.Firing == tc.wantFiring && s.Suppressed == tc.wantSuppressed
			})
		})
	}
}

func TestHAOneURLDownIsPartial(t *testing.T) {
	healthy := newStubAM(t)
	healthy.setAlerts(mkAlert("fp-1"))
	broken := newStubAM(t)
	broken.setCode(http.StatusInternalServerError)
	target := testTarget("ha", time.Minute, healthy.url(), broken.url())
	reg := prometheus.NewPedanticRegistry()
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, target), Registry: reg})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	s := waitStatus(t, p, "ha", func(s Status) bool {
		return s.Up && s.Firing == 1 && s.URLs[1].State == URLDown
	})
	if s.URLs[0].State != URLUp || s.URLs[0].Error != "" {
		t.Fatalf("healthy url status = %+v, want up without error", s.URLs[0])
	}
	if !strings.Contains(s.URLs[1].Error, "unexpected status 500") {
		t.Fatalf("broken url error = %q, want the response status without body content", s.URLs[1].Error)
	}
	if s.LastError != "" {
		t.Fatalf("LastError = %q, want empty: a partial poll is a successful poll", s.LastError)
	}
	if s.ConsecutiveFailures != 0 {
		t.Fatalf("ConsecutiveFailures = %d, want 0: one URL still answered", s.ConsecutiveFailures)
	}

	if v := sampleValue(t, reg, MetricPollTotal, map[string]string{"target": "ha", "result": ResultPartial}); v != 1 {
		t.Fatalf("amrelay_poll_total{result=partial} = %v, want 1", v)
	}
	if v := sampleValue(t, reg, MetricUp, map[string]string{"target": "ha"}); v != 1 {
		t.Fatalf("amrelay_up = %v, want 1 while one URL answers", v)
	}
}

func TestHAFullOutageKeepsStateAndRecovers(t *testing.T) {
	am1 := newStubAM(t)
	am2 := newStubAM(t)
	am1.setAlerts(mkAlert("fp-1"))
	am2.setAlerts(mkAlert("fp-1"))
	rec := &eventRecorder{}
	logs := &captureHandler{}
	target := testTarget("ha", 30*time.Millisecond, am1.url(), am2.url())
	reg := prometheus.NewPedanticRegistry()
	p, err := New(Options{
		Config:   testConfig(state.ModeClassic, 2, target),
		Registry: reg,
		Events:   rec.callback,
		Logger:   slog.New(logs),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	waitStatus(t, p, "ha", func(s Status) bool { return s.Firing == 1 && s.Up })
	rec.waitBatches(t, 1)

	am1.setCode(http.StatusInternalServerError)
	am2.setCode(http.StatusInternalServerError)

	s := waitStatus(t, p, "ha", func(s Status) bool { return s.ConsecutiveFailures == 1 })
	if s.Up || s.Firing != 1 || s.LastError == "" {
		t.Fatalf("outage status = %+v, want down with the alert state frozen", s)
	}
	for _, u := range s.URLs {
		if u.State != URLDown || u.Error == "" {
			t.Fatalf("url status = %+v, want down with an error text", u)
		}
	}
	// The second consecutive failure grows the counter and logs at Debug.
	waitStatus(t, p, "ha", func(s Status) bool { return s.ConsecutiveFailures >= 2 })
	if n := rec.count(); n != 1 {
		t.Fatalf("event batches during the outage = %d, want 1: no events may be emitted (FR-T3)", n)
	}
	if v := sampleValue(t, reg, MetricUp, map[string]string{"target": "ha"}); v != 0 {
		t.Fatalf("amrelay_up = %v, want 0 during the outage", v)
	}
	if v := sampleValue(t, reg, MetricPollTotal, map[string]string{"target": "ha", "result": ResultError}); v < 2 {
		t.Fatalf("amrelay_poll_total{result=error} = %v, want at least 2", v)
	}

	am1.setCode(0)
	am2.setCode(0)
	s = waitStatus(t, p, "ha", func(s Status) bool { return s.Up && s.ConsecutiveFailures == 0 })
	if s.Firing != 1 {
		t.Fatalf("Firing after recovery = %d, want 1 without spurious events", s.Firing)
	}
	if n := rec.count(); n != 1 {
		t.Fatalf("event batches after recovery = %d, want 1: no false resolved (FR-T3)", n)
	}
	if !logs.has(slog.LevelWarn, "target is down") {
		t.Error(`the first failure must log "target is down" at Warn`)
	}
	if !logs.has(slog.LevelDebug, "target is still down") {
		t.Error(`repeated failures must log "target is still down" at Debug`)
	}
	if !logs.has(slog.LevelInfo, "target is back up") {
		t.Error(`the recovery must log "target is back up" at Info`)
	}
}

func TestFailedPollDoesNotAdvanceCountdown(t *testing.T) {
	stub := newStubAM(t)
	stub.setScript(
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}},                        // poll 1: the alert appears
		scriptStep{alerts: []alertmanager.Alert{}},                                       // poll 2: first missing poll
		scriptStep{code: http.StatusInternalServerError, alerts: []alertmanager.Alert{}}, // poll 3: every URL down
		scriptStep{alerts: []alertmanager.Alert{}},                                       // poll 4 and on: second missing poll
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
	firing := batches[0].events
	if len(firing) != 1 || firing[0].Status != state.StatusFiring || firing[0].Alert.Key() != "fp-1" {
		t.Fatalf("first batch = %+v, want one firing event for fp-1", firing)
	}

	// The failed poll 3 must not reach the tracker: the countdown stays at
	// one missing poll, so the resolution happens at poll 4 (the second
	// successful poll without the alert). An implementation that let failed
	// polls advance the countdown would resolve at poll 3 instead.
	resolved := batches[1].events
	if len(resolved) != 1 || resolved[0].Status != state.StatusResolved || resolved[0].Alert.Key() != "fp-1" {
		t.Fatalf("resolved batch = %+v, want one resolved event for fp-1", resolved)
	}
	if !resolved[0].DetectedAt.Equal(baseTime.Add(7 * time.Minute)) {
		t.Fatalf("resolved DetectedAt = %s, want the poll 4 time %s (the failed poll 3 must not advance the countdown)",
			resolved[0].DetectedAt, baseTime.Add(7*time.Minute))
	}

	stop()
	if n := rec.count(); n != 2 {
		t.Fatalf("event batches after stop = %d, want 2: the failed poll emitted nothing", n)
	}
}

func TestRefreshIntervalResendsState(t *testing.T) {
	stub := newStubAM(t)
	stub.setAlerts(mkAlert("fp-1"))
	rec := &eventRecorder{}
	clock := newStepClock()
	target := testTarget("billing", 15*time.Millisecond, stub.url())
	cfg := testConfig(state.ModeClassic, 2, target)
	cfg.RefreshInterval = config.Duration{Duration: 5 * time.Minute}
	p, err := New(Options{Config: cfg, Events: rec.callback, Now: clock.Now})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	// Poll 1 anchors the refresh clock; polls 2 and 3 (2 and 4 minutes
	// later) stay below the 5 minute interval and must not re-send; poll 4
	// (6 minutes) re-sends the unchanged alert.
	batches := rec.waitBatches(t, 2)
	if len(batches[0].events) != 1 || batches[0].events[0].Status != state.StatusFiring {
		t.Fatalf("first batch = %+v, want the initial firing event", batches[0].events)
	}
	if len(batches[1].events) != 1 || batches[1].events[0].Status != state.StatusFiring {
		t.Fatalf("refresh batch = %+v, want the re-sent firing event", batches[1].events)
	}
}

func TestNoRefreshByDefault(t *testing.T) {
	stub := newStubAM(t)
	stub.setAlerts(mkAlert("fp-1"))
	rec := &eventRecorder{}
	target := testTarget("billing", 15*time.Millisecond, stub.url())
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, target), Events: rec.callback})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	waitRequests(t, stub, 5)
	if n := rec.count(); n != 1 {
		t.Fatalf("event batches after 5 polls = %d, want 1: unchanged alerts must not be re-sent without refresh_interval", n)
	}
}

func TestStatusesSortedAndDeepCopied(t *testing.T) {
	zulu := newStubAM(t)
	zulu.setAlerts(mkAlert("fp-z"))
	alpha := newStubAM(t)
	alpha.setAlerts(mkAlert("fp-a"))
	cfg := testConfig(state.ModeClassic, 2,
		testTarget("zulu", 15*time.Millisecond, zulu.url()),
		testTarget("alpha", 15*time.Millisecond, alpha.url()),
	)
	p, err := New(Options{Config: cfg})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	waitStatus(t, p, "alpha", func(s Status) bool { return !s.LastPoll.IsZero() })
	waitStatus(t, p, "zulu", func(s Status) bool { return !s.LastPoll.IsZero() })

	sts := p.Statuses()
	if len(sts) != 2 || sts[0].Target != "alpha" || sts[1].Target != "zulu" {
		t.Fatalf("Statuses = [%s, %s], want sorted by target name", sts[0].Target, sts[1].Target)
	}

	// Mutating the returned values must not touch the published snapshots.
	sts[0].Target = "mutated"
	sts[0].URLs[0].State = URLDown
	sts[0].URLs = append(sts[0].URLs, URLStatus{URL: "http://injected.example:9093", State: URLUp})

	again := p.Statuses()
	if again[0].Target != "alpha" {
		t.Fatalf("Target after mutation = %q, want alpha", again[0].Target)
	}
	if len(again[0].URLs) != 1 || again[0].URLs[0].State != URLUp {
		t.Fatalf("URLs after mutation = %+v, want the untouched single up URL", again[0].URLs)
	}
}

func TestTargetsAreIndependent(t *testing.T) {
	arrived := make(chan struct{}, 1)
	hang := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case arrived <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-time.After(6 * time.Second):
		}
	}))
	t.Cleanup(hang.Close)

	fast := newStubAM(t)
	fast.setAlerts(mkAlert("fp-1"))
	slow := testTarget("slow", 15*time.Millisecond, hang.URL)
	slow.Timeout = config.Duration{Duration: 300 * time.Millisecond}
	cfg := testConfig(state.ModeClassic, 2,
		slow,
		testTarget("fast", 15*time.Millisecond, fast.url()),
	)
	p, err := New(Options{Config: cfg})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("the poller never reached the hanging URL")
	}

	// The fast target keeps polling while the slow target hangs.
	waitStatus(t, p, "fast", func(s Status) bool { return s.Firing == 1 })
	if s := findStatus(t, p, "slow"); !s.LastPoll.IsZero() {
		t.Fatalf("slow target LastPoll = %s, want zero while the first poll hangs", s.LastPoll)
	}

	// The slow target finishes its first poll at the timeout without
	// disturbing the fast one.
	waitStatus(t, p, "slow", func(s Status) bool { return !s.LastPoll.IsZero() && s.ConsecutiveFailures == 1 })
	if s := findStatus(t, p, "slow"); s.URLs[0].State != URLDown || s.URLs[0].Error == "" {
		t.Fatalf("slow url status = %+v, want down with an error text", s.URLs[0])
	}
	waitStatus(t, p, "fast", func(s Status) bool { return s.Firing == 1 })
}

func TestRunStopsPromptlyWithHangingURL(t *testing.T) {
	arrived := make(chan struct{}, 1)
	hang := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case arrived <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second):
		}
	}))
	t.Cleanup(hang.Close)

	target := testTarget("hung", time.Minute, hang.URL)
	target.Timeout = config.Duration{Duration: 5 * time.Second}
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, target)})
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
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("the poller never reached the hanging URL")
	}

	start := time.Now()
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return within 3s of cancellation while a request was in flight")
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("Run took %s to return, want promptly", elapsed)
	}

	// No poller goroutine may survive Run. A worker that just returned is
	// still finishing its exit for a few microseconds while Run has already
	// unblocked, so retry until the stacks are clean or the deadline passes.
	hang.Close()
	deadline := time.Now().Add(2 * time.Second)
	for {
		buf := make([]byte, 1<<20)
		buf = buf[:runtime.Stack(buf, true)]
		if !strings.Contains(string(buf), "poller.(*targetWorker)") &&
			!strings.Contains(string(buf), "poller.(*Poller).Run") {
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("poller goroutines survived Run:\n%s", buf)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestURLSlowerThanTimeoutFails(t *testing.T) {
	// The ceilings are deliberately wide (the answer comes seconds after the
	// timeout expires): under full-suite load a slow machine must not be
	// able to deliver the response before the client timer is serviced,
	// while a genuinely hung URL (never answering) still fails the poll.
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(slow.Close)

	reg := prometheus.NewPedanticRegistry()
	target := testTarget("slow", 15*time.Millisecond, slow.URL)
	target.Timeout = config.Duration{Duration: 500 * time.Millisecond}
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, target), Registry: reg})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	s := waitStatus(t, p, "slow", func(s Status) bool { return s.ConsecutiveFailures >= 1 })
	if s.Up || s.URLs[0].State != URLDown || s.URLs[0].Error == "" {
		t.Fatalf("status = %+v, want the slow URL reported down", s)
	}
	if v := sampleValue(t, reg, MetricPollTotal, map[string]string{"target": "slow", "result": ResultError}); v < 1 {
		t.Fatalf("amrelay_poll_total{result=error} = %v, want at least 1", v)
	}
	if v := sampleValue(t, reg, MetricUp, map[string]string{"target": "slow"}); v != 0 {
		t.Fatalf("amrelay_up = %v, want 0", v)
	}
}

func TestMetricsRegistrationConflict(t *testing.T) {
	stub := newStubAM(t)
	cfg := testConfig(state.ModeClassic, 2, testTarget("t1", time.Minute, stub.url()))

	reg := prometheus.NewPedanticRegistry()
	if _, err := New(Options{Config: cfg, Registry: reg}); err != nil {
		t.Fatalf("first New: %v", err)
	}
	_, err := New(Options{Config: cfg, Registry: reg})
	if err == nil || !strings.Contains(err.Error(), "cannot register metrics") {
		t.Fatalf("second New on the same registry: error = %v, want a registration error", err)
	}
}

func TestMetricsRegistrationCleanup(t *testing.T) {
	stub := newStubAM(t)
	cfg := testConfig(state.ModeClassic, 2, testTarget("t1", time.Minute, stub.url()))

	reg := prometheus.NewPedanticRegistry()
	// A foreign collector already owns amrelay_up: the poller registers
	// amrelay_poll_total and amrelay_poll_duration_seconds first and must
	// remove them again when the last registration fails.
	foreign := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: MetricUp}, []string{"target"})
	reg.MustRegister(foreign)

	if _, err := New(Options{Config: cfg, Registry: reg}); err == nil {
		t.Fatal("New must fail when amrelay_up is already registered")
	}
	for _, name := range []string{MetricPollTotal, MetricPollDurationSeconds} {
		for _, mf := range gatherFamilies(t, reg) {
			if mf.GetName() == name {
				t.Fatalf("metric %s survived the failed registration", name)
			}
		}
	}
}

func TestCtxCancelledBeforeRunDoesNotPoll(t *testing.T) {
	stub := newStubAM(t)
	target := testTarget("t1", 15*time.Millisecond, stub.url())
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, target)})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan struct{})
	go func() {
		p.Run(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return for an already cancelled context")
	}
	if n := stub.requests(); n != 0 {
		t.Fatalf("stub served %d requests, want 0: a cancelled context must not poll", n)
	}
	if s := findStatus(t, p, "t1"); !s.LastPoll.IsZero() {
		t.Fatalf("LastPoll = %s, want zero without any poll", s.LastPoll)
	}
}

// TestCancelDuringInFlightPollRecordsNothing pins the shutdown semantics of
// a poll: when the run context is cancelled while a poll is in flight, that
// poll is shutdown work, not an outage. Nothing may be recorded - no error
// poll metric, no amrelay_up change, no down snapshot, no "target is down"
// warning - and the snapshot keeps the values of the last completed poll.
func TestCancelDuringInFlightPollRecordsNothing(t *testing.T) {
	var requests atomic.Int64
	blocked := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			// The first poll completes normally, so the snapshot and the
			// metrics hold the values of a completed poll.
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[]`))
			return
		}
		// Every later poll blocks until the poller goes away.
		select {
		case blocked <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	t.Cleanup(srv.Close)

	reg := prometheus.NewPedanticRegistry()
	logs := &captureHandler{}
	target := testTarget("billing", 20*time.Millisecond, srv.URL)
	target.Timeout = config.Duration{Duration: 5 * time.Second}
	p, err := New(Options{
		Config:   testConfig(state.ModeClassic, 2, target),
		Registry: reg,
		Logger:   slog.New(logs),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		p.Run(ctx)
		close(done)
	}()

	// The first poll completes and records a success.
	waitStatus(t, p, "billing", func(s Status) bool { return s.Up })

	// The next poll is in flight and blocked on the server.
	select {
	case <-blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the second poll never reached the server")
	}

	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return within 3s of cancellation while a poll was in flight")
	}

	if hasSeries(t, reg, MetricPollTotal, map[string]string{"target": "billing", "result": ResultError}) {
		t.Fatalf("amrelay_poll_total{result=%s} exists: the poll cancelled by shutdown must not be recorded as an error", ResultError)
	}
	if v := sampleValue(t, reg, MetricPollTotal, map[string]string{"target": "billing", "result": ResultSuccess}); v != 1 {
		t.Fatalf("amrelay_poll_total{result=%s} = %v, want 1 (only the completed first poll)", ResultSuccess, v)
	}
	if v := sampleValue(t, reg, MetricUp, map[string]string{"target": "billing"}); v != 1 {
		t.Fatalf("amrelay_up = %v, want 1: the value of the last completed poll", v)
	}
	s := findStatus(t, p, "billing")
	if !s.Up || s.LastError != "" || s.ConsecutiveFailures != 0 {
		t.Fatalf("status = %+v, want the values of the last completed poll (up, no error, no failures)", s)
	}
	if logs.has(slog.LevelWarn, "target is down") {
		t.Fatal("the poll cancelled by shutdown was logged as an outage")
	}
}
