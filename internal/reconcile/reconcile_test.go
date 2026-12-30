// Tests for the reconciliation step (FR-R1, FR-R2): gating, the comparison
// against the tracked set, the false-resolved guard, batching, the status
// snapshot and the secret-free guarantee. Keep is emulated with httptest
// servers through the real keep client; no real network is touched.
package reconcile

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/keep"
	"github.com/BigKAA/amrelay/internal/state"
)

// testAPIKey is the fake secret the client is built with; the sweeps assert
// it never appears in statuses or logs.
const testAPIKey = "reconcile-fake-api-key-4411" //nolint:gosec // fake test value

// attemptTime is the fixed instant the test clock starts at.
var attemptTime = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

// fakeQuery is the request body the keep client sends.
type fakeQuery struct {
	CEL    string `json:"cel"`
	Limit  int    `json:"limit"`
	Offset int    `json:"offset"`
}

// fakeKeep is a fake POST /alerts/query endpoint that records its requests.
type fakeKeep struct {
	srv      *httptest.Server
	mu       sync.Mutex
	requests int
	lastReq  fakeQuery
	release  chan struct{} // when set, the first request blocks until closed
}

// newFakeKeep serves query answers produced by answer (status, body) for
// request n (1-based) and the parsed request.
func newFakeKeep(t *testing.T, answer func(n int, req fakeQuery) (int, string)) *fakeKeep {
	t.Helper()
	f := &fakeKeep{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req fakeQuery
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		f.requests++
		n := f.requests
		f.lastReq = req
		release := f.release
		f.mu.Unlock()
		if release != nil {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		status, body := answer(n, req)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeKeep) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests
}

func (f *fakeKeep) last() fakeQuery {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastReq
}

// blockFirst makes the next request block until release is closed.
func (f *fakeKeep) blockFirst() {
	f.mu.Lock()
	f.release = make(chan struct{})
	f.mu.Unlock()
}

func (f *fakeKeep) unblock() {
	f.mu.Lock()
	if f.release != nil {
		close(f.release)
		f.release = nil
	}
	f.mu.Unlock()
}

// fakePage renders one query answer carrying the given fingerprints. The
// limit is fixed at 1000, the page size ActiveAlerts requests.
func fakePage(count, offset int, fps []string) string {
	var b strings.Builder
	fmt.Fprintf(&b, `{"limit":1000,"offset":%d,"count":%d,"results":[`, offset, count)
	for i, fp := range fps {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, `{"fingerprint":%q,"status":"firing","labels":{"alertname":"Orphan"},`+
			`"annotations":{},"startsAt":"2026-01-01T11:00:00Z","endsAt":null}`, fp)
	}
	b.WriteString(`]}`)
	return b.String()
}

// fingerprintRange builds "fp-0000" .. "fp-%0<n>d-1" zero-padded, so the
// lexicographic order matches the numeric one.
func fingerprintRange(from, to int) []string {
	fps := make([]string, 0, to-from)
	for i := from; i < to; i++ {
		fps = append(fps, fmt.Sprintf("fp-%04d", i))
	}
	return fps
}

// newKeepClientFor builds a keep client for the fake server URL.
func newKeepClientFor(t *testing.T, url string) *keep.Client {
	t.Helper()
	c, err := keep.New(keep.Options{URL: url, APIKey: testAPIKey, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("keep.New: %v", err)
	}
	return c
}

// testClock is a mutable clock for gating tests.
type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func newTestClock() *testClock { return &testClock{t: attemptTime} }

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) Add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// trackedSpy wraps a tracked set and counts how often it was requested.
type trackedSpy struct {
	set   map[string]struct{}
	mu    sync.Mutex
	calls int
}

func newTrackedSpy(fps ...string) *trackedSpy {
	set := make(map[string]struct{}, len(fps))
	for _, fp := range fps {
		set[fp] = struct{}{}
	}
	return &trackedSpy{set: set}
}

func (s *trackedSpy) tracked() map[string]struct{} {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	out := make(map[string]struct{}, len(s.set))
	for k := range s.set {
		out[k] = struct{}{}
	}
	return out
}

func (s *trackedSpy) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// emitRecorder collects the emitted batches.
type emitRecorder struct {
	mu      sync.Mutex
	batches [][]state.Event
}

func (r *emitRecorder) emit(batch []state.Event) {
	events := make([]state.Event, len(batch))
	copy(events, batch)
	r.mu.Lock()
	r.batches = append(r.batches, events)
	r.mu.Unlock()
}

func (r *emitRecorder) all() [][]state.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]state.Event(nil), r.batches...)
}

func (r *emitRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.batches)
}

// mkTarget builds a configured target with an optional provider id.
func mkTarget(name, providerID string) config.Target {
	return config.Target{
		Name:     name,
		Password: "target-fake-password-7788", //nolint:gosec // fake test value
		Keep:     config.TargetKeep{ProviderID: providerID},
	}
}

// mkCfg builds a configuration the way Load + Validate + applyDefaults leave
// it for the reconcile section.
func mkCfg(interval time.Duration, enabled bool, targets ...config.Target) *config.Config {
	return &config.Config{
		Keep: config.Keep{
			ReconcileEnabled:  &enabled,
			ReconcileInterval: config.Duration{Duration: interval},
		},
		Targets: targets,
	}
}

// newReconciler builds a reconciler over the fake keep and fails the test on
// construction errors.
func newReconciler(t *testing.T, cfg *config.Config, client *keep.Client, reg prometheus.Registerer, logger *slog.Logger, now func() time.Time) *Reconciler {
	t.Helper()
	r, err := New(Options{Config: cfg, Client: client, Registry: reg, Logger: logger, Now: now})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return r
}

// metricValue returns the value of one amrelay_reconcile_total series.
func metricValue(t *testing.T, reg *prometheus.Registry, target, result string) float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != MetricReconcileTotal {
			continue
		}
		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, lp := range m.GetLabel() {
				labels[lp.GetName()] = lp.GetValue()
			}
			if labels["target"] == target && labels["result"] == result {
				return m.GetCounter().GetValue()
			}
		}
	}
	t.Fatalf("metric %s{target=%q,result=%q} not found", MetricReconcileTotal, target, result)
	return 0
}

// findStatus returns the status snapshot of one target.
func findStatus(t *testing.T, r *Reconciler, name string) Status {
	t.Helper()
	for _, s := range r.Statuses() {
		if s.Target == name {
			return s
		}
	}
	t.Fatalf("target %q not found in %+v", name, r.Statuses())
	return Status{}
}

// TestNewRejectsInvalidOptions walks the constructor errors.
func TestNewRejectsInvalidOptions(t *testing.T) {
	t.Parallel()

	good := mkTarget("t1", "prov-1")

	if _, err := New(Options{}); err == nil || !strings.Contains(err.Error(), "config is required") {
		t.Fatalf("New without config: error = %v, want a config-required error", err)
	}

	cfg := mkCfg(0, true, good)
	if _, err := New(Options{Config: cfg}); err == nil || !strings.Contains(err.Error(), "keep.reconcile_interval must be positive") {
		t.Fatalf("New with a zero interval: error = %v, want an interval error", err)
	}

	// An enabled target needs a client.
	cfg = mkCfg(10*time.Minute, true, good)
	if _, err := New(Options{Config: cfg}); err == nil || !strings.Contains(err.Error(), "keep client is required") {
		t.Fatalf("New without a client for an enabled target: error = %v, want a client error", err)
	}

	// Disabled targets need no client.
	cfg = mkCfg(10*time.Minute, false, good)
	r, err := New(Options{Config: cfg})
	if err != nil {
		t.Fatalf("New without a client for a disabled target: %v", err)
	}
	if s := findStatus(t, r, "t1"); s.Enabled || s.DisabledReason != DisabledReasonSwitchOff {
		t.Fatalf("status = %+v, want a target disabled by the global switch", s)
	}
}

// TestMetricsRegistrationConflict pins the duplicate registration error.
func TestMetricsRegistrationConflict(t *testing.T) {
	t.Parallel()
	cfg := mkCfg(10*time.Minute, true, mkTarget("t1", "prov-1"))
	reg := prometheus.NewPedanticRegistry()
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) { return http.StatusOK, fakePage(0, 0, nil) })
	client := newKeepClientFor(t, fake.srv.URL)

	if _, err := New(Options{Config: cfg, Client: client, Registry: reg}); err != nil {
		t.Fatalf("first New: %v", err)
	}
	if _, err := New(Options{Config: cfg, Client: client, Registry: reg}); err == nil ||
		!strings.Contains(err.Error(), "cannot register metrics") {
		t.Fatalf("second New on the same registry: error = %v, want a registration error", err)
	}
}

// TestEmptyKeepProducesNoEvents pins the plan criterion: an empty Keep gives
// no events and a plain ok result.
func TestEmptyKeepProducesNoEvents(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) { return http.StatusOK, fakePage(0, 0, nil) })
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), prometheus.NewPedanticRegistry(), nil, nil)

	emit := &emitRecorder{}
	tracked := newTrackedSpy("fp-1")
	r.AfterPoll(context.Background(), "billing", tracked.tracked, emit.emit)

	if n := emit.count(); n != 0 {
		t.Fatalf("emitted %d batches, want none", n)
	}
	s := findStatus(t, r, "billing")
	if s.Result != ResultOK || s.KeepAlerts != 0 || s.Matched != 0 || s.Resolved != 0 || s.Reason != "" {
		t.Fatalf("status = %+v, want ok with empty counts", s)
	}
	if s.LastAttempt.IsZero() {
		t.Fatal("LastAttempt not recorded")
	}
}

// TestOrphansResolveInSortedBatches resolves a large orphan set and pins the
// batch bound, the order and the event shape.
func TestOrphansResolveInSortedBatches(t *testing.T) {
	t.Parallel()
	const total = 1200
	fake := newFakeKeep(t, func(_ int, req fakeQuery) (int, string) {
		switch req.Offset {
		case 0:
			return http.StatusOK, fakePage(total, 0, fingerprintRange(0, 1000))
		default:
			return http.StatusOK, fakePage(total, 1000, fingerprintRange(1000, total))
		}
	})
	clock := newTestClock()
	reg := prometheus.NewPedanticRegistry()
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), reg, nil, clock.Now)

	emit := &emitRecorder{}
	r.AfterPoll(context.Background(), "billing", newTrackedSpy().tracked, emit.emit)

	batches := emit.all()
	if len(batches) != 3 {
		t.Fatalf("%d batches, want 3 (500 + 500 + 200)", len(batches))
	}
	sizes := []int{500, 500, 200}
	resolved := make([]string, 0, total)
	for i, batch := range batches {
		if len(batch) != sizes[i] {
			t.Fatalf("batch %d carries %d events, want %d", i, len(batch), sizes[i])
		}
		for j, e := range batch {
			if e.Status != state.StatusResolved {
				t.Errorf("event %d of batch %d has status %q", j, i, e.Status)
			}
			if !e.DetectedAt.Equal(attemptTime) {
				t.Errorf("event %d of batch %d detected at %s, want %s", j, i, e.DetectedAt, attemptTime)
			}
			if !e.Alert.EndsAt.Equal(attemptTime) {
				t.Errorf("event %d of batch %d ends at %s, want the detection time %s", j, i, e.Alert.EndsAt, attemptTime)
			}
			if e.Alert.Labels["alertname"] != "Orphan" {
				t.Errorf("event %d of batch %d carries labels %v", j, i, e.Alert.Labels)
			}
			if !e.Alert.StartsAt.Equal(time.Date(2026, 1, 1, 11, 0, 0, 0, time.UTC)) {
				t.Errorf("event %d of batch %d starts at %s, want the stored startsAt", j, i, e.Alert.StartsAt)
			}
			if e.Alert.SourceLabels != nil || e.Alert.SourceFingerprint != "" {
				t.Errorf("event %d of batch %d carries source fields %v/%q, want none (classic style)", j, i, e.Alert.SourceLabels, e.Alert.SourceFingerprint)
			}
			resolved = append(resolved, e.Alert.Fingerprint)
		}
	}
	if len(resolved) != total {
		t.Fatalf("%d resolved events, want %d", len(resolved), total)
	}
	want := fingerprintRange(0, total)
	for i := range want {
		if resolved[i] != want[i] {
			t.Fatalf("resolved[%d] = %q, want %q (the orphans must be sorted)", i, resolved[i], want[i])
		}
	}

	s := findStatus(t, r, "billing")
	if s.Result != ResultOK || s.KeepAlerts != total || s.Matched != 0 || s.Resolved != total {
		t.Fatalf("status = %+v, want ok with %d keep alerts, 0 matched, %d resolved", s, total, total)
	}
	if !strings.Contains(s.Reason, "") || s.Reason != "" {
		t.Errorf("Reason = %q, want empty for ok", s.Reason)
	}

	if v := metricValue(t, reg, "billing", ResultOK); v != 1 {
		t.Errorf("metric ok = %v, want 1", v)
	}
}

// TestCountdownEntryIsNotOrphan pins that an alert still in the missing
// countdown matches the Keep set and is never resolved by the step.
func TestCountdownEntryIsNotOrphan(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(_ int, req fakeQuery) (int, string) {
		if req.Offset != 0 {
			t.Errorf("unexpected second page request: %+v", req)
		}
		return http.StatusOK, fakePage(2, 0, []string{"fp-a", "fp-b"})
	})
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), prometheus.NewPedanticRegistry(), nil, nil)

	emit := &emitRecorder{}
	r.AfterPoll(context.Background(), "billing", newTrackedSpy("fp-a", "fp-b").tracked, emit.emit)

	if n := emit.count(); n != 0 {
		t.Fatalf("emitted %d batches, want none: a countdown entry is not an orphan", n)
	}
	s := findStatus(t, r, "billing")
	if s.Result != ResultOK || s.KeepAlerts != 2 || s.Matched != 2 || s.Resolved != 0 {
		t.Fatalf("status = %+v, want ok with both alerts matched", s)
	}
}

// TestPartialMatchResolvesOnlyOrphans checks a mixed set: present and
// countdown entries match, only the unknown fingerprint is resolved.
func TestPartialMatchResolvesOnlyOrphans(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) {
		return http.StatusOK, fakePage(2, 0, []string{"fp-a", "fp-orphan"})
	})
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), prometheus.NewPedanticRegistry(), nil, nil)

	emit := &emitRecorder{}
	r.AfterPoll(context.Background(), "billing", newTrackedSpy("fp-a").tracked, emit.emit)

	batches := emit.all()
	if len(batches) != 1 || len(batches[0]) != 1 {
		t.Fatalf("batches = %+v, want one batch with one event", batches)
	}
	if batches[0][0].Alert.Fingerprint != "fp-orphan" {
		t.Fatalf("resolved fingerprint = %q, want fp-orphan (verbatim)", batches[0][0].Alert.Fingerprint)
	}
	s := findStatus(t, r, "billing")
	if s.Result != ResultOK || s.KeepAlerts != 2 || s.Matched != 1 || s.Resolved != 1 {
		t.Fatalf("status = %+v, want ok with 2 keep alerts, 1 matched, 1 resolved", s)
	}
}

// TestCustomDedupGuardSkips pins the FR-R2 guard: a Keep set that does not
// overlap the tracked set at all is skipped with a warning and no events.
func TestCustomDedupGuardSkips(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) {
		return http.StatusOK, fakePage(1, 0, []string{"fp-renamed-1"})
	})
	logs := &captureHandler{}
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), prometheus.NewPedanticRegistry(), slog.New(logs), nil)

	emit := &emitRecorder{}
	r.AfterPoll(context.Background(), "billing", newTrackedSpy("fp-a", "fp-b").tracked, emit.emit)

	if n := emit.count(); n != 0 {
		t.Fatalf("emitted %d batches, want none: the guard must back off", n)
	}
	s := findStatus(t, r, "billing")
	if s.Result != ResultSkipped || s.Resolved != 0 {
		t.Fatalf("status = %+v, want skipped with no resolutions", s)
	}
	if !strings.Contains(s.Reason, "1 active keep alerts") || !strings.Contains(s.Reason, "2 tracked fingerprints") {
		t.Errorf("Reason = %q, want it to name both counts", s.Reason)
	}
	if !logs.has(slog.LevelWarn, "reconciliation skipped; no keep alert matches the tracked fingerprints") {
		t.Error("the guard must log a warning")
	}
}

// TestIntervalGating pins that a step that is not due performs no I/O and
// does not touch the tracked set.
func TestIntervalGating(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) { return http.StatusOK, fakePage(0, 0, nil) })
	clock := newTestClock()
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), prometheus.NewPedanticRegistry(), nil, clock.Now)

	emit := &emitRecorder{}
	tracked := newTrackedSpy()

	// First successful poll after start: the step runs at once.
	r.AfterPoll(context.Background(), "billing", tracked.tracked, emit.emit)
	if n := fake.count(); n != 1 {
		t.Fatalf("requests = %d, want 1 (first attempt runs immediately)", n)
	}

	// A minute later the interval is far from reached: no request, and the
	// tracked set must not even be consulted.
	clock.Add(time.Minute)
	r.AfterPoll(context.Background(), "billing", tracked.tracked, emit.emit)
	if n := fake.count(); n != 1 {
		t.Fatalf("requests after the not-due poll = %d, want still 1", n)
	}
	if c := tracked.count(); c != 1 {
		t.Fatalf("tracked consulted %d times, want 1 (the not-due path must not touch it)", c)
	}

	// Past the interval the step runs again.
	clock.Add(9 * time.Minute)
	r.AfterPoll(context.Background(), "billing", tracked.tracked, emit.emit)
	if n := fake.count(); n != 2 {
		t.Fatalf("requests after the interval = %d, want 2", n)
	}
}

// TestErrorRetriesAfterOneMinute pins the retry delay of a failed attempt.
func TestErrorRetriesAfterOneMinute(t *testing.T) {
	t.Parallel()
	code := 0
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) { return code, "internal error body" })
	clock := newTestClock()
	logs := &captureHandler{}
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), prometheus.NewPedanticRegistry(), slog.New(logs), clock.Now)

	emit := &emitRecorder{}
	tracked := newTrackedSpy("fp-1")

	code = http.StatusInternalServerError
	r.AfterPoll(context.Background(), "billing", tracked.tracked, emit.emit)
	if n := emit.count(); n != 0 {
		t.Fatalf("emitted %d batches on a failed attempt, want none", n)
	}
	s := findStatus(t, r, "billing")
	if s.Result != ResultError || s.Reason != "keep: unexpected status 500" {
		t.Fatalf("status = %+v, want an error with the sanitized reason", s)
	}
	if !logs.has(slog.LevelWarn, "reconciliation failed") {
		t.Error("a failed attempt must log a warning")
	}

	// Half a minute later: the retry delay is not reached and the interval
	// is far away.
	clock.Add(30 * time.Second)
	r.AfterPoll(context.Background(), "billing", tracked.tracked, emit.emit)
	if n := fake.count(); n != 1 {
		t.Fatalf("requests before the retry delay = %d, want still 1", n)
	}

	// After a full minute the step retries.
	clock.Add(30 * time.Second)
	r.AfterPoll(context.Background(), "billing", tracked.tracked, emit.emit)
	if n := fake.count(); n != 2 {
		t.Fatalf("requests after the retry delay = %d, want 2", n)
	}
}

// TestTriggerRunsTheNextPoll pins the ownership hook: a triggered target
// reconciles on its next successful poll, before the interval; the trigger
// is consumed and an unknown target is a no-op.
func TestTriggerRunsTheNextPoll(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) { return http.StatusOK, fakePage(0, 0, nil) })
	clock := newTestClock()
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), prometheus.NewPedanticRegistry(), nil, clock.Now)

	emit := &emitRecorder{}
	tracked := newTrackedSpy()

	// First attempt at t0.
	r.AfterPoll(context.Background(), "billing", tracked.tracked, emit.emit)

	// One second later nothing is due.
	clock.Add(time.Second)
	r.AfterPoll(context.Background(), "billing", tracked.tracked, emit.emit)
	if n := fake.count(); n != 1 {
		t.Fatalf("requests = %d, want 1 before the trigger", n)
	}

	// Trigger on an unknown target must be a harmless no-op.
	r.Trigger("no-such-target")

	// The trigger makes the next poll run the step immediately.
	r.Trigger("billing")
	r.AfterPoll(context.Background(), "billing", tracked.tracked, emit.emit)
	if n := fake.count(); n != 2 {
		t.Fatalf("requests after the trigger = %d, want 2", n)
	}
	if got := fake.last(); got.Limit != 1000 || got.Offset != 0 {
		t.Errorf("last request paging = %d/%d, want 1000/0", got.Limit, got.Offset)
	}

	// The trigger is consumed: another poll right away stays idle.
	r.AfterPoll(context.Background(), "billing", tracked.tracked, emit.emit)
	if n := fake.count(); n != 2 {
		t.Fatalf("requests after the consumed trigger = %d, want still 2", n)
	}
}

// TestTriggerBeforeFirstPollRunsOnce pins the pre-first-poll trigger: a
// Trigger that arrives before the first successful poll is consumed by the
// first attempt (which runs anyway), so the next poll does not fire a second
// back-to-back run.
func TestTriggerBeforeFirstPollRunsOnce(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) { return http.StatusOK, fakePage(0, 0, nil) })
	clock := newTestClock()
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), prometheus.NewPedanticRegistry(), nil, clock.Now)

	emit := &emitRecorder{}
	tracked := newTrackedSpy()

	// The trigger lands before the first poll (the ownership hook of the
	// coordination phase: a replica that just acquired a target).
	r.Trigger("billing")
	r.AfterPoll(context.Background(), "billing", tracked.tracked, emit.emit)
	if n := fake.count(); n != 1 {
		t.Fatalf("requests at the first poll = %d, want 1", n)
	}

	// The very next poll must stay idle: the first attempt consumed the
	// trigger and the interval is far from over.
	r.AfterPoll(context.Background(), "billing", tracked.tracked, emit.emit)
	if n := fake.count(); n != 1 {
		t.Fatalf("requests after the consumed pre-first-poll trigger = %d, want still 1", n)
	}
}

// TestDisabledTargetsMakeNoRequests pins FR-R3: a target without
// keep.provider_id and the global switch both disable the step completely.
func TestDisabledTargetsMakeNoRequests(t *testing.T) {
	t.Parallel()

	t.Run("no provider id", func(t *testing.T) {
		t.Parallel()
		fake := newFakeKeep(t, func(int, fakeQuery) (int, string) { return http.StatusOK, fakePage(0, 0, nil) })
		// A disabled target needs no client: nil is accepted.
		r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "")), nil,
			prometheus.NewPedanticRegistry(), nil, nil)

		emit := &emitRecorder{}
		r.AfterPoll(context.Background(), "billing", newTrackedSpy("fp-1").tracked, emit.emit)
		if n := fake.count(); n != 0 {
			t.Fatalf("requests = %d, want 0 for a disabled target", n)
		}
		s := findStatus(t, r, "billing")
		if s.Enabled || s.DisabledReason != DisabledReasonNoProvider {
			t.Fatalf("status = %+v, want disabled with %q", s, DisabledReasonNoProvider)
		}
	})

	t.Run("global switch off", func(t *testing.T) {
		t.Parallel()
		fake := newFakeKeep(t, func(int, fakeQuery) (int, string) { return http.StatusOK, fakePage(0, 0, nil) })
		r := newReconciler(t, mkCfg(10*time.Minute, false, mkTarget("billing", "prov-1")), nil,
			prometheus.NewPedanticRegistry(), nil, nil)

		emit := &emitRecorder{}
		r.AfterPoll(context.Background(), "billing", newTrackedSpy("fp-1").tracked, emit.emit)
		if n := fake.count(); n != 0 {
			t.Fatalf("requests = %d, want 0 while reconciliation is disabled", n)
		}
		s := findStatus(t, r, "billing")
		if s.Enabled || s.DisabledReason != DisabledReasonSwitchOff {
			t.Fatalf("status = %+v, want disabled with %q", s, DisabledReasonSwitchOff)
		}
		// Trigger on a disabled target is a no-op as well.
		r.Trigger("billing")
		r.AfterPoll(context.Background(), "billing", newTrackedSpy("fp-1").tracked, emit.emit)
		if n := fake.count(); n != 0 {
			t.Fatalf("requests after a trigger on a disabled target = %d, want 0", n)
		}
	})

	t.Run("unknown target", func(t *testing.T) {
		t.Parallel()
		r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
			newKeepClientFor(t, "http://keep.example:8080"), prometheus.NewPedanticRegistry(), nil, nil)
		emit := &emitRecorder{}
		r.AfterPoll(context.Background(), "no-such-target", newTrackedSpy().tracked, emit.emit)
		if n := emit.count(); n != 0 {
			t.Fatalf("emitted %d batches for an unknown target, want none", n)
		}
	})
}

// TestShutdownMidQueryRecordsNothing pins the shutdown semantics: when the
// run context ends while the query is in flight, the attempt is recorded
// nowhere and the next poll still counts as the first attempt.
func TestShutdownMidQueryRecordsNothing(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) { return http.StatusOK, fakePage(0, 0, nil) })
	logs := &captureHandler{}
	reg := prometheus.NewPedanticRegistry()
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), reg, slog.New(logs), nil)

	fake.blockFirst()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	emit := &emitRecorder{}
	go func() {
		defer close(done)
		r.AfterPoll(ctx, "billing", newTrackedSpy("fp-1").tracked, emit.emit)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for fake.count() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	fake.unblock()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("AfterPoll did not return after the cancellation")
	}

	if n := emit.count(); n != 0 {
		t.Fatalf("emitted %d batches, want none", n)
	}
	s := findStatus(t, r, "billing")
	if !s.LastAttempt.IsZero() || s.Result != "" || s.KeepAlerts != 0 {
		t.Fatalf("status = %+v, want the untouched pre-first-attempt state", s)
	}
	if v := metricValue(t, reg, "billing", ResultError); v != 0 {
		t.Errorf("metric error = %v, want 0: a shutdown must not be recorded as an error", v)
	}
	if !logs.has(slog.LevelDebug, "reconciliation aborted by shutdown") {
		t.Error("the abort must be logged at Debug")
	}

	// The next poll still counts as the first attempt and runs.
	r.AfterPoll(context.Background(), "billing", newTrackedSpy("fp-1").tracked, emit.emit)
	if n := fake.count(); n != 2 {
		t.Fatalf("requests = %d, want 2 (the aborted query plus the fresh first attempt)", n)
	}
}

// TestDeadlineRunContextIsErrorNotShutdown pins that only a CANCELLATION of
// the run context is shutdown: a run context whose deadline expires during
// the query is a failed attempt - ResultError, LastAttempt set, the error
// metric bumped - so the retry gate applies like after any other failure.
func TestDeadlineRunContextIsErrorNotShutdown(t *testing.T) {
	t.Parallel()
	// A Keep that answers only when its request context is done: the query
	// ends through the expired run deadline, not through a server answer.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	reg := prometheus.NewPedanticRegistry()
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, srv.URL), reg, nil, nil) // client timeout 5s, above the run deadline

	emit := &emitRecorder{}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	r.AfterPoll(ctx, "billing", newTrackedSpy("fp-1").tracked, emit.emit)

	if n := emit.count(); n != 0 {
		t.Fatalf("emitted %d batches, want none", n)
	}
	s := findStatus(t, r, "billing")
	if s.Result != ResultError {
		t.Fatalf("status = %+v, want an error result for an expired run deadline", s)
	}
	if !strings.Contains(s.Reason, "context deadline exceeded") {
		t.Errorf("Reason = %q, want the deadline cause", s.Reason)
	}
	if s.LastAttempt.IsZero() {
		t.Error("LastAttempt not recorded on the deadline hit")
	}
	if v := metricValue(t, reg, "billing", ResultError); v != 1 {
		t.Errorf("metric error = %v, want 1", v)
	}
}

// captureHandler records slog records so tests can assert the logs.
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

// text renders every record the way the text handler would, so the sweeps
// see exactly what an operator would see.
func (h *captureHandler) text() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var b strings.Builder
	for _, r := range h.records {
		fmt.Fprintf(&b, "%s %s", r.Level, r.Message)
		r.Attrs(func(a slog.Attr) bool {
			fmt.Fprintf(&b, " %s=%v", a.Key, a.Value)
			return true
		})
		b.WriteString("\n")
	}
	return b.String()
}

// TestStatusesSnapshotAndSecretSweep checks the snapshot semantics (fresh
// copies, sorted by target) and sweeps the statuses and the logs for
// secrets while Keep fails with a secret body.
func TestStatusesSnapshotAndSecretSweep(t *testing.T) {
	t.Parallel()
	const secretBody = "top-secret-reconcile-body-9902"
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) {
		return http.StatusInternalServerError, `{"error":"` + secretBody + `"}`
	})
	logs := &captureHandler{}
	reg := prometheus.NewPedanticRegistry()
	r := newReconciler(t,
		mkCfg(10*time.Minute, true, mkTarget("zeta", "prov-1"), mkTarget("alpha", "")),
		newKeepClientFor(t, fake.srv.URL), reg, slog.New(logs), nil)

	emit := &emitRecorder{}
	r.AfterPoll(context.Background(), "zeta", newTrackedSpy("fp-1").tracked, emit.emit)

	sts := r.Statuses()
	if len(sts) != 2 || sts[0].Target != "alpha" || sts[1].Target != "zeta" {
		t.Fatalf("statuses = %+v, want sorted by target", sts)
	}
	z := findStatus(t, r, "zeta")
	if z.Result != ResultError || z.Reason != "keep: unexpected status 500" {
		t.Fatalf("status = %+v, want an error with the sanitized reason", z)
	}
	a := findStatus(t, r, "alpha")
	if a.Enabled || a.Result != "" {
		t.Fatalf("disabled status = %+v, want enabled=false without a result", a)
	}

	// Mutating the returned values must not touch the published snapshots.
	z.Result = "mutated"
	z.Reason = secretBody
	if again := findStatus(t, r, "zeta"); again.Result != ResultError || strings.Contains(again.Reason, "mutated") {
		t.Fatalf("status after a caller mutation = %+v, want the untouched snapshot", again)
	}

	// The secret sweep: neither the API key, nor the target password, nor
	// the response body may appear in the statuses or the logs.
	rendered := fmt.Sprintf("%+v", r.Statuses())
	for _, secret := range []string{testAPIKey, "target-fake-password-7788", secretBody} {
		if strings.Contains(rendered, secret) {
			t.Errorf("statuses leak the secret %q", secret)
		}
		if strings.Contains(logs.text(), secret) {
			t.Errorf("logs leak the secret %q", secret)
		}
	}
}
