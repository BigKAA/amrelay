// Tests for the poller under replica coordination (Options.Coordinated):
// the wait for the ownership grant, the ownership session (reset, first
// poll, OnAcquired order, reconcile hook), the loss handling (in-flight
// poll cancelled and recorded as nothing, state cleared, unowned snapshot),
// the quick Lost+Acquired handover, and LookupAlerts for the silence API.
// Alertmanagers are emulated with httptest servers; no real network is
// touched.
package poller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/labels"
	"github.com/BigKAA/amrelay/internal/state"
)

// lockedBuffer is a thread-safe byte sink for JSON log capture.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Len()
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// decodeFirstLogRecord parses the first JSON log record of the capture.
func decodeFirstLogRecord(t *testing.T, logs string) map[string]any {
	t.Helper()
	line := strings.TrimSpace(logs)
	if i := strings.IndexByte(line, '\n'); i >= 0 {
		line = line[:i]
	}
	if line == "" {
		t.Fatalf("no log records captured")
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(line), &record); err != nil {
		t.Fatalf("log record %q is not JSON: %v", line, err)
	}
	return record
}

// coordinatedPoller builds a poller with Coordinated set and starts Run.
func coordinatedPoller(t *testing.T, cfg *config.Config, mutate func(*Options)) (*Poller, *eventRecorder, *captureHandler, func()) {
	t.Helper()
	rec := &eventRecorder{}
	logs := &captureHandler{}
	opts := Options{
		Config:      cfg,
		Registry:    prometheus.NewPedanticRegistry(),
		Events:      rec.callback,
		Logger:      slog.New(logs),
		Coordinated: true,
	}
	if mutate != nil {
		mutate(&opts)
	}
	p, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return p, rec, logs, runPoller(t, p)
}

// waitUnowned waits until the target snapshot is the unowned one: not owned,
// unknown URLs, no poll recorded.
func waitUnowned(t *testing.T, p *Poller, name string) Status {
	t.Helper()
	return waitStatus(t, p, name, func(s Status) bool {
		return !s.Owned && s.LastPoll.IsZero() && !s.Up && len(s.URLs) > 0 && s.URLs[0].State == URLUnknown
	})
}

func TestCoordinatedWaitsForAcquired(t *testing.T) {
	stub := newStubAM(t)
	stub.setAlerts(mkAlert("fp-1"))
	reg := prometheus.NewPedanticRegistry()
	target := testTarget("billing", time.Minute, stub.url())
	p, _, _, stop := coordinatedPoller(t, testConfig(state.ModeClassic, 2, target), func(o *Options) { o.Registry = reg })
	defer stop()

	// Before the grant: no request reaches Alertmanager, the snapshot is
	// unowned, and amrelay_up exists at 0.
	time.Sleep(100 * time.Millisecond)
	if n := stub.requests(); n != 0 {
		t.Fatalf("the stub served %d requests before the grant, want 0", n)
	}
	s := findStatus(t, p, "billing")
	if s.Owned {
		t.Fatalf("status = %+v, want the unowned snapshot before the grant", s)
	}
	if s.Up || !s.LastPoll.IsZero() || s.LastError != "" || s.ConsecutiveFailures != 0 || s.Firing != 0 || s.Suppressed != 0 {
		t.Fatalf("unowned status = %+v, want zero counters and no poll", s)
	}
	if len(s.URLs) != 1 || s.URLs[0].State != URLUnknown || s.URLs[0].URL != stub.url() {
		t.Fatalf("unowned urls = %+v, want one unknown URL", s.URLs)
	}
	if v := sampleValue(t, reg, MetricUp, map[string]string{"target": "billing"}); v != 0 {
		t.Fatalf("amrelay_up before the grant = %v, want 0", v)
	}
	if p.Owns("billing") {
		t.Error("Owns(billing) = true before the grant")
	}

	p.Acquired("billing")
	s = waitStatus(t, p, "billing", func(s Status) bool { return s.Owned && !s.LastPoll.IsZero() })
	if !s.Up || s.Firing != 1 {
		t.Fatalf("status after the first session poll = %+v, want up with the alert counted", s)
	}
	if !p.Owns("billing") {
		t.Error("Owns(billing) = false after the grant")
	}
	if n := stub.requests(); n == 0 {
		t.Error("the stub served no request after the grant")
	}
	if v := sampleValue(t, reg, MetricUp, map[string]string{"target": "billing"}); v != 1 {
		t.Fatalf("amrelay_up after the first poll = %v, want 1", v)
	}
	if v := sampleValue(t, reg, MetricPollTotal, map[string]string{"target": "billing", "result": ResultSuccess}); v != 1 {
		t.Fatalf("amrelay_poll_total{result=success} = %v, want 1 after the first session poll", v)
	}
}

func TestRunReturnsPromptlyWhileWaitingForOwnership(t *testing.T) {
	stub := newStubAM(t)
	target := testTarget("billing", time.Minute, stub.url())
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, target), Coordinated: true})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.Run(ctx)
	}()
	start := time.Now()
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return within 3s while the target waited for ownership")
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("Run took %s to return while waiting for ownership", elapsed)
	}
	if n := stub.requests(); n != 0 {
		t.Fatalf("the stub served %d requests, want 0", n)
	}
}

func TestOnAcquiredRunsBeforeFirstPoll(t *testing.T) {
	// The order log records the OnAcquired call and every arrived poll
	// request; the HTTP round trip gives the happens-before between them.
	var mu sync.Mutex
	var order []string
	am := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		order = append(order, "poll")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(am.Close)

	p, _, _, stop := coordinatedPoller(t, testConfig(state.ModeClassic, 2, testTarget("billing", time.Minute, am.URL)), func(o *Options) {
		o.OnAcquired = func(target string) {
			mu.Lock()
			order = append(order, "acquired:"+target)
			mu.Unlock()
		}
	})
	defer stop()

	p.Acquired("billing")
	waitStatus(t, p, "billing", func(s Status) bool { return s.Owned })

	// The owned snapshot is published BEFORE OnAcquired runs, so Owned
	// alone does not prove the hook has appended its entry yet; wait for
	// the poll's round trip, which is the happens-before the assertion
	// needs.
	waitOrder := time.Now().Add(2 * time.Second)
	for {
		mu.Lock()
		n := len(order)
		mu.Unlock()
		if n >= 2 {
			break
		}
		if time.Now().After(waitOrder) {
			t.Fatalf("order log has %d entries, want the acquired entry and the poll", n)
		}
		time.Sleep(2 * time.Millisecond)
	}

	mu.Lock()
	defer mu.Unlock()
	if order[0] != "acquired:billing" {
		t.Fatalf("order log = %v, want acquired:billing first", order)
	}
}

func TestReconcileTriggerSurvivesFailedFirstSessionPoll(t *testing.T) {
	// The wiring hands the reconciler's Trigger to OnAcquired, so the flag is
	// set before the first poll of the session. That first poll can fail
	// (every URL down), and the step runs only on a successful poll (FR-R1):
	// the trigger must survive the failed poll and be consumed by the next
	// successful one, not silently swallowed. The stub script makes poll 1 of
	// the session the failing one by construction: it is the first request
	// the stub serves.
	stub := newStubAM(t)
	stub.setScript(
		scriptStep{code: 500}, // poll 1 of the session: every URL down
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}}, // poll 2: success
	)

	var mu sync.Mutex
	triggered := false
	consumed := 0
	p, _, _, stop := coordinatedPoller(t, testConfig(state.ModeClassic, 2, testTarget("billing", 20*time.Millisecond, stub.url())), func(o *Options) {
		// The wiring's trigger: set before the first poll, consumed by the
		// reconciliation step of a successful poll.
		o.OnAcquired = func(string) {
			mu.Lock()
			triggered = true
			mu.Unlock()
		}
		o.Reconcile = func(context.Context, string, func() map[string]struct{}, func([]state.Event)) {
			mu.Lock()
			defer mu.Unlock()
			if triggered {
				triggered = false
				consumed++
			}
		}
	})
	defer stop()

	p.Acquired("billing")

	// The step must run exactly once, on the first successful poll.
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		consumedNow, triggeredNow := consumed, triggered
		mu.Unlock()
		if consumedNow >= 1 {
			if consumedNow != 1 {
				t.Fatalf("the trigger was consumed %d times, want exactly 1", consumedNow)
			}
			if triggeredNow {
				t.Error("the trigger flag survived the first successful poll")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the reconciliation step never consumed the trigger: a failed first poll must not swallow it, and the next successful poll must run the step")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestReconcileHookRunsAfterOnAcquired(t *testing.T) {
	stub := newStubAM(t)
	stub.setAlerts(mkAlert("fp-1"))

	var mu sync.Mutex
	var order []string
	p, _, _, stop := coordinatedPoller(t, testConfig(state.ModeClassic, 2, testTarget("billing", time.Minute, stub.url())), func(o *Options) {
		o.OnAcquired = func(target string) {
			mu.Lock()
			order = append(order, "acquired")
			mu.Unlock()
		}
		o.Reconcile = func(_ context.Context, target string, _ func() map[string]struct{}, _ func([]state.Event)) {
			mu.Lock()
			order = append(order, "reconcile")
			mu.Unlock()
		}
	})
	defer stop()

	// While unowned nothing polls and the reconcile hook never runs.
	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	n := len(order)
	mu.Unlock()
	if n != 0 {
		t.Fatalf("hooks ran %v before the grant, want none", order)
	}

	p.Acquired("billing")
	waitStatus(t, p, "billing", func(s Status) bool { return s.Owned && s.Firing == 1 })

	mu.Lock()
	defer mu.Unlock()
	if len(order) < 2 || order[0] != "acquired" || order[1] != "reconcile" {
		t.Fatalf("hook order = %v, want acquired before the first reconcile", order)
	}
}

func TestLostDuringInFlightPollRecordsNothing(t *testing.T) {
	var requests atomic.Int64
	blocked := make(chan struct{}, 1)
	release := make(chan struct{})
	oneAlert, err := json.Marshal([]alertmanager.Alert{mkAlert("fp-1")})
	if err != nil {
		t.Fatalf("marshal alert: %v", err)
	}
	am := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			// The first poll completes normally, so the session holds real
			// state before the loss.
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(oneAlert)
			return
		}
		// Every later poll blocks until the test releases it.
		select {
		case blocked <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(am.Close)

	reg := prometheus.NewPedanticRegistry()
	p, rec, logs, stop := coordinatedPoller(t, testConfig(state.ModeClassic, 2, testTarget("billing", 20*time.Millisecond, am.URL)), func(o *Options) {
		o.Registry = reg
	})
	defer stop()

	p.Acquired("billing")
	waitStatus(t, p, "billing", func(s Status) bool { return s.Owned && s.Firing == 1 })
	rec.waitBatches(t, 1)

	// The next poll is in flight and blocked on the server.
	select {
	case <-blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("the second poll never reached the server")
	}

	// The loss cancels the session: the in-flight poll records nothing,
	// like a shutdown poll.
	p.Lost("billing")
	close(release)
	s := waitUnowned(t, p, "billing")

	if s.Owned {
		t.Fatalf("status after the loss = %+v, want the unowned snapshot", s)
	}
	if s.Up || !s.LastPoll.IsZero() || s.LastError != "" || s.ConsecutiveFailures != 0 || s.Firing != 0 || s.Suppressed != 0 {
		t.Fatalf("unowned status after the loss = %+v, want zero counters", s)
	}
	if alerts, ok := p.Alerts("billing"); !ok || len(alerts) != 0 {
		t.Fatalf("alert snapshot after the loss = %+v (ok=%v), want empty", alerts, ok)
	}
	if p.Owns("billing") {
		t.Error("Owns(billing) = true after the loss")
	}
	// The cancelled poll is neither a success nor an error: only the first
	// poll of the session was recorded.
	if v := sampleValue(t, reg, MetricPollTotal, map[string]string{"target": "billing", "result": ResultSuccess}); v != 1 {
		t.Fatalf("amrelay_poll_total{result=success} = %v, want 1 (the cancelled poll recorded nothing)", v)
	}
	if hasSeries(t, reg, MetricPollTotal, map[string]string{"target": "billing", "result": ResultError}) {
		t.Fatalf("amrelay_poll_total{result=%s} exists: the poll cancelled by the loss must not be recorded as an error", ResultError)
	}
	if v := sampleValue(t, reg, MetricUp, map[string]string{"target": "billing"}); v != 0 {
		t.Fatalf("amrelay_up after the loss = %v, want 0", v)
	}
	// Events already delivered stay delivered: no resolved event on a loss.
	if n := rec.count(); n != 1 {
		t.Fatalf("event batches after the loss = %d, want 1 (no resolved on a loss)", n)
	}
	if !logs.has(slog.LevelWarn, "ownership lost; target state cleared") {
		t.Error(`the loss must log "ownership lost; target state cleared" at Warn`)
	}
}

func TestLostThenQuickAcquiredRestartsSession(t *testing.T) {
	stub := newStubAM(t)
	stub.setAlerts(mkAlert("fp-1"))
	p, rec, logs, stop := coordinatedPoller(t, testConfig(state.ModeClassic, 2, testTarget("billing", time.Minute, stub.url())), nil)
	defer stop()

	p.Acquired("billing")
	batches := rec.waitBatches(t, 1)
	if len(batches[0].events) != 1 || batches[0].events[0].Status != state.StatusFiring {
		t.Fatalf("first batch = %+v, want one firing event", batches[0].events)
	}

	// A loss followed at once by a new grant: the goroutine still starts a
	// NEW session with a full reset, so the alert fires again as a new
	// event instead of being silently missing.
	p.Lost("billing")
	p.Acquired("billing")

	batches = rec.waitBatches(t, 2)
	second := batches[1].events
	if len(second) != 1 || second[0].Status != state.StatusFiring || second[0].Alert.Key() != "fp-1" {
		t.Fatalf("second batch = %+v, want one firing event for fp-1 after the reset", second)
	}
	if !logs.has(slog.LevelWarn, "ownership lost; target state cleared") {
		t.Error(`the loss must log "ownership lost; target state cleared" at Warn`)
	}
	if !p.Owns("billing") {
		t.Error("Owns(billing) = false after the new grant")
	}
}

func TestGrantLostBeforeRunLeavesNoTrace(t *testing.T) {
	// A grant that is lost before the target goroutine ever observed it must
	// leave no trace: no poll, no loss log, no unowned snapshot write beyond
	// the initial one - and the next grant must still start a session.
	stub := newStubAM(t)
	stub.setAlerts(mkAlert("fp-1"))
	logs := &captureHandler{}
	target := testTarget("billing", time.Minute, stub.url())
	p, err := New(Options{
		Config:      testConfig(state.ModeClassic, 2, target),
		Registry:    prometheus.NewPedanticRegistry(),
		Logger:      slog.New(logs),
		Coordinated: true,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	p.Acquired("billing")
	p.Lost("billing")

	stop := runPoller(t, p)
	defer stop()

	// Give the goroutine time to start and - if it mishandled the consumed
	// grant - to run a session; nothing may reach Alertmanager.
	time.Sleep(100 * time.Millisecond)
	if n := stub.requests(); n != 0 {
		t.Fatalf("the stub served %d requests, want 0", n)
	}
	if logs.has(slog.LevelWarn, "ownership lost; target state cleared") {
		t.Error("a grant consumed before the goroutine saw it must not log the loss")
	}
	if p.Owns("billing") {
		t.Error("Owns(billing) = true after the consumed grant")
	}
	s := findStatus(t, p, "billing")
	if s.Owned || !s.LastPoll.IsZero() {
		t.Fatalf("status = %+v, want the untouched unowned snapshot", s)
	}

	// The next grant starts a normal session.
	p.Acquired("billing")
	waitStatus(t, p, "billing", func(s Status) bool { return s.Owned && s.Firing == 1 })
}

func TestLostBetweenOwnershipReadAndRegistration(t *testing.T) {
	// The grant and the loss land while the target goroutine sits parked
	// between its ownership read and the session registration: the wake
	// channel of the grant is closed while the goroutine waits on it, but
	// owned is false again by the time runSession re-reads the flag. The
	// session must exit through the early-return branch: no poll, no loss
	// log, the session handle cleared - and the next grant must still work.
	stub := newStubAM(t)
	stub.setAlerts(mkAlert("fp-1"))
	logs := &captureHandler{}
	target := testTarget("billing", time.Minute, stub.url())
	p, err := New(Options{
		Config:      testConfig(state.ModeClassic, 2, target),
		Registry:    prometheus.NewPedanticRegistry(),
		Logger:      slog.New(logs),
		Coordinated: true,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	// Let the goroutine park on its first unowned wait.
	time.Sleep(100 * time.Millisecond)

	w, ok := p.worker("billing")
	if !ok {
		t.Fatal("worker billing not found")
	}
	// Replay the interleaving atomically: the grant replaces the wake channel
	// the goroutine is parked on (and flips owned true), the loss flips it
	// back, and only then the captured channel is closed to wake the
	// goroutine into exactly that window.
	w.mu.Lock()
	w.owned = true
	wake := w.wake
	w.wake = make(chan struct{})
	w.owned = false
	w.mu.Unlock()
	close(wake)

	// The goroutine registers the session handle, sees owned=false and exits
	// through the early-return branch.
	time.Sleep(100 * time.Millisecond)
	if n := stub.requests(); n != 0 {
		t.Fatalf("the stub served %d requests, want 0", n)
	}
	if logs.has(slog.LevelWarn, "ownership lost; target state cleared") {
		t.Error("a grant consumed before the registration must not log the loss")
	}
	w.mu.Lock()
	handle := w.sessionCancel
	w.mu.Unlock()
	if handle != nil {
		t.Error("sessionCancel is set after the early exit, want nil")
	}
	if p.Owns("billing") {
		t.Error("Owns(billing) = true after the consumed grant")
	}

	// The next real grant starts a normal session.
	p.Acquired("billing")
	waitStatus(t, p, "billing", func(s Status) bool { return s.Owned && s.Firing == 1 })
}

func TestStandaloneLostIsNoOp(t *testing.T) {
	// The standalone poller owns every target from construction and no
	// coordinator exists; a stray Lost (a wiring that shares one hook set
	// between modes, say) must not flip the ownership or stop the polling.
	stub := newStubAM(t)
	stub.setAlerts(mkAlert("fp-1"))
	p, _, logs, stop := coordinatedPoller(t, testConfig(state.ModeClassic, 2, testTarget("billing", 20*time.Millisecond, stub.url())), func(o *Options) {
		o.Coordinated = false
	})
	defer stop()

	waitStatus(t, p, "billing", func(s Status) bool { return s.Owned && s.Firing == 1 })

	// The loop keeps polling after the Lost call: wait for a new request to
	// reach the stub.
	p.Lost("billing")
	n0 := stub.requests()
	deadline := time.Now().Add(5 * time.Second)
	for stub.requests() == n0 {
		if time.Now().After(deadline) {
			t.Fatal("the standalone poll loop stopped polling after a Lost")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !p.Owns("billing") {
		t.Error("Owns(billing) = false in standalone mode after Lost")
	}
	s := findStatus(t, p, "billing")
	if !s.Owned || s.Firing != 1 {
		t.Errorf("status = %+v, want owned with the alert still counted", s)
	}
	if logs.has(slog.LevelWarn, "ownership lost; target state cleared") {
		t.Error("the stray Lost must not log the loss")
	}
}

func TestOwnsUnknownTargetIsFalse(t *testing.T) {
	stub := newStubAM(t)
	for _, coordinated := range []bool{false, true} {
		t.Run(map[bool]string{false: "standalone", true: "coordinated"}[coordinated], func(t *testing.T) {
			p, err := New(Options{Config: testConfig(state.ModeClassic, 2, testTarget("billing", time.Minute, stub.url())), Coordinated: coordinated})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			for _, unknown := range []string{"", "unknown", "billing "} {
				if p.Owns(unknown) {
					t.Errorf("Owns(%q) = true, want false for a target outside the configuration", unknown)
				}
			}
		})
	}
}

func TestLookupAlertsOwnerUsesSnapshotWithoutIO(t *testing.T) {
	stub := newStubAM(t)
	stub.setAlerts(mkAlert("fp-1"))
	p, _, _, stop := coordinatedPoller(t, testConfig(state.ModeClassic, 2, testTarget("billing", time.Minute, stub.url())), nil)
	defer stop()

	// While unowned the lookup fetches from Alertmanager.
	alerts, ok, err := p.LookupAlerts(context.Background(), "billing")
	if err != nil || !ok {
		t.Fatalf("LookupAlerts = %v, %v, %v; want ok without error", alerts, ok, err)
	}
	if n := stub.requests(); n == 0 {
		t.Fatal("the unowned lookup never reached Alertmanager")
	}

	// The owner reports the published snapshot without touching the
	// network.
	p.Acquired("billing")
	waitStatus(t, p, "billing", func(s Status) bool { return s.Owned && s.Firing == 1 })
	snapshot, _ := p.Alerts("billing")
	n0 := stub.requests()
	alerts, ok, err = p.LookupAlerts(context.Background(), "billing")
	if err != nil || !ok {
		t.Fatalf("owner LookupAlerts = %v, %v, %v; want the snapshot without error", alerts, ok, err)
	}
	if n := stub.requests(); n != n0 {
		t.Fatalf("owner lookup served %d - %d new requests, want none", n, n-n0)
	}
	if len(alerts) != len(snapshot) {
		t.Fatalf("owner lookup = %d alerts, snapshot = %d", len(alerts), len(snapshot))
	}
}

func TestLookupAlertsNonOwnerAppliesLabelsAndSorts(t *testing.T) {
	stub := newStubAM(t)
	// Both alerts carry env=staging, which the configured labels override
	// with prod; the instances differ, so the final label sets (and the
	// relayed fingerprints) stay distinct.
	a := mkAlert("fp-a")
	a.Labels["env"] = "staging"
	b := mkAlert("fp-b")
	b.Labels["env"] = "staging"
	stub.setAlerts(b, a)
	target := testTarget("billing", time.Minute, stub.url())
	target.Labels = map[string]string{"env": "prod"}
	p, _, _, stop := coordinatedPoller(t, testConfig(state.ModeClassic, 2, target), nil)
	defer stop()

	alerts, ok, err := p.LookupAlerts(context.Background(), "billing")
	if err != nil || !ok {
		t.Fatalf("LookupAlerts = %v, %v, %v; want the fresh fetch without error", alerts, ok, err)
	}
	if len(alerts) != 2 {
		t.Fatalf("lookup = %d alerts, want 2", len(alerts))
	}
	for i := 1; i < len(alerts); i++ {
		if alerts[i-1].Fingerprint >= alerts[i].Fingerprint {
			t.Fatalf("lookup order %v, %v is not sorted by relayed fingerprint", alerts[i-1].Fingerprint, alerts[i].Fingerprint)
		}
	}
	for _, got := range alerts {
		// Override policy: the configured value wins on conflict and is
		// added when missing.
		if got.Labels["env"] != "prod" || got.Labels["alertname"] == "" || got.Labels["instance"] == "" {
			t.Fatalf("final labels = %v, want the configured labels applied", got.Labels)
		}
		if got.SourceLabels["env"] != "staging" {
			t.Fatalf("source labels = %v, want the pristine Alertmanager labels", got.SourceLabels)
		}
		if got.SourceFingerprint == "" || got.SourceFingerprint == got.Fingerprint {
			t.Fatalf("source fingerprint = %q, relayed = %q; want distinct values", got.SourceFingerprint, got.Fingerprint)
		}
		if want := labels.Fingerprint("billing", got.Labels); got.Fingerprint != want {
			t.Fatalf("relayed fingerprint = %q, want %q", got.Fingerprint, want)
		}
	}
}

func TestLookupAlertsAllURLsDownIsError(t *testing.T) {
	stub := newStubAM(t)
	p, _, _, stop := coordinatedPoller(t, testConfig(state.ModeClassic, 2, testTarget("billing", time.Minute, stub.url())), nil)
	defer stop()

	stub.setCode(500)
	_, ok, err := p.LookupAlerts(context.Background(), "billing")
	if !ok {
		t.Fatal("LookupAlerts reported unknown target, want the fetch attempt")
	}
	if !errors.Is(err, alertmanager.ErrAllDown) {
		t.Fatalf("lookup error = %v, want it to wrap ErrAllDown", err)
	}
}

func TestLookupAlertsUnknownTarget(t *testing.T) {
	stub := newStubAM(t)
	p, _, _, stop := coordinatedPoller(t, testConfig(state.ModeClassic, 2, testTarget("billing", time.Minute, stub.url())), nil)
	defer stop()

	alerts, ok, err := p.LookupAlerts(context.Background(), "nope")
	if ok || err != nil || alerts != nil {
		t.Fatalf("LookupAlerts(unknown) = %v, %v, %v; want nil, false, nil", alerts, ok, err)
	}
}

// TestLookupAlertsOwnerSnapshotContract pins the lookup contract around a
// loss by driving the worker directly (no Run, no races): an owner answers
// from its published snapshot without I/O, but once the loss completed -
// Lost plus the clearAfterLoss of the target goroutine, run here on its own
// goroutine like in production - the lookup must fetch fresh from
// Alertmanager. The post-loss empty snapshot must never be handed out as an
// owner answer: a fingerprint create through it would answer 404 although
// Alertmanager reports the alert.
func TestLookupAlertsOwnerSnapshotContract(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode([]alertmanager.Alert{mkAlert("fp-live")})
	}))
	t.Cleanup(srv.Close)

	cfgTarget := testTarget("billing", time.Minute, srv.URL)
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, cfgTarget), Coordinated: true})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	w, ok := p.worker("billing")
	if !ok {
		t.Fatal("worker billing not found")
	}

	// The loss shape from the defect report: owned with the empty snapshot
	// the clearing produces, then the full loss completes.
	w.acquire()
	empty := []alertmanager.Alert{}
	w.alerts.Store(&empty)
	p.Lost("billing")
	cleared := make(chan struct{})
	go func() {
		defer close(cleared)
		w.clearAfterLoss(p)
	}()
	<-cleared

	alerts, ok, err := p.LookupAlerts(context.Background(), "billing")
	if err != nil || !ok {
		t.Fatalf("post-loss lookup = %v, %v, %v; want the fresh fetch without error", alerts, ok, err)
	}
	if len(alerts) != 1 || alerts[0].Fingerprint != "fp-live" {
		t.Fatalf("post-loss lookup = %v, want the alert Alertmanager serves", alerts)
	}
	if n := requests.Load(); n != 1 {
		t.Fatalf("the post-loss lookup made %d requests, want exactly the one fetch", n)
	}

	// The reverse: a live owner with a stored snapshot answers from it and
	// never reaches Alertmanager.
	published := []alertmanager.Alert{mkAlert("fp-published")}
	w.acquire()
	w.alerts.Store(&published)
	alerts, ok, err = p.LookupAlerts(context.Background(), "billing")
	if err != nil || !ok {
		t.Fatalf("owner lookup = %v, %v, %v; want the snapshot without error", alerts, ok, err)
	}
	if len(alerts) != 1 || alerts[0].Fingerprint != "fp-published" {
		t.Fatalf("owner lookup = %v, want the published snapshot", alerts)
	}
	if n := requests.Load(); n != 1 {
		t.Fatalf("the owner lookup made %d - 1 new requests, want none", n-1)
	}
}

func TestLookupAlertsConcurrentNonOwner(t *testing.T) {
	stub := newStubAM(t)
	stub.setAlerts(mkAlert("fp-1"), mkAlert("fp-2"))
	target := testTarget("billing", time.Minute, stub.url())
	target.Labels = map[string]string{"env": "prod"}
	p, _, _, stop := coordinatedPoller(t, testConfig(state.ModeClassic, 2, target), nil)
	defer stop()

	// Twenty concurrent lookups on the non-owner path: every lookup builds
	// its own label merger, and -race must stay quiet about it.
	const workers = 20
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			alerts, ok, err := p.LookupAlerts(context.Background(), "billing")
			if err != nil || !ok || len(alerts) != 2 {
				errs <- err
			}
		}()
	}
	wg.Wait()
	select {
	case err := <-errs:
		t.Fatalf("concurrent lookup failed: %v", err)
	default:
	}
}

func TestLookupConflictDemotedBelowConfiguredLevel(t *testing.T) {
	// The lookup merger is fresh on every non-owner lookup, so a target with
	// a conflicting configured label reports its "first" conflict on every
	// call. The demoting handler must keep that record below the configured
	// log level: at info nothing is rendered, at debug the record arrives as
	// DEBUG - the owning goroutine already reports the conflict at Warn.
	stub := newStubAM(t)
	a := mkAlert("fp-a")
	a.Labels["env"] = "staging"
	stub.setAlerts(a)
	target := testTarget("billing", time.Minute, stub.url())
	target.Labels = map[string]string{"env": "prod"}
	cfg := testConfig(state.ModeClassic, 2, target)

	info := &lockedBuffer{}
	pInfo, _, _, stopInfo := coordinatedPoller(t, cfg, func(o *Options) {
		o.Logger = slog.New(slog.NewJSONHandler(info, &slog.HandlerOptions{Level: slog.LevelInfo}))
	})
	defer stopInfo()

	alerts, ok, err := pInfo.LookupAlerts(context.Background(), "billing")
	if err != nil || !ok || len(alerts) != 1 {
		t.Fatalf("lookup = %v, %v, %v; want one alert without error", alerts, ok, err)
	}
	if got := alerts[0].Labels["env"]; got != "prod" {
		t.Fatalf("final env label = %q, want the configured prod", got)
	}
	if info.Len() != 0 {
		t.Errorf("the lookup logged at the info level: %s", info.String())
	}

	debug := &lockedBuffer{}
	pDebug, _, _, stopDebug := coordinatedPoller(t, cfg, func(o *Options) {
		o.Logger = slog.New(slog.NewJSONHandler(debug, &slog.HandlerOptions{Level: slog.LevelDebug}))
	})
	defer stopDebug()

	_, ok, err = pDebug.LookupAlerts(context.Background(), "billing")
	if err != nil || !ok {
		t.Fatalf("debug lookup = %v, %v; want ok without error", ok, err)
	}
	record := decodeFirstLogRecord(t, debug.String())
	if record["level"] != "DEBUG" {
		t.Errorf("conflict record level = %v, want DEBUG", record["level"])
	}
	if record["msg"] != "configured label conflicts with the alertmanager label" {
		t.Errorf("conflict record msg = %v, want the merger conflict message", record["msg"])
	}
	if record["target"] != "billing" {
		t.Errorf("conflict record target = %v, want billing", record["target"])
	}
}
