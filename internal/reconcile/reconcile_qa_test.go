// QA tests complementing reconcile_test.go and reconcile_build_test.go: the
// re-resolution of an orphan Keep keeps listing, explicit JSON nulls in the
// stored DTO, a fingerprint that differs only by case, client timeouts vs
// shutdown, the full HTTP status table at the metric level, concurrency
// (Statuses readers, in-flight triggers, two targets on one fake Keep) and
// the hand-off of 5000 orphans into a real dispatcher queue.
package reconcile

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/dispatcher"
	"github.com/BigKAA/amrelay/internal/keep"
	"github.com/BigKAA/amrelay/internal/state"
)

// TestQAOrphanReResolvedWhenKeepInsists pins that the step does not
// de-duplicate across attempts: an orphan Keep keeps reporting is resolved
// again on the next due attempt. Keep's own deduplication on the fingerprint
// is the downstream protection, not this step's.
func TestQAOrphanReResolvedWhenKeepInsists(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) {
		return http.StatusOK, fakePage(1, 0, []string{"fp-stuck-1"})
	})
	clock := newTestClock()
	reg := prometheus.NewPedanticRegistry()
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), reg, nil, clock.Now)

	emit := &emitRecorder{}
	tracked := newTrackedSpy()
	r.AfterPoll(context.Background(), "billing", tracked.tracked, emit.emit)
	clock.Add(10 * time.Minute)
	r.AfterPoll(context.Background(), "billing", tracked.tracked, emit.emit)

	batches := emit.all()
	if len(batches) != 2 {
		t.Fatalf("batches = %d, want one per attempt", len(batches))
	}
	for i, batch := range batches {
		if len(batch) != 1 || batch[0].Alert.Fingerprint != "fp-stuck-1" || batch[0].Status != state.StatusResolved {
			t.Fatalf("batch %d = %+v, want one resolved event for fp-stuck-1", i, batch)
		}
	}
	if v := metricValue(t, reg, "billing", ResultOK); v != 2 {
		t.Errorf("metric ok = %v, want 2", v)
	}
	if s := findStatus(t, r, "billing"); s.Resolved != 1 || s.Result != ResultOK {
		t.Fatalf("status = %+v, want the second attempt's ok with 1 resolved", s)
	}
}

// TestQANullFieldsPageRendersValidPayloads drives the full path over a page
// whose DTO carries explicit JSON nulls for labels, annotations, times and
// generatorURL: the rebuilt event must hold empty non-nil maps and render as
// a valid classic webhook and fork DTO without null objects.
func TestQANullFieldsPageRendersValidPayloads(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) {
		return http.StatusOK, `{"limit":1000,"offset":0,"count":1,"results":[{` +
			`"fingerprint":"fp-null-1","status":"firing","labels":null,"annotations":null,` +
			`"startsAt":null,"endsAt":null,"generatorURL":null}]}`
	})
	clock := newTestClock()
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), prometheus.NewPedanticRegistry(), nil, clock.Now)

	emit := &emitRecorder{}
	r.AfterPoll(context.Background(), "billing", newTrackedSpy().tracked, emit.emit)

	batches := emit.all()
	if len(batches) != 1 || len(batches[0]) != 1 {
		t.Fatalf("batches = %+v, want exactly one event", batches)
	}
	e := batches[0][0]
	if e.Alert.Labels == nil || e.Alert.Annotations == nil {
		t.Fatalf("labels/annotations = %v/%v, want empty non-nil maps", e.Alert.Labels, e.Alert.Annotations)
	}
	if !e.Alert.StartsAt.IsZero() {
		t.Errorf("StartsAt = %s, want the zero time for a null startsAt", e.Alert.StartsAt)
	}
	if !e.Alert.EndsAt.Equal(attemptTime) {
		t.Errorf("EndsAt = %s, want the attempt time %s", e.Alert.EndsAt, attemptTime)
	}
	if e.Alert.GeneratorURL != "" {
		t.Errorf("GeneratorURL = %q, want empty for a null generatorURL", e.Alert.GeneratorURL)
	}
	if e.Alert.Fingerprint != "fp-null-1" {
		t.Errorf("Fingerprint = %q, want the verbatim fp-null-1", e.Alert.Fingerprint)
	}

	builders := map[string]func([]state.Event) ([]byte, error){
		"classic": dispatcher.BuildClassic,
		"fork":    dispatcher.BuildFork,
	}
	for name, build := range builders {
		body, err := build([]state.Event{e})
		if err != nil {
			t.Fatalf("%s builder: %v", name, err)
		}
		if strings.Contains(string(body), `"labels":null`) || strings.Contains(string(body), `"annotations":null`) {
			t.Errorf("%s payload renders null maps: %s", name, body)
		}
		// The classic payload is one object, the fork payload an array of
		// objects: decode into any to accept both shapes.
		var probe any
		if err := json.Unmarshal(body, &probe); err != nil {
			t.Errorf("%s payload is not valid JSON: %v", name, err)
		}
	}
}

// TestQAFingerprintCaseDifferenceHitsTheGuard pins that fingerprints compare
// exactly: a Keep fingerprint that differs from the tracked one only by case
// is no match, so the FR-R2 guard skips the whole step instead of resolving.
func TestQAFingerprintCaseDifferenceHitsTheGuard(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) {
		return http.StatusOK, fakePage(1, 0, []string{"FP-ORPHAN-1"})
	})
	reg := prometheus.NewPedanticRegistry()
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), reg, nil, nil)

	emit := &emitRecorder{}
	r.AfterPoll(context.Background(), "billing", newTrackedSpy("fp-orphan-1").tracked, emit.emit)

	if n := emit.count(); n != 0 {
		t.Fatalf("emitted %d batches, want none: the case difference must hit the guard", n)
	}
	s := findStatus(t, r, "billing")
	if s.Result != ResultSkipped || s.Resolved != 0 {
		t.Fatalf("status = %+v, want skipped", s)
	}
	if !strings.Contains(s.Reason, "1 active keep alerts") || !strings.Contains(s.Reason, "1 tracked fingerprints") {
		t.Errorf("Reason = %q, want it to name both counts", s.Reason)
	}
	if v := metricValue(t, reg, "billing", ResultSkipped); v != 1 {
		t.Errorf("metric skipped = %v, want 1", v)
	}
}

// qaDispatcherSender is a dispatcher.Sender that records every body. It can
// block the first send and it signals the first entered call.
type qaDispatcherSender struct {
	mu      sync.Mutex
	bodies  [][]byte
	block   chan struct{} // when non-nil, the first send blocks until closed
	blocked bool
	entered chan struct{} // closed on the first send call
}

func newQADispatcherSender() *qaDispatcherSender {
	return &qaDispatcherSender{entered: make(chan struct{})}
}

func (s *qaDispatcherSender) send(body []byte) error {
	copied := make([]byte, len(body))
	copy(copied, body)
	s.mu.Lock()
	s.bodies = append(s.bodies, copied)
	first := !s.blocked
	s.blocked = true
	block := s.block
	s.mu.Unlock()
	select {
	case <-s.entered:
	default:
		close(s.entered)
	}
	if first && block != nil {
		<-block
	}
	return nil
}

func (s *qaDispatcherSender) SendPrometheusEvent(_ context.Context, _ keep.Provider, body []byte) error {
	return s.send(body)
}

func (s *qaDispatcherSender) SendGenericEvent(_ context.Context, _ keep.Provider, body []byte) error {
	return s.send(body)
}

func (s *qaDispatcherSender) recorded() [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([][]byte(nil), s.bodies...)
}

// qaDispatchConfig gives a reconcile test config the fields the dispatcher
// constructor needs: the mode and a queue size. The sender is injected, so
// the keep section stays untouched.
func qaDispatchConfig(cfg *config.Config, queueSize int) *config.Config {
	cfg.Mode = state.ModeClassic
	cfg.QueueSize = queueSize
	return cfg
}

// qaClassicFingerprints decodes the recorded webhook bodies and concatenates
// the alert fingerprints in delivery order.
func qaClassicFingerprints(t *testing.T, bodies [][]byte) []string {
	t.Helper()
	out := make([]string, 0, len(bodies))
	for i, body := range bodies {
		var message struct {
			Alerts []struct {
				Fingerprint string `json:"fingerprint"`
			} `json:"alerts"`
		}
		if err := json.Unmarshal(body, &message); err != nil {
			t.Fatalf("body %d is not a valid webhook message: %v", i, err)
		}
		for _, a := range message.Alerts {
			out = append(out, a.Fingerprint)
		}
	}
	return out
}

// qaWaitDispatcher polls the dispatcher status of one target until cond holds.
func qaWaitDispatcher(t *testing.T, d *dispatcher.Dispatcher, target string, cond func(dispatcher.Status) bool) dispatcher.Status {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, s := range d.Statuses() {
			if s.Target == target && cond(s) {
				return s
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("dispatcher status of %q never matched; last: %+v", target, d.Statuses())
	return dispatcher.Status{}
}

// qaEnqueue adapts the dispatcher queue to the reconciler's emit callback.
func qaEnqueue(d *dispatcher.Dispatcher, target string) func([]state.Event) {
	return func(batch []state.Event) {
		d.Enqueue(target, batch)
	}
}

// TestQAFiveThousandOrphansThroughRealDispatcher hands 5000 orphans to a real
// dispatcher with a recording sender: ten batches of exactly 500 leave in
// ascending fingerprint order, nothing is lost with the default queue size,
// and the reconciler counts what it emitted.
func TestQAFiveThousandOrphansThroughRealDispatcher(t *testing.T) {
	t.Parallel()
	const total = 5000
	const pageSize = 1000
	fake := newFakeKeep(t, func(_ int, req fakeQuery) (int, string) {
		end := req.Offset + pageSize
		if end > total {
			end = total
		}
		return http.StatusOK, fakePage(total, req.Offset, fingerprintRange(req.Offset, end))
	})
	sender := newQADispatcherSender()
	d, err := dispatcher.New(dispatcher.Options{
		Config: qaDispatchConfig(mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")), 20000),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		NewSender: func(config.Target) (dispatcher.Sender, error) {
			return sender, nil
		},
	})
	if err != nil {
		t.Fatalf("dispatcher.New: %v", err)
	}
	d.Start()
	t.Cleanup(func() { _ = d.Shutdown(context.Background()) })

	reg := prometheus.NewPedanticRegistry()
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), reg, nil, nil)

	r.AfterPoll(context.Background(), "billing", newTrackedSpy().tracked, qaEnqueue(d, "billing"))

	qaWaitDispatcher(t, d, "billing", func(s dispatcher.Status) bool { return s.Sent >= total })
	_ = d.Shutdown(context.Background())

	got := qaClassicFingerprints(t, sender.recorded())
	if len(got) != total {
		t.Fatalf("delivered %d events, want %d", len(got), total)
	}
	want := fingerprintRange(0, total)
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("delivered[%d] = %q, want %q (batches of 500 in sorted order)", i, got[i], want[i])
		}
	}
	qaWaitDispatcher(t, d, "billing", func(s dispatcher.Status) bool {
		return s.Sent == total && s.Dropped == 0 && s.Failed == 0 && s.QueueDepth == 0
	})
	if st := findStatus(t, r, "billing"); st.Result != ResultOK || st.Resolved != total {
		t.Fatalf("reconciler status = %+v, want ok with %d resolved", st, total)
	}
}

// TestQATinyQueueDropsCountedInDispatcher pins the accounting split when the
// dispatcher queue is tiny: the reconciler counts what it emitted and does
// not crash, the dispatcher counts every dropped event, and the numbers add
// up exactly.
func TestQATinyQueueDropsCountedInDispatcher(t *testing.T) {
	t.Parallel()
	const total = 5000
	const pageSize = 1000
	// Attempt 1: one orphan. Attempt 2 (triggered): the full 5000.
	fake := newFakeKeep(t, func(n int, req fakeQuery) (int, string) {
		if n == 1 {
			return http.StatusOK, fakePage(1, 0, []string{"fp-solo-1"})
		}
		end := req.Offset + pageSize
		if end > total {
			end = total
		}
		return http.StatusOK, fakePage(total, req.Offset, fingerprintRange(req.Offset, end))
	})
	sender := newQADispatcherSender()
	sender.block = make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(sender.block) }) }
	t.Cleanup(release)

	d, err := dispatcher.New(dispatcher.Options{
		Config: qaDispatchConfig(mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")), 10),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		NewSender: func(config.Target) (dispatcher.Sender, error) {
			return sender, nil
		},
	})
	if err != nil {
		t.Fatalf("dispatcher.New: %v", err)
	}
	d.Start()
	t.Cleanup(func() { _ = d.Shutdown(context.Background()) })

	reg := prometheus.NewPedanticRegistry()
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), reg, nil, nil)

	// Attempt 1: the single event is accepted and the worker blocks holding
	// it; the queue is empty from here on.
	r.AfterPoll(context.Background(), "billing", newTrackedSpy().tracked, qaEnqueue(d, "billing"))
	select {
	case <-sender.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker never picked up the first batch")
	}

	// Attempt 2: the first 500-batch fits the empty queue, the following nine
	// overflow it and drop whole.
	r.Trigger("billing")
	r.AfterPoll(context.Background(), "billing", newTrackedSpy().tracked, qaEnqueue(d, "billing"))

	release()
	_ = d.Shutdown(context.Background())

	s := qaWaitDispatcher(t, d, "billing", func(s dispatcher.Status) bool { return s.Sent == 501 })
	if s.Dropped != 4500 {
		t.Fatalf("dropped = %d, want 4500 (one batch fits, nine drop whole)", s.Dropped)
	}
	if s.Failed != 0 {
		t.Fatalf("failed = %d, want 0: queue drops are not failures", s.Failed)
	}
	if s.QueueDepth != 0 {
		t.Fatalf("queue depth = %d, want 0 after the drain", s.QueueDepth)
	}
	// The reconciler counts emitted events regardless of the dispatcher's
	// drops: nothing crashed, nothing under-reported.
	if st := findStatus(t, r, "billing"); st.Result != ResultOK || st.Resolved != total {
		t.Fatalf("reconciler status = %+v, want ok with %d emitted", st, total)
	}
}

// TestQAHTTPStatusesProduceErrorMetric walks the failure statuses the task
// names: every one of 500, 429, 401, 400 and 302 is an error result, carries
// the sanitized reason, emits nothing and bumps the error metric once.
func TestQAHTTPStatusesProduceErrorMetric(t *testing.T) {
	t.Parallel()
	for _, code := range []int{
		http.StatusInternalServerError,
		http.StatusTooManyRequests,
		http.StatusUnauthorized,
		http.StatusBadRequest,
		http.StatusFound,
	} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			t.Parallel()
			fake := newFakeKeep(t, func(int, fakeQuery) (int, string) {
				return code, `{"detail":"body must stay secret"}`
			})
			reg := prometheus.NewPedanticRegistry()
			r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
				newKeepClientFor(t, fake.srv.URL), reg, nil, nil)

			emit := &emitRecorder{}
			r.AfterPoll(context.Background(), "billing", newTrackedSpy("fp-1").tracked, emit.emit)

			if n := emit.count(); n != 0 {
				t.Fatalf("emitted %d batches, want none", n)
			}
			s := findStatus(t, r, "billing")
			if s.Result != ResultError {
				t.Fatalf("status = %+v, want an error result", s)
			}
			if want := fmt.Sprintf("keep: unexpected status %d", code); s.Reason != want {
				t.Errorf("Reason = %q, want %q", s.Reason, want)
			}
			if s.LastAttempt.IsZero() {
				t.Error("LastAttempt not recorded on the failed attempt")
			}
			if v := metricValue(t, reg, "billing", ResultError); v != 1 {
				t.Errorf("metric error = %v, want 1", v)
			}
		})
	}
}

// TestQAResultsNullPageIsCleanOk pins that a page whose results array is
// JSON null decodes as empty: a clean ok result, no events.
func TestQAResultsNullPageIsCleanOk(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) {
		return http.StatusOK, `{"limit":1000,"offset":0,"count":0,"results":null}`
	})
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), prometheus.NewPedanticRegistry(), nil, nil)

	emit := &emitRecorder{}
	r.AfterPoll(context.Background(), "billing", newTrackedSpy("fp-1").tracked, emit.emit)

	if n := emit.count(); n != 0 {
		t.Fatalf("emitted %d batches, want none", n)
	}
	s := findStatus(t, r, "billing")
	if s.Result != ResultOK || s.KeepAlerts != 0 || s.Resolved != 0 {
		t.Fatalf("status = %+v, want a clean ok over a null results array", s)
	}
}

// TestQAClientTimeoutIsErrorNotShutdown distinguishes a client timeout from a
// shutdown: the run context stays alive, so the deadline error of the query
// is recorded as a failed attempt (LastAttempt set, error metric bumped,
// retry gated for a minute) - not silently swallowed like a shutdown.
func TestQAClientTimeoutIsErrorNotShutdown(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(n int, _ fakeQuery) (int, string) {
		if n == 1 {
			return http.StatusOK, fakePage(1, 0, []string{"fp-slow-1"})
		}
		return http.StatusOK, fakePage(0, 0, nil)
	})
	t.Cleanup(fake.unblock)
	fake.blockFirst()

	client, err := keep.New(keep.Options{URL: fake.srv.URL, APIKey: testAPIKey, Timeout: 150 * time.Millisecond})
	if err != nil {
		t.Fatalf("keep.New: %v", err)
	}
	clock := newTestClock()
	reg := prometheus.NewPedanticRegistry()
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		client, reg, nil, clock.Now)

	emit := &emitRecorder{}
	r.AfterPoll(context.Background(), "billing", newTrackedSpy("fp-1").tracked, emit.emit)
	// The client already gave up; free the stuck handler before any further
	// request would block on the same release channel.
	fake.unblock()

	if n := emit.count(); n != 0 {
		t.Fatalf("emitted %d batches on a timed-out attempt, want none", n)
	}
	s := findStatus(t, r, "billing")
	if s.Result != ResultError {
		t.Fatalf("status = %+v, want an error result for a client timeout", s)
	}
	if !strings.Contains(s.Reason, "context deadline exceeded") {
		t.Errorf("Reason = %q, want the deadline cause", s.Reason)
	}
	if s.LastAttempt.IsZero() {
		t.Error("LastAttempt not recorded on the timed-out attempt")
	}
	if v := metricValue(t, reg, "billing", ResultError); v != 1 {
		t.Errorf("metric error = %v, want 1", v)
	}

	// Straight after the failure the retry gate holds the step back.
	r.AfterPoll(context.Background(), "billing", newTrackedSpy("fp-1").tracked, emit.emit)
	if n := fake.count(); n != 1 {
		t.Fatalf("requests = %d, want 1 before the retry delay", n)
	}

	// One minute later the failed attempt is retried - and succeeds.
	clock.Add(time.Minute)
	r.AfterPoll(context.Background(), "billing", newTrackedSpy("fp-1").tracked, emit.emit)
	if n := fake.count(); n != 2 {
		t.Fatalf("requests = %d, want 2 after the retry delay", n)
	}
	if s := findStatus(t, r, "billing"); s.Result != ResultOK {
		t.Fatalf("status after the retry = %+v, want ok", s)
	}
}

// TestQAStatusesReadWhileStepInFlight hammers Statuses() from another
// goroutine while an attempt is in flight: the atomic snapshot must never
// block the reader and the final status must be complete (-race watches the
// pointer swaps).
func TestQAStatusesReadWhileStepInFlight(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) {
		return http.StatusOK, fakePage(1, 0, []string{"fp-reader-1"})
	})
	fake.blockFirst()
	t.Cleanup(fake.unblock)

	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), prometheus.NewPedanticRegistry(), nil, nil)

	stop := make(chan struct{})
	reads := make(chan int, 1)
	go func() {
		n := 0
		for {
			select {
			case <-stop:
				reads <- n
				return
			default:
				_ = r.Statuses()
				n++
			}
		}
	}()

	done := make(chan struct{})
	emit := &emitRecorder{}
	go func() {
		defer close(done)
		r.AfterPoll(context.Background(), "billing", newTrackedSpy().tracked, emit.emit)
	}()

	time.Sleep(50 * time.Millisecond)
	fake.unblock()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("AfterPoll did not return")
	}
	close(stop)
	if n := <-reads; n == 0 {
		t.Error("the reader goroutine never ran")
	}

	s := findStatus(t, r, "billing")
	if s.Result != ResultOK || s.Resolved != 1 || s.LastAttempt.IsZero() {
		t.Fatalf("status = %+v, want a complete ok snapshot", s)
	}
}

// TestQATriggerDuringInFlightStep pins that a Trigger arriving while an
// attempt is in flight is not lost: it fires the next poll right away.
func TestQATriggerDuringInFlightStep(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(int, fakeQuery) (int, string) {
		return http.StatusOK, fakePage(1, 0, []string{"fp-trigger-1"})
	})
	fake.blockFirst()
	t.Cleanup(fake.unblock)

	clock := newTestClock()
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), prometheus.NewPedanticRegistry(), nil, clock.Now)

	done := make(chan struct{})
	emit := &emitRecorder{}
	go func() {
		defer close(done)
		r.AfterPoll(context.Background(), "billing", newTrackedSpy().tracked, emit.emit)
	}()

	deadline := time.Now().Add(5 * time.Second)
	for fake.count() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	r.Trigger("billing") // arrives while the query is in flight
	fake.unblock()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("AfterPoll did not return")
	}

	// The very next poll must run the step again through the trigger, even
	// though the interval is far from over.
	r.AfterPoll(context.Background(), "billing", newTrackedSpy().tracked, emit.emit)
	if n := fake.count(); n != 2 {
		t.Fatalf("requests = %d, want 2: the in-flight trigger must not be lost", n)
	}
}

// TestQATwoTargetsConcurrentOnOneFakeKeep reconciles two targets at the same
// time against one fake Keep that routes by the provider id inside the CEL:
// both get their own orphans and nothing crosses over (-race watches the
// shared fake and reconciler state).
func TestQATwoTargetsConcurrentOnOneFakeKeep(t *testing.T) {
	t.Parallel()
	fake := newFakeKeep(t, func(_ int, req fakeQuery) (int, string) {
		if strings.Contains(req.CEL, `"prov-billing"`) {
			return http.StatusOK, fakePage(2, 0, []string{"fp-kept-b", "fp-billing-orphan"})
		}
		return http.StatusOK, fakePage(2, 0, []string{"fp-kept-w", "fp-web-orphan"})
	})
	reg := prometheus.NewPedanticRegistry()
	r := newReconciler(t, mkCfg(10*time.Minute, true,
		mkTarget("billing", "prov-billing"), mkTarget("web", "prov-web")),
		newKeepClientFor(t, fake.srv.URL), reg, nil, nil)

	billing := &emitRecorder{}
	web := &emitRecorder{}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		r.AfterPoll(context.Background(), "billing", newTrackedSpy("fp-kept-b").tracked, billing.emit)
	}()
	go func() {
		defer wg.Done()
		r.AfterPoll(context.Background(), "web", newTrackedSpy("fp-kept-w").tracked, web.emit)
	}()
	wg.Wait()

	if n := fake.count(); n != 2 {
		t.Fatalf("keep requests = %d, want one per target", n)
	}
	assertSingleResolved := func(rec *emitRecorder, fp, name string) {
		t.Helper()
		batches := rec.all()
		if len(batches) != 1 || len(batches[0]) != 1 || batches[0][0].Alert.Fingerprint != fp {
			t.Fatalf("%s batches = %+v, want one resolved event for %s", name, batches, fp)
		}
	}
	assertSingleResolved(billing, "fp-billing-orphan", "billing")
	assertSingleResolved(web, "fp-web-orphan", "web")
	if v := metricValue(t, reg, "billing", ResultOK); v != 1 {
		t.Errorf("billing metric ok = %v, want 1", v)
	}
	if v := metricValue(t, reg, "web", ResultOK); v != 1 {
		t.Errorf("web metric ok = %v, want 1", v)
	}
}

// TestQAHundredThousandAlertsBoundedDecode feeds 100 000 alerts of a few
// labels each through the real client in 100 full pages (the page cap
// boundary) and pins the orphan math on the other side: 99 999 match,
// exactly the missing one is resolved. The decode cost and memory stay
// bounded by construction; the test only asserts it completes with the
// right numbers. The per-alert label count is kept small so the page cap
// boundary is exercised in seconds even under -race.
func TestQAHundredThousandAlertsBoundedDecode(t *testing.T) {
	if testing.Short() {
		t.Skip("large decode test skipped in short mode")
	}
	t.Parallel()
	const total = 100000
	const perPage = 1000 // ActiveAlerts' page size; exactly the 100-page cap
	const labelsPerAlert = 5

	var labelsBuilder strings.Builder
	labelsBuilder.WriteString("{")
	for i := 0; i < labelsPerAlert; i++ {
		if i > 0 {
			labelsBuilder.WriteString(",")
		}
		fmt.Fprintf(&labelsBuilder, `"k%02d":"v"`, i)
	}
	labelsBuilder.WriteString("}")
	labelsJSON := labelsBuilder.String()

	missing := 50000
	fake := newFakeKeep(t, func(_ int, req fakeQuery) (int, string) {
		start := req.Offset
		var b strings.Builder
		fmt.Fprintf(&b, `{"limit":%d,"offset":%d,"count":%d,"results":[`, perPage, start, total)
		for i := 0; i < perPage; i++ {
			idx := start + i
			if idx >= total {
				break
			}
			if i > 0 {
				b.WriteString(",")
			}
			fmt.Fprintf(&b, `{"fingerprint":"q-%06d","status":"firing","labels":%s,"annotations":{},"startsAt":"2026-01-01T12:00:00Z","endsAt":null}`, idx, labelsJSON)
		}
		b.WriteString("]}")
		return http.StatusOK, b.String()
	})

	tracked := make(map[string]struct{}, total-1)
	for i := 0; i < total; i++ {
		if i == missing {
			continue
		}
		tracked[fmt.Sprintf("q-%06d", i)] = struct{}{}
	}

	clock := newTestClock()
	reg := prometheus.NewPedanticRegistry()
	r := newReconciler(t, mkCfg(10*time.Minute, true, mkTarget("billing", "prov-1")),
		newKeepClientFor(t, fake.srv.URL), reg, nil, clock.Now)

	emit := &emitRecorder{}
	r.AfterPoll(context.Background(), "billing", func() map[string]struct{} { return tracked }, emit.emit)

	if n := fake.count(); n != total/perPage {
		t.Fatalf("requests = %d, want %d (the count rule must stop exactly at the page cap)", n, total/perPage)
	}
	batches := emit.all()
	if len(batches) != 1 || len(batches[0]) != 1 {
		t.Fatalf("got %d batches with %d events in the first, want one batch with one event", len(batches), len(batches[0]))
	}
	if batches[0][0].Alert.Fingerprint != fmt.Sprintf("q-%06d", missing) {
		t.Fatalf("resolved = %q, want exactly the missing q-%06d", batches[0][0].Alert.Fingerprint, missing)
	}
	s := findStatus(t, r, "billing")
	if s.Result != ResultOK || s.KeepAlerts != total || s.Matched != total-1 || s.Resolved != 1 {
		t.Fatalf("status = %+v, want ok with %d keep alerts, %d matched, 1 resolved", s, total, total-1)
	}
}
