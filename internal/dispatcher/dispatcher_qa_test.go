// QA tests complementing dispatcher_test.go and integration_test.go: the full
// retry classification matrix through the dispatcher (FR-C4), queue
// accounting under concurrent producers (FR-C4, FR-P7), per-target
// independence over one shared Keep URL, prompt shutdown during a default
// backoff wait (acceptance 14), ordered delivery of three batches across a
// 503 outage (FR-P7, acceptance 5), the scale budget of 50 targets with 5000
// alerts each, and the secret-free guarantee for Statuses() and dispatcher
// logs (section 7).
package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/keep"
	"github.com/BigKAA/amrelay/internal/state"
)

// TestQARetryMatrixThroughDispatcher walks every interesting status code
// through a dispatcher with a scripted sender. Permanent codes (all 4xx
// except 408/429, and any 3xx) get exactly one attempt, the batch is counted
// as failed with reason rejected, and the queue continues with the next
// batch. Retryable codes (408, 429, every 5xx) repeat the same batch until
// Keep accepts; nothing is lost while retrying.
func TestQARetryMatrixThroughDispatcher(t *testing.T) {
	t.Parallel()

	permanent := []int{302, 400, 401, 403, 404, 409}
	retryable := []int{408, 429, 500, 502, 503, 504}

	for _, code := range permanent {
		t.Run("permanent/"+strconv.Itoa(code), func(t *testing.T) {
			t.Parallel()
			reg := prometheus.NewRegistry()
			cfg := testConfig("http://keep.example:8080", 10, "billing")
			sender := &funcSender{fn: func(_ context.Context, attempt int, _ string) error {
				if attempt == 1 {
					return &keep.HTTPError{StatusCode: code}
				}
				return nil
			}}
			d, logs := newDispatcher(t, Options{
				Config:   cfg,
				Registry: reg,
				NewSender: func(_ config.Target) (Sender, error) {
					return sender, nil
				},
				Backoff: func(int) time.Duration { return time.Millisecond },
			})
			d.Start()
			t.Cleanup(cleanupShutdown(d))

			// Batch 1 is rejected on the first attempt.
			if !d.Enqueue("billing", batch(state.StatusFiring, "fp-m1", "fp-m2")) {
				t.Fatal("enqueue batch 1 failed")
			}
			rejected := waitForStatus(t, d, "billing", func(s Status) bool { return s.Failed == 2 })
			// The rejection must name the status while it is the last failure;
			// the follow-up success below clears LastError by contract.
			if !strings.Contains(rejected.LastError, strconv.Itoa(code)) {
				t.Errorf("last error after the rejection = %q, want it to name the status %d", rejected.LastError, code)
			}

			// The queue continues: the next batch goes out on the sender's
			// second attempt.
			if !d.Enqueue("billing", batch(state.StatusFiring, "fp-m3")) {
				t.Fatal("enqueue batch 2 failed")
			}
			waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 1 })

			calls := sender.recorded()
			if len(calls) != 2 {
				t.Fatalf("send calls = %d, want exactly one attempt for the rejected batch and one for the next (2)", len(calls))
			}
			if !strings.Contains(calls[0].body, "fp-m1") || strings.Contains(calls[0].body, "fp-m3") {
				t.Errorf("first request body carries the wrong batch: %s", calls[0].body)
			}
			if !strings.Contains(calls[1].body, "fp-m3") {
				t.Errorf("second request body carries the wrong batch: %s", calls[1].body)
			}

			s := findStatus(t, d.Statuses(), "billing")
			if s.Retries != 0 || s.Dropped != 0 || s.Failed != 2 {
				t.Errorf("status = %+v, want no retries (a permanent rejection is not a retry), nothing dropped, 2 failed", s)
			}
			if logs.count(slog.LevelError, "event batch rejected") != 1 {
				t.Errorf("rejection error logs = %d, want 1", logs.count(slog.LevelError, "event batch rejected"))
			}

			if v, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonRejected}); !ok || v != 2 {
				t.Errorf("failed{rejected} = %v (found %v), want 2", v, ok)
			}
			if _, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonError}); ok {
				t.Error("failed{error} sample exists for a permanent code, want none")
			}
			if v, ok := sampleValue(t, reg, MetricEventsSentTotal, map[string]string{"target": "billing"}); !ok || v != 1 {
				t.Errorf("sent = %v (found %v), want 1", v, ok)
			}
			if _, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonShutdown}); ok {
				t.Error("failed{shutdown} sample exists, want none")
			}
			if _, ok := sampleValue(t, reg, MetricEventsDroppedTotal, map[string]string{"target": "billing"}); ok {
				t.Error("dropped sample exists, want none")
			}
		})
	}

	for _, code := range retryable {
		t.Run("retryable/"+strconv.Itoa(code), func(t *testing.T) {
			t.Parallel()
			reg := prometheus.NewRegistry()
			cfg := testConfig("http://keep.example:8080", 10, "billing")
			sender := &funcSender{fn: func(_ context.Context, attempt int, _ string) error {
				if attempt <= 3 {
					return &keep.HTTPError{StatusCode: code}
				}
				return nil
			}}
			d, _ := newDispatcher(t, Options{
				Config:   cfg,
				Registry: reg,
				NewSender: func(_ config.Target) (Sender, error) {
					return sender, nil
				},
				Backoff: func(int) time.Duration { return time.Millisecond },
			})
			d.Start()
			t.Cleanup(cleanupShutdown(d))

			if !d.Enqueue("billing", batch(state.StatusFiring, "fp-r1", "fp-r2")) {
				t.Fatal("enqueue failed")
			}
			waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 2 })

			calls := sender.recorded()
			if len(calls) != 4 {
				t.Fatalf("send calls = %d, want the 3 failed attempts plus the delivery (4)", len(calls))
			}
			for i, call := range calls {
				if !strings.Contains(call.body, "fp-r1") || !strings.Contains(call.body, "fp-r2") {
					t.Errorf("attempt %d carried a different payload: %s", i+1, call.body)
				}
			}

			s := findStatus(t, d.Statuses(), "billing")
			if s.Retries != 3 || s.Failed != 0 || s.Dropped != 0 || s.Sent != 2 {
				t.Errorf("status = %+v, want 3 retries, nothing lost, 2 sent", s)
			}

			if v, ok := sampleValue(t, reg, MetricEventsSentTotal, map[string]string{"target": "billing"}); !ok || v != 2 {
				t.Errorf("sent = %v (found %v), want 2", v, ok)
			}
			// Every retryable failed attempt counts the batch under the error
			// reason: 3 failed attempts over the 2-event batch.
			if v, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonError}); !ok || v != 6 {
				t.Errorf("failed{error} = %v (found %v), want 3 failed attempts over the 2-event batch", v, ok)
			}
			if _, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonRejected}); ok {
				t.Error("failed{rejected} sample exists for a retryable code, want none")
			}
			if _, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonShutdown}); ok {
				t.Error("failed{shutdown} sample exists, want none")
			}
		})
	}
}

// TestQAQueueAccountingRace hammers one target queue from several producer
// goroutines while the worker drains. Afterwards sent + failed + dropped +
// depth must equal the number of submitted events, the depth must never go
// negative, and no event may be delivered twice.
func TestQAQueueAccountingRace(t *testing.T) {
	t.Parallel()
	const (
		producers          = 8
		batchesPerProducer = 150
		batchSize          = 4
	)
	total := producers * batchesPerProducer * batchSize

	cfg := testConfig("http://keep.example:8080", 500, "billing")
	sender := &funcSender{}
	d, _ := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
		Backoff: func(int) time.Duration { return time.Millisecond },
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	var submitted, accepted int64
	var mu sync.Mutex
	var wg sync.WaitGroup
	minDepth := int64(1 << 62)
	var minDepthMu sync.Mutex

	producersDone := make(chan struct{})
	observerDone := make(chan struct{})
	go func() {
		defer close(observerDone)
		for {
			// No t functions here: this runs on its own goroutine.
			for _, s := range d.Statuses() {
				if s.Target != "billing" {
					continue
				}
				minDepthMu.Lock()
				if s.QueueDepth < minDepth {
					minDepth = s.QueueDepth
				}
				minDepthMu.Unlock()
			}
			select {
			case <-producersDone:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()

	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < batchesPerProducer; i++ {
				fps := make([]string, 0, batchSize)
				for j := 0; j < batchSize; j++ {
					fps = append(fps, fmt.Sprintf("fp-%d-%d-%d", p, i, j))
				}
				mu.Lock()
				submitted += batchSize
				mu.Unlock()
				if d.Enqueue("billing", batch(state.StatusFiring, fps...)) {
					mu.Lock()
					accepted += batchSize
					mu.Unlock()
				}
			}
		}(p)
	}
	wg.Wait()
	close(producersDone)
	<-observerDone

	// Everything submitted is accounted for once the queue drained.
	deadline := time.Now().Add(30 * time.Second)
	for {
		mu.Lock()
		gotSubmitted, gotAccepted := submitted, accepted
		mu.Unlock()
		s := findStatus(t, d.Statuses(), "billing")
		if s.QueueDepth == 0 && s.Sent+s.Failed+s.Dropped == gotSubmitted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("accounting did not settle: submitted=%d accepted=%d status=%+v", gotSubmitted, gotAccepted, s)
		}
		time.Sleep(5 * time.Millisecond)
	}

	mu.Lock()
	gotSubmitted, gotAccepted := submitted, accepted
	mu.Unlock()
	minDepthMu.Lock()
	gotMinDepth := minDepth
	minDepthMu.Unlock()

	s := findStatus(t, d.Statuses(), "billing")
	if s.QueueDepth != 0 {
		t.Errorf("queue depth = %d, want 0 after the drain", s.QueueDepth)
	}
	if s.Sent != gotAccepted {
		t.Errorf("sent = %d, want every accepted event delivered once (%d)", s.Sent, gotAccepted)
	}
	if s.Failed != 0 {
		t.Errorf("failed = %d, want 0: Keep answered 202 to everything", s.Failed)
	}
	if s.Sent+s.Failed+s.Dropped != gotSubmitted {
		t.Errorf("sent(%d) + failed(%d) + dropped(%d) = %d, want the submitted %d",
			s.Sent, s.Failed, s.Dropped, s.Sent+s.Failed+s.Dropped, gotSubmitted)
	}
	if s.Dropped != gotSubmitted-gotAccepted {
		t.Errorf("dropped = %d, want the not-accepted %d", s.Dropped, gotSubmitted-gotAccepted)
	}
	if gotMinDepth < 0 {
		t.Errorf("queue depth dipped to %d during the run, want never negative", gotMinDepth)
	}

	// No event delivered twice: every recorded request body carries each
	// fingerprint exactly once per event. One delivered event renders the
	// fingerprint twice (labels.instance and the fingerprint field), so two
	// occurrences across all bodies mean exactly one delivery.
	pattern := regexp.MustCompile(`fp-\d+-\d+-\d+`)
	counts := make(map[string]int, total)
	for _, call := range sender.recorded() {
		for _, fp := range pattern.FindAllString(call.body, -1) {
			counts[fp]++
		}
	}
	if len(counts) != int(gotAccepted) {
		t.Errorf("distinct delivered fingerprints = %d, want %d", len(counts), gotAccepted)
	}
	for fp, n := range counts {
		if n != 2 {
			t.Errorf("fingerprint %s appears %d times across the deliveries, want exactly 2 (one delivery)", fp, n)
		}
	}
}

// TestQASharedKeepURLIndependentTargets runs two targets through the default
// sender against one shared Keep URL that answers 401 forever to the first
// target's provider: the second target keeps delivering, and the rejected
// batches are counted per target with the rejected reason.
func TestQASharedKeepURLIndependentTargets(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("provider_id") == "prov-a" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(srv.Close)

	cfg := testConfig(srv.URL, 10, "aaa", "bbb")
	cfg.Targets[0].Keep.ProviderID = "prov-a"
	cfg.Targets[1].Keep.ProviderID = "prov-b"
	d, _ := newDispatcher(t, Options{
		Config:   cfg,
		Registry: reg,
		Backoff:  func(int) time.Duration { return 2 * time.Millisecond },
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("aaa", batch(state.StatusFiring, "fp-a1", "fp-a2")) {
		t.Fatal("enqueue to aaa failed")
	}
	if !d.Enqueue("bbb", batch(state.StatusFiring, "fp-b1", "fp-b2", "fp-b3")) {
		t.Fatal("enqueue to bbb failed")
	}

	// bbb delivers through the same URL while aaa is rejected.
	b := waitForStatus(t, d, "bbb", func(s Status) bool { return s.Sent == 3 })
	if b.Retries != 0 || b.Failed != 0 {
		t.Errorf("bbb status = %+v, want a clean delivery", b)
	}
	a := waitForStatus(t, d, "aaa", func(s Status) bool { return s.Failed == 2 })
	if a.Sent != 0 {
		t.Errorf("aaa status = %+v, want the batch rejected permanently", a)
	}

	if v, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "aaa", "reason": ReasonRejected}); !ok || v != 2 {
		t.Errorf("failed{aaa,rejected} = %v (found %v), want 2", v, ok)
	}
	if v, ok := sampleValue(t, reg, MetricEventsSentTotal, map[string]string{"target": "bbb"}); !ok || v != 3 {
		t.Errorf("sent{bbb} = %v (found %v), want 3", v, ok)
	}
}

// TestQABackoffCancellationPrompt shuts a dispatcher down while its worker
// sits in a default backoff wait (not inside a send): the wait is cut short
// and Shutdown returns with the context error well within the schedule's 1s
// first step, the failed attempt is counted under the error reason, the batch
// is counted as lost at shutdown on the registry, and no further send attempt
// happens after the aborted one.
func TestQABackoffCancellationPrompt(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	cfg := testConfig("http://keep.example:8080", 10, "billing")
	sender := &funcSender{fn: func(context.Context, int, string) error {
		return &keep.HTTPError{StatusCode: http.StatusInternalServerError}
	}}
	// No injected Backoff: the default 1s, 2s, 4s ... schedule is in effect.
	d, _ := newDispatcher(t, Options{
		Config:   cfg,
		Registry: reg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-b1", "fp-b2")) {
		t.Fatal("enqueue failed")
	}
	waitUntil(t, "the first failed attempt", func() bool {
		return len(sender.recorded()) == 1
	})

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := d.Shutdown(ctx)
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown err = %v, want the budget deadline", err)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("Shutdown returned after %s, want the backoff wait cut short by the budget", elapsed)
	}
	s := findStatus(t, d.Statuses(), "billing")
	if s.Failed != 2 || s.Sent != 0 || s.QueueDepth != 0 {
		t.Errorf("status = %+v, want the in-flight batch counted as lost at shutdown", s)
	}
	// The budget landed inside the backoff wait: the 500 attempt is counted
	// under the error reason and the batch is lost under the shutdown reason.
	if v, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonShutdown}); !ok || v != 2 {
		t.Errorf("failed{shutdown} = %v (found %v), want the 2-event batch", v, ok)
	}
	if v, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonError}); !ok || v != 2 {
		t.Errorf("failed{error} = %v (found %v), want the failed 500 attempt of the 2-event batch", v, ok)
	}
	// No further send attempt after the aborted one.
	if calls := len(sender.recorded()); calls != 1 {
		t.Errorf("send calls = %d, want exactly the aborted attempt with the shutdown landing in the backoff wait", calls)
	}
}

// TestQAThreeBatchesSurvive503OutageInOrder queues three batches while Keep
// answers 503, then accepts: exactly four requests happen (the head batch
// retried once, then the three batches), in order, each carrying exactly its
// own batch and nothing merged or split.
func TestQAThreeBatchesSurvive503OutageInOrder(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 10, "billing")
	proceed := make(chan struct{})
	sender := &funcSender{fn: func(ctx context.Context, attempt int, _ string) error {
		if attempt == 1 {
			// Hold the head batch until all three batches are queued.
			select {
			case <-proceed:
			case <-ctx.Done():
				return ctx.Err()
			}
			return &keep.HTTPError{StatusCode: http.StatusServiceUnavailable}
		}
		return nil
	}}
	d, _ := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
		Backoff: func(int) time.Duration { return 2 * time.Millisecond },
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-o1")) {
		t.Fatal("enqueue batch 1 failed")
	}
	waitUntil(t, "the head batch to be popped and held", func() bool {
		return len(sender.recorded()) == 1
	})
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-o2a", "fp-o2b")) {
		t.Fatal("enqueue batch 2 failed")
	}
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-o3a", "fp-o3b", "fp-o3c")) {
		t.Fatal("enqueue batch 3 failed")
	}

	close(proceed)
	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 6 && s.QueueDepth == 0 })

	calls := sender.recorded()
	if len(calls) != 4 {
		t.Fatalf("send calls = %d, want the held attempt, its retry and one request per queued batch (4)", len(calls))
	}
	wantBodies := []struct {
		contains []string
		lacks    []string
	}{
		{contains: []string{"fp-o1"}, lacks: []string{"fp-o2", "fp-o3"}},
		{contains: []string{"fp-o1"}, lacks: []string{"fp-o2", "fp-o3"}},
		{contains: []string{"fp-o2a", "fp-o2b"}, lacks: []string{"fp-o1", "fp-o3"}},
		{contains: []string{"fp-o3a", "fp-o3b", "fp-o3c"}, lacks: []string{"fp-o1", "fp-o2"}},
	}
	for i, want := range wantBodies {
		for _, frag := range want.contains {
			if !strings.Contains(calls[i].body, frag) {
				t.Errorf("request %d misses %q: %s", i+1, frag, calls[i].body)
			}
		}
		for _, frag := range want.lacks {
			if strings.Contains(calls[i].body, frag) {
				t.Errorf("request %d carries foreign %q: %s", i+1, frag, calls[i].body)
			}
		}
	}

	s := findStatus(t, d.Statuses(), "billing")
	if s.Failed != 0 || s.Dropped != 0 || s.Retries != 1 {
		t.Errorf("status = %+v, want nothing lost, one retry", s)
	}
}

// callCountingSender counts deliveries without keeping the bodies, so the
// scale test does not hold hundreds of rendered payloads in memory.
type callCountingSender struct {
	mu    sync.Mutex
	calls int
	bytes int64
}

func (s *callCountingSender) SendPrometheusEvent(_ context.Context, _ keep.Provider, body []byte) error {
	return s.count(body)
}

func (s *callCountingSender) SendGenericEvent(_ context.Context, _ keep.Provider, body []byte) error {
	return s.count(body)
}

func (s *callCountingSender) count(body []byte) error {
	s.mu.Lock()
	s.calls++
	s.bytes += int64(len(body))
	s.mu.Unlock()
	return nil
}

func (s *callCountingSender) snapshot() (int, int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls, s.bytes
}

// TestQAScaleFiftyTargetsFiveThousandAlerts runs the scale budget of the
// specification: 50 targets, 5000 alerts per target, one batch each. Every
// target delivers its batch as exactly one request and the dispatcher keeps
// the per-target accounting.
func TestQAScaleFiftyTargetsFiveThousandAlerts(t *testing.T) {
	t.Parallel()
	const (
		targets    = 50
		alertsEach = 5000
	)
	names := make([]string, 0, targets)
	for i := 0; i < targets; i++ {
		names = append(names, fmt.Sprintf("t%02d", i))
	}
	cfg := testConfig("http://keep.example:8080", alertsEach+1000, names...)
	sender := &callCountingSender{}
	d, _ := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
	})

	fps := make([]string, 0, alertsEach)
	for i := 0; i < alertsEach; i++ {
		fps = append(fps, "fp")
	}
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	for _, name := range names {
		if !d.Enqueue(name, batch(state.StatusFiring, fps...)) {
			t.Fatalf("enqueue to %s failed", name)
		}
	}

	deadline := time.Now().Add(120 * time.Second)
	for {
		all := true
		for _, s := range d.Statuses() {
			if s.Sent != alertsEach {
				all = false
				break
			}
		}
		if all {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("targets did not drain within the budget; statuses: %+v", d.Statuses())
		}
		time.Sleep(20 * time.Millisecond)
	}

	calls, bytes := sender.snapshot()
	if calls != targets {
		t.Errorf("send calls = %d, want one request per target (%d)", calls, targets)
	}
	if bytes < int64(targets)*int64(alertsEach)*10 {
		t.Errorf("rendered %d bytes total, want at least 10 bytes per alert", bytes)
	}
	for _, s := range d.Statuses() {
		if s.Failed != 0 || s.Dropped != 0 || s.QueueDepth != 0 || s.Sent != alertsEach {
			t.Errorf("target %s status = %+v, want the full batch delivered", s.Target, s)
		}
	}
}

// TestQAEnqueueAfterShutdownStartedIsNotCounted pins the refusal contract of
// a batch that arrives while Shutdown is already draining: it is refused, and
// it is counted neither as sent, nor as failed, nor as dropped.
func TestQAEnqueueAfterShutdownStartedIsNotCounted(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 10, "billing")
	release := make(chan struct{})
	sender := &funcSender{fn: func(ctx context.Context, _ int, _ string) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	d, _ := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
	})
	d.Start()

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-s1", "fp-s2")) {
		t.Fatal("enqueue batch 1 failed")
	}
	waitUntil(t, "the first send attempt", func() bool { return len(sender.recorded()) == 1 })

	shutdownErr := make(chan error, 1)
	go func() { shutdownErr <- d.Shutdown(context.Background()) }()
	time.Sleep(50 * time.Millisecond)

	if d.Enqueue("billing", batch(state.StatusFiring, "fp-s3")) {
		t.Error("enqueue after Shutdown started was accepted, want refused")
	}

	close(release)
	select {
	case err := <-shutdownErr:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return after the batch was delivered")
	}

	s := findStatus(t, d.Statuses(), "billing")
	if s.Sent != 2 || s.Failed != 0 || s.Dropped != 0 || s.QueueDepth != 0 {
		t.Errorf("status = %+v, want only the accepted batch delivered and nothing counted for the refused one", s)
	}
	if len(sender.recorded()) != 1 {
		t.Errorf("send calls = %d, want 1", len(sender.recorded()))
	}
}

// TestQAConcurrencyInvariantWithShutdownInterleaved hammers one target from
// several producer goroutines while the worker drains and Shutdown
// interleaves mid-stream. Afterwards the accounting invariant holds:
// sent + failed + dropped + depth equals the number of events accepted by
// Enqueue (events refused after shutdown are not counted anywhere), every
// accepted batch is delivered exactly once in the producer's sequence order,
// and refused batches are never delivered.
func TestQAConcurrencyInvariantWithShutdownInterleaved(t *testing.T) {
	t.Parallel()
	const (
		producers          = 8
		batchesPerProducer = 60
		batchSize          = 2
	)

	cfg := testConfig("http://keep.example:8080", 500, "billing")
	sender := &funcSender{}
	d, _ := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
		Backoff: func(int) time.Duration { return time.Millisecond },
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	var mu sync.Mutex
	accepted := make(map[int][]int, producers) // producer -> accepted sequence numbers
	refused := make(map[int][]int, producers)  // producer -> refused sequence numbers

	// Shutdown interleaves mid-stream: it starts once the worker is busy
	// delivering and drains everything accepted within a generous budget.
	producerGate := make(chan struct{})
	shutdownErr := make(chan error, 1)
	go func() {
		<-producerGate
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		shutdownErr <- d.Shutdown(ctx)
	}()

	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for seq := 0; seq < batchesPerProducer; seq++ {
				// Pace the producers so the stream outlasts the shutdown
				// gate: batches enqueued after the shutdown started are
				// refused and must not be counted anywhere.
				time.Sleep(200 * time.Microsecond)
				fps := make([]string, 0, batchSize)
				for j := 0; j < batchSize; j++ {
					fps = append(fps, fmt.Sprintf("fp-%d-%d-%d", p, seq, j))
				}
				ok := d.Enqueue("billing", batch(state.StatusFiring, fps...))
				mu.Lock()
				if ok {
					accepted[p] = append(accepted[p], seq)
				} else {
					refused[p] = append(refused[p], seq)
				}
				mu.Unlock()
			}
		}(p)
	}

	waitUntil(t, "the worker to start delivering", func() bool { return len(sender.recorded()) >= 1 })
	close(producerGate)
	wg.Wait()
	if err := <-shutdownErr; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	mu.Lock()
	acceptedEvents := 0
	refusedBatches := 0
	for p := 0; p < producers; p++ {
		acceptedEvents += len(accepted[p]) * batchSize
		refusedBatches += len(refused[p])
		t.Logf("producer %d: %d batches accepted, %d refused", p, len(accepted[p]), len(refused[p]))
	}
	mu.Unlock()
	// The shutdown gate must have refused something, otherwise the refusal
	// accounting below would be vacuous. Which producers are still enqueueing
	// when the gate closes depends on the scheduler, so only the total is
	// asserted: a slow machine may let a producer finish before the gate.
	if refusedBatches == 0 {
		t.Errorf("the interleaved shutdown refused no batch, want some producers to be refused")
	}

	s := findStatus(t, d.Statuses(), "billing")
	if got := s.Sent + s.Failed + s.Dropped + s.QueueDepth; got != int64(acceptedEvents) {
		t.Errorf("sent(%d) + failed(%d) + dropped(%d) + depth(%d) = %d, want the %d accepted events",
			s.Sent, s.Failed, s.Dropped, s.QueueDepth, got, acceptedEvents)
	}
	if s.QueueDepth != 0 {
		t.Errorf("queue depth = %d, want 0 after Shutdown drained the queues", s.QueueDepth)
	}

	// Every request body is one batch of one producer: collect the delivered
	// sequences per producer in request order.
	pattern := regexp.MustCompile(`fp-(\d+)-(\d+)-\d+`)
	delivered := make([]map[int]bool, producers)
	order := make([][]int, producers)
	for i := range delivered {
		delivered[i] = make(map[int]bool, batchesPerProducer)
	}
	for _, call := range sender.recorded() {
		matches := pattern.FindAllStringSubmatch(call.body, -1)
		if len(matches) == 0 {
			t.Fatalf("a request body carries no tagged event: %s", call.body)
		}
		p, _ := strconv.Atoi(matches[0][1])
		seq, _ := strconv.Atoi(matches[0][2])
		for _, m := range matches {
			mp, _ := strconv.Atoi(m[1])
			ms, _ := strconv.Atoi(m[2])
			if mp != p || ms != seq {
				t.Fatalf("a request body mixes the batches of producers or sequences: %s", call.body)
			}
		}
		order[p] = append(order[p], seq)
		delivered[p][seq] = true
	}

	mu.Lock()
	defer mu.Unlock()
	for p := 0; p < producers; p++ {
		if len(delivered[p]) != len(accepted[p]) {
			t.Errorf("producer %d: %d delivered batches, want exactly the %d accepted ones", p, len(delivered[p]), len(accepted[p]))
			continue
		}
		for _, seq := range accepted[p] {
			if !delivered[p][seq] {
				t.Errorf("producer %d: accepted batch %d was not delivered", p, seq)
			}
		}
		last := -1
		for _, seq := range order[p] {
			if seq <= last {
				t.Errorf("producer %d: delivered sequence %d after %d, want increasing order", p, seq, last)
				break
			}
			last = seq
		}
		for _, seq := range refused[p] {
			if delivered[p][seq] {
				t.Errorf("producer %d: refused batch %d was delivered", p, seq)
			}
		}
	}
}

// qaAPIKey and qaSecretBody are fake secrets for the dispatcher-level secret
// sweep; gosec calls them hardcoded credentials, they are test values.
const (
	qaAPIKey     = "qa-dispatch-api-key-5502"     //nolint:gosec // fake test value
	qaSecretBody = "qa-dispatch-secret-body-7731" //nolint:gosec // fake test value
)

// qaRecordsText renders every captured record into one text blob for secret
// sweeps.
func qaRecordsText(h *recordLog) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var b strings.Builder
	for _, r := range h.records {
		b.WriteString(r.Message)
		r.Attrs(func(a slog.Attr) bool {
			b.WriteString(" ")
			b.WriteString(a.Key)
			b.WriteString("=")
			b.WriteString(a.Value.String())
			return true
		})
		b.WriteString("\n")
	}
	return b.String()
}

// TestQAStatusesAndLogsStaySecretFree runs the dispatcher's default Keep
// client against every failure kind and checks that the API key and the
// response body never reach Statuses() or the captured dispatcher logs.
func TestQAStatusesAndLogsStaySecretFree(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	refusedAddr := ln.Addr().String()
	_ = ln.Close()

	server500 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, qaSecretBody, http.StatusInternalServerError)
	}))
	t.Cleanup(server500.Close)
	server401 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	t.Cleanup(server401.Close)
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(redirectTarget.Close)
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, redirectTarget.URL+"/elsewhere", http.StatusFound)
	}))
	t.Cleanup(redirect.Close)
	badTLS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	// The rejected client handshakes would log TLS errors through the
	// default ErrorLog on every retry; the rejections are the point of this
	// stub.
	badTLS.Config.ErrorLog = log.New(io.Discard, "", 0)
	t.Cleanup(badTLS.Close)
	garbage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("<html>qa-keep-secret-body-991</html>"))
	}))
	t.Cleanup(garbage.Close)

	cases := []struct {
		name     string
		url      string
		wantSend bool // true: the batch must be delivered; false: a failure must surface
	}{
		{name: "connection refused", url: "http://" + refusedAddr, wantSend: false},
		{name: "http 500 with body", url: server500.URL, wantSend: false},
		{name: "http 401", url: server401.URL, wantSend: false},
		{name: "redirect", url: redirect.URL, wantSend: false},
		{name: "bad tls", url: badTLS.URL, wantSend: false},
		{name: "garbage accepted body", url: garbage.URL, wantSend: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := testConfig(tc.url, 10, "billing")
			cfg.Keep.APIKey = qaAPIKey
			d, logs := newDispatcher(t, Options{
				Config:  cfg,
				Backoff: func(int) time.Duration { return 2 * time.Millisecond },
			})
			d.Start()
			t.Cleanup(cleanupShutdown(d))

			if !d.Enqueue("billing", batch(state.StatusFiring, "fp-q1", "fp-q2")) {
				t.Fatal("enqueue failed")
			}

			if tc.wantSend {
				waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 2 })
				s := findStatus(t, d.Statuses(), "billing")
				if s.LastError != "" {
					t.Errorf("last error = %q, want empty after a delivery", s.LastError)
				}
			} else {
				waitForStatus(t, d, "billing", func(s Status) bool { return s.LastError != "" })
			}

			for _, s := range d.Statuses() {
				if strings.Contains(s.LastError, qaAPIKey) {
					t.Errorf("Statuses() last error leaks the api key: %q", s.LastError)
				}
				if strings.Contains(s.LastError, qaSecretBody) {
					t.Errorf("Statuses() last error leaks the response body: %q", s.LastError)
				}
			}
			captured := qaRecordsText(logs)
			if strings.Contains(captured, qaAPIKey) {
				t.Errorf("dispatcher logs leak the api key:\n%s", captured)
			}
			if strings.Contains(captured, qaSecretBody) {
				t.Errorf("dispatcher logs leak the response body:\n%s", captured)
			}
		})
	}
}
