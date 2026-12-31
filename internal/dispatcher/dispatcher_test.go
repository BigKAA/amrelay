// Unit tests for the dispatcher: queue mechanics, retries, shutdown
// semantics, statuses and metrics, all against fake senders. The scenarios
// over a real Keep client run in integration_test.go.
package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/keep"
	"github.com/BigKAA/amrelay/internal/state"
)

// testStart is the alert start time used across the dispatcher tests.
var testStart = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// recordLog captures slog records for assertions.
type recordLog struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *recordLog) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r.Clone())
	return nil
}

func (h *recordLog) Enabled(_ context.Context, _ slog.Level) bool { return true }

func (h *recordLog) WithAttrs(attrs []slog.Attr) slog.Handler {
	return h
}

func (h *recordLog) WithGroup(name string) slog.Handler {
	return h
}

// count returns the number of records at the level carrying msg.
func (h *recordLog) count(level slog.Level, msg string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, r := range h.records {
		if r.Level == level && r.Message == msg {
			n++
		}
	}
	return n
}

// fakeCall is one recorded send.
type fakeCall struct {
	provider keep.Provider
	body     string
}

// funcSender delegates every send to fn and records the calls. fn receives
// the request context (a well-behaved fake aborts on ctx.Done) and the
// one-based attempt number for this sender. Both sender methods record the
// same way: the dispatcher tests assert on bodies and providers, and the
// route under test decides which method carries them.
type funcSender struct {
	mu    sync.Mutex
	calls []fakeCall
	fn    func(ctx context.Context, attempt int, body string) error
}

func (s *funcSender) SendPrometheusEvent(ctx context.Context, p keep.Provider, body []byte) error {
	return s.record(ctx, p, body)
}

func (s *funcSender) SendGenericEvent(ctx context.Context, p keep.Provider, body []byte) error {
	return s.record(ctx, p, body)
}

func (s *funcSender) record(ctx context.Context, p keep.Provider, body []byte) error {
	s.mu.Lock()
	attempt := len(s.calls) + 1
	s.calls = append(s.calls, fakeCall{provider: p, body: string(body)})
	fn := s.fn
	s.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn(ctx, attempt, string(body))
}

// recorded returns a copy of the recorded calls.
func (s *funcSender) recorded() []fakeCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]fakeCall, len(s.calls))
	copy(out, s.calls)
	return out
}

// event builds one event with a distinct fingerprint.
func event(status, fingerprint string) state.Event {
	return state.Event{
		Status: status,
		Alert: alertmanager.Alert{
			Labels:      map[string]string{"alertname": "TestAlert", "instance": fingerprint},
			Annotations: map[string]string{"summary": "s"},
			StartsAt:    testStart,
			Fingerprint: fingerprint,
		},
		DetectedAt: testStart.Add(time.Minute),
	}
}

// batch builds one batch of events sharing a status.
func batch(status string, fps ...string) []state.Event {
	out := make([]state.Event, 0, len(fps))
	for _, fp := range fps {
		out = append(out, event(status, fp))
	}
	return out
}

// testConfig builds a hand-made configuration with the given targets and
// queue size. The keep URL is only used by the default sender; tests that
// inject fakes can pass any value.
func testConfig(keepURL string, queueSize int, targets ...string) *config.Config {
	cfg := &config.Config{
		Mode:            state.ModeClassic,
		Keep:            config.Keep{URL: keepURL, APIKey: "keep-key"},
		QueueSize:       queueSize,
		PollInterval:    config.Duration{Duration: time.Second},
		ResolveAfter:    1,
		ShutdownTimeout: config.Duration{Duration: 5 * time.Second},
	}
	for _, name := range targets {
		cfg.Targets = append(cfg.Targets, config.Target{
			Name:          name,
			URLs:          []string{"http://am.example:9093"},
			Timeout:       config.Duration{Duration: 5 * time.Second},
			PollInterval:  config.Duration{Duration: time.Second},
			LabelConflict: "override",
		})
	}
	return cfg
}

// newDispatcher builds a dispatcher over the given options, failing the test
// on a constructor error, together with its captured log.
func newDispatcher(t *testing.T, opts Options) (*Dispatcher, *recordLog) {
	t.Helper()
	logs := &recordLog{}
	if opts.Logger == nil {
		opts.Logger = slog.New(logs)
	}
	d, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return d, logs
}

// findStatus returns the status of one target.
func findStatus(t *testing.T, statuses []Status, target string) Status {
	t.Helper()
	for _, s := range statuses {
		if s.Target == target {
			return s
		}
	}
	t.Fatalf("no status for target %q in %+v", target, statuses)
	return Status{}
}

// waitForStatus polls the statuses until pred accepts the target status.
func waitForStatus(t *testing.T, d *Dispatcher, target string, pred func(Status) bool) Status {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var last Status
	for time.Now().Before(deadline) {
		last = findStatus(t, d.Statuses(), target)
		if pred(last) {
			return last
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("target %q did not reach the expected status within 5s; last: %+v", target, last)
	return Status{}
}

// waitUntil polls pred until it accepts or the deadline passes.
func waitUntil(t *testing.T, what string, pred func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if pred() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("%s did not happen within 5s", what)
}

// cleanupShutdown shuts the dispatcher down within a bounded budget as a
// test cleanup, so a failing test cannot hang on a worker stuck retrying a
// Keep that never comes back.
func cleanupShutdown(d *Dispatcher) func() {
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = d.Shutdown(ctx)
	}
}

// TestEnqueueQueueMechanics checks the acceptance rules without any worker
// running: an oversized batch is accepted into an empty queue, a later batch
// is dropped whole, unknown targets and empty batches are refused.
func TestEnqueueQueueMechanics(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 10, "billing")
	sender := &funcSender{}
	d, logs := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
	})

	// Oversized batch into an empty queue: accepted as one indivisible
	// request (FR-P7).
	big := make([]state.Event, 0, 15)
	for i := 0; i < 15; i++ {
		big = append(big, event(state.StatusFiring, fmt.Sprintf("fp-big-%d", i)))
	}
	if !d.Enqueue("billing", big) {
		t.Fatal("oversized batch into an empty queue was refused, want accepted")
	}
	if s := findStatus(t, d.Statuses(), "billing"); s.QueueDepth != 15 {
		t.Errorf("queue depth = %d, want 15", s.QueueDepth)
	}

	// The queue is not empty and cannot hold one more event: dropped whole.
	if d.Enqueue("billing", batch(state.StatusFiring, "fp-extra")) {
		t.Error("batch onto a full queue was accepted, want dropped")
	}
	s := findStatus(t, d.Statuses(), "billing")
	if s.Dropped != 1 {
		t.Errorf("dropped = %d, want 1", s.Dropped)
	}
	if s.QueueDepth != 15 {
		t.Errorf("queue depth = %d, want 15 after the drop", s.QueueDepth)
	}
	if logs.count(slog.LevelWarn, "event queue is full; dropping the batch") != 1 {
		t.Errorf("queue-full warnings = %d, want 1", logs.count(slog.LevelWarn, "event queue is full; dropping the batch"))
	}

	// Unknown target and empty batch are refused without counting.
	if d.Enqueue("nope", batch(state.StatusFiring, "fp-x")) {
		t.Error("unknown target accepted a batch")
	}
	if d.Enqueue("billing", nil) {
		t.Error("empty batch accepted")
	}
	if d.Enqueue("billing", []state.Event{}) {
		t.Error("empty batch accepted")
	}
	if s := findStatus(t, d.Statuses(), "billing"); s.Dropped != 1 || s.QueueDepth != 15 {
		t.Errorf("refusals must not change the counters: %+v", s)
	}
}

// TestEnqueueAfterShutdownRefuses checks that a stopped dispatcher refuses
// every batch and that a synchronous shutdown (never started) drains the
// queued events as failed with reason shutdown.
func TestEnqueueAfterShutdownRefuses(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 10, "billing")
	sender := &funcSender{}
	d, logs := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
	})

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
		t.Fatal("enqueue before start was refused")
	}
	if err := d.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if d.Enqueue("billing", batch(state.StatusFiring, "fp-3")) {
		t.Error("enqueue after shutdown was accepted, want refused")
	}
	s := findStatus(t, d.Statuses(), "billing")
	if s.Failed != 2 {
		t.Errorf("failed = %d, want the 2 queued events lost at shutdown", s.Failed)
	}
	if s.QueueDepth != 0 {
		t.Errorf("queue depth = %d, want 0 after shutdown", s.QueueDepth)
	}
	if logs.count(slog.LevelWarn, "events left in the queue at shutdown") != 1 {
		t.Errorf("shutdown loss warnings = %d, want 1", logs.count(slog.LevelWarn, "events left in the queue at shutdown"))
	}
}

// TestDeliveryInOrderOneRequestPerBatch checks that two queued batches go
// out as two requests in order, each carrying exactly its own events.
func TestDeliveryInOrderOneRequestPerBatch(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 10, "billing")
	sender := &funcSender{}
	d, logs := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
		t.Fatal("enqueue batch 1 failed")
	}
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-3")) {
		t.Fatal("enqueue batch 2 failed")
	}

	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 3 })

	calls := sender.recorded()
	if len(calls) != 2 {
		t.Fatalf("send calls = %d, want one request per batch (2)", len(calls))
	}
	if len(calls[0].body) == 0 || !containsAll(calls[0].body, "fp-1", "fp-2") || strings.Contains(calls[0].body, "fp-3") {
		t.Errorf("first request body carries the wrong batch: %s", calls[0].body)
	}
	if !strings.Contains(calls[1].body, "fp-3") || strings.Contains(calls[1].body, "fp-1") {
		t.Errorf("second request body carries the wrong batch: %s", calls[1].body)
	}
	if logs.count(slog.LevelDebug, "event batch delivered") != 2 {
		t.Errorf("delivery debug logs = %d, want 2", logs.count(slog.LevelDebug, "event batch delivered"))
	}
}

// containsAll reports whether s contains every fragment.
func containsAll(s string, fragments ...string) bool {
	for _, f := range fragments {
		if !strings.Contains(s, f) {
			return false
		}
	}
	return true
}

// TestPermanentRejectionDropsBatchAndContinues checks the 4xx path: the
// batch is dropped with reason rejected, never retried, and the worker
// continues with the next batch.
func TestPermanentRejectionDropsBatchAndContinues(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 10, "billing")
	sender := &funcSender{fn: func(context.Context, int, string) error {
		return &keep.HTTPError{StatusCode: 401}
	}}
	d, logs := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
		t.Fatal("enqueue batch 1 failed")
	}
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-3")) {
		t.Fatal("enqueue batch 2 failed")
	}

	waitForStatus(t, d, "billing", func(s Status) bool { return s.Failed == 3 })

	calls := sender.recorded()
	if len(calls) != 2 {
		t.Fatalf("send calls = %d, want exactly one attempt per batch, no retry", len(calls))
	}
	s := findStatus(t, d.Statuses(), "billing")
	if s.Sent != 0 || s.Retries != 0 {
		t.Errorf("sent = %d, retries = %d, want 0 and 0: a permanent rejection is neither a delivery nor a retry", s.Sent, s.Retries)
	}
	if s.LastError == "" || !strings.Contains(s.LastError, "401") {
		t.Errorf("last error = %q, want the rejected status", s.LastError)
	}
	if logs.count(slog.LevelError, "event batch rejected") != 2 {
		t.Errorf("rejection error logs = %d, want 2", logs.count(slog.LevelError, "event batch rejected"))
	}
}

// TestRetryableFailureRetriesThenDelivers checks that a retryable failure
// repeats the same batch (same payload) with the injected backoff and
// delivers it exactly once when Keep recovers.
func TestRetryableFailureRetriesThenDelivers(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 10, "billing")
	sender := &funcSender{fn: func(_ context.Context, attempt int, _ string) error {
		if attempt <= 2 {
			return &keep.HTTPError{StatusCode: 500}
		}
		return nil
	}}
	var backoffAttempts []int
	var backoffMu sync.Mutex
	d, logs := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
		Backoff: func(attempt int) time.Duration {
			backoffMu.Lock()
			backoffAttempts = append(backoffAttempts, attempt)
			backoffMu.Unlock()
			return time.Millisecond
		},
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
		t.Fatal("enqueue failed")
	}

	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 2 })

	calls := sender.recorded()
	if len(calls) != 3 {
		t.Fatalf("send calls = %d, want the 500, 500, 202 attempt sequence", len(calls))
	}
	for _, call := range calls {
		if !containsAll(call.body, "fp-1", "fp-2") {
			t.Errorf("attempt body %q is not the same batch retried", call.body)
		}
	}
	backoffMu.Lock()
	defer backoffMu.Unlock()
	if len(backoffAttempts) != 2 || backoffAttempts[0] != 1 || backoffAttempts[1] != 2 {
		t.Errorf("backoff attempts = %v, want [1 2]", backoffAttempts)
	}
	s := findStatus(t, d.Statuses(), "billing")
	if s.Retries != 2 || s.Failed != 0 {
		t.Errorf("retries = %d, failed = %d, want 2 retries and nothing lost", s.Retries, s.Failed)
	}
	if logs.count(slog.LevelWarn, "keep send failed; retrying") != 1 {
		t.Errorf("first-failure warnings = %d, want 1", logs.count(slog.LevelWarn, "keep send failed; retrying"))
	}
	if logs.count(slog.LevelDebug, "keep send still failing") < 1 {
		t.Errorf("repeat-failure debug logs = %d, want at least 1", logs.count(slog.LevelDebug, "keep send still failing"))
	}
}

// TestQueueOverflowDuringOutageThenDrain checks the full outage cycle: the
// worker retries the head batch while the queue fills to queue_size, the
// overflow batch is dropped with a warning, and when Keep comes back the
// queue drains in order.
func TestQueueOverflowDuringOutageThenDrain(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 3, "billing")
	var up bool
	var stateMu sync.Mutex
	isUp := func() bool {
		stateMu.Lock()
		defer stateMu.Unlock()
		return up
	}
	setUp := func(v bool) {
		stateMu.Lock()
		up = v
		stateMu.Unlock()
	}
	proceed := make(chan struct{})
	sender := &funcSender{fn: func(ctx context.Context, attempt int, _ string) error {
		if attempt == 1 {
			// Hold the head batch in flight until the queue is filled.
			select {
			case <-proceed:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if !isUp() {
			return errors.New("dial tcp 127.0.0.1:8080: connect: connection refused")
		}
		return nil
	}}
	d, logs := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
		Backoff: func(int) time.Duration { return 2 * time.Millisecond },
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	// The worker popped batch 1 and is blocked inside the first attempt.
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1")) {
		t.Fatal("enqueue batch 1 failed")
	}
	waitUntil(t, "the first send attempt", func() bool { return len(sender.recorded()) == 1 })

	// Fill the queue to queue_size; the overflow batch is dropped whole.
	for _, fp := range []string{"fp-2", "fp-3", "fp-4"} {
		if !d.Enqueue("billing", batch(state.StatusFiring, fp)) {
			t.Fatalf("enqueue %s failed", fp)
		}
	}
	if d.Enqueue("billing", batch(state.StatusFiring, "fp-5")) {
		t.Error("overflow batch was accepted, want dropped")
	}
	s := waitForStatus(t, d, "billing", func(s Status) bool { return s.Dropped == 1 })
	if s.QueueDepth != 3 {
		t.Errorf("queue depth = %d, want the queue_size of 3", s.QueueDepth)
	}
	if s.Failed != 0 {
		t.Errorf("failed = %d, want 0: retryable failures lose nothing while retrying", s.Failed)
	}
	if logs.count(slog.LevelWarn, "event queue is full; dropping the batch") != 1 {
		t.Errorf("queue-full warnings = %d, want 1", logs.count(slog.LevelWarn, "event queue is full; dropping the batch"))
	}

	// Release the blocked first attempt into the outage: the retry loop
	// starts and logs the first failure of the streak at Warn.
	close(proceed)
	waitUntil(t, "the first failure warning", func() bool {
		return logs.count(slog.LevelWarn, "keep send failed; retrying") == 1
	})

	// Keep comes back: the head batch succeeds, the streak closes and the
	// queue drains in order.
	setUp(true)
	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 4 && s.QueueDepth == 0 })

	// The recorded calls include the refused retries of the head batch; the
	// recovered deliveries all succeed on the first attempt, so the last
	// four calls are exactly the drained batches in order.
	calls := sender.recorded()
	if len(calls) < 4 {
		t.Fatalf("send calls = %d, want at least the 4 delivered batches", len(calls))
	}
	for i, want := range []string{"fp-1", "fp-2", "fp-3", "fp-4"} {
		if !strings.Contains(calls[len(calls)-4+i].body, want) {
			t.Errorf("recovered request %d carries %q, want %s in order", i+1, calls[len(calls)-4+i].body, want)
		}
	}
	if logs.count(slog.LevelInfo, "keep is back up") != 1 {
		t.Errorf("recovery info logs = %d, want 1", logs.count(slog.LevelInfo, "keep is back up"))
	}
}

// TestQueueOverflowDropStreakLogging pins the drop-side failure streak: the
// first drop of a queue-full streak logs at Warn, the next drops at Debug
// instead of repeating the warning on every poll, and one Info line closes
// the streak when the queue has room again - mirroring the send path.
func TestQueueOverflowDropStreakLogging(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 3, "billing")
	proceed := make(chan struct{})
	sender := &funcSender{fn: func(ctx context.Context, attempt int, _ string) error {
		if attempt == 1 {
			// Hold the head batch in flight until the streak is observed.
			select {
			case <-proceed:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}}
	d, logs := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
		Backoff: func(int) time.Duration { return time.Millisecond },
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	// The worker popped the head batch and is blocked inside the first
	// attempt; the queue is empty and takes three more events.
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1")) {
		t.Fatal("enqueue batch 1 failed")
	}
	waitUntil(t, "the first send attempt", func() bool { return len(sender.recorded()) == 1 })
	for _, fp := range []string{"fp-2", "fp-3", "fp-4"} {
		if !d.Enqueue("billing", batch(state.StatusFiring, fp)) {
			t.Fatalf("enqueue %s failed", fp)
		}
	}

	// Three consecutive drops while the queue stays full: exactly one Warn
	// for the streak, the next two at Debug.
	for _, fp := range []string{"fp-x1", "fp-x2", "fp-x3"} {
		if d.Enqueue("billing", batch(state.StatusFiring, fp)) {
			t.Errorf("overflow batch %s was accepted, want dropped", fp)
		}
	}
	if logs.count(slog.LevelWarn, "event queue is full; dropping the batch") != 1 {
		t.Errorf("queue-full warnings = %d, want 1 for the first drop of the streak",
			logs.count(slog.LevelWarn, "event queue is full; dropping the batch"))
	}
	if logs.count(slog.LevelDebug, "event queue is still full; dropping the batch") != 2 {
		t.Errorf("queue-full debug logs = %d, want 2 for the later drops of the streak",
			logs.count(slog.LevelDebug, "event queue is still full; dropping the batch"))
	}
	if logs.count(slog.LevelInfo, "event queue has room again") != 0 {
		t.Errorf("queue-recovered info logs = %d, want 0 while the queue is still full",
			logs.count(slog.LevelInfo, "event queue has room again"))
	}

	// The queue drains below capacity; the next accepted batch closes the
	// streak with exactly one Info line.
	close(proceed)
	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 4 && s.QueueDepth == 0 })
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-after")) {
		t.Fatal("enqueue after the drain failed")
	}
	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 5 })
	if logs.count(slog.LevelInfo, "event queue has room again") != 1 {
		t.Errorf("queue-recovered info logs = %d, want 1 after the queue drained", logs.count(slog.LevelInfo, "event queue has room again"))
	}
	if logs.count(slog.LevelWarn, "event queue is full; dropping the batch") != 1 {
		t.Errorf("queue-full warnings = %d, want still 1", logs.count(slog.LevelWarn, "event queue is full; dropping the batch"))
	}
}

// TestTargetsAreIndependent checks that a target whose Keep keeps failing
// does not block another target.
func TestTargetsAreIndependent(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 10, "aaa", "bbb")
	var aUp bool
	var aMu sync.Mutex
	senderA := &funcSender{fn: func(context.Context, int, string) error {
		aMu.Lock()
		defer aMu.Unlock()
		if aUp {
			return nil
		}
		return errors.New("dial tcp 127.0.0.1:8080: connect: connection refused")
	}}
	senderB := &funcSender{}
	d, _ := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(target config.Target) (Sender, error) {
			if target.Name == "aaa" {
				return senderA, nil
			}
			return senderB, nil
		},
		Backoff: func(int) time.Duration { return 2 * time.Millisecond },
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("aaa", batch(state.StatusFiring, "fp-a")) {
		t.Fatal("enqueue to aaa failed")
	}
	if !d.Enqueue("bbb", batch(state.StatusFiring, "fp-b1", "fp-b2")) {
		t.Fatal("enqueue to bbb failed")
	}

	// Wait for aaa to be stuck retrying first: under load its worker may not
	// have finished the first failed attempt when bbb delivers, and a bare
	// status read after the bbb wait would race that start.
	a := waitForStatus(t, d, "aaa", func(s Status) bool { return s.Retries >= 1 })
	if a.Sent != 0 {
		t.Errorf("aaa sent = %d, want 0 while its Keep is down", a.Sent)
	}
	// bbb delivers while aaa is still retrying.
	b := waitForStatus(t, d, "bbb", func(s Status) bool { return s.Sent == 2 })
	if b.Retries != 0 {
		t.Errorf("bbb retries = %d, want 0", b.Retries)
	}
	if len(senderB.recorded()) != 1 {
		t.Errorf("bbb send calls = %d, want 1", len(senderB.recorded()))
	}

	// aaa recovers on its own once its Keep answers again.
	aMu.Lock()
	aUp = true
	aMu.Unlock()
	waitForStatus(t, d, "aaa", func(s Status) bool { return s.Sent == 1 })
}

// TestShutdownDrainsQueuedBatch checks that Shutdown waits for an in-flight
// batch, delivers it and returns nil.
func TestShutdownDrainsQueuedBatch(t *testing.T) {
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
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
		t.Fatal("enqueue failed")
	}
	waitUntil(t, "the first send attempt", func() bool { return len(sender.recorded()) == 1 })

	shutdownErr := make(chan error, 1)
	go func() { shutdownErr <- d.Shutdown(context.Background()) }()
	time.Sleep(50 * time.Millisecond) // the worker is still inside the blocked send
	select {
	case err := <-shutdownErr:
		t.Fatalf("Shutdown returned %v while the batch was still in flight", err)
	default:
	}

	// A batch enqueued after Shutdown started is refused.
	if d.Enqueue("billing", batch(state.StatusFiring, "fp-3")) {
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
	if s.Sent != 2 || s.QueueDepth != 0 || s.Failed != 0 {
		t.Errorf("status after drain = %+v, want the batch delivered and nothing lost", s)
	}
}

// TestShutdownDeadlineCountsLeftoversAsFailed checks that when the shutdown
// budget ends the in-flight batch and everything queued are counted as
// failed with reason shutdown, and Shutdown reports the context error.
func TestShutdownDeadlineCountsLeftoversAsFailed(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 10, "billing")
	hang := make(chan struct{})
	sender := &funcSender{fn: func(ctx context.Context, _ int, _ string) error {
		select {
		case <-hang:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	d, logs := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
		t.Fatal("enqueue batch 1 failed")
	}
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-3", "fp-4")) {
		t.Fatal("enqueue batch 2 failed")
	}
	waitUntil(t, "the first send attempt", func() bool { return len(sender.recorded()) == 1 })

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	err := d.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown err = %v, want context.DeadlineExceeded", err)
	}

	s := findStatus(t, d.Statuses(), "billing")
	if s.Failed != 4 {
		t.Errorf("failed = %d, want the 4 events of the in-flight and the queued batch", s.Failed)
	}
	if s.QueueDepth != 0 || s.Sent != 0 {
		t.Errorf("queue depth = %d, sent = %d, want both 0", s.QueueDepth, s.Sent)
	}
	if s.Retries < 1 {
		t.Errorf("retries = %d, want the aborted attempt counted", s.Retries)
	}
	if logs.count(slog.LevelWarn, "event batch lost at shutdown") != 1 {
		t.Errorf("in-flight loss warnings = %d, want 1", logs.count(slog.LevelWarn, "event batch lost at shutdown"))
	}
	if logs.count(slog.LevelWarn, "events left in the queue at shutdown") != 1 {
		t.Errorf("queued loss warnings = %d, want 1", logs.count(slog.LevelWarn, "events left in the queue at shutdown"))
	}
}

// TestStatusesValues checks the status snapshot fields after success and
// after a permanent failure, with an injected clock for LastSend.
func TestStatusesValues(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 10, "billing")
	fixed := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	sender := &funcSender{fn: func(_ context.Context, attempt int, _ string) error {
		switch attempt {
		case 1:
			return &keep.HTTPError{StatusCode: 500} // retryable, then recovery
		case 2:
			return nil
		default:
			return &keep.HTTPError{StatusCode: 403} // permanent
		}
	}}
	d, _ := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
		Backoff: func(int) time.Duration { return time.Millisecond },
		Now:     func() time.Time { return fixed },
	})

	// Before any activity the counters are zero and LastSend is unset.
	s := findStatus(t, d.Statuses(), "billing")
	if s.Sent != 0 || s.Failed != 0 || s.Dropped != 0 || s.QueueDepth != 0 || s.Retries != 0 || !s.LastSend.IsZero() || s.LastError != "" {
		t.Fatalf("initial status = %+v, want all zero", s)
	}

	d.Start()
	t.Cleanup(cleanupShutdown(d))
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
		t.Fatal("enqueue batch 1 failed")
	}

	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 2 && s.Retries == 1 })
	s = findStatus(t, d.Statuses(), "billing")
	if s.Failed != 0 || s.Dropped != 0 || s.QueueDepth != 0 {
		t.Errorf("status = %+v, want only the successful delivery", s)
	}
	if !s.LastSend.Equal(fixed) {
		t.Errorf("last send = %s, want the injected clock %s", s.LastSend, fixed)
	}
	if s.LastError != "" {
		t.Errorf("last error = %q, want it cleared after the success", s.LastError)
	}

	// The next batch is rejected permanently: Failed counts its event and
	// LastError names the status.
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-3")) {
		t.Fatal("enqueue batch 2 failed")
	}
	waitForStatus(t, d, "billing", func(s Status) bool { return s.Failed == 1 })
	s = findStatus(t, d.Statuses(), "billing")
	if s.Sent != 2 || s.Retries != 1 {
		t.Errorf("sent = %d, retries = %d, want 2 and 1: only the retryable 500 counts as a retry", s.Sent, s.Retries)
	}
	if !strings.Contains(s.LastError, "403") {
		t.Errorf("last error = %q, want the rejected status of the permanent failure", s.LastError)
	}
	if !s.LastSend.Equal(fixed) {
		t.Errorf("last send = %s, want the injected clock %s", s.LastSend, fixed)
	}
}

// TestZeroTargetsIsValid checks that a dispatcher without targets starts,
// waits for nothing and shuts down cleanly.
func TestZeroTargetsIsValid(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 10)
	d, _ := newDispatcher(t, Options{Config: cfg})
	d.Start()
	if err := d.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if statuses := d.Statuses(); len(statuses) != 0 {
		t.Errorf("statuses = %+v, want none", statuses)
	}
}

// TestNewValidatesOptions walks the constructor rejections.
func TestNewValidatesOptions(t *testing.T) {
	t.Parallel()

	t.Run("nil config", func(t *testing.T) {
		t.Parallel()
		if _, err := New(Options{}); err == nil {
			t.Fatal("New accepted a nil config")
		}
	})

	t.Run("zero queue size", func(t *testing.T) {
		t.Parallel()
		cfg := testConfig("http://keep.example:8080", 0, "billing")
		if _, err := New(Options{Config: cfg}); err == nil {
			t.Fatal("New accepted queue_size 0")
		}
	})

	t.Run("duplicate target names", func(t *testing.T) {
		t.Parallel()
		cfg := testConfig("http://keep.example:8080", 10, "billing", "billing")
		if _, err := New(Options{Config: cfg}); err == nil {
			t.Fatal("New accepted duplicated target names")
		}
	})

	t.Run("empty target name", func(t *testing.T) {
		t.Parallel()
		cfg := testConfig("http://keep.example:8080", 10, "")
		if _, err := New(Options{Config: cfg}); err == nil {
			t.Fatal("New accepted an empty target name")
		}
	})

	t.Run("invalid keep url", func(t *testing.T) {
		t.Parallel()
		cfg := testConfig("", 10, "billing")
		_, err := New(Options{Config: cfg})
		if err == nil {
			t.Fatal("New accepted an empty keep url")
		}
		if !containsAll(err.Error(), `target "billing"`, "url is required") {
			t.Errorf("err = %v, want it to name the target and the keep problem", err)
		}
	})
}

// TestDefaultSenderSharesOneKeepClient pins that New builds ONE Keep client
// for the default sender factory and hands the same instance to every target:
// all targets talk to the same Keep, so one connection pool serves them all.
func TestDefaultSenderSharesOneKeepClient(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 10, "aaa", "bbb", "ccc")
	d, _ := newDispatcher(t, Options{Config: cfg})
	for _, w := range d.order {
		if _, ok := w.sender.(*keep.Client); !ok {
			t.Fatalf("target %s sender is %T, want *keep.Client", w.name, w.sender)
		}
	}
	for _, w := range d.order[1:] {
		if w.sender != d.order[0].sender {
			t.Errorf("target %s got its own Keep client, want the shared instance of %s", w.name, d.order[0].name)
		}
	}
}

// TestDefaultBackoffSchedule pins the exponential schedule.
func TestDefaultBackoffSchedule(t *testing.T) {
	t.Parallel()
	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{0, time.Second},
		{1, 1 * time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{4, 8 * time.Second},
		{5, 16 * time.Second},
		{6, 32 * time.Second},
		{7, 60 * time.Second},
		{8, 60 * time.Second},
		{100, 60 * time.Second},
	}
	for _, tc := range cases {
		if got := defaultBackoff(tc.attempt); got != tc.want {
			t.Errorf("defaultBackoff(%d) = %s, want %s", tc.attempt, got, tc.want)
		}
	}
}

// TestMetricsRegistrationConflict checks that a second dispatcher on the
// same registry fails with a registration error.
func TestMetricsRegistrationConflict(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	cfg := testConfig("http://keep.example:8080", 10, "billing")
	sender := &funcSender{}
	if _, err := New(Options{Config: cfg, Registry: reg, NewSender: func(_ config.Target) (Sender, error) {
		return sender, nil
	}}); err != nil {
		t.Fatalf("first New: %v", err)
	}
	_, err := New(Options{Config: cfg, Registry: reg, NewSender: func(_ config.Target) (Sender, error) {
		return sender, nil
	}})
	if err == nil || !strings.Contains(err.Error(), "cannot register metrics") {
		t.Fatalf("second New err = %v, want a registration error", err)
	}
}

// sampleValue returns the value of the sample with the exact name and label
// set in the gathered registry output; found is false when no such sample
// exists.
func sampleValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) (value float64, found bool) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			got := make(map[string]string, len(m.GetLabel()))
			for _, lp := range m.GetLabel() {
				got[lp.GetName()] = lp.GetValue()
			}
			if len(got) != len(labels) {
				continue
			}
			matched := true
			for k, v := range labels {
				if got[k] != v {
					matched = false
					break
				}
			}
			if !matched {
				continue
			}
			switch {
			case m.GetCounter() != nil:
				return m.GetCounter().GetValue(), true
			case m.GetGauge() != nil:
				return m.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

// TestMetricsExposed checks the exposition names, labels and values of the
// dispatcher metrics on the registry (FR-O1).
func TestMetricsExposed(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	cfg := testConfig("http://keep.example:8080", 3, "billing")
	sender := &funcSender{fn: func(_ context.Context, attempt int, _ string) error {
		switch attempt {
		case 1:
			return &keep.HTTPError{StatusCode: 500} // retryable, then recovery
		case 2:
			return nil
		default:
			return &keep.HTTPError{StatusCode: 403} // permanent
		}
	}}
	d, _ := newDispatcher(t, Options{
		Config:   cfg,
		Registry: reg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
		Backoff: func(int) time.Duration { return time.Millisecond },
	})

	// The depth series exists at 0 before the first batch.
	if v, ok := sampleValue(t, reg, MetricQueueDepth, map[string]string{"target": "billing"}); !ok || v != 0 {
		t.Errorf("queue depth sample = %v (found %v), want 0 present", v, ok)
	}

	d.Start()
	t.Cleanup(cleanupShutdown(d))
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
		t.Fatal("enqueue batch 1 failed")
	}
	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 2 && s.Retries == 1 })
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-3")) {
		t.Fatal("enqueue batch 2 failed")
	}
	waitForStatus(t, d, "billing", func(s Status) bool { return s.Failed == 1 })

	if v, ok := sampleValue(t, reg, MetricEventsSentTotal, map[string]string{"target": "billing"}); !ok || v != 2 {
		t.Errorf("sent sample = %v (found %v), want 2", v, ok)
	}
	// The sent series carries no reason label.
	if _, ok := sampleValue(t, reg, MetricEventsSentTotal, map[string]string{"target": "billing", "reason": "rejected"}); ok {
		t.Error("sent sample with a reason label exists, want none")
	}
	if v, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonRejected}); !ok || v != 1 {
		t.Errorf("failed{rejected} sample = %v (found %v), want 1", v, ok)
	}
	// The retryable 500 attempt of the 2-event batch is counted under the
	// error reason: a failed attempt, not a loss.
	if v, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonError}); !ok || v != 2 {
		t.Errorf("failed{error} sample = %v (found %v), want 2: the retried attempt of the 2-event batch", v, ok)
	}
	// Nothing was lost at shutdown and nothing was dropped.
	if _, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonShutdown}); ok {
		t.Error("failed{shutdown} sample exists without a shutdown loss, want none")
	}
	if _, ok := sampleValue(t, reg, MetricEventsDroppedTotal, map[string]string{"target": "billing"}); ok {
		t.Error("dropped sample exists without a queue overflow, want none")
	}
	if v, ok := sampleValue(t, reg, MetricQueueDepth, map[string]string{"target": "billing"}); !ok || v != 0 {
		t.Errorf("queue depth sample = %v (found %v), want 0", v, ok)
	}
}

// TestFailedMetricCountsRetryableAttempts pins the failed_total contract of
// the error reason (FR-O1): a retryable failed attempt (503) counts the whole
// batch under reason error and as one retry while nothing is lost, and the
// later delivery counts the batch as sent; a permanent rejection (401)
// counts only reason rejected and is not a retry.
func TestFailedMetricCountsRetryableAttempts(t *testing.T) {
	t.Parallel()

	t.Run("503 then 202", func(t *testing.T) {
		t.Parallel()
		reg := prometheus.NewRegistry()
		cfg := testConfig("http://keep.example:8080", 10, "billing")
		var failedOnce sync.Once
		failed503 := make(chan struct{})
		release := make(chan struct{})
		sender := &funcSender{fn: func(_ context.Context, attempt int, _ string) error {
			if attempt == 1 {
				failedOnce.Do(func() { close(failed503) })
				return &keep.HTTPError{StatusCode: http.StatusServiceUnavailable}
			}
			<-release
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

		if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
			t.Fatal("enqueue failed")
		}
		<-failed503
		waitForStatus(t, d, "billing", func(s Status) bool { return s.Retries == 1 && s.Failed == 0 })
		if v, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonError}); !ok || v != 2 {
			t.Errorf("failed{error} = %v (found %v), want len(batch) = 2 after the failed attempt", v, ok)
		}
		if _, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonRejected}); ok {
			t.Error("failed{rejected} sample exists for a retryable attempt, want none")
		}

		close(release)
		waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 2 })
		if v, ok := sampleValue(t, reg, MetricEventsSentTotal, map[string]string{"target": "billing"}); !ok || v != 2 {
			t.Errorf("sent = %v (found %v), want len(batch) = 2 after the success", v, ok)
		}
		// The delivered batch is not retroactively counted as lost.
		if _, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonRejected}); ok {
			t.Error("failed{rejected} sample exists for a delivered batch, want none")
		}
	})

	t.Run("401 permanent", func(t *testing.T) {
		t.Parallel()
		reg := prometheus.NewRegistry()
		cfg := testConfig("http://keep.example:8080", 10, "billing")
		sender := &funcSender{fn: func(context.Context, int, string) error {
			return &keep.HTTPError{StatusCode: http.StatusUnauthorized}
		}}
		d, _ := newDispatcher(t, Options{
			Config:   cfg,
			Registry: reg,
			NewSender: func(_ config.Target) (Sender, error) {
				return sender, nil
			},
		})
		d.Start()
		t.Cleanup(cleanupShutdown(d))

		if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
			t.Fatal("enqueue failed")
		}
		waitForStatus(t, d, "billing", func(s Status) bool { return s.Failed == 2 })

		if v, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonRejected}); !ok || v != 2 {
			t.Errorf("failed{rejected} = %v (found %v), want len(batch) = 2", v, ok)
		}
		if _, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonError}); ok {
			t.Error("failed{error} sample exists for a permanent rejection, want none")
		}
		s := findStatus(t, d.Statuses(), "billing")
		if s.Retries != 0 || s.Failed != 2 {
			t.Errorf("retries = %d, failed = %d, want 0 retries and 2 lost", s.Retries, s.Failed)
		}
	})
}

// TestNoGoroutineLeak checks that the worker goroutines are gone after
// Shutdown. This test must not run in parallel: it compares the process
// goroutine count against a baseline.
func TestNoGoroutineLeak(t *testing.T) {
	before := runtime.NumGoroutine()
	cfg := testConfig("http://keep.example:8080", 10, "aaa", "bbb", "ccc")
	sender := &funcSender{}
	d, _ := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
	})
	d.Start()
	for _, name := range []string{"aaa", "bbb", "ccc"} {
		if !d.Enqueue(name, batch(state.StatusFiring, "fp-"+name)) {
			t.Fatalf("enqueue to %s failed", name)
		}
	}
	waitForStatus(t, d, "ccc", func(s Status) bool { return s.Sent == 1 })
	if err := d.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before+2 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("goroutines did not settle: %d at start, %d after shutdown", before, runtime.NumGoroutine())
}

// TestBuildErrorRejectsBatch checks that a payload the builder cannot render
// is treated as a permanent rejection: the batch is counted as failed with
// reason rejected and the queue continues.
func TestBuildErrorRejectsBatch(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 10, "billing")
	sender := &funcSender{}
	d, logs := newDispatcher(t, Options{
		Config: cfg,
		Build: func([]state.Event) ([]byte, error) {
			return nil, errors.New("render exploded")
		},
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
	})
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
		t.Fatal("enqueue failed")
	}
	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-3")) {
		t.Fatal("enqueue batch 2 failed")
	}

	waitForStatus(t, d, "billing", func(s Status) bool { return s.Failed == 3 })
	if len(sender.recorded()) != 0 {
		t.Errorf("send calls = %d, want 0: nothing was sent", len(sender.recorded()))
	}
	if logs.count(slog.LevelError, "event batch rejected") != 2 {
		t.Errorf("rejection error logs = %d, want 2", logs.count(slog.LevelError, "event batch rejected"))
	}
}

// TestStartIsIdempotent checks that a second Start call does not launch
// duplicate workers.
func TestStartIsIdempotent(t *testing.T) {
	t.Parallel()
	cfg := testConfig("http://keep.example:8080", 10, "billing")
	sender := &funcSender{}
	d, _ := newDispatcher(t, Options{
		Config: cfg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
	})
	d.Start()
	d.Start()
	t.Cleanup(cleanupShutdown(d))

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1")) {
		t.Fatal("enqueue failed")
	}
	waitForStatus(t, d, "billing", func(s Status) bool { return s.Sent == 1 })
	if len(sender.recorded()) != 1 {
		t.Errorf("send calls = %d, want exactly 1 without duplicate workers", len(sender.recorded()))
	}
}

// TestMetricsRollbackMidRegistration checks that when a metric name is
// already taken midway, the collectors registered by the call are removed
// again and the registry stays clean.
func TestMetricsRollbackMidRegistration(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	// Take only the second metric name: the first collector registers, the
	// second fails, and both must be rolled back.
	conflict := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: MetricEventsFailedTotal,
		Help: "a conflicting collector",
	}, []string{"target", "reason"})
	reg.MustRegister(conflict)

	cfg := testConfig("http://keep.example:8080", 10, "billing")
	sender := &funcSender{}
	_, err := New(Options{Config: cfg, Registry: reg, NewSender: func(_ config.Target) (Sender, error) {
		return sender, nil
	}})
	if err == nil || !strings.Contains(err.Error(), "cannot register metrics") {
		t.Fatalf("New err = %v, want a registration error", err)
	}

	families, gatherErr := reg.Gather()
	if gatherErr != nil {
		t.Fatalf("gather: %v", gatherErr)
	}
	for _, mf := range families {
		if mf.GetName() == MetricEventsSentTotal {
			t.Errorf("%s is still registered after the rollback", MetricEventsSentTotal)
		}
	}
}

// TestDroppedAndShutdownMetricsExposed checks the dropped counter and the
// shutdown reason on the registry: the overflow drop and the synchronous
// shutdown loss of a never-started dispatcher.
func TestDroppedAndShutdownMetricsExposed(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	cfg := testConfig("http://keep.example:8080", 2, "billing")
	sender := &funcSender{}
	d, _ := newDispatcher(t, Options{
		Config:   cfg,
		Registry: reg,
		NewSender: func(_ config.Target) (Sender, error) {
			return sender, nil
		},
	})

	if !d.Enqueue("billing", batch(state.StatusFiring, "fp-1", "fp-2")) {
		t.Fatal("enqueue batch 1 failed")
	}
	if d.Enqueue("billing", batch(state.StatusFiring, "fp-3")) {
		t.Error("overflow batch was accepted, want dropped")
	}
	if err := d.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	if v, ok := sampleValue(t, reg, MetricEventsDroppedTotal, map[string]string{"target": "billing"}); !ok || v != 1 {
		t.Errorf("dropped sample = %v (found %v), want 1", v, ok)
	}
	if v, ok := sampleValue(t, reg, MetricEventsFailedTotal, map[string]string{"target": "billing", "reason": ReasonShutdown}); !ok || v != 2 {
		t.Errorf("failed{shutdown} sample = %v (found %v), want 2", v, ok)
	}
	if v, ok := sampleValue(t, reg, MetricQueueDepth, map[string]string{"target": "billing"}); !ok || v != 0 {
		t.Errorf("queue depth sample = %v (found %v), want 0 after the drain", v, ok)
	}
}

// TestLazyCounterFamiliesHiddenUntilFirstEvent pins the exposition contract
// the end-to-end QA stand observed on a fresh container: a dispatcher that
// has not yet delivered, failed or dropped anything emits no exposition
// output for amrelay_events_failed_total and amrelay_events_dropped_total.
// Their series are created on first use (the reason x target label space is
// wide and mostly idle), so dashboards must treat both families as possibly
// absent, not as zero - only amrelay_queue_depth is pre-created at 0.
func TestLazyCounterFamiliesHiddenUntilFirstEvent(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	cfg := testConfig("http://keep.example:8080", 10, "billing")
	newDispatcher(t, Options{
		Config:   cfg,
		Registry: reg,
		NewSender: func(_ config.Target) (Sender, error) {
			return &funcSender{}, nil
		},
	})

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range families {
		switch mf.GetName() {
		case MetricEventsFailedTotal, MetricEventsDroppedTotal:
			t.Errorf("%s is exposed before the first event, want no output until a series is created", mf.GetName())
		}
	}
	if v, ok := sampleValue(t, reg, MetricQueueDepth, map[string]string{"target": "billing"}); !ok || v != 0 {
		t.Errorf("queue depth sample = %v (found %v), want the pre-created 0 series", v, ok)
	}
}
