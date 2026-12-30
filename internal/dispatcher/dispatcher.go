// Package dispatcher delivers the alert event batches of the poller to the
// centralized Keep; see classic.go and fork.go for the payloads and the
// package comment for the delivery model.
//
// Concurrency: one worker goroutine owns one target queue. The per-target
// mutex guards the queue and the last-send bookkeeping and is never held
// during a send or a backoff wait, so Enqueue (called from the poller
// goroutines) and Statuses (called from telemetry) never wait on HTTP. The
// event counters are atomics, readable without locks (FR-O5).
package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/keep"
	"github.com/BigKAA/amrelay/internal/state"
)

// SendTimeout bounds one Keep request of the process-wide client built by
// NewKeepClient. There is no configuration field for it yet: it is a
// constant of this phase, generous enough for a batch of 5000 alerts over a
// slow link (the poller poll_interval and the queue_size absorb longer
// outages). The reconciliation queries of the same client share the budget
// (one page per request), which keeps the inline reconcile step bounded the
// same way.
const SendTimeout = 15 * time.Second

// Sender delivers one rendered payload to Keep. *keep.Client satisfies it:
// SendPrometheusEvent for the classic mode, SendGenericEvent for the fork
// mode. The dispatcher binds exactly one of the two per mode.
type Sender interface {
	SendPrometheusEvent(ctx context.Context, provider keep.Provider, body []byte) error
	SendGenericEvent(ctx context.Context, provider keep.Provider, body []byte) error
}

// Options configures the dispatcher.
type Options struct {
	// Config is the validated configuration; QueueSize, Mode, Targets
	// (names and per-target keep provider identity) and the keep section
	// are used. The mode selects the delivery route (see New).
	Config *config.Config
	// Registry receives the dispatcher metrics; nil disables metrics.
	Registry prometheus.Registerer
	// Logger receives lifecycle and delivery logs; nil uses slog.Default().
	Logger *slog.Logger
	// UserAgent is forwarded to the Keep client built by the default
	// NewSender; optional.
	UserAgent string
	// Build overrides the payload builder of the mode: BuildClassic in
	// classic mode, BuildFork in fork mode. It overrides the builder ONLY;
	// the delivery route (builder endpoint and sender method) stays bound
	// to the mode, so tests that inject a builder still exercise the mode's
	// real route. For tests.
	Build func(events []state.Event) ([]byte, error)
	// NewSender builds the sender of one target; nil builds ONE Keep client
	// from the global keep section (NewKeepClient) and shares it with
	// every target - the same thing SharedSender does for a client the
	// caller already built. Tests inject fakes.
	NewSender func(target config.Target) (Sender, error)
	// Backoff returns the wait before retry number attempt (1 = first
	// retry); nil uses the default exponential schedule capped at 60s.
	Backoff func(attempt int) time.Duration
	// Now is the clock for the LastSend bookkeeping; nil means time.Now.
	// For tests.
	Now func() time.Time
}

// Dispatcher queues and delivers event batches to Keep, one worker per
// target. Enqueue is called from the poller goroutines; Start launches the
// workers; Shutdown drains the queues within the given budget.
type Dispatcher struct {
	logger    *slog.Logger
	build     func(events []state.Event) ([]byte, error)
	workers   map[string]*targetWorker
	order     []*targetWorker // configuration order
	runCtx    context.Context
	runCancel context.CancelFunc
	wg        sync.WaitGroup
	started   atomic.Bool
}

// targetWorker owns one target: its queue, its sender and its delivery
// bookkeeping.
type targetWorker struct {
	name      string
	provider  keep.Provider
	sender    Sender
	build     func(events []state.Event) ([]byte, error)
	send      func(ctx context.Context, provider keep.Provider, body []byte) error
	backoff   func(attempt int) time.Duration
	now       func() time.Time
	logger    *slog.Logger
	metrics   *dispatchMetrics // nil disables metrics
	queueSize int

	// mu guards the queue and the fields below it. It is never held during a
	// send or a backoff wait.
	mu         sync.Mutex
	cond       *sync.Cond
	queue      batchQueue
	depth      int // events currently queued
	stopping   bool
	dropStreak int       // queue-full drops since the last accepted batch
	lastSend   time.Time // time of the last successful send; zero before it
	lastError  string    // text of the last failed attempt; empty after success

	// Event counters, readable without locks (FR-O5). sent/failed/retries
	// are mutated by the worker goroutine, dropped also by Enqueue; failed
	// is also mutated by a synchronous Shutdown that runs before Start (the
	// never-started path).
	sent    atomic.Int64 // events delivered
	failed  atomic.Int64 // events lost permanently (rejected + shutdown)
	dropped atomic.Int64 // events dropped on queue overflow
	retries atomic.Int64 // retryable failed send attempts

	// failStreak is owned by the worker goroutine only.
	failStreak int
}

// New validates the options, builds the target senders and registers the
// metrics. Without Options.NewSender every target shares one Keep client
// built from the global keep section. The relay mode selects the delivery
// route: classic builds BuildClassic payloads and sends them through
// SendPrometheusEvent, fork builds BuildFork payloads and sends them through
// SendGenericEvent. Options.Build overrides the builder only, never the
// route (see Options). New returns an error naming the target when a sender
// cannot be built, when the mode is unknown, when a target name is empty or
// duplicated, or when the metrics cannot be registered (for example two
// dispatchers built on one registry). Zero targets is valid: Start then
// launches nothing.
func New(opts Options) (*Dispatcher, error) {
	if opts.Config == nil {
		return nil, errors.New("dispatcher: config is required")
	}
	cfg := opts.Config
	if cfg.QueueSize <= 0 {
		return nil, fmt.Errorf("dispatcher: queue_size must be positive, got %d", cfg.QueueSize)
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	var build func(events []state.Event) ([]byte, error)
	var send func(sender Sender) func(ctx context.Context, provider keep.Provider, body []byte) error
	switch cfg.Mode {
	case state.ModeClassic:
		build = BuildClassic
		send = func(s Sender) func(context.Context, keep.Provider, []byte) error {
			return s.SendPrometheusEvent
		}
	case state.ModeFork:
		build = BuildFork
		send = func(s Sender) func(context.Context, keep.Provider, []byte) error {
			return s.SendGenericEvent
		}
	default:
		return nil, fmt.Errorf("dispatcher: unknown relay mode %q, want %q or %q", cfg.Mode, state.ModeClassic, state.ModeFork)
	}
	if opts.Build != nil {
		// The test override replaces the builder only; the route stays
		// bound to the mode.
		build = opts.Build
	}
	newSender := opts.NewSender
	if newSender == nil {
		newSender = defaultNewSender(cfg, opts.UserAgent)
	}
	backoff := opts.Backoff
	if backoff == nil {
		backoff = defaultBackoff
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}

	seen := make(map[string]struct{}, len(cfg.Targets))
	workers := make(map[string]*targetWorker, len(cfg.Targets))
	order := make([]*targetWorker, 0, len(cfg.Targets))
	for i := range cfg.Targets {
		t := cfg.Targets[i]
		if _, dup := seen[t.Name]; t.Name == "" || dup {
			return nil, fmt.Errorf("dispatcher: target %q: name is empty or duplicated", t.Name)
		}
		seen[t.Name] = struct{}{}
		sender, err := newSender(t)
		if err != nil {
			return nil, fmt.Errorf("dispatcher: target %q: %w", t.Name, err)
		}
		w := &targetWorker{
			name:      t.Name,
			provider:  keep.Provider{ID: t.Keep.ProviderID, Name: t.Keep.ProviderName},
			sender:    sender,
			build:     build,
			send:      send(sender),
			backoff:   backoff,
			now:       now,
			logger:    logger,
			queueSize: cfg.QueueSize,
		}
		w.cond = sync.NewCond(&w.mu)
		workers[t.Name] = w
		order = append(order, w)
	}

	metrics, err := newDispatchMetrics(opts.Registry, workerNames(order))
	if err != nil {
		return nil, err
	}
	for _, w := range order {
		w.metrics = metrics
	}

	runCtx, cancel := context.WithCancel(context.Background())
	return &Dispatcher{
		logger:    logger,
		build:     build,
		workers:   workers,
		order:     order,
		runCtx:    runCtx,
		runCancel: cancel,
	}, nil
}

// defaultNewSender builds ONE Keep client from the global keep section and
// hands the same instance to every target: all targets talk to the same
// Keep, so one connection pool serves them all. The per-target keep settings
// carry only the provider identity, which stays a per-request parameter.
// New calls the factory sequentially, so the memoization needs no locking.
func defaultNewSender(cfg *config.Config, userAgent string) func(_ config.Target) (Sender, error) {
	var shared Sender
	return func(_ config.Target) (Sender, error) {
		if shared != nil {
			return shared, nil
		}
		client, err := NewKeepClient(cfg, userAgent)
		if err != nil {
			return nil, err
		}
		shared = client
		return shared, nil
	}
}

// NewKeepClient builds the one Keep client of the process from the global
// keep section: all targets talk to the same Keep, so a single client (one
// connection pool, one request budget) serves the event delivery and the
// reconciliation queries alike. runServe calls it once and hands the result
// to both Options.NewSender (through SharedSender) and the reconciler.
func NewKeepClient(cfg *config.Config, userAgent string) (*keep.Client, error) {
	return keep.New(keep.Options{
		URL:                cfg.Keep.URL,
		APIKey:             cfg.Keep.APIKey,
		CAFile:             cfg.Keep.CAFile,
		InsecureSkipVerify: cfg.Keep.InsecureSkipVerify,
		ServerName:         cfg.Keep.ServerName,
		Timeout:            SendTimeout,
		UserAgent:          userAgent,
	})
}

// SharedSender adapts an already built Keep client to the per-target sender
// factory of Options.NewSender: every target receives the same instance,
// exactly what defaultNewSender memoizes for the self-built client. The
// per-target keep settings carry only the provider identity, which stays a
// per-request parameter.
func SharedSender(client *keep.Client) func(config.Target) (Sender, error) {
	return func(config.Target) (Sender, error) {
		return client, nil
	}
}

// defaultBackoff is the exponential retry schedule: 1s, 2s, 4s ... capped at
// 60s. attempt 1 is the first retry, right after the initial attempt failed.
func defaultBackoff(attempt int) time.Duration {
	const (
		base       = time.Second
		maxBackoff = 60 * time.Second
		maxSteps   = 6 // 64s already exceeds the cap
	)
	if attempt < 1 {
		return base
	}
	steps := attempt - 1
	if steps > maxSteps {
		steps = maxSteps
	}
	d := base
	for i := 0; i < steps; i++ {
		d *= 2
	}
	if d > maxBackoff {
		return maxBackoff
	}
	return d
}

// workerNames lists the target names in configuration order.
func workerNames(workers []*targetWorker) []string {
	names := make([]string, len(workers))
	for i, w := range workers {
		names[i] = w.name
	}
	return names
}

// Start launches one worker goroutine per target. It does not block and is
// safe to call once; a second call does nothing.
func (d *Dispatcher) Start() {
	if !d.started.CompareAndSwap(false, true) {
		return
	}
	for _, w := range d.order {
		d.wg.Add(1)
		go func(w *targetWorker) {
			defer d.wg.Done()
			w.run(d.runCtx)
		}(w)
	}
}

// Enqueue queues one batch of a target (FR-P7). It returns false when the
// batch was dropped: the target is unknown, the dispatcher already stopped,
// the batch is empty, or the queue is full. A batch is never split: it is
// accepted when the queue is empty even when the batch alone exceeds the
// capacity, and dropped whole when the free capacity does not cover all of
// its events.
func (d *Dispatcher) Enqueue(target string, batch []state.Event) bool {
	if len(batch) == 0 {
		return false
	}
	w, ok := d.workers[target]
	if !ok {
		d.logger.Debug("events batch for an unknown target", "target", target, "events", len(batch))
		return false
	}
	// The stopping flag is checked under the worker mutex, the same mutex
	// Shutdown sets it under, so the check and the push are atomic against
	// the stop: a batch is never accepted into a queue nobody will drain.
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopping {
		return false
	}
	if w.depth > 0 && w.depth+len(batch) > w.queueSize {
		// Metric first, counter second: a reader that observes dropped>0
		// must find the dropped sample already exposed.
		w.metrics.addDropped(w.name, len(batch))
		w.dropped.Add(int64(len(batch)))
		// The drop streak mirrors the failure streak of the send path: the
		// first drop of a streak logs at Warn, repeats at Debug, and one Info
		// line closes the streak when the queue has room again.
		w.dropStreak++
		if w.dropStreak == 1 {
			w.logger.Warn("event queue is full; dropping the batch",
				"target", w.name, "events", len(batch), "queue_depth", w.depth, "queue_size", w.queueSize)
			return false
		}
		w.logger.Debug("event queue is still full; dropping the batch",
			"target", w.name, "events", len(batch), "queue_depth", w.depth, "queue_size", w.queueSize)
		return false
	}
	if w.dropStreak > 0 {
		w.logger.Info("event queue has room again", "target", w.name, "drops", w.dropStreak)
		w.dropStreak = 0
	}
	w.queue.push(batch)
	w.depth += len(batch)
	w.metrics.setQueueDepth(w.name, w.depth)
	w.cond.Signal()
	return true
}

// Shutdown stops accepting batches, drains every queue and waits for the
// workers. It returns ctx.Err() when the context ends with events still
// queued; the workers then count their leftovers as failed with reason
// shutdown and log them. Calling Shutdown without Start drains what was
// queued before it the same way.
func (d *Dispatcher) Shutdown(ctx context.Context) error {
	if !d.started.Load() {
		// The workers never ran: mark every worker stopping and drain the
		// queues synchronously.
		for _, w := range d.order {
			w.mu.Lock()
			w.stopping = true
			w.mu.Unlock()
			w.drainAsShutdown()
		}
		return ctx.Err()
	}
	for _, w := range d.order {
		w.mu.Lock()
		w.stopping = true
		w.cond.Broadcast()
		w.mu.Unlock()
	}

	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		d.runCancel() // release the run context; the workers already exited
		return nil
	case <-ctx.Done():
		// The budget ended with events still queued (or an attempt in
		// flight): abort the workers between attempts and wait for them to
		// account for the leftovers.
		d.runCancel()
		<-done
		return ctx.Err()
	}
}

// Statuses returns a copy of the per-target delivery counters (FR-O5),
// sorted by target name. The counters are read without holding any worker
// lock beyond the brief queue snapshot.
func (d *Dispatcher) Statuses() []Status {
	out := make([]Status, 0, len(d.order))
	for _, w := range d.order {
		out = append(out, w.status())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Target < out[j].Target })
	return out
}

// Status is the delivery snapshot of one target.
type Status struct {
	Target     string
	Sent       int64     // events delivered
	Failed     int64     // events lost for good (rejected + shutdown)
	Dropped    int64     // events dropped on queue overflow
	QueueDepth int64     // events currently queued
	Retries    int64     // retryable failed attempts so far
	LastSend   time.Time // time of the last successful send; zero before it
	LastError  string    // text of the last failed attempt; empty after success
}

// status snapshots one worker. The atomic counters are read BEFORE the mutex
// section: the writer bumps a counter after publishing its bookkeeping (see
// recordSuccess), so a reader that observed the counter value of a delivery
// has seen the completed atomic add, which happens after the writer's
// unlock; the mutex section the reader takes afterwards is therefore ordered
// after that unlock and observes the fresh fields. Reading the bookkeeping
// first would allow the opposite pairing - a fresh counter next to a stale
// lastSend - because the mutex section would precede the writer's. The
// worker never holds the mutex during a send.
func (w *targetWorker) status() Status {
	sent := w.sent.Load()
	failed := w.failed.Load()
	dropped := w.dropped.Load()
	retries := w.retries.Load()
	w.mu.Lock()
	lastSend, lastError, depth := w.lastSend, w.lastError, w.depth
	w.mu.Unlock()
	return Status{
		Target:     w.name,
		Sent:       sent,
		Failed:     failed,
		Dropped:    dropped,
		QueueDepth: int64(depth),
		Retries:    retries,
		LastSend:   lastSend,
		LastError:  lastError,
	}
}

// run drains the queue until it is empty and the worker is stopping, or
// until the run context is cancelled (the shutdown budget ended).
func (w *targetWorker) run(runCtx context.Context) {
	for {
		if runCtx.Err() != nil {
			w.drainAsShutdown()
			return
		}
		batch, ok := w.pop()
		if !ok {
			return
		}
		w.deliver(runCtx, batch)
	}
}

// pop waits for the next batch. ok is false when the worker should exit:
// the queue is empty and the worker is stopping.
func (w *targetWorker) pop() ([]state.Event, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for w.queue.len() == 0 && !w.stopping {
		w.cond.Wait()
	}
	if w.queue.len() == 0 {
		return nil, false
	}
	batch := w.queue.pop()
	w.depth -= len(batch)
	w.metrics.setQueueDepth(w.name, w.depth)
	return batch, true
}

// deliver renders and sends one batch, retrying retryable failures with the
// backoff schedule until it succeeds, is rejected permanently, or the run
// context ends. The order inside the target is preserved: nothing else is
// sent while a batch is being retried.
func (w *targetWorker) deliver(runCtx context.Context, batch []state.Event) {
	body, err := w.build(batch)
	if err != nil {
		// The mode's builder (BuildClassic or BuildFork) only errors on an
		// empty batch, which Enqueue rejects; any build failure is treated
		// as a permanent rejection so the queue never stalls on a payload
		// the worker cannot render.
		w.rejectBatch(batch, fmt.Sprintf("build payload: %v", err))
		return
	}
	attempt := 0
	for {
		if runCtx.Err() != nil {
			w.shutdownDropBatch(batch)
			return
		}
		attempt++
		ctx, cancel := context.WithTimeout(runCtx, SendTimeout)
		sendErr := w.send(ctx, w.provider, body)
		cancel()
		if sendErr == nil {
			w.recordSuccess(len(batch))
			return
		}
		if !keep.Retryable(sendErr) {
			w.rejectBatch(batch, sendErr.Error())
			return
		}
		w.recordFailedAttempt(len(batch), attempt, sendErr)
		w.waitBackoff(runCtx, attempt)
	}
}

// waitBackoff sleeps the retry wait, cut short when the run context ends.
func (w *targetWorker) waitBackoff(runCtx context.Context, attempt int) {
	timer := time.NewTimer(w.backoff(attempt))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-runCtx.Done():
	}
}

// recordSuccess books a delivered batch and closes the failure streak.
func (w *targetWorker) recordSuccess(n int) {
	// The bookkeeping is published before the counters, and the status
	// reader loads the counters before it takes the mutex (see status): a
	// reader that observes the counter value of this delivery has seen the
	// completed atomic add, which this goroutine performs after the unlock
	// below, so the mutex section the reader takes afterwards is ordered
	// after that unlock and observes the fresh lastSend/lastError.
	now := w.now()
	w.mu.Lock()
	w.lastSend = now
	w.lastError = ""
	w.mu.Unlock()
	// Metric first, counter second: a reader that observes sent>0 must find
	// the sent sample already exposed.
	w.metrics.addSent(w.name, n)
	w.sent.Add(int64(n))
	if w.failStreak > 0 {
		w.logger.Info("keep is back up", "target", w.name, "failures", w.failStreak)
	}
	w.failStreak = 0
	w.logger.Debug("event batch delivered", "target", w.name, "events", n)
}

// recordFailedAttempt books one retryable failed attempt: the batch is
// counted under the failed metric with the error reason (the attempt may
// repeat, so the same event can be counted several times before its
// delivery), as one retry, and into the failure streak; the first failure of
// a streak logs at Warn, repeats at Debug, like the poller does for targets.
// A permanent rejection is not a retry and is booked by rejectBatch instead.
func (w *targetWorker) recordFailedAttempt(n, attempt int, err error) {
	// Publish lastError before the counters: a reader that observes
	// retries>0 must also observe the error text of that attempt.
	w.mu.Lock()
	w.lastError = err.Error()
	w.mu.Unlock()
	w.metrics.addFailed(w.name, ReasonError, n)
	w.retries.Add(1)
	w.failStreak++
	if w.failStreak == 1 {
		w.logger.Warn("keep send failed; retrying", "target", w.name, "attempt", attempt, "error", err.Error())
		return
	}
	w.logger.Debug("keep send still failing", "target", w.name, "attempt", attempt,
		"consecutive_failures", w.failStreak, "error", err.Error())
}

// rejectBatch drops a batch that Keep will never take: a permanent status or
// a payload that cannot be rendered. The batch is lost for good and counted
// under the rejected reason; the queue continues with the next batch.
func (w *targetWorker) rejectBatch(batch []state.Event, reason string) {
	// Publish lastError before the counters: a reader that observes
	// failed>0 must also observe the rejection reason.
	w.mu.Lock()
	w.lastError = reason
	w.mu.Unlock()
	w.metrics.addFailed(w.name, ReasonRejected, len(batch))
	w.failed.Add(int64(len(batch)))
	w.logger.Error("event batch rejected", "target", w.name, "events", len(batch), "reason", reason)
	if w.failStreak > 0 {
		// Keep answered, so the connectivity streak is over even though this
		// batch is lost.
		w.logger.Info("keep is back up", "target", w.name, "failures", w.failStreak)
	}
	w.failStreak = 0
}

// shutdownDropBatch drops the batch being retried when the shutdown budget
// ended before it could be delivered.
func (w *targetWorker) shutdownDropBatch(batch []state.Event) {
	// Metric first, counter second: a reader that observes failed>0 must
	// find the failed sample already exposed.
	w.metrics.addFailed(w.name, ReasonShutdown, len(batch))
	w.failed.Add(int64(len(batch)))
	w.logger.Warn("event batch lost at shutdown", "target", w.name, "events", len(batch))
}

// drainAsShutdown counts everything still queued as lost at shutdown and
// empties the queue.
func (w *targetWorker) drainAsShutdown() {
	w.mu.Lock()
	lost := 0
	for {
		batch := w.queue.pop()
		if batch == nil {
			break
		}
		lost += len(batch)
	}
	w.depth = 0
	w.metrics.setQueueDepth(w.name, 0)
	w.mu.Unlock()
	if lost > 0 {
		w.metrics.addFailed(w.name, ReasonShutdown, lost)
		w.failed.Add(int64(lost))
		w.logger.Warn("events left in the queue at shutdown", "target", w.name, "events", lost)
	}
}

// batchQueue is a FIFO of batches with a head index, so popping does not
// shift the remaining batches. All access is under the owning worker mutex.
type batchQueue struct {
	batches [][]state.Event
	head    int
}

func (q *batchQueue) len() int { return len(q.batches) - q.head }

func (q *batchQueue) push(batch []state.Event) {
	q.batches = append(q.batches, batch)
}

// pop returns the head batch, or nil when the queue is empty.
func (q *batchQueue) pop() []state.Event {
	if q.head >= len(q.batches) {
		return nil
	}
	batch := q.batches[q.head]
	q.batches[q.head] = nil // release the events for garbage collection
	q.head++
	if q.head == len(q.batches) {
		q.batches = q.batches[:0]
		q.head = 0
	}
	return batch
}
