// The k8s coordination type: one Kubernetes Lease per target through
// client-go leader election (FR-H2, FR-H5, FR-O2).
//
// Lease layout: every configured target gets one coordination.k8s.io/v1
// Lease in the resolved namespace, named amrelay-<sha256(target)[0:16 hex]>
// (see leaseName). The name is deterministic from the target name, so the
// RBAC rules can be scoped with resourceNames and precomputed. The Lease
// carries the amrelay.target label with the target name for humans
// (kubectl get leases --show-labels). It travels as a LABEL, not an
// annotation, because resourcelock.LeaseLock propagates only labels from
// the lock metadata: LeaseLock.Create builds the object from Name,
// Namespace and Labels and silently drops LeaseMeta.Annotations.
//
// Ownership: one goroutine per target runs a client-go LeaderElector with
// LeaseDuration = coordination.lease_duration (D), RenewDeadline = 2D/3 and
// RetryPeriod = D/3 (30 s / 20 s / 10 s with the default), so the owner
// renews its Lease every RetryPeriod and a replica that stops renewing
// loses the target after the renew deadline. OnStartedLeading grants the
// target to the poller (gauge 1, Acquired hook); OnStoppedLeading revokes
// it (gauge 0, Lost hook). client-go calls OnStoppedLeading on EVERY
// elector exit, including one that never led, so both the poller side and
// this side are idempotent.
//
// The two callbacks can land in the reverse order at the edges: client-go
// starts OnStartedLeading on its own goroutine (a bare `go` in
// LeaderElector.Run) and runs OnStoppedLeading synchronously on Run's
// exit, so a cancel right after an acquire may run the stop callback while
// the start goroutine is still parked. Every elector therefore gets one
// leaseTerm captured by both callbacks: markNotOwned stops the term first
// and markOwned refuses a stopped term, so a grant for a Lease that is
// already released can never flip the ownership back on. Both callbacks
// hold ownedMu for their whole body - the hooks are non-blocking by
// contract (the poller's Acquired/Lost only take the worker mutex and
// cancel a context) - and Owns reads under the same lock, so the flag, the
// gauge and the term are always consistent.
//
// Run returns only after every elector returned (FR-H5): with
// ReleaseOnCancel the cancellation releases the Leases inside the electors,
// bounded by the renew deadline, which is why the serve wiring cancels the
// coordinator in parallel with the dispatcher drain instead of inside its
// budget.
//
// Recovery: after a loss (the elector's Run returned while the context is
// alive) the goroutine waits one RetryPeriod and starts a NEW elector for
// the same target, so the replica takes the target back once the Lease is
// free or expired. The worst-case takeover time after a crash of the old
// owner is lease_duration plus up to 2.2 x lease_duration / 3 of jittered
// acquire delay; a graceful stop releases at once.
//
// Readiness (FR-O2): Run first establishes the channel by asking the
// Kubernetes API for its version, retrying every RetryPeriod until one
// attempt succeeds; only then do the electors start, and Ready stays false
// until then. Outside a cluster the coordinator cannot even be built
// (rest.InClusterConfig fails), so serve exits at startup.
//
// Logging: client-go logs through klog, whose text lines would bypass the
// structured logger; installKlogBridge redirects klog into slog for the
// whole process. The elector's own transitions are reported by the
// coordinator itself at the levels the operator expects ("target acquired"
// at Info, "target lost" at Warn, and the deliberate release of a graceful
// shutdown as "target released" at Info).
package coordination

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/klog/v2"
)

// leaseNamePrefix names every Lease of this service, so RBAC and kubectl
// queries can select them.
const leaseNamePrefix = "amrelay-"

// leaseTerm marks one elector's callback lifetime and closes the ordering
// gap between the elector's callbacks: client-go runs OnStartedLeading on a
// bare goroutine and OnStoppedLeading synchronously on Run's exit, so a
// cancel right after an acquire can land the stop before the parked start.
// markNotOwned stops the term first and markOwned refuses a stopped term,
// which turns a late grant for an already released Lease into a no-op
// instead of an ownership stuck on until the process exits. runElectorLoop
// creates one term per elector and both callbacks capture it; access
// happens under the coordinator's ownedMu, which both callbacks hold for
// their whole body.
type leaseTerm struct {
	stopped bool
}

// targetLabelKey carries the target name on the Lease for humans. See the
// file comment for why it is a label and not an annotation.
const targetLabelKey = "amrelay.target"

// inClusterNamespacePath is the namespace file projected into a pod's
// service account. client-go v0.35 does not export its own constant for
// this path anymore, and a variable (not a constant) keeps it overridable
// from tests.
var inClusterNamespacePath = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// k8sCoordinator implements Coordinator for the k8s type.
type k8sCoordinator struct {
	client    kubernetes.Interface
	namespace string
	identity  string
	leaseDur  time.Duration // D: the Lease's duration; the takeover adds up to 2.2D/3 of jittered acquire delay
	renewDur  time.Duration // 2D/3: how long the owner keeps retrying renewals before losing
	retryDur  time.Duration // D/3: the renewal cadence and the restart delay after a loss
	targets   []string      // target names in configuration order
	logger    *slog.Logger
	hooks     Hooks
	metrics   *leaseMetrics
	connected atomic.Bool
	ownedMu   sync.Mutex
	owned     map[string]bool // every configured target, false until an elector grants it
	// runCtx is the context of the running Run, remembered for the elector
	// callbacks: OnStoppedLeading fires on every elector exit, and the
	// callback must tell a graceful shutdown (the run context cancelled, the
	// Lease released on purpose) from a real loss. Run stores it before any
	// elector starts, so the callbacks observe it without further
	// synchronization; the constructor's Background value covers the direct
	// callback calls of tests that never went through Run.
	runCtx context.Context
}

// klogBridgeOnce guards the process-global klog redirect: klog's output
// settings and flag machinery are shared by the whole process, so the bridge
// must be installed exactly once no matter how many coordinators run.
var klogBridgeOnce sync.Once

// newK8sCoordinator resolves everything Run needs up front: the client, the
// namespace, the identity and the elector timings. Errors name the problem
// and cover the cases configuration validation normally catches, so a
// hand-built configuration cannot reach the elector in a broken state.
func newK8sCoordinator(opts Options, logger *slog.Logger, identity string) (Coordinator, error) {
	cfg := opts.Config
	if cfg.Coordination.LeaseDuration.Duration <= 0 {
		return nil, fmt.Errorf("coordination: lease_duration must be positive for k8s coordination, got %s", cfg.Coordination.LeaseDuration.Duration)
	}
	leaseDur := cfg.Coordination.LeaseDuration.Duration
	// client-go writes the Lease duration truncated to whole seconds and the
	// elector timings derive from the value, so a sub-second part would be
	// silently dropped; configuration validation enforces the same rule for
	// loaded configurations (a whole-second duration is at least 1s, since
	// positive is checked above).
	if leaseDur%time.Second != 0 {
		return nil, fmt.Errorf("coordination: lease_duration must be a whole number of seconds, at least 1s, got %s", leaseDur)
	}
	renewDur := leaseDur * 2 / 3
	retryDur := leaseDur / 3

	// The holder identity must be unique per replica (two replicas with one
	// identity would both believe they hold the same Lease); the hostname is
	// the pod name in Kubernetes, which configuration defaults already fill
	// in. An empty identity after both sources is a construction error
	// instead of a silent collision.
	if identity == "" {
		host, err := os.Hostname()
		if err != nil {
			return nil, fmt.Errorf("coordination: cannot determine the holder identity for k8s coordination: %w", err)
		}
		identity = host
	}

	namespace, err := resolveK8sNamespace(opts.Namespace, cfg.Coordination.Namespace)
	if err != nil {
		return nil, err
	}

	client := opts.Client
	if client == nil {
		restCfg, err := rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("coordination: cannot build the kubernetes client for k8s coordination: %w", err)
		}
		// The discovery ping carries no context in client-go, so the
		// per-attempt timeout of the channel probe is enforced by the
		// client's request timeout, and the bound is one retry period, not
		// the renew deadline: one hung request must not consume the whole
		// renew window, or the elector's retry within that window would
		// never run - with the retry-period bound two attempts fit into one
		// renew window. The same bound covers the release after a loss:
		// client-go releases the Lease with a Get plus an Update, each
		// fitting into one retry-period request timeout, so the release
		// fits into the 2 x D/3 renew deadline even when the API server
		// answers slowly.
		restCfg.Timeout = retryDur
		client, err = kubernetes.NewForConfig(restCfg)
		if err != nil {
			return nil, fmt.Errorf("coordination: cannot build the kubernetes client for k8s coordination: %w", err)
		}
	}

	names := make([]string, len(cfg.Targets))
	for i := range cfg.Targets {
		names[i] = cfg.Targets[i].Name
	}
	// The series of every target exists from construction at 0: ownership
	// comes from the electors only, and an alerting rule must see the target
	// before the first grant (see metrics.go).
	metrics, err := newLeaseMetrics(opts.Registry, names)
	if err != nil {
		return nil, err
	}

	owned := make(map[string]bool, len(names))
	for _, name := range names {
		owned[name] = false
	}

	return &k8sCoordinator{
		client:    client,
		namespace: namespace,
		identity:  identity,
		leaseDur:  leaseDur,
		renewDur:  renewDur,
		retryDur:  retryDur,
		targets:   names,
		logger:    logger,
		hooks:     opts.Hooks,
		metrics:   metrics,
		owned:     owned,
		runCtx:    context.Background(),
	}, nil
}

// resolveK8sNamespace picks the Lease namespace: the explicit option, then
// coordination.namespace, then the service account namespace file. An error
// is returned when none is available, because guessing a namespace would
// scatter Leases outside the operator's RBAC scope.
func resolveK8sNamespace(option, configured string) (string, error) {
	if option != "" {
		return option, nil
	}
	if configured != "" {
		return configured, nil
	}
	data, err := os.ReadFile(inClusterNamespacePath) // #nosec G304 -- fixed service account path, overridable only by tests
	if err != nil {
		return "", fmt.Errorf("coordination: cannot resolve the lease namespace for k8s coordination: set coordination.namespace or run inside a cluster with %s: %w", inClusterNamespacePath, err)
	}
	namespace := strings.TrimSpace(string(data))
	if namespace == "" {
		// A whitespace-only file would resolve to the empty namespace and
		// scatter the Leases outside the operator's RBAC scope: refuse to
		// guess and name both fixes.
		return "", fmt.Errorf("coordination: the namespace file %s contains no namespace; set coordination.namespace or verify that the pod's service account projects the namespace", inClusterNamespacePath)
	}
	return namespace, nil
}

// Owns reports the per-target flag the elector callbacks maintain; an
// unknown target is never owned.
func (c *k8sCoordinator) Owns(target string) bool {
	c.ownedMu.Lock()
	defer c.ownedMu.Unlock()
	return c.owned[target]
}

// Ready reports whether the Kubernetes API answered: the channel probe of
// Run flips it, and the electors start only afterwards (FR-O2).
func (c *k8sCoordinator) Ready() bool { return c.connected.Load() }

// Describe reports the k8s type with the identity and the Lease namespace
// resolved at construction.
func (c *k8sCoordinator) Describe() Info {
	return Info{Type: TypeK8s, Identity: c.identity, Namespace: c.namespace}
}

// Run establishes the channel first, then runs one elector loop per target
// and blocks until every elector has returned. A context that is already
// cancelled skips the channel entirely: the process is stopping and the
// poller must not start sessions it would drop at once.
func (c *k8sCoordinator) Run(ctx context.Context) {
	// Remember the run context for the elector callbacks (markNotOwned tells
	// a graceful stop from a real loss by it); the write happens before any
	// elector goroutine starts, so the callbacks see it without locks.
	c.runCtx = ctx
	if ctx.Err() != nil {
		return
	}
	klogBridgeOnce.Do(func() { installKlogBridge(c.logger) })
	c.logger.Info("k8s coordination started",
		"namespace", c.namespace,
		"identity", c.identity,
		"lease_duration", c.leaseDur.String(),
		"targets", len(c.targets))

	c.connectChannel(ctx)
	if ctx.Err() != nil {
		return
	}

	if len(c.targets) == 0 {
		<-ctx.Done()
		return
	}

	var wg sync.WaitGroup
	for _, target := range c.targets {
		wg.Add(1)
		go func(target string) {
			defer wg.Done()
			c.runElectorLoop(ctx, target)
		}(target)
	}
	// Shutdown returns only after every elector returned: each elector
	// releases its Lease on cancellation (ReleaseOnCancel), so when Run
	// returns the replica no longer holds any target (FR-H5).
	wg.Wait()
}

// connectChannel probes the Kubernetes API until one attempt succeeds: on
// the first success the channel counts as established (Ready, Connected
// hook) and the electors may start. Failures log at Warn once and at Debug
// afterwards, so an API server that comes up late cannot flood the log.
// One attempt is bounded by the client's request timeout (one retry
// period); an injected client is expected to answer promptly.
func (c *k8sCoordinator) connectChannel(ctx context.Context) {
	warned := false
	for ctx.Err() == nil {
		version, err := c.client.Discovery().ServerVersion()
		if err == nil {
			c.connected.Store(true)
			c.logger.Info("kubernetes api reachable", "version", version.GitVersion)
			if c.hooks.Connected != nil {
				c.hooks.Connected()
			}
			return
		}
		if !warned {
			c.logger.Warn("kubernetes api not reachable yet", "error", err)
			warned = true
		} else {
			c.logger.Debug("kubernetes api still not reachable", "error", err)
		}
		timer := time.NewTimer(c.retryDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// runElectorLoop runs leader electors for one target until the run context
// is done. Each elector holds the Lease until it loses it (renewals failed
// past the renew deadline) or the context is cancelled (ReleaseOnCancel
// then releases the Lease inside the elector). After a loss it waits one
// retry period - so a flapping API server cannot spin the loop - and starts
// a NEW elector: client-go's LeaderElector is single-shot by design (its
// Run returns after a loss), so taking the target back means electing
// again.
func (c *k8sCoordinator) runElectorLoop(ctx context.Context, target string) {
	lease := leaseName(target)
	lock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Namespace: c.namespace,
			Name:      lease,
		},
		Client: c.client.CoordinationV1(),
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: c.identity,
		},
		Labels: map[string]string{targetLabelKey: target},
	}
	for ctx.Err() == nil {
		// One term per elector: a loss restarts the loop with a new elector
		// and a fresh term, so only grants of the same elector's lifetime
		// are refused (see leaseTerm).
		term := &leaseTerm{}
		elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
			Lock:            lock,
			Name:            lease,
			LeaseDuration:   c.leaseDur,
			RenewDeadline:   c.renewDur,
			RetryPeriod:     c.retryDur,
			ReleaseOnCancel: true,
			Callbacks: leaderelection.LeaderCallbacks{
				OnStartedLeading: func(context.Context) { c.markOwned(term, target) },
				OnStoppedLeading: func() { c.markNotOwned(term, target) },
			},
		})
		if err != nil {
			// The timings derive from the validated lease_duration and
			// satisfy the elector's invariants (LeaseDuration >
			// RenewDeadline > RetryPeriod), so a rejection is a programming
			// bug: stop the target's loop instead of spin-retrying.
			c.logger.Error("cannot build the leader elector", "target", target, "error", err)
			return
		}
		// Run returns when the context is done or the Lease was lost; in
		// both cases the elector already ran its callbacks (including
		// OnStoppedLeading) and, while it held the Lease, attempted the
		// release.
		elector.Run(ctx)
		if ctx.Err() != nil {
			return
		}
		timer := time.NewTimer(c.retryDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// markOwned records the grant (the elector's OnStartedLeading): the flag,
// the gauge and the Acquired hook hand the target to the poller. It runs on
// the elector's own start goroutine, which client-go may schedule after the
// stop callback of the same term - on a stopped term the grant is stale
// (the Lease was already released) and must not resurrect the ownership.
// The whole body holds ownedMu: the flag, the gauge, the log and the hook
// change together or not at all.
func (c *k8sCoordinator) markOwned(term *leaseTerm, target string) {
	c.ownedMu.Lock()
	defer c.ownedMu.Unlock()
	if term.stopped {
		return
	}
	c.owned[target] = true
	c.metrics.set(target, true)
	c.logger.Info("target acquired", "target", target, "lease", leaseName(target))
	if c.hooks.Acquired != nil {
		c.hooks.Acquired(target)
	}
}

// markNotOwned records a revocation (the elector's OnStoppedLeading). It
// stops the term first, so a start goroutine of the same elector scheduled
// after this point finds the term stopped and refuses the grant. client-go
// calls the callback on every elector exit, even one that never led, so the
// flag and the gauge are already consistent for those exits and only the
// log could double-fire; the Lost hook is delivered on every exit anyway
// (the poller treats a redundant loss as a no-op), while the log record
// stays tied to a real ownership transition. The record also splits by the
// run context: a stop while it is done is the graceful shutdown, whose
// ReleaseOnCancel release is deliberate, so it logs "target released" at
// Info instead of the "target lost" Warn of a real loss - an operator must
// not see an incident on every normal stop.
func (c *k8sCoordinator) markNotOwned(term *leaseTerm, target string) {
	c.ownedMu.Lock()
	defer c.ownedMu.Unlock()
	term.stopped = true
	wasOwned := c.owned[target]
	c.owned[target] = false
	c.metrics.set(target, false)
	if wasOwned {
		if c.runCtx.Err() != nil {
			c.logger.Info("target released", "target", target, "lease", leaseName(target))
		} else {
			c.logger.Warn("target lost", "target", target, "lease", leaseName(target))
		}
	}
	if c.hooks.Lost != nil {
		c.hooks.Lost(target)
	}
}

// leaseName maps a target onto its Lease name: amrelay- plus the first 16
// hex characters of the SHA-256 of the target name. The rule is
// deterministic so every replica computes the same name and RBAC can be
// scoped with resourceNames; reference values: billing ->
// amrelay-0c95c7ece1ce1a97, network -> amrelay-3009be769fb8f956, payments
// -> amrelay-df384ae97c77ad30.
func leaseName(target string) string {
	sum := sha256.Sum256([]byte(target))
	return leaseNamePrefix + hex.EncodeToString(sum[:])[:16]
}

// klogWriter bridges klog's text records into the structured logger: klog
// is a global text logger (client-go and the elector log through it), and
// its raw lines would break amrelay's JSON/text records. One klog write is
// one record; the severity prefix of the header picks the slog level (E ->
// Error, W -> Warn, everything else -> Debug: amrelay reports the elector's
// transitions itself at Info/Warn, so klog's own lines are background
// detail), and every record carries component=klog.
//
// Identical messages are rate-limited: client-go logs a persistent failure
// (lost RBAC, endless conflicts) at klog Error every retry period, and an
// unmapped stream of Error records would flood the structured log. The
// first record of a message text logs at its mapped level, every repeat
// within one minute logs at Debug with a repeats counter. The table of
// known messages is bounded: when more distinct texts than klogSeenMax pile
// up, the table is dropped and starts over, trading the dedup memory for
// re-admitting old messages at full level.
type klogWriter struct {
	logger *slog.Logger

	seenMu sync.Mutex
	seen   map[string]klogSeen // message texts already logged, keyed by level and text
}

// klogSeen remembers one rate-limited message: when its window started and
// how many repeats arrived in it.
type klogSeen struct {
	window time.Time
	count  int
}

const (
	// klogSeenMax bounds the rate-limit table; client-go's message texts are
	// few and stable, so the bound is only a guard against a pathological
	// source of distinct errors.
	klogSeenMax = 256
	// klogRepeatWindow is how long repeats of one message stay at Debug
	// before the message logs at its mapped level again.
	klogRepeatWindow = time.Minute
)

// Write implements io.Writer for klog's output. It never fails: a broken
// bridge must not take client-go's logging down with it.
func (w *klogWriter) Write(p []byte) (int, error) {
	line := strings.TrimSuffix(string(p), "\n")
	level, message, _ := parseKlogRecord(line)
	if count, repeat := w.repeated(level, message); repeat {
		w.logger.Debug(message, "component", "klog", "repeats", count)
		return len(p), nil
	}
	switch level {
	case 'E':
		w.logger.Error(message, "component", "klog")
	case 'W':
		w.logger.Warn(message, "component", "klog")
	default:
		w.logger.Debug(message, "component", "klog")
	}
	return len(p), nil
}

// repeated reports whether the record repeats a message that already logged
// at its mapped level within the window, together with the repeat count to
// attach. The level is part of the key: the same text at a different
// severity is a different record for the operator. A message whose window
// expired logs at its mapped level again and opens a new window.
func (w *klogWriter) repeated(level byte, message string) (int, bool) {
	w.seenMu.Lock()
	defer w.seenMu.Unlock()
	key := string(level) + "\x00" + message
	now := time.Now()
	if seen, ok := w.seen[key]; ok && now.Sub(seen.window) < klogRepeatWindow {
		seen.count++
		w.seen[key] = seen
		return seen.count, true
	}
	if w.seen == nil {
		w.seen = make(map[string]klogSeen, klogSeenMax)
	} else if len(w.seen) >= klogSeenMax {
		// A source of more distinct messages than the bound would grow the
		// table forever: drop it and start over.
		w.seen = make(map[string]klogSeen, klogSeenMax)
	}
	// The first record logs at the mapped level; count starts at zero so the
	// attribute on the repeats reads how many repeats arrived, not which
	// occurrence this is.
	w.seen[key] = klogSeen{window: now}
	return 0, false
}

// parseKlogRecord splits one klog text record into its severity and its
// message. The header is "Lmmdd hh:mm:ss.uuuuuu threadid file:line]" before
// the message; a record without such a header passes through unparsed.
func parseKlogRecord(line string) (byte, string, bool) {
	if len(line) == 0 {
		return 0, line, false
	}
	level := line[0]
	if !strings.ContainsRune("IWEF", rune(level)) {
		return 0, line, false
	}
	const headerEnd = "] "
	idx := strings.Index(line, headerEnd)
	if idx < 0 {
		return 0, line, false
	}
	return level, line[idx+len(headerEnd):], true
}

// installKlogBridge redirects every klog severity into the writer. The
// settings are process-global like klog itself: LogToStderr(false) stops
// klog's stderr writes, one_output makes klog write each record once
// (without it a record is re-written to every lower severity's destination),
// and stderrthreshold=FATAL keeps the error records from mirroring to
// stderr under the redirect. The flags are registered on a private flag set
// so amrelay's own flag parsing stays untouched. klog writes records
// straight through to the writer, so no flush is needed.
func installKlogBridge(logger *slog.Logger) {
	klogFlags := flag.NewFlagSet("klog", flag.ContinueOnError)
	klog.InitFlags(klogFlags)
	_ = klogFlags.Set("one_output", "true")
	_ = klogFlags.Set("stderrthreshold", "FATAL")
	klog.LogToStderr(false)
	klog.SetOutput(&klogWriter{logger: logger})
}
