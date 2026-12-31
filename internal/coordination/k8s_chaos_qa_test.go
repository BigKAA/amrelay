// QA stress test for the k8s coordinator on the fake clientset: three
// coordinators with three identities contend for three targets while a
// reactor fails the updates of one Lease in randomized windows for twenty
// seconds. A reader goroutine samples the ownership flags and the lease
// gauges of all three coordinators in a lock-free loop and records every
// violation of the "at most one owner per target" invariant.
package coordination

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	goruntime "runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/prometheus/client_golang/prometheus"
)

// qaChaosReplica is one coordinator under test with its harness.
type qaChaosReplica struct {
	coord  Coordinator
	hooks  *qaOrderedHooks
	reg    *prometheus.Registry
	cancel context.CancelFunc
	done   chan struct{}
}

// lockedWriter is a thread-safe byte sink for the diagnostics capture: the
// three coordinators and the klog bridge write into it concurrently.
type lockedWriter struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (w *lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *lockedWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// qaChaosRand is a tiny deterministic PRNG (splitmix64) for the failure
// windows: a fixed seed keeps a failure reproducible from the log, crypto
// quality is irrelevant, and math/rand would trip the gosec weak-random
// check in lint.
type qaChaosRand struct{ state uint64 }

func (r *qaChaosRand) next() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := (r.state ^ (r.state >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (r *qaChaosRand) intn(n int) int { return int(r.next() % uint64(n)) } //nolint:gosec // n is a small positive constant at every call site

// qaOrderedHooks records the ownership events of one coordinator in one
// merged, order-preserving log, so the test can assert the callback order
// (an Acquired never followed by another Acquired without a Lost between).
type qaOrderedHooks struct {
	mu     sync.Mutex
	events []string // "acquired:<target>" | "lost:<target>"
}

func (r *qaOrderedHooks) hooks() Hooks {
	return Hooks{
		Acquired: func(target string) { r.append("acquired:" + target) },
		Lost:     func(target string) { r.append("lost:" + target) },
	}
}

func (r *qaOrderedHooks) append(event string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
}

func (r *qaOrderedHooks) log() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

// countAcquired counts the Acquired events of one target.
func (r *qaOrderedHooks) countAcquired(target string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, e := range r.events {
		if e == "acquired:"+target {
			n++
		}
	}
	return n
}

// TestQAK8sThreeCoordinatorsLeaseChaos runs three coordinators with three
// identities on one fake clientset and three targets. For twenty seconds a
// reactor fails the updates of the chaos-b Lease in randomized windows (the
// renewals and the take-over updates of that target fail; everything else
// answers). Invariants sampled over the whole run from a reader goroutine:
//
//   - at most one coordinator owns a target, and the amrelay_lease_active
//     gauges of the three coordinators sum to at most 1 per target - a
//     double-ownership is tolerated only within a grace window after a
//     handover (the losing holder learns about the loss after its own renew
//     deadline, the client-go contract); an overlap that outlasts the grace
//     is a violation, and a permanent split brain would re-report forever,
//   - per coordinator and target the hooks alternate (never two Acquired
//     without a Lost between).
//
// After the reactor recovers: the target that was forced to lose (updates
// failed for its holder) is re-acquired by someone, every target ends owned
// by exactly one of the surviving coordinators, and that holding stays
// stable. Cancelling one coordinator inside a failure period must return its
// Run within a bounded time (FR-H5).
func TestQAK8sThreeCoordinatorsLeaseChaos(t *testing.T) {
	const (
		ns          = "amrelay-chaos"
		chaosTarget = "chaos-b"
		chaosWindow = 20 * time.Second
	)
	targets := []string{"chaos-a", "chaos-b", "chaos-c"}

	cs := fake.NewSimpleClientset()
	var failUntil atomic.Int64
	// The fake clientset stores objects verbatim: it never assigns a
	// resourceVersion and never rejects a stale one, so two electors racing
	// for one expired lease would BOTH succeed (the loser overwrites the
	// winner) and - through the optimistic fast-path renewal of client-go -
	// both believe they lead forever. A real API server fences those
	// updates with resourceVersion conflicts, the loser falls back to the
	// slow path, observes the other holder and steps down within its renew
	// deadline. These reactors restore that behavior before the chaos
	// injection: a create assigns the next version, an update is rejected
	// unless it carries the current one, and a passing update is stamped
	// with the next version.
	var rvMu sync.Mutex
	rvSeq := 0
	leaseRV := map[string]string{}
	var writeLog []string
	gvr := schema.GroupVersionResource{Group: "coordination.k8s.io", Version: "v1", Resource: "leases"}
	nextRV := func(name string) string {
		rvMu.Lock()
		defer rvMu.Unlock()
		rvSeq++
		leaseRV[name] = strconv.Itoa(rvSeq)
		return leaseRV[name]
	}
	currentRV := func(name string) string {
		rvMu.Lock()
		defer rvMu.Unlock()
		return leaseRV[name]
	}
	logWrite := func(name, holder string) {
		rvMu.Lock()
		defer rvMu.Unlock()
		writeLog = append(writeLog, fmt.Sprintf("t=%s rv=%d %s holder=%q", time.Now().Format("15:04:05.000"), rvSeq, name, holder))
	}
	cs.PrependReactor("create", "leases", func(action ktesting.Action) (bool, runtime.Object, error) {
		lease := action.(ktesting.CreateAction).GetObject().(*coordinationv1.Lease)
		// Only a create that can succeed may consume a version: the losing
		// contender of an AlreadyExists race must not advance the name's
		// version past the stored object, or every following update would be
		// fenced as stale forever.
		if _, err := cs.Tracker().Get(gvr, lease.Namespace, lease.Name); err == nil {
			return false, nil, nil
		}
		lease.ResourceVersion = nextRV(lease.Name)
		return false, nil, nil
	})
	cs.PrependReactor("update", "leases", func(action ktesting.Action) (bool, runtime.Object, error) {
		lease := action.(ktesting.UpdateAction).GetObject().(*coordinationv1.Lease)
		if lease.ResourceVersion != currentRV(lease.Name) {
			// Render the entry before taking rvMu: the mutex is not
			// reentrant, and a nested currentRV here would deadlock the
			// goroutine while it holds the fake clientset's global lock.
			entry := fmt.Sprintf("t=%s REJECT-RV %s sent=%s want=%s holder=%v", time.Now().Format("15:04:05.000"), lease.Name, lease.ResourceVersion, currentRV(lease.Name), lease.Spec.HolderIdentity)
			rvMu.Lock()
			writeLog = append(writeLog, entry)
			rvMu.Unlock()
			return true, nil, errors.New("lease " + lease.Name + " was modified concurrently")
		}
		if lease.Name == leaseName(chaosTarget) && time.Now().UnixNano() < failUntil.Load() {
			rvMu.Lock()
			writeLog = append(writeLog, fmt.Sprintf("t=%s REJECT-CHAOS %s holder=%v", time.Now().Format("15:04:05.000"), lease.Name, lease.Spec.HolderIdentity))
			rvMu.Unlock()
			return true, nil, errors.New("api server refuses lease updates for " + chaosTarget)
		}
		lease.ResourceVersion = nextRV(lease.Name)
		if lease.Spec.HolderIdentity != nil {
			logWrite(lease.Name, *lease.Spec.HolderIdentity)
		}
		return false, nil, nil
	})

	reps := make([]*qaChaosReplica, 0, 3)
	electorLogs := &lockedWriter{}
	for i := 0; i < 3; i++ {
		hooks := &qaOrderedHooks{}
		reg := prometheus.NewPedanticRegistry()
		c, err := New(Options{
			Config:   k8sTestConfig(ns, time.Second, targets...),
			Hooks:    hooks.hooks(),
			Client:   cs,
			Identity: fmt.Sprintf("chaos-r%d", i),
			Registry: reg,
			// The first Run installs the process-global klog bridge with
			// this logger: the elector's own klog errors land here, which
			// the frozen-lease diagnostics need.
			Logger: slog.New(slog.NewTextHandler(electorLogs, nil)),
		})
		if err != nil {
			t.Fatalf("New replica %d: %v", i, err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			c.Run(ctx)
		}()
		reps = append(reps, &qaChaosReplica{coord: c, hooks: hooks, reg: reg, cancel: cancel, done: done})
		t.Cleanup(cancel) // leak guard; the explicit cancels below assert timing
	}

	// The chaos driver toggles the failure window of the chaos-b Lease.
	rng := &qaChaosRand{state: 20260801}
	chaosDone := make(chan struct{})
	go func() {
		defer close(chaosDone)
		failing := false
		deadline := time.Now().Add(chaosWindow)
		for time.Now().Before(deadline) {
			if failing {
				failUntil.Store(time.Now().Add(time.Duration(1000+rng.intn(2000)) * time.Millisecond).UnixNano())
			} else {
				failUntil.Store(0)
			}
			failing = !failing
			time.Sleep(time.Duration(1200+rng.intn(1800)) * time.Millisecond)
		}
		failUntil.Store(0) // heal for the final phase
	}()

	// The reader samples the invariants in a lock-free loop. Leader election
	// cannot deliver an instantaneous handover: the losing holder learns
	// about its loss only after ITS renew deadline (client-go fires
	// OnStoppedLeading on that exit), so a target that moves between two
	// replicas legitimately shows two owners for up to one renew deadline.
	// What must never happen is a SUSTAINED overlap: any double-ownership
	// that outlasts the grace window is reported, and a permanent split
	// brain would re-report every grace period until the run ends.
	const doubleGrace = 2 * time.Second
	var violationsMu sync.Mutex
	var violations []string
	var doubleSince = map[string]time.Time{}
	readerDone := make(chan struct{})
	readerStop := make(chan struct{})
	go func() {
		defer close(readerDone)
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-readerStop:
				return
			case <-ticker.C:
				now := time.Now()
				for _, target := range targets {
					owners := 0
					gaugeSum := 0.0
					for _, r := range reps {
						if r.coord.Owns(target) {
							owners++
						}
						if v, ok := qaLeaseGauge(r.reg, target); ok {
							gaugeSum += v
						}
					}
					if owners > 1 || gaugeSum > 1 {
						if doubleSince[target].IsZero() {
							doubleSince[target] = now
						} else if now.Sub(doubleSince[target]) > doubleGrace {
							violationsMu.Lock()
							violations = append(violations, fmt.Sprintf("%s: %d coordinators own it, gauges sum to %v, for more than %s", target, owners, gaugeSum, doubleGrace))
							violationsMu.Unlock()
							doubleSince[target] = now
						}
						continue
					}
					delete(doubleSince, target)
				}
			}
		}
	}()

	// Every target is on a free lease: some coordinator acquires each of
	// them within the first seconds.
	waitDeadline(t, "the first acquires", 8*time.Second, func() bool {
		for _, target := range targets {
			found := false
			for _, r := range reps {
				if r.hooks.countAcquired(target) > 0 {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	})

	// Cancel one coordinator inside a failure period: its Run must return
	// within a bounded time even while the reactor refuses the chaos-b
	// updates (the release attempt fails, the elector exits anyway).
	waitDeadline(t, "a failure window of the chaos-b lease", chaosWindow+5*time.Second, func() bool {
		return time.Now().UnixNano() < failUntil.Load()
	})
	victim := reps[2]
	victimStart := time.Now()
	victim.cancel()
	select {
	case <-victim.done:
	case <-time.After(6 * time.Second):
		t.Fatalf("the cancelled coordinator's Run did not return within 6s of a failure period; stacks:\n%s", qaStacks())
	}
	if elapsed := time.Since(victimStart); elapsed > 6*time.Second {
		t.Fatalf("the victim's Run took %s to return, want promptly", elapsed)
	}
	if victim.coord.Owns(chaosTarget) {
		t.Error("the cancelled coordinator still owns a target after Run returned")
	}

	<-chaosDone // the reactor is healed now
	live := reps[:2]

	// After the recovery every target must be owned again by exactly one of
	// the surviving coordinators (the forced losses re-acquire).
	if !waitDeadlineOK(t, 10*time.Second, func() bool {
		for _, target := range targets {
			owned := 0
			for _, r := range live {
				if r.coord.Owns(target) {
					owned++
				}
			}
			if owned != 1 {
				return false
			}
		}
		return true
	}) {
		for _, target := range targets {
			lease, err := cs.CoordinationV1().Leases(ns).Get(context.Background(), leaseName(target), metav1.GetOptions{})
			holder, renewTime, version := "<no lease>", "", ""
			if err == nil {
				if lease.Spec.HolderIdentity != nil {
					holder = *lease.Spec.HolderIdentity
				}
				if lease.Spec.RenewTime != nil {
					renewTime = lease.Spec.RenewTime.Format("15:04:05.000")
				}
				version = lease.ResourceVersion
			}
			owners := make([]string, 0, len(live))
			for i, r := range live {
				if r.coord.Owns(target) {
					owners = append(owners, fmt.Sprint(i))
				}
			}
			t.Errorf("post-chaos state of %s: holder=%s renewTime=%s rv=%s owners-of-record=%v events=%v victimEvents=%v",
				target, holder, renewTime, version, owners, r0r1events(live, target), reps[2].hooks.log())
		}
		rvMu.Lock()
		writes := append([]string(nil), writeLog...)
		rvMu.Unlock()
		t.Errorf("lease write history (%d writes):\n%s", len(writes), strings.Join(writes, "\n"))
		t.Errorf("elector klog log:\n%s", electorLogs.String())
		t.Fatalf("the post-chaos re-acquires did not happen within 10s")
	}

	// Record the settled holder of every target.
	holder := map[string]int{}
	for _, target := range targets {
		holder[target] = -1
		for i, r := range live {
			if r.coord.Owns(target) {
				holder[target] = i
			}
		}
		if holder[target] < 0 {
			t.Fatalf("%s has no owner after the recovery", target)
		}
	}

	// The holding is stable: the survivors renew their leases and the loser
	// cannot take a renewed one.
	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		for _, target := range targets {
			for i, r := range live {
				is := r.coord.Owns(target)
				if (i == holder[target]) != is {
					t.Fatalf("the holder of %s changed during the stability window (replica %d: held=%v now=%v)",
						target, holder[target], i == holder[target], is)
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}

	close(readerStop)
	<-readerDone
	violationsMu.Lock()
	if len(violations) != 0 {
		t.Fatalf("%d ownership invariant violations over the run:\n%s", len(violations), strings.Join(violations, "\n"))
	}
	violationsMu.Unlock()

	// Hook sanity per coordinator and target: acquired events alternate with
	// losses (never two Acquired without a Lost between), and the target
	// that was forced to lose was re-acquired at least once more.
	for _, r := range reps {
		if err := checkAlternation(r.hooks.log(), targets); err != nil {
			t.Errorf("hook order broken: %v", err)
		}
	}
	acquiredChaosB := 0
	for _, r := range reps {
		acquiredChaosB += r.hooks.countAcquired(chaosTarget)
	}
	if acquiredChaosB < 2 {
		t.Errorf("chaos-b was acquired %d times across all coordinators, want at least 2 (initial + re-acquire after the forced loss)", acquiredChaosB)
	}

	// Shutdown: the two survivors return promptly at the settled state.
	for _, r := range live {
		r.cancel()
	}
	for i, r := range live {
		select {
		case <-r.done:
		case <-time.After(6 * time.Second):
			t.Fatalf("survivor %d did not return within 6s after cancellation; stacks:\n%s", i, qaStacks())
		}
	}
}

// qaStacks dumps all goroutine stacks for the hang diagnostics.
func qaStacks() string {
	buf := make([]byte, 1<<20)
	return string(buf[:goruntime.Stack(buf, true)])
}

// waitDeadlineOK is waitDeadline with a boolean outcome, so the caller can
// render its own diagnostics before failing.
func waitDeadlineOK(t *testing.T, deadline time.Duration, cond func() bool) bool {
	t.Helper()
	at := time.Now().Add(deadline)
	for {
		if cond() {
			return true
		}
		if time.Now().After(at) {
			return false
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// r0r1events renders one survivor's hook events for a target.
func r0r1events(live []*qaChaosReplica, target string) []string {
	out := make([]string, 0, 8)
	for i, r := range live {
		for _, e := range r.hooks.log() {
			if strings.HasSuffix(e, ":"+target) {
				out = append(out, fmt.Sprintf("r%d:%s", i, e))
			}
		}
	}
	return out
}

// qaLeaseGauge reads the amrelay_lease_active value of one target from a
// registry; a missing series reports false. Safe for reader goroutines.
func qaLeaseGauge(reg *prometheus.Registry, target string) (float64, bool) {
	families, err := reg.Gather()
	if err != nil {
		return 0, false
	}
	for _, family := range families {
		if family.GetName() != MetricLeaseActive {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == labelTarget && l.GetValue() == target {
					return m.GetGauge().GetValue(), true
				}
			}
		}
	}
	return 0, false
}

// checkAlternation validates the per-target callback order: a leading run of
// losses (elector exits without leadership) is fine, but an Acquired may
// never follow an Acquired without a Lost between.
func checkAlternation(events []string, targets []string) error {
	for _, target := range targets {
		owned := false
		for _, e := range events {
			if e == "acquired:"+target {
				if owned {
					return fmt.Errorf("%s: two Acquired without a Lost between", target)
				}
				owned = true
				continue
			}
			if e == "lost:"+target {
				owned = false
			}
		}
	}
	return nil
}
