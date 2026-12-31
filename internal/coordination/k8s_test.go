// Tests for the k8s coordinator on the fake clientset: the Lease shape and
// its deterministic name, the acquire and handover between two replicas, the
// loss and re-acquire cycle, the readiness gate, and the factory's
// client/namespace/identity resolution.
package coordination

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/version"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/config"
)

// discardLogger keeps the coordinator's lifecycle records and the klog
// bridge out of the test output. The klog bridge captures the logger of the
// first Run for the whole test process, so every k8s test passes a discard
// logger: a test-scoped handler would be written to after its test ended.
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// waitDeadline polls cond until it holds or the deadline passes.
func waitDeadline(t *testing.T, desc string, deadline time.Duration, cond func() bool) {
	t.Helper()
	at := time.Now().Add(deadline)
	for {
		if cond() {
			return
		}
		if time.Now().After(at) {
			t.Fatalf("%s did not happen within %s", desc, deadline)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// k8sTestConfig builds a k8s configuration the way the factory consumes it.
func k8sTestConfig(namespace string, leaseDuration time.Duration, names ...string) *config.Config {
	cfg := &config.Config{
		Coordination: config.Coordination{
			Type:          TypeK8s,
			Namespace:     namespace,
			LeaseDuration: config.Duration{Duration: leaseDuration},
		},
	}
	for _, name := range names {
		cfg.Targets = append(cfg.Targets, config.Target{Name: name})
	}
	return cfg
}

// leaseFromFake fetches one Lease from the fake clientset.
func leaseFromFake(t *testing.T, cs *fake.Clientset, namespace, name string) *coordinationv1.Lease {
	t.Helper()
	lease, err := cs.CoordinationV1().Leases(namespace).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get lease %s/%s: %v", namespace, name, err)
	}
	return lease
}

// holderOf returns the Lease's holder identity, empty when unset.
func holderOf(lease *coordinationv1.Lease) string {
	if lease.Spec.HolderIdentity == nil {
		return ""
	}
	return *lease.Spec.HolderIdentity
}

// leaseCount lists the leases of one namespace in the fake clientset.
func leaseCount(cs *fake.Clientset, namespace string) int {
	leases, err := cs.CoordinationV1().Leases(namespace).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		return 0
	}
	return len(leases.Items)
}

// gatedClient fails the discovery ping until the gate opens; everything
// else is forwarded to the wrapped clientset. It simulates an API server
// that is not reachable yet (FR-O2) and counts every probe, so tests can
// pin that no ping happened at all.
type gatedClient struct {
	kubernetes.Interface
	gate   *atomic.Bool
	probes *atomic.Int32
}

func (c gatedClient) Discovery() discovery.DiscoveryInterface {
	return gatedDiscovery{gate: c.gate, probes: c.probes}
}

type gatedDiscovery struct {
	discovery.DiscoveryInterface // only ServerVersion is called; the rest stays nil
	gate                         *atomic.Bool
	probes                       *atomic.Int32
}

func (d gatedDiscovery) ServerVersion() (*version.Info, error) {
	d.probes.Add(1)
	if d.gate.Load() {
		return &version.Info{GitVersion: "v1.0.0-gated"}, nil
	}
	return nil, errors.New("kubernetes api is down")
}

// The lease name rule is pinned with the same reference values as the shard
// rule in coordination_test.go: a silent change would scatter the Leases of
// a running deployment and break the precomputed RBAC resourceNames.
//
//	billing  -> amrelay-0c95c7ece1ce1a97
//	network  -> amrelay-3009be769fb8f956
//	payments -> amrelay-df384ae97c77ad30
func TestK8sLeaseNameRule(t *testing.T) {
	cases := map[string]string{
		"billing":  "amrelay-0c95c7ece1ce1a97",
		"network":  "amrelay-3009be769fb8f956",
		"payments": "amrelay-df384ae97c77ad30",
	}
	for target, want := range cases {
		if got := leaseName(target); got != want {
			t.Errorf("leaseName(%q) = %q, want %q", target, got, want)
		}
	}
}

// After an acquire the Lease exists with the deterministic name, the
// namespace, the identity as its holder, the lease_duration in whole
// seconds (client-go writes the same number the configuration carries) and
// the target attached for humans.
func TestK8sLeaseShape(t *testing.T) {
	const ns = "amrelay-test"
	cs := fake.NewSimpleClientset()
	rec := &hookRecorder{}
	c, err := New(Options{
		Config:   k8sTestConfig(ns, 2*time.Second, "billing"),
		Hooks:    rec.hooks(),
		Client:   cs,
		Identity: "replica-shape",
		Logger:   discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runCoordinator(t, c)
	rec.waitAcquired(t, 1)

	lease := leaseFromFake(t, cs, ns, "amrelay-0c95c7ece1ce1a97")
	if holder := holderOf(lease); holder != "replica-shape" {
		t.Errorf("holderIdentity = %q, want %q", holder, "replica-shape")
	}
	if got := lease.Spec.LeaseDurationSeconds; got == nil || *got != 2 {
		t.Errorf("leaseDurationSeconds = %v, want 2 (the 2s lease_duration in whole seconds)", got)
	}
	if got := lease.Labels[targetLabelKey]; got != "billing" {
		t.Errorf("label %s = %q, want the target name %q", targetLabelKey, got, "billing")
	}
	if got := lease.Namespace; got != ns {
		t.Errorf("namespace = %q, want %q", got, ns)
	}

	stop()
}

// Describe feeds the status endpoints (FR-O4): the k8s coordinator reports
// its type, identity and resolved Lease namespace.
func TestK8sCoordinatorDescribe(t *testing.T) {
	const ns = "amrelay-test"
	c, err := New(Options{
		Config:    k8sTestConfig(ns, 2*time.Second, "billing"),
		Client:    fake.NewSimpleClientset(),
		Identity:  "replica-desc",
		Namespace: ns,
		Logger:    discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	info := c.Describe()
	if info.Type != TypeK8s {
		t.Errorf("Type = %q, want %q", info.Type, TypeK8s)
	}
	if info.Identity != "replica-desc" {
		t.Errorf("Identity = %q, want the option identity", info.Identity)
	}
	if info.Namespace != ns {
		t.Errorf("Namespace = %q, want %q", info.Namespace, ns)
	}
}

// A free Lease is acquired at once: the Acquired hook fires, the ownership
// flag and the gauge turn on, and Ready turned true with the channel.
func TestK8sFreeLeaseAcquired(t *testing.T) {
	const ns = "amrelay-test"
	cs := fake.NewSimpleClientset()
	reg := prometheus.NewPedanticRegistry()
	rec := &hookRecorder{}
	c, err := New(Options{
		Config:   k8sTestConfig(ns, time.Second, "billing"),
		Hooks:    rec.hooks(),
		Client:   cs,
		Identity: "replica-free",
		Registry: reg,
		Logger:   discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.Ready() {
		t.Error("Ready = true before Run, want false until the API answered")
	}
	stop := runCoordinator(t, c)
	rec.waitAcquired(t, 1)

	if !c.Ready() {
		t.Error("Ready = false after the acquire, want true after the channel probe")
	}
	if !c.Owns("billing") {
		t.Error("Owns(billing) = false after the acquire")
	}
	if v := gaugeValue(t, reg, "billing"); v != 1 {
		t.Errorf("amrelay_lease_active{target=billing} = %v, want 1 after the acquire", v)
	}
	connected, acquired, lost := rec.calls()
	if connected != 1 {
		t.Errorf("Connected fired %d times, want 1", connected)
	}
	if len(lost) != 0 {
		t.Errorf("Lost fired %v while still owning, want none", lost)
	}
	if len(acquired) != 1 {
		t.Errorf("Acquired fired %d times, want 1", len(acquired))
	}
	stop()
}

// Two coordinators on one fake clientset with different identities contend
// for the same target: exactly one acquires; when the owner's context is
// cancelled its Lease is released before its Run returns, and the other
// replica takes the target over (acceptance scenario 9).
func TestK8sTwoCoordinatorsHandover(t *testing.T) {
	const ns = "amrelay-test"
	cs := fake.NewSimpleClientset()
	cfg := k8sTestConfig(ns, time.Second, "billing")

	type replica struct {
		identity string
		coord    Coordinator
		rec      *hookRecorder
		cancel   context.CancelFunc
		done     chan struct{}
	}
	newReplica := func(identity string) *replica {
		rec := &hookRecorder{}
		c, err := New(Options{
			Config:   cfg,
			Hooks:    rec.hooks(),
			Client:   cs,
			Identity: identity,
			Registry: prometheus.NewPedanticRegistry(),
			Logger:   discardLogger(),
		})
		if err != nil {
			t.Fatalf("New %s: %v", identity, err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); c.Run(ctx) }()
		return &replica{identity: identity, coord: c, rec: rec, cancel: cancel, done: done}
	}
	a := newReplica("replica-a")
	b := newReplica("replica-b")
	t.Cleanup(func() { a.cancel(); b.cancel() })

	// Exactly one of the two takes the free Lease; the other stays ready to
	// take over. While the owner holds the Lease (valid renewals), the
	// contender cannot acquire it, so this stays race-free up to the cancel
	// below.
	waitDeadline(t, "the first acquire", 6*time.Second, func() bool {
		_, aOwned, _ := a.rec.calls()
		_, bOwned, _ := b.rec.calls()
		return len(aOwned)+len(bOwned) >= 1
	})
	_, aOwned, _ := a.rec.calls()
	_, bOwned, _ := b.rec.calls()
	if len(aOwned)+len(bOwned) != 1 {
		t.Fatalf("both coordinators acquired: A=%v B=%v, want exactly one owner", aOwned, bOwned)
	}
	owner, contender := a, b
	if len(bOwned) == 1 {
		owner, contender = b, a
	}
	if !owner.coord.Owns("billing") {
		t.Error("the acquiring coordinator does not report Owns for the target")
	}

	// Cancelling the owner's context releases the Lease inside the elector
	// (ReleaseOnCancel): when its Run returns, the holder no longer names
	// the owner - it is either empty or already taken over by the contender,
	// whose acquire loop legitimately grabs the free Lease the moment it
	// sees it.
	owner.cancel()
	select {
	case <-owner.done:
	case <-time.After(6 * time.Second):
		t.Fatal("the owner's Run did not return within 6s after cancellation")
	}
	lease := leaseFromFake(t, cs, ns, "amrelay-0c95c7ece1ce1a97")
	if holder := holderOf(lease); holder == owner.identity {
		t.Errorf("holderIdentity = %q after the owner stopped, want it released", holder)
	}

	// The contender takes the target over within its retry cadence.
	waitDeadline(t, "the contender's acquire", 6*time.Second, func() bool {
		_, acquired, _ := contender.rec.calls()
		return len(acquired) >= 1
	})
	// The amrelay.target label survives the handover: the contender updates
	// the existing Lease in place, and LeaseLock.Update re-applies the lock
	// labels, so kubectl keeps selecting the Lease by the target name.
	lease = leaseFromFake(t, cs, ns, "amrelay-0c95c7ece1ce1a97")
	if got := lease.Labels[targetLabelKey]; got != "billing" {
		t.Errorf("label %s = %q after the handover, want %q", targetLabelKey, got, "billing")
	}
	if holder := holderOf(lease); holder != contender.identity {
		t.Errorf("holderIdentity = %q after the handover, want %q", holder, contender.identity)
	}
	if _, _, lost := owner.rec.calls(); len(lost) != 1 {
		t.Errorf("the owner's Lost fired %d times, want exactly the one graceful release", len(lost))
	}
	// The owner's context is cancelled: it never acquires again.
	if _, acquired, _ := owner.rec.calls(); len(acquired) != 1 {
		t.Errorf("the owner acquired %d times, want exactly the initial one", len(acquired))
	}

	contender.cancel()
	select {
	case <-contender.done:
	case <-time.After(6 * time.Second):
		t.Fatal("the contender's Run did not return within 6s after cancellation")
	}
}

// A failing Lease update path loses the ownership within the renew deadline
// and, once the API server answers updates again, the SAME coordinator
// re-acquires the target with a restarted elector.
func TestK8sLeaseLossAndReacquire(t *testing.T) {
	const ns = "amrelay-test"
	cs := fake.NewSimpleClientset()
	reg := prometheus.NewPedanticRegistry()
	rec := &hookRecorder{}
	var failUpdates atomic.Bool
	failUpdates.Store(true)
	cs.PrependReactor("update", "leases", func(ktesting.Action) (bool, runtime.Object, error) {
		if failUpdates.Load() {
			return true, nil, errors.New("api server refuses lease updates")
		}
		return false, nil, nil
	})
	c, err := New(Options{
		Config:   k8sTestConfig(ns, time.Second, "billing"),
		Hooks:    rec.hooks(),
		Client:   cs,
		Identity: "replica-loss",
		Registry: reg,
		Logger:   discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runCoordinator(t, c)

	// The Create path is not broken, so the Lease is acquired at once.
	rec.waitAcquired(t, 1)
	// Renewals fail: the elector gives up after its renew deadline, Run
	// returns on the loss and the goroutine reports it (FR-H5).
	waitDeadline(t, "the loss report", 6*time.Second, func() bool {
		_, _, lost := rec.calls()
		return len(lost) >= 1
	})
	if c.Owns("billing") {
		t.Error("Owns(billing) = true after the loss")
	}
	if v := gaugeValue(t, reg, "billing"); v != 0 {
		t.Errorf("amrelay_lease_active{target=billing} = %v, want 0 after the loss", v)
	}

	// The API server recovers: the restarted elector takes the target back.
	failUpdates.Store(false)
	waitDeadline(t, "the re-acquire", 6*time.Second, func() bool {
		_, acquired, _ := rec.calls()
		return len(acquired) >= 2
	})
	if !c.Owns("billing") {
		t.Error("Owns(billing) = false after the re-acquire")
	}
	if v := gaugeValue(t, reg, "billing"); v != 1 {
		t.Errorf("amrelay_lease_active{target=billing} = %v, want 1 after the re-acquire", v)
	}
	stop()
}

// A coordinator that never leads (the Lease is held by another replica that
// keeps renewing it) exits its elector without leadership: no Acquired, a
// single idempotent Lost on the exit, consistent flags and gauge, no panic -
// and hooks called twice in a row stay harmless.
func TestK8sStoppedLeadingWithoutLeadership(t *testing.T) {
	const ns = "amrelay-test"
	cs := fake.NewSimpleClientset()
	reg := prometheus.NewPedanticRegistry()
	rec := &hookRecorder{}

	// A static holder whose Lease does not expire during the test: the
	// elector of this replica keeps finding the Lease held and valid.
	otherHolder := "another-replica"
	leaseSeconds := int32(300)
	renew := metav1.NewMicroTime(time.Now().Add(10 * time.Minute))
	_, err := cs.CoordinationV1().Leases(ns).Create(context.Background(), &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: leaseName("billing")},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       &otherHolder,
			LeaseDurationSeconds: &leaseSeconds,
			RenewTime:            &renew,
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create the held lease: %v", err)
	}

	c, err := New(Options{
		Config:   k8sTestConfig(ns, time.Second, "billing"),
		Hooks:    rec.hooks(),
		Client:   cs,
		Identity: "replica-standby",
		Registry: reg,
		Logger:   discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runCoordinator(t, c)

	// Let the acquire loop run at least one jittered attempt against the
	// held Lease; it cannot win, and it must not crash or claim ownership.
	waitDeadline(t, "the channel probe", 2*time.Second, func() bool {
		return c.Ready()
	})
	time.Sleep(600 * time.Millisecond)
	if c.Owns("billing") {
		t.Fatal("Owns(billing) = true, want false: the Lease is held by another replica")
	}
	stop()

	connected, acquired, lost := rec.calls()
	if connected != 1 {
		t.Errorf("Connected fired %d times, want 1", connected)
	}
	if len(acquired) != 0 {
		t.Errorf("Acquired fired %v, want none without leadership", acquired)
	}
	if len(lost) != 1 {
		t.Errorf("Lost fired %d times, want the single idempotent exit record", len(lost))
	}
	if v := gaugeValue(t, reg, "billing"); v != 0 {
		t.Errorf("amrelay_lease_active{target=billing} = %v, want 0 without leadership", v)
	}

	// client-go calls OnStoppedLeading on every elector exit even without
	// leadership; one term per elector keeps the coordinator's callbacks
	// idempotent when they repeat (the poller tolerates a redundant loss
	// the same way).
	kc, ok := c.(*k8sCoordinator)
	if !ok {
		t.Fatalf("New returned %T, want *k8sCoordinator", c)
	}
	term := &leaseTerm{}
	kc.markNotOwned(term, "billing")
	kc.markNotOwned(term, "billing")
	if kc.Owns("billing") {
		t.Error("Owns(billing) = true after repeated losses, want false")
	}
	if v := gaugeValue(t, reg, "billing"); v != 0 {
		t.Errorf("amrelay_lease_active{target=billing} = %v after repeated losses, want 0", v)
	}
	// A grant on a fresh elector's term followed by two losses in a row
	// also keeps the state consistent.
	led := &leaseTerm{}
	kc.markOwned(led, "billing")
	if !kc.Owns("billing") {
		t.Error("Owns(billing) = false after a direct grant on a live term")
	}
	kc.markNotOwned(led, "billing")
	kc.markNotOwned(led, "billing")
	if kc.Owns("billing") || gaugeValue(t, reg, "billing") != 0 {
		t.Error("the ownership flags or the gauge stayed on after two losses in a row")
	}
}

// The term guard against the elector's callback ordering: a stop that lands
// before the start goroutine of the same elector must leave the ownership
// off. Without it a grant for a Lease that is already released would stay
// on until the process exits.
func TestK8sLateStartAfterStopIsIgnored(t *testing.T) {
	const ns = "amrelay-test"
	reg := prometheus.NewPedanticRegistry()
	rec := &hookRecorder{}
	c, err := New(Options{
		Config:   k8sTestConfig(ns, time.Second, "billing"),
		Hooks:    rec.hooks(),
		Client:   fake.NewSimpleClientset(),
		Identity: "replica-term",
		Registry: reg,
		Logger:   discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	kc := c.(*k8sCoordinator)

	// The elector exits (OnStoppedLeading fires on every exit, even without
	// leadership), and only then is the parked start goroutine scheduled.
	term := &leaseTerm{}
	kc.markNotOwned(term, "billing")
	if kc.Owns("billing") {
		t.Error("Owns(billing) = true before the late start, want false")
	}
	kc.markOwned(term, "billing")
	if kc.Owns("billing") {
		t.Error("Owns(billing) = true after the late start, want false: the term is stopped")
	}
	if v := gaugeValue(t, reg, "billing"); v != 0 {
		t.Errorf("amrelay_lease_active{target=billing} = %v after the late start, want 0", v)
	}
	if _, acquired, _ := rec.calls(); len(acquired) != 0 {
		t.Errorf("Acquired fired %v for a stale grant, want none", acquired)
	}

	// A second stop of the same term leaves the state untouched.
	kc.markNotOwned(term, "billing")
	if kc.Owns("billing") || gaugeValue(t, reg, "billing") != 0 {
		t.Error("the state flipped after a second stop of the same term")
	}

	// A new elector means a new term: its grant is accepted again.
	fresh := &leaseTerm{}
	kc.markOwned(fresh, "billing")
	if !kc.Owns("billing") {
		t.Error("Owns(billing) = false after a grant on a fresh term, want true")
	}
	if _, acquired, _ := rec.calls(); len(acquired) != 1 {
		t.Errorf("Acquired fired %d times, want exactly the fresh term's grant", len(acquired))
	}
	kc.markNotOwned(fresh, "billing")
}

// Acquired -> immediate cancel: however the elector's start and stop
// goroutines were scheduled, after Run returned the target must be
// unowned, the gauge at 0 and the Lease released. Repeated with fresh
// coordinators, because a cancelled Run cannot restart.
func TestK8sCancelAfterAcquireLeavesNothingOwned(t *testing.T) {
	const ns = "amrelay-test"
	for i := 0; i < 5; i++ {
		cs := fake.NewSimpleClientset()
		reg := prometheus.NewPedanticRegistry()
		rec := &hookRecorder{}
		c, err := New(Options{
			Config:   k8sTestConfig(ns, time.Second, "billing"),
			Hooks:    rec.hooks(),
			Client:   cs,
			Identity: "replica-race",
			Registry: reg,
			Logger:   discardLogger(),
		})
		if err != nil {
			t.Fatalf("New iteration %d: %v", i, err)
		}
		stop := runCoordinator(t, c)
		rec.waitAcquired(t, 1)
		stop() // cancel right after the grant and wait for Run's return

		if c.Owns("billing") {
			t.Fatalf("iteration %d: Owns(billing) = true after Run returned, want false", i)
		}
		if v := gaugeValue(t, reg, "billing"); v != 0 {
			t.Fatalf("iteration %d: amrelay_lease_active{target=billing} = %v after Run returned, want 0", i, v)
		}
		lease := leaseFromFake(t, cs, ns, leaseName("billing"))
		if holder := holderOf(lease); holder != "" {
			t.Fatalf("iteration %d: holderIdentity = %q after Run returned, want the release to have cleared it", i, holder)
		}
	}
}

// Cancelling the run context stops the coordinator promptly, releases the
// Lease inside the elector (the holder is empty when Run returns, FR-H5)
// and reports the loss to the poller.
func TestK8sShutdownReleasesLease(t *testing.T) {
	const ns = "amrelay-test"
	cs := fake.NewSimpleClientset()
	rec := &hookRecorder{}
	c, err := New(Options{
		Config:   k8sTestConfig(ns, time.Second, "billing"),
		Hooks:    rec.hooks(),
		Client:   cs,
		Identity: "replica-stop",
		Logger:   discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runCoordinator(t, c)
	rec.waitAcquired(t, 1)
	stop() // cancels and waits for Run's return, bounded by the helper

	lease := leaseFromFake(t, cs, ns, "amrelay-0c95c7ece1ce1a97")
	if holder := holderOf(lease); holder != "" {
		t.Errorf("holderIdentity = %q after the graceful stop, want an empty holder", holder)
	}
	_, _, lost := rec.calls()
	if len(lost) != 1 {
		t.Errorf("Lost fired %d times on shutdown, want 1", len(lost))
	}
	if c.Owns("billing") {
		t.Error("Owns(billing) = true after shutdown")
	}
}

// countLogRecords returns how many captured records carry message at level.
func countLogRecords(t *testing.T, h *bufferHandler, level slog.Level, message string) int {
	t.Helper()
	n := 0
	for _, r := range h.collected() {
		if r.Level == level && r.Message == message {
			n++
		}
	}
	return n
}

// A graceful stop (cancel while leading) releases the Lease on purpose: the
// stop record is exactly one Info "target released" and no "target lost" -
// an operator must not see a loss incident on every normal stop. The Lost
// hook still fires on the exit; only the record changes. A capturing
// handler is safe here despite the discard-logger convention of the k8s
// tests: the klog bridge keeps the logger of the process's first Run (see
// discardLogger), so this handler only ever sees this coordinator's own
// records, and the assertions match exact messages anyway.
func TestK8sGracefulStopLogsReleased(t *testing.T) {
	const ns = "amrelay-test"
	cs := fake.NewSimpleClientset()
	rec := &hookRecorder{}
	logs := &bufferHandler{}
	c, err := New(Options{
		Config:   k8sTestConfig(ns, time.Second, "billing"),
		Hooks:    rec.hooks(),
		Client:   cs,
		Identity: "replica-release",
		Logger:   slog.New(logs),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runCoordinator(t, c)
	rec.waitAcquired(t, 1)
	stop()

	if n := countLogRecords(t, logs, slog.LevelInfo, "target released"); n != 1 {
		t.Errorf("target released logged %d times, want exactly once at Info on the graceful stop", n)
	}
	if n := countLogRecords(t, logs, slog.LevelWarn, "target lost"); n != 0 {
		t.Errorf("target lost logged %d times on the graceful stop, want none", n)
	}
	for _, r := range logs.collected() {
		if r.Message != "target released" {
			continue
		}
		if v, ok := attrOf(t, r, "lease"); !ok || v.String() != leaseName("billing") {
			t.Errorf("target released lease attribute = %v (present %v), want %q", v, ok, leaseName("billing"))
		}
	}
}

// A real loss (renewals refused past the renew deadline while the run
// context is alive) keeps the Warn "target lost" record: the
// released-vs-lost split must not soften a genuine incident. The reactor
// refuses every Lease update, so after the first loss the restarted elector
// can never lead again and no further record of either kind can appear.
func TestK8sLossLogsTargetLost(t *testing.T) {
	const ns = "amrelay-test"
	cs := fake.NewSimpleClientset()
	rec := &hookRecorder{}
	logs := &bufferHandler{}
	cs.PrependReactor("update", "leases", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("api server refuses lease updates")
	})
	c, err := New(Options{
		Config:   k8sTestConfig(ns, time.Second, "billing"),
		Hooks:    rec.hooks(),
		Client:   cs,
		Identity: "replica-loss-log",
		Logger:   slog.New(logs),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runCoordinator(t, c)

	// The acquire is a Create, so it succeeds despite the refused updates.
	rec.waitAcquired(t, 1)
	waitDeadline(t, "the loss report", 6*time.Second, func() bool {
		_, _, lost := rec.calls()
		return len(lost) >= 1
	})

	if n := countLogRecords(t, logs, slog.LevelWarn, "target lost"); n != 1 {
		t.Errorf("target lost logged %d times, want exactly once at Warn on the real loss", n)
	}
	if n := countLogRecords(t, logs, slog.LevelInfo, "target released"); n != 0 {
		t.Errorf("target released logged %d times while the run context is alive, want none", n)
	}
	stop()
}

// Run returns only after EVERY elector returned: with two targets the
// cancellation releases both Leases, so when Run returns both holders are
// empty and the replica holds nothing (FR-H5). The test lives in its own
// namespace, like every self-contained scenario here.
func TestK8sRunReturnsAfterEveryElector(t *testing.T) {
	const ns = "amrelay-two"
	cs := fake.NewSimpleClientset()
	rec := &hookRecorder{}
	c, err := New(Options{
		Config:   k8sTestConfig(ns, time.Second, "billing", "network"),
		Hooks:    rec.hooks(),
		Client:   cs,
		Identity: "replica-both",
		Logger:   discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runCoordinator(t, c)
	rec.waitAcquired(t, 2)
	stop()

	for _, target := range []string{"billing", "network"} {
		lease := leaseFromFake(t, cs, ns, leaseName(target))
		if holder := holderOf(lease); holder != "" {
			t.Errorf("holderIdentity of %s = %q after Run returned, want an empty holder", lease.Name, holder)
		}
		if c.Owns(target) {
			t.Errorf("Owns(%s) = true after Run returned", target)
		}
	}
}

// The loss path releases the Lease too: after the failed renew window
// client-go's release() runs even without a cancelled context, so the
// holder is empty once the release's update lands. The reactor refuses
// every update that carries a holder (each renewal attempt issues two -
// the fast path and the slow path) and lets the release through: a release
// update is recognizable by its cleared holder, which keeps the test
// independent of how many renewal attempts raced the window's boundary.
func TestK8sLossReleasesLease(t *testing.T) {
	const ns = "amrelay-test"
	cs := fake.NewSimpleClientset()
	rec := &hookRecorder{}
	cs.PrependReactor("update", "leases", func(action ktesting.Action) (bool, runtime.Object, error) {
		lease := action.(ktesting.UpdateAction).GetObject().(*coordinationv1.Lease)
		if lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity == "" {
			// client-go's release clears the holder: let it through, this
			// test asserts exactly that release.
			return false, nil, nil
		}
		return true, nil, errors.New("api server refuses lease updates")
	})
	c, err := New(Options{
		Config:   k8sTestConfig(ns, time.Second, "billing"),
		Hooks:    rec.hooks(),
		Client:   cs,
		Identity: "replica-loss-release",
		Logger:   discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runCoordinator(t, c)

	// The acquire is a Create, so it succeeds despite the refused updates.
	rec.waitAcquired(t, 1)
	// Renewals fail: the renew window expires, the elector loses the Lease
	// and releases it before Run's loss callback fires.
	waitDeadline(t, "the loss report", 6*time.Second, func() bool {
		_, _, lost := rec.calls()
		return len(lost) >= 1
	})
	if c.Owns("billing") {
		t.Error("Owns(billing) = true after the loss")
	}
	// The release is the only update that ever succeeds, so the holder stays
	// empty even once the elector loop restarts (its acquires are refused
	// with the rest) - the check below is stable, not a race.
	lease := leaseFromFake(t, cs, ns, leaseName("billing"))
	if holder := holderOf(lease); holder != "" {
		t.Errorf("holderIdentity = %q after the loss, want the release to have cleared it", holder)
	}
	stop()
}

// Run with an already cancelled context returns at once in k8s mode: the
// channel probe never runs (no ServerVersion call), no elector starts (no
// Lease object), and no hook fires.
func TestK8sCancelledContextSkipsChannel(t *testing.T) {
	const ns = "amrelay-cancelled"
	cs := fake.NewSimpleClientset()
	rec := &hookRecorder{}
	var gate atomic.Bool
	var probes atomic.Int32
	c, err := New(Options{
		Config:   k8sTestConfig(ns, time.Second, "billing"),
		Hooks:    rec.hooks(),
		Client:   gatedClient{Interface: cs, gate: &gate, probes: &probes},
		Identity: "replica-cancelled",
		Logger:   discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return for an already cancelled context")
	}
	if n := probes.Load(); n != 0 {
		t.Errorf("ServerVersion called %d times, want 0 on a cancelled context", n)
	}
	if n := leaseCount(cs, ns); n != 0 {
		t.Errorf("%d leases exist after a cancelled Run, want 0", n)
	}
	if connected, acquired, lost := rec.calls(); connected != 0 || len(acquired) != 0 || len(lost) != 0 {
		t.Errorf("hooks fired on a cancelled context (connected=%d acquired=%v lost=%v), want none", connected, acquired, lost)
	}
	if c.Ready() {
		t.Error("Ready = true after a cancelled Run, want false: the channel was never probed")
	}
}

// While the Kubernetes API is not reachable, the coordinator stays not
// ready, Connected is not called and no elector runs (no Lease is created);
// the first successful probe fires Connected exactly once and only then do
// the electors start (FR-O2).
func TestK8sReadinessGate(t *testing.T) {
	const ns = "amrelay-test"
	cs := fake.NewSimpleClientset()
	reg := prometheus.NewPedanticRegistry()
	rec := &hookRecorder{}
	var gate atomic.Bool
	var probes atomic.Int32
	c, err := New(Options{
		Config:   k8sTestConfig(ns, time.Second, "billing"),
		Hooks:    rec.hooks(),
		Client:   gatedClient{Interface: cs, gate: &gate, probes: &probes},
		Identity: "replica-gate",
		Registry: reg,
		Logger:   discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runCoordinator(t, c)

	// Two probe periods pass with the API down: nothing happens.
	time.Sleep(2 * 350 * time.Millisecond)
	if c.Ready() {
		t.Error("Ready = true while the discovery probe still fails")
	}
	if connected, acquired, _ := rec.calls(); connected != 0 || len(acquired) != 0 {
		t.Fatalf("hooks fired while gated (connected=%d acquired=%v), want none", connected, acquired)
	}
	if n := leaseCount(cs, ns); n != 0 {
		t.Fatalf("%d leases exist while gated, want 0: no elector may run before the channel", n)
	}

	gate.Store(true)
	waitDeadline(t, "Connected", 6*time.Second, func() bool {
		connected, _, _ := rec.calls()
		return connected >= 1
	})
	waitDeadline(t, "the acquire", 6*time.Second, func() bool {
		_, acquired, _ := rec.calls()
		return len(acquired) >= 1
	})
	if n := leaseCount(cs, ns); n != 1 {
		t.Errorf("%d leases exist after the acquire, want 1", n)
	}
	time.Sleep(200 * time.Millisecond)
	if connected, _, _ := rec.calls(); connected != 1 {
		t.Errorf("Connected fired %d times, want exactly 1", connected)
	}
	stop()
}

// Outside a cluster (no in-cluster environment variables) the k8s factory
// fails with an error naming the client problem, instead of returning a
// coordinator that cannot work.
func TestK8sOutsideClusterFails(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	_, err := New(Options{
		Config: k8sTestConfig("amrelay-test", time.Second, "billing"),
		Logger: discardLogger(),
	})
	if err == nil {
		t.Fatal("New without a client outside a cluster returned no error")
	}
	if !strings.Contains(err.Error(), "cannot build the kubernetes client") || !strings.Contains(err.Error(), "KUBERNETES_SERVICE_HOST") {
		t.Fatalf("New error = %v, want it to name the in-cluster client problem", err)
	}
}

// Namespace resolution: the explicit option wins, then coordination.namespace,
// then the service account namespace file; with none of them available the
// factory refuses to guess.
func TestK8sNamespaceResolution(t *testing.T) {
	old := inClusterNamespacePath
	t.Cleanup(func() { inClusterNamespacePath = old })

	cs := fake.NewSimpleClientset()

	t.Run("option wins", func(t *testing.T) {
		c, err := New(Options{
			Config:    k8sTestConfig("cfg-ns", time.Second, "billing"),
			Client:    cs,
			Namespace: "option-ns",
			Identity:  "i",
			Logger:    discardLogger(),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if got := c.(*k8sCoordinator).namespace; got != "option-ns" {
			t.Errorf("namespace = %q, want %q", got, "option-ns")
		}
	})

	t.Run("configured namespace wins over the file", func(t *testing.T) {
		inClusterNamespacePath = "/nonexistent/namespace"
		c, err := New(Options{
			Config:   k8sTestConfig("cfg-ns", time.Second, "billing"),
			Client:   cs,
			Identity: "i",
			Logger:   discardLogger(),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if got := c.(*k8sCoordinator).namespace; got != "cfg-ns" {
			t.Errorf("namespace = %q, want %q", got, "cfg-ns")
		}
	})

	t.Run("service account file", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "namespace")
		if err := os.WriteFile(path, []byte("file-ns\n"), 0o600); err != nil {
			t.Fatalf("write the namespace file: %v", err)
		}
		inClusterNamespacePath = path
		c, err := New(Options{
			Config:   k8sTestConfig("", time.Second, "billing"),
			Client:   cs,
			Identity: "i",
			Logger:   discardLogger(),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if got := c.(*k8sCoordinator).namespace; got != "file-ns" {
			t.Errorf("namespace = %q, want %q (trimmed file content)", got, "file-ns")
		}
	})

	t.Run("whitespace-only file is an error", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "namespace")
		if err := os.WriteFile(path, []byte("\n  \n"), 0o600); err != nil {
			t.Fatalf("write the namespace file: %v", err)
		}
		inClusterNamespacePath = path
		_, err := New(Options{
			Config:   k8sTestConfig("", time.Second, "billing"),
			Client:   cs,
			Identity: "i",
			Logger:   discardLogger(),
		})
		if err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "set coordination.namespace") {
			t.Fatalf("New error = %v, want the empty namespace file error naming %s and the fixes", err, path)
		}
	})

	t.Run("nothing available is an error", func(t *testing.T) {
		inClusterNamespacePath = "/nonexistent/namespace"
		_, err := New(Options{
			Config:   k8sTestConfig("", time.Second, "billing"),
			Client:   cs,
			Identity: "i",
			Logger:   discardLogger(),
		})
		if err == nil || !strings.Contains(err.Error(), "cannot resolve the lease namespace") {
			t.Fatalf("New error = %v, want the namespace resolution error", err)
		}
	})
}

// Identity precedence: the explicit option wins, then coordination.identity,
// then the OS hostname (the pod name in Kubernetes).
func TestK8sIdentityPrecedence(t *testing.T) {
	cs := fake.NewSimpleClientset()

	t.Run("option wins", func(t *testing.T) {
		c, err := New(Options{
			Config:   k8sTestConfig("ns", time.Second, "billing"),
			Client:   cs,
			Identity: "option-i",
			Logger:   discardLogger(),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if got := c.(*k8sCoordinator).identity; got != "option-i" {
			t.Errorf("identity = %q, want %q", got, "option-i")
		}
	})

	t.Run("configured identity", func(t *testing.T) {
		cfg := k8sTestConfig("ns", time.Second, "billing")
		cfg.Coordination.Identity = "cfg-i"
		c, err := New(Options{Config: cfg, Client: cs, Logger: discardLogger()})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if got := c.(*k8sCoordinator).identity; got != "cfg-i" {
			t.Errorf("identity = %q, want %q", got, "cfg-i")
		}
	})

	t.Run("hostname default", func(t *testing.T) {
		c, err := New(Options{Config: k8sTestConfig("ns", time.Second, "billing"), Client: cs, Logger: discardLogger()})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		host, err := os.Hostname()
		if err != nil {
			t.Fatalf("os.Hostname: %v", err)
		}
		if got := c.(*k8sCoordinator).identity; got != host {
			t.Errorf("identity = %q, want the hostname %q", got, host)
		}
	})
}

// With zero targets the coordinator still establishes the channel and
// returns promptly on cancellation; no Lease is ever created.
func TestK8sZeroTargetsConnects(t *testing.T) {
	cs := fake.NewSimpleClientset()
	rec := &hookRecorder{}
	c, err := New(Options{
		Config:   k8sTestConfig("amrelay-test", time.Second),
		Hooks:    rec.hooks(),
		Client:   cs,
		Identity: "replica-empty",
		Logger:   discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runCoordinator(t, c)
	waitDeadline(t, "Connected", 6*time.Second, func() bool {
		connected, _, _ := rec.calls()
		return connected >= 1
	})
	if !c.Ready() {
		t.Error("Ready = false after the channel probe, want true with zero targets")
	}
	stop()
	if n := leaseCount(cs, "amrelay-test"); n != 0 {
		t.Errorf("%d leases exist with zero targets, want 0", n)
	}
}

// An unknown target is never owned by the k8s coordinator.
func TestK8sUnknownTargetNeverOwned(t *testing.T) {
	c, err := New(Options{
		Config:   k8sTestConfig("ns", time.Second, "billing"),
		Client:   fake.NewSimpleClientset(),
		Identity: "i",
		Logger:   discardLogger(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for _, unknown := range []string{"", "unknown", "billing ", "BILLING"} {
		if c.Owns(unknown) {
			t.Errorf("Owns(%q) = true, want false for a target outside the configuration", unknown)
		}
	}
}

// A non-positive lease duration cannot satisfy the elector's invariants and
// is rejected at construction, mirroring the configuration validation.
func TestK8sRejectsBadLeaseDuration(t *testing.T) {
	_, err := New(Options{
		Config:   k8sTestConfig("ns", 0, "billing"),
		Client:   fake.NewSimpleClientset(),
		Identity: "i",
		Logger:   discardLogger(),
	})
	if err == nil || !strings.Contains(err.Error(), "lease_duration must be positive") {
		t.Fatalf("New error = %v, want the lease_duration error", err)
	}
}

// A fractional lease duration is rejected at construction for hand-built
// configurations, mirroring the configuration validation: client-go
// truncates the Lease duration to whole seconds, so a sub-second part would
// be silently dropped and every timing derived from it would drift.
func TestK8sRejectsFractionalLeaseDuration(t *testing.T) {
	_, err := New(Options{
		Config:   k8sTestConfig("ns", 1500*time.Millisecond, "billing"),
		Client:   fake.NewSimpleClientset(),
		Identity: "i",
		Logger:   discardLogger(),
	})
	if err == nil || !strings.Contains(err.Error(), "lease_duration must be a whole number of seconds, at least 1s, got 1.5s") {
		t.Fatalf("New error = %v, want the whole-seconds error", err)
	}
}
