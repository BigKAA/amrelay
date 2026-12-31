// Tests for the coordination factory and the none/static coordinators: the
// ownership sets (with the pinned SHA-256 shard reference values), the hook
// order of Run, the lease gauge, and the constructor errors a hand-built
// configuration can trigger.
package coordination

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/config"
)

// hookRecorder collects every hook call with its order.
type hookRecorder struct {
	mu        sync.Mutex
	connected int
	acquired  []string
	lost      []string
}

func (r *hookRecorder) hooks() Hooks {
	return Hooks{
		Acquired: func(target string) {
			r.mu.Lock()
			r.acquired = append(r.acquired, target)
			r.mu.Unlock()
		},
		Lost: func(target string) {
			r.mu.Lock()
			r.lost = append(r.lost, target)
			r.mu.Unlock()
		},
		Connected: func() {
			r.mu.Lock()
			r.connected++
			r.mu.Unlock()
		},
	}
}

func (r *hookRecorder) calls() (connected int, acquired, lost []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.connected, append([]string(nil), r.acquired...), append([]string(nil), r.lost...)
}

// waitAcquired waits until the recorder holds at least n Acquired calls.
func (r *hookRecorder) waitAcquired(t *testing.T, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		_, acquired, _ := r.calls()
		if len(acquired) >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d Acquired calls arrived within 2s, want %d", len(acquired), n)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// testConfig builds a configuration the way the factory consumes it: only
// the coordination section and the target names matter.
func testConfig(coordType string, shardIndex, shardCount int, names ...string) *config.Config {
	cfg := &config.Config{
		Coordination: config.Coordination{Type: coordType, ShardIndex: shardIndex, ShardCount: shardCount},
	}
	for _, name := range names {
		cfg.Targets = append(cfg.Targets, config.Target{Name: name})
	}
	return cfg
}

// runCoordinator starts Run in the background and returns a stop function.
func runCoordinator(t *testing.T, c Coordinator) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	return func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("Run did not return within 2s after cancellation")
		}
	}
}

func gaugeValue(t *testing.T, reg *prometheus.Registry, target string) float64 {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != MetricLeaseActive {
			continue
		}
		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == labelTarget && l.GetValue() == target {
					return m.GetGauge().GetValue()
				}
			}
		}
	}
	t.Fatalf("metric %s{target=%q} is not registered", MetricLeaseActive, target)
	return 0
}

// The shard reference values were computed independently (Python
// int.from_bytes(hashlib.sha256(name).digest()[:8], 'big') % count) and are
// pinned here: a silent change of the rule would silently re-partition a
// running deployment.
//
//	billing      mod3=1 mod2=1 mod5=4
//	network      mod3=2 mod2=0 mod5=3
//	payments     mod3=0 mod2=0 mod5=0
//	db           mod3=1 mod2=0 mod5=3
//	k8s          mod3=2 mod2=1 mod5=3
//	a            mod3=1 mod2=0 mod5=0
//	zzz-target_1 mod3=1 mod2=1 mod5=4
var shardReferenceCases = []struct {
	name       string
	shardCount int
	shardIndex int
	wantOwned  []string
}{
	{"all in shard 0 of 3", 3, 0, []string{"payments"}},
	{"shard 1 of 3", 3, 1, []string{"billing", "db", "a", "zzz-target_1"}},
	{"shard 2 of 3", 3, 2, []string{"network", "k8s"}},
	{"all in shard 0 of 2", 2, 0, []string{"payments", "db", "network", "a"}},
	{"shard 1 of 2", 2, 1, []string{"billing", "k8s", "zzz-target_1"}},
	{"all in shard 0 of 5", 5, 0, []string{"payments", "a"}},
	{"shard 3 of 5", 5, 3, []string{"network", "db", "k8s"}},
	{"shard 4 of 5", 5, 4, []string{"billing", "zzz-target_1"}},
}

var referenceNames = []string{"billing", "network", "payments", "db", "k8s", "a", "zzz-target_1"}

func TestStaticShardOwnership(t *testing.T) {
	for _, tc := range shardReferenceCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig(TypeStatic, tc.shardIndex, tc.shardCount, referenceNames...)
			rec := &hookRecorder{}
			c, err := New(Options{Config: cfg, Hooks: rec.hooks()})
			if err != nil {
				t.Fatalf("New: %v", err)
			}

			want := map[string]bool{}
			for _, name := range tc.wantOwned {
				want[name] = true
			}
			for _, name := range referenceNames {
				if got := c.Owns(name); got != want[name] {
					t.Errorf("Owns(%q) = %v, want %v", name, got, want[name])
				}
			}

			stop := runCoordinator(t, c)
			rec.waitAcquired(t, len(tc.wantOwned))
			stop()
			_, acquired, lost := rec.calls()
			if len(acquired) != len(tc.wantOwned) {
				t.Fatalf("Acquired fired %d times (%v), want %d", len(acquired), acquired, len(tc.wantOwned))
			}
			// Configuration order, owned targets only.
			for _, name := range acquired {
				if !want[name] {
					t.Errorf("Acquired fired for the unowned target %q", name)
				}
			}
			pos := map[string]int{}
			for i, name := range referenceNames {
				pos[name] = i
			}
			for i := 1; i < len(acquired); i++ {
				if pos[acquired[i-1]] >= pos[acquired[i]] {
					t.Errorf("Acquired order %v is not the configuration order", acquired)
					break
				}
			}
			if len(lost) != 0 {
				t.Errorf("Lost fired %v, want none: static ownership cannot change", lost)
			}
		})
	}
}

func TestNoneOwnsAllTargets(t *testing.T) {
	cfg := testConfig(TypeNone, 0, 0, "alpha", "beta")
	rec := &hookRecorder{}
	c, err := New(Options{Config: cfg, Hooks: rec.hooks()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if !c.Ready() {
		t.Error("Ready = false, want true from construction for none")
	}

	stop := runCoordinator(t, c)
	defer stop()

	// Connected exactly once, Acquired for every target in config order.
	rec.waitAcquired(t, 2)
	connected, acquired, lost := rec.calls()
	if connected != 1 {
		t.Errorf("Connected fired %d times, want 1", connected)
	}
	if len(acquired) != 2 || acquired[0] != "alpha" || acquired[1] != "beta" {
		t.Errorf("Acquired = %v, want [alpha beta] in config order", acquired)
	}
	if len(lost) != 0 {
		t.Errorf("Lost = %v, want none", lost)
	}
	for _, name := range []string{"alpha", "beta"} {
		if !c.Owns(name) {
			t.Errorf("Owns(%q) = false, want true in none mode", name)
		}
	}
}

// Describe feeds the status endpoints (FR-O4): the fixed coordinator reports
// its type and identity with an empty namespace.
func TestFixedCoordinatorDescribe(t *testing.T) {
	cfg := testConfig(TypeStatic, 1, 3, "alpha")
	cfg.Coordination.Identity = "replica-b"
	c, err := New(Options{Config: cfg})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	info := c.Describe()
	if info.Type != TypeStatic {
		t.Errorf("Type = %q, want %q", info.Type, TypeStatic)
	}
	if info.Identity != "replica-b" {
		t.Errorf("Identity = %q, want the configured identity", info.Identity)
	}
	if info.Namespace != "" {
		t.Errorf("Namespace = %q, want empty for static", info.Namespace)
	}
}

func TestUnknownTargetIsNeverOwned(t *testing.T) {
	for _, coordType := range []string{TypeNone, TypeStatic} {
		t.Run(coordType, func(t *testing.T) {
			cfg := testConfig(coordType, 0, 2, "alpha")
			c, err := New(Options{Config: cfg})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			for _, unknown := range []string{"", "unknown", "alpha ", "ALPHA"} {
				if c.Owns(unknown) {
					t.Errorf("Owns(%q) = true, want false for a target outside the configuration", unknown)
				}
			}
		})
	}
}

func TestZeroTargetsIsOwnedByNothing(t *testing.T) {
	rec := &hookRecorder{}
	c, err := New(Options{Config: testConfig(TypeNone, 0, 0), Hooks: rec.hooks()})
	if err != nil {
		t.Fatalf("New with zero targets: %v", err)
	}
	stop := runCoordinator(t, c)
	// Connected fires before Run blocks: wait for it, or the cancel below
	// races the hook call.
	deadline := time.Now().Add(2 * time.Second)
	for {
		connected, _, _ := rec.calls()
		if connected == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Connected never fired")
		}
		time.Sleep(2 * time.Millisecond)
	}
	stop()
	_, acquired, _ := rec.calls()
	if len(acquired) != 0 {
		t.Errorf("Acquired = %v, want none: there are no targets to own", acquired)
	}
}

func TestNilHooksAreSafe(t *testing.T) {
	c, err := New(Options{Config: testConfig(TypeNone, 0, 0, "alpha", "beta")})
	if err != nil {
		t.Fatalf("New without hooks: %v", err)
	}
	stop := runCoordinator(t, c)
	stop()
}

func TestRunSkipsHooksOnCancelledContext(t *testing.T) {
	rec := &hookRecorder{}
	c, err := New(Options{Config: testConfig(TypeNone, 0, 0, "alpha"), Hooks: rec.hooks()})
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
	connected, acquired, _ := rec.calls()
	if connected != 0 || len(acquired) != 0 {
		t.Errorf("hooks fired on a cancelled context (connected=%d acquired=%v), want none", connected, acquired)
	}
}

func TestNewRejectsInvalidOptions(t *testing.T) {
	cases := []struct {
		name    string
		config  *config.Config
		wantErr string
	}{
		{"nil config", nil, "config is required"},
		{"unknown type", testConfig("raft", 0, 0, "alpha"), `unknown type "raft"`},
		{"static without shard count", testConfig(TypeStatic, 0, 0, "alpha"), "shard_count must be >= 1"},
		{"static index at the count", testConfig(TypeStatic, 2, 2, "alpha"), "shard_index must be in [0, 2)"},
		{"static negative index", testConfig(TypeStatic, -1, 2, "alpha"), "shard_index must be in [0, 2)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := New(Options{Config: tc.config})
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("New error = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

func TestLeaseMetricValues(t *testing.T) {
	t.Run("none owns every series", func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		c, err := New(Options{Config: testConfig(TypeNone, 0, 0, "alpha", "beta"), Registry: reg})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		for _, name := range []string{"alpha", "beta"} {
			if v := gaugeValue(t, reg, name); v != 1 {
				t.Errorf("amrelay_lease_active{target=%q} = %v, want 1", name, v)
			}
		}
		if !c.Owns("alpha") {
			t.Error("Owns(alpha) = false")
		}
	})

	t.Run("static sets owned and unowned series", func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		// payments is in shard 0 of 3, network in shard 2.
		c, err := New(Options{
			Config:   testConfig(TypeStatic, 0, 3, "payments", "network"),
			Registry: reg,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if v := gaugeValue(t, reg, "payments"); v != 1 {
			t.Errorf("amrelay_lease_active{target=payments} = %v, want 1", v)
		}
		if v := gaugeValue(t, reg, "network"); v != 0 {
			t.Errorf("amrelay_lease_active{target=network} = %v, want 0", v)
		}
		if c.Owns("network") {
			t.Error("Owns(network) = true, want false in shard 0 of 3")
		}
	})
}

func TestMetricsRegistrationConflict(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	if _, err := New(Options{Config: testConfig(TypeNone, 0, 0, "alpha"), Registry: reg}); err != nil {
		t.Fatalf("first New: %v", err)
	}
	_, err := New(Options{Config: testConfig(TypeNone, 0, 0, "alpha"), Registry: reg})
	if err == nil || !strings.Contains(err.Error(), "cannot register metrics") {
		t.Fatalf("second New on the same registry: error = %v, want a registration error", err)
	}
}
