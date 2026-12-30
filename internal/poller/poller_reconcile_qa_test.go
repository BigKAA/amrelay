// QA tests complementing poller_reconcile_test.go: the tracked set the
// reconcile hook sees when the override policy collapses two alerts onto one
// relayed fingerprint (the survivor must never be resolved early, and the
// step must pick the orphan up once the tracker let go), and the hook's
// behavior across a full outage (silent while down, back on the first
// successful poll).
package poller

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/keep"
	"github.com/BigKAA/amrelay/internal/reconcile"
	"github.com/BigKAA/amrelay/internal/state"
)

// qaKeepQuery emulates the Keep query endpoint of the reconciliation: it
// reports one active fingerprint once the test taught it (setRelayed) and an
// empty page before that.
type qaKeepQuery struct {
	srv      *httptest.Server
	mu       sync.Mutex
	relayed  string
	requests int
}

func newQAKeepQuery(t *testing.T) *qaKeepQuery {
	t.Helper()
	k := &qaKeepQuery{}
	k.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		k.mu.Lock()
		k.requests++
		fp := k.relayed
		k.mu.Unlock()
		body := `{"limit":1000,"offset":0,"count":0,"results":[]}`
		if fp != "" {
			body = `{"limit":1000,"offset":0,"count":1,"results":[{` +
				`"fingerprint":"` + fp + `","status":"firing","labels":{"alertname":"A"},` +
				`"annotations":{},"startsAt":"2026-01-01T12:00:00Z","endsAt":null}]}`
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(k.srv.Close)
	return k
}

func (k *qaKeepQuery) setRelayed(fp string) {
	k.mu.Lock()
	k.relayed = fp
	k.mu.Unlock()
}

func (k *qaKeepQuery) count() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.requests
}

// qaReconcileBatches collects every batch the Events callback sees.
type qaReconcileBatches struct {
	mu      sync.Mutex
	batches [][]state.Event
}

func (r *qaReconcileBatches) onEvents(_ string, batch []state.Event) {
	events := make([]state.Event, len(batch))
	copy(events, batch)
	r.mu.Lock()
	r.batches = append(r.batches, events)
	r.mu.Unlock()
}

func (r *qaReconcileBatches) all() [][]state.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]state.Event(nil), r.batches...)
}

// waitBatches waits until at least n batches arrived and returns all of them.
func (r *qaReconcileBatches) waitBatches(t *testing.T, n int) [][]state.Event {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if batches := r.all(); len(batches) >= n {
			return batches
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("only %d event batches within 10s, want at least %d", len(r.all()), n)
	return nil
}

// TestQAReconcileHookOverrideTwinsNotOrphans runs the real reconciler behind
// a target whose configured labels collapse two Alertmanager alerts onto one
// relayed fingerprint. The step must see the collapsed fingerprint in the
// tracked set, never resolve the survivor, and only close the fingerprint
// once the tracker itself resolved the last twin.
func TestQAReconcileHookOverrideTwinsNotOrphans(t *testing.T) {
	qaKeep := newQAKeepQuery(t)

	client, err := keep.New(keep.Options{URL: qaKeep.srv.URL, APIKey: "qa-keep-key-1", Timeout: 5 * time.Second}) //nolint:gosec // fake test value
	if err != nil {
		t.Fatalf("keep.New: %v", err)
	}
	enabled := true
	recCfg := &config.Config{
		Keep: config.Keep{
			ReconcileEnabled:  &enabled,
			ReconcileInterval: config.Duration{Duration: 20 * time.Millisecond},
		},
		Targets: []config.Target{{Name: "billing", Keep: config.TargetKeep{ProviderID: "prov-1"}}},
	}
	rec, err := reconcile.New(reconcile.Options{
		Config: recCfg,
		Client: client,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("reconcile.New: %v", err)
	}

	stub := newStubAM(t)
	// Two alerts that differ only in the overridden team label collapse onto
	// one final set and one relayed fingerprint.
	twin1 := mkAlert("fp-src-1")
	twin1.Labels = map[string]string{"alertname": "Twin", "team": "t1"}
	twin2 := mkAlert("fp-src-2")
	twin2.Labels = map[string]string{"alertname": "Twin", "team": "t2"}
	stub.setScript(
		scriptStep{alerts: []alertmanager.Alert{twin1, twin2}}, // poll 1: both twins
		scriptStep{alerts: []alertmanager.Alert{twin1}},        // poll 2: twin2 countdown
		scriptStep{alerts: []alertmanager.Alert{twin1}},        // poll 3: survivor re-send
		scriptStep{alerts: []alertmanager.Alert{}},             // poll 4: survivor countdown
		scriptStep{alerts: []alertmanager.Alert{}},             // poll 5: survivor resolved
	)

	recorder := &qaReconcileBatches{}
	target := testTarget("billing", 15*time.Millisecond, stub.url())
	target.Labels = map[string]string{"team": "cfg"} // override is the default policy
	target.Keep = config.TargetKeep{ProviderID: "prov-1"}

	p, err := New(Options{
		Config:    testConfig(state.ModeClassic, 2, target),
		Events:    recorder.onEvents,
		Reconcile: rec.AfterPoll,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	batches := recorder.waitBatches(t, 2)
	if len(batches[0]) != 2 {
		t.Fatalf("first batch = %+v, want the two firing events of the twins", batches[0])
	}
	relayed := batches[0][0].Alert.Fingerprint
	if relayed == "" || batches[0][1].Alert.Fingerprint != relayed {
		t.Fatalf("twin fingerprints = %q and %q, want the same collapsed relayed fingerprint",
			batches[0][0].Alert.Fingerprint, batches[0][1].Alert.Fingerprint)
	}
	if batches[0][0].Alert.SourceFingerprint != "fp-src-1" || batches[0][1].Alert.SourceFingerprint != "fp-src-2" {
		t.Fatalf("source fingerprints = %q/%q, want the distinct originals",
			batches[0][0].Alert.SourceFingerprint, batches[0][1].Alert.SourceFingerprint)
	}
	qaKeep.setRelayed(relayed) // Keep now reports the collapsed fingerprint

	// While the tracker holds the fingerprint - present twins, a countdown
	// entry or the survivor - no reconciler event built from keep data may
	// resolve anything.
	checkNoReconcilerResolution := func(batches [][]state.Event, upTo int) {
		t.Helper()
		for i := 0; i < upTo; i++ {
			for _, e := range batches[i] {
				if e.Status == state.StatusResolved && e.Alert.SourceLabels == nil {
					t.Fatalf("batch %d carries a reconciler resolution of keep data: %+v", i, e)
				}
			}
		}
	}
	checkNoReconcilerResolution(batches, 2)

	// Batch 3 is the tracker's own resolution of the last twin; batch 4 the
	// reconciler closing the fingerprint once the tracker let go.
	batches = recorder.waitBatches(t, 4)
	if len(batches[2]) != 1 || batches[2][0].Status != state.StatusResolved ||
		batches[2][0].Alert.SourceFingerprint != "fp-src-1" || batches[2][0].Alert.SourceLabels == nil {
		t.Fatalf("third batch = %+v, want the tracker's resolved event carrying the source fields", batches[2])
	}
	checkNoReconcilerResolution(batches, 3)
	if len(batches[3]) != 1 || batches[3][0].Status != state.StatusResolved ||
		batches[3][0].Alert.Fingerprint != relayed || batches[3][0].Alert.SourceLabels != nil {
		t.Fatalf("fourth batch = %+v, want the reconciler's resolved event for the relayed fingerprint %q", batches[3], relayed)
	}

	if n := qaKeep.count(); n == 0 {
		t.Fatal("the reconcile hook never queried keep")
	}
}

// TestQAReconcileHookAfterOutageRecovery pins the hook's behavior across a
// full outage: silent while every URL is down, and called again on the first
// successful poll after the outage with the intact tracked set.
func TestQAReconcileHookAfterOutageRecovery(t *testing.T) {
	stub := newStubAM(t)
	stub.setScript(
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}}, // poll 1: success
		scriptStep{code: http.StatusInternalServerError},          // poll 2: down
		scriptStep{code: http.StatusInternalServerError},          // poll 3: still down
		scriptStep{alerts: []alertmanager.Alert{mkAlert("fp-1")}}, // poll 4 and on: recovered
	)
	rec := &recRecorder{}
	target := testTarget("billing", 15*time.Millisecond, stub.url())
	p, err := New(Options{
		Config:    testConfig(state.ModeClassic, 2, target),
		Events:    rec.onEvents,
		Reconcile: rec.onReconcile,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	// The second call is the first poll after the outage.
	rec.waitCalls(t, 2)
	batches, calls, tracked, _ := rec.snapshot()

	if calls < 2 {
		t.Fatalf("reconciliation calls = %d, want at least 2", calls)
	}
	if stub.requests() < 4 {
		t.Fatalf("stub served %d requests, want at least 4 (two failed polls between the calls)", stub.requests())
	}
	if len(batches) != 1 || len(batches[0].events) != 1 || batches[0].events[0].Status != state.StatusFiring {
		t.Fatalf("event batches = %+v, want exactly the initial firing batch", batches)
	}
	if _, ok := tracked[1]["fp-1"]; !ok {
		t.Fatalf("tracked set after the recovery = %v, want {fp-1}", tracked[1])
	}
}
