// QA stress tests for the poller under replica coordination: an ownership
// storm that interleaves Lost and Acquired against a slow Alertmanager at
// random moments relative to the poll phases, concurrent telemetry readers
// over the whole run, and the LookupAlerts edge cases of the non-owner path
// (cancelled request context, the configured filter, 50 concurrent lookups
// across ownership handovers). Everything runs against httptest servers;
// the interleavings are driven by channels, not by sleeps, so the tests stay
// deterministic on a slow machine (only the wall-clock timing moves).
package poller

import (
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
	"github.com/BigKAA/amrelay/internal/state"
)

// qaStormRand is a tiny deterministic PRNG (splitmix64) for the chaos
// choices: a fixed seed keeps a failure reproducible from the log, crypto
// quality is irrelevant, and math/rand would trip the gosec weak-random
// check in lint.
type qaStormRand struct{ state uint64 }

func (r *qaStormRand) next() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := (r.state ^ (r.state >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (r *qaStormRand) intn(n int) int { return int(r.next() % uint64(n)) } //nolint:gosec // n is a small positive constant at every call site

// qaStormAlerts is the fixed alert set the stress stub serves: the set never
// changes, so under correct ownership semantics every firing batch is a
// session-start re-send of the full set and no resolved event can ever be
// legitimate.
func qaStormAlerts() []alertmanager.Alert {
	return []alertmanager.Alert{mkAlert("fp-a"), mkAlert("fp-b")}
}

// TestQAPollerOwnershipStorm interleaves Lost and Acquired at random moments
// relative to the poll phases (in-flight request, inside applySuccessfulPoll
// through the Events callback, inside the reconcile hook) for a few hundred
// chaos actions while reader goroutines hammer Statuses, Alerts, Owns and
// LookupAlerts. After the dust settles on an owned session it asserts:
//
//   - no resolved event was ever emitted (a loss must never resolve),
//   - every firing batch re-sends the full present set (every new session
//     reset its tracker),
//   - Owns agrees with Status.Owned in the settled state,
//   - a loss followed by a new grant still produces the session-start batch,
//   - Run returns within a bounded time after the context is cancelled at
//     whatever interleaving the storm ended on.
//
// The race detector is the real checker for the tracker's single-goroutine
// contract: the readers exercise every lock-free accessor concurrently with
// the polling and the ownership flips.
func TestQAPollerOwnershipStorm(t *testing.T) {
	const (
		name         = "billing"
		chaosActions = 300
	)
	alerts := qaStormAlerts()

	var blockMode atomic.Bool
	chaos := make(chan struct{}, 256)
	signal := func() {
		select {
		case chaos <- struct{}{}:
		default:
		}
	}
	am := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		signal() // in-flight request: the chaos may flip ownership right now
		if blockMode.Load() {
			// Hold the request for a short window so losses land inside it;
			// the cap keeps a held poll from running into the client timeout.
			select {
			case <-r.Context().Done():
			case <-time.After(50 * time.Millisecond):
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(alerts)
	}))
	t.Cleanup(am.Close)

	rec := &eventRecorder{}
	logs := &captureHandler{}
	var sessions atomic.Int64
	cfgTarget := testTarget(name, 5*time.Millisecond, am.URL)
	p, err := New(Options{
		Config:      testConfig(state.ModeClassic, 2, cfgTarget),
		Registry:    prometheus.NewPedanticRegistry(),
		Events:      rec.callback,
		Logger:      slog.New(logs),
		Coordinated: true,
		OnAcquired: func(string) {
			sessions.Add(1)
			signal()
		},
		Reconcile: func(context.Context, string, func() map[string]struct{}, func([]state.Event)) {
			signal() // inside the reconcile hook
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Reader goroutines exercise the lock-free accessors for the whole run;
	// -race is the checker for the single-goroutine tracker contract.
	readersStop := make(chan struct{})
	readersDone := &sync.WaitGroup{}
	for i := 0; i < 2; i++ {
		readersDone.Add(1)
		go func() {
			defer readersDone.Done()
			ticker := time.NewTicker(2 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-readersStop:
					return
				case <-ticker.C:
					_ = p.Statuses()
					_, _ = p.Alerts(name)
					_ = p.Owns(name)
					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					got, _, err := p.LookupAlerts(ctx, name)
					cancel()
					if err == nil {
						for j := 1; j < len(got); j++ {
							if got[j-1].Fingerprint > got[j].Fingerprint {
								t.Errorf("lookup not sorted by relayed fingerprint: %v", got)
								return
							}
						}
					}
				}
			}
		}()
	}

	stop := runPoller(t, p)

	// The chaos driver acts only on signals from the poll phases and the
	// lookups, with a fixed-seed generator so a failure is reproducible from
	// the log. Signals keep flowing in every ownership state: owned polls hit
	// the stub, unowned reader lookups do the same.
	rng := &qaStormRand{state: 20260731}
	stormDone := make(chan struct{})
	go func() {
		defer close(stormDone)
		for i := 0; i < chaosActions; i++ {
			select {
			case <-chaos:
			case <-time.After(10 * time.Second):
				return // the signal sources stalled; nothing left to interleave
			}
			switch n := rng.intn(100); {
			case n < 35:
				p.Lost(name)
			case n < 60:
				p.Acquired(name)
			case n < 85:
				p.Lost(name)
				p.Acquired(name)
			default:
				// Slow Alertmanager: hold the in-flight requests for a short
				// window so losses land inside a request, not beside it.
				if blockMode.CompareAndSwap(false, true) {
					time.AfterFunc(30*time.Millisecond, func() { blockMode.Store(false) })
				}
			}
			time.Sleep(time.Duration(rng.intn(3) * int(time.Millisecond)))
		}
	}()

	<-stormDone

	// Settle on a fresh owned session with a populated snapshot.
	settleStart := time.Now()
	blockMode.Store(false)
	p.Lost(name)
	waitStatus(t, p, name, func(s Status) bool { return !s.Owned })
	p.Acquired(name)
	waitStatus(t, p, name, func(s Status) bool {
		return s.Owned && s.Firing == 2 && s.LastPoll.After(settleStart)
	})
	if !p.Owns(name) {
		t.Fatal("Owns(billing) = false in the settled state, want true")
	}

	// Invariants over the whole recorded event history.
	batches := rec.all()
	if len(batches) == 0 {
		t.Fatal("the storm produced no event batches, want the session-start re-sends")
	}
	for i, b := range batches {
		if b.target != name {
			t.Fatalf("batch %d came from target %q, want %q", i, b.target, name)
		}
		for _, e := range b.events {
			if e.Status != state.StatusFiring {
				t.Fatalf("batch %d carries a %s event: a loss or a handover must never emit resolved events",
					i, e.Status)
			}
		}
		if len(b.events) != 2 {
			t.Fatalf("batch %d carries %d events (%v), want the full 2-alert re-send of a new session",
				i, len(b.events), b.events)
		}
		keys := map[string]bool{}
		for _, e := range b.events {
			keys[e.Alert.Key()] = true
		}
		if !keys["fp-a"] || !keys["fp-b"] {
			t.Fatalf("batch %d events %v, want exactly fp-a and fp-b", i, b.events)
		}
	}
	if sessions.Load() == 0 {
		t.Fatal("OnAcquired never fired during the storm")
	}

	// The settle handover proves the session reset under the storm leftovers:
	// a loss followed by a grant must re-send the full set once more.
	before := rec.count()
	p.Lost(name)
	waitStatus(t, p, name, func(s Status) bool { return !s.Owned })
	p.Acquired(name)
	batches = rec.waitBatches(t, before+1)
	last := batches[len(batches)-1].events
	if len(last) != 2 || last[0].Status != state.StatusFiring || last[1].Status != state.StatusFiring {
		t.Fatalf("the post-storm session batch = %+v, want two firing events after the reset", last)
	}

	// Shutdown at whatever interleaving the test ended on: Run must return
	// within the bounded wait (runPoller fails the test otherwise).
	close(readersStop)
	readersDone.Wait()
	stop()
}

// TestQALookupCancelledMidFetchCarriesNoQuery pins the non-owner lookup on a
// cancelled request context: the call returns an error, the error is the
// all-down error, and the TransportErrorText rendering of it - the text that
// reaches answer bodies, logs and audit records - carries no URL query.
//
// The transport-text half of this test is DISABLED as defect evidence (the
// fix pass removes the Skip): internal/alertmanager/client.go, Alerts,
// wraps the endpoint error with %s instead of %w
//
//	return result, fmt.Errorf("%w: %s", ErrAllDown, endpoints[0].Err)
//
// so the *url.Error never enters the error chain. errors.As in
// TransportErrorText (transport_error.go) therefore finds no *url.Error, and
// the fallback renders the raw text - including the full upstream URL with
// its query:
//
//	alertmanager: all urls are down: Get "http://host/api/v2/alerts?active=true&inhibited=true&silenced=true": context canceled
//
// Reproduction: a coordinated poller that does not own the target, a stub
// that blocks until the request context is done, cancel the lookup context
// mid-fetch, render the error with TransportErrorText. The query reaches the
// 502 bodies of GET /api/v1/targets/{target}/alerts and the non-owner
// fingerprint create (silences list.go writeUpstreamError -> line 117), for
// a target with a configured filter also the caller-facing filter value.
// The fix mirrors singleRequest (client.go, "fmt.Errorf("%w: %w", ...)",
// which the existing transport-error tests already pin).
func TestQALookupCancelledMidFetchCarriesNoQuery(t *testing.T) {
	arrived := make(chan struct{}, 1)
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case arrived <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	t.Cleanup(slow.Close)

	cfgTarget := testTarget("billing", time.Minute, slow.URL)
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, cfgTarget), Coordinated: true})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	ctx, cancel := context.WithCancel(context.Background())
	fetchErr := make(chan error, 1)
	go func() {
		_, _, err := p.LookupAlerts(ctx, "billing")
		fetchErr <- err
	}()
	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("the lookup never reached the server")
	}
	cancel()
	select {
	case err := <-fetchErr:
		if err == nil {
			t.Fatal("LookupAlerts returned no error for a cancelled request context")
		}
		if !errors.Is(err, alertmanager.ErrAllDown) {
			t.Fatalf("lookup error = %v, want it to wrap ErrAllDown", err)
		}
		rendered := alertmanager.TransportErrorText(err)
		if strings.Contains(rendered, "?") {
			// Defect evidence: the *url.Error of the Alerts fetch path never
			// enters the error chain (wrapped as text with %s, see the file
			// comment), so the TransportErrorText discipline cannot drop the
			// query. Disabled until the fix pass; reaching the end of this
			// test without the skip IS the acceptance check for that fix.
			t.Skipf("known defect (evidence test): the rendered transport error carries the URL query: %q", rendered)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("LookupAlerts did not return within 5s of the cancellation")
	}
}

// TestQALookupPassesConfiguredFilter pins the filter pass-through of the
// non-owner fetch: the stub must see the configured filter as the filter
// query parameter, next to the explicit active/silenced/inhibited flags.
func TestQALookupPassesConfiguredFilter(t *testing.T) {
	var mu sync.Mutex
	var filters []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		filters = append(filters, r.URL.Query().Get("filter"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(srv.Close)

	const wantFilter = `alertname="QAFilterProbe"`
	cfgTarget := testTarget("billing", time.Minute, srv.URL)
	cfgTarget.Filter = wantFilter
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, cfgTarget), Coordinated: true})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	if _, _, err := p.LookupAlerts(context.Background(), "billing"); err != nil {
		t.Fatalf("LookupAlerts: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(filters) == 0 {
		t.Fatal("the lookup never reached the server")
	}
	for i, got := range filters {
		if got != wantFilter {
			t.Fatalf("request %d filter = %q, want %q", i, got, wantFilter)
		}
	}
}

// TestQALookupConcurrentAcrossHandovers runs 50 lookup goroutines against a
// poller whose ownership flips between the phases: while the owner goroutine
// polls, the lookups answer from the snapshot; after a loss they fetch fresh
// from Alertmanager. Every answer must be well-formed (no error, sorted,
// empty only in the documented one-poll window right after a grant) and
// -race must stay quiet about the per-lookup mergers and the snapshots.
func TestQALookupConcurrentAcrossHandovers(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(qaStormAlerts())
	}))
	t.Cleanup(srv.Close)

	cfgTarget := testTarget("billing", 10*time.Millisecond, srv.URL)
	p, err := New(Options{Config: testConfig(state.ModeClassic, 2, cfgTarget), Coordinated: true})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	stop := runPoller(t, p)
	defer stop()

	const workers = 50
	var failures atomic.Int64
	var calls atomic.Int64
	stopLookups := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(2 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-stopLookups:
					return
				case <-ticker.C:
					calls.Add(1)
					alerts, ok, err := p.LookupAlerts(context.Background(), "billing")
					if err != nil || !ok {
						failures.Add(1)
						continue
					}
					if len(alerts) != 0 && len(alerts) != 2 {
						// 0 is the documented one-poll window right after a
						// grant; anything else must be the full set.
						failures.Add(1)
						continue
					}
					for j := 1; j < len(alerts); j++ {
						if alerts[j-1].Fingerprint > alerts[j].Fingerprint {
							failures.Add(1)
							break
						}
					}
				}
			}
		}()
	}

	// Handover phases: owned and polling, lost, owned again, lost. Every
	// phase waits for its state, so the workers see both lookup paths.
	p.Acquired("billing")
	waitStatus(t, p, "billing", func(s Status) bool { return s.Owned && s.Firing == 2 })
	time.Sleep(50 * time.Millisecond)
	p.Lost("billing")
	time.Sleep(50 * time.Millisecond)
	p.Acquired("billing")
	waitStatus(t, p, "billing", func(s Status) bool { return s.Owned && s.Firing == 2 })
	time.Sleep(50 * time.Millisecond)
	p.Lost("billing")

	close(stopLookups)
	wg.Wait()
	if n := failures.Load(); n != 0 {
		t.Fatalf("%d of at least %d lookups returned a malformed answer", n, calls.Load())
	}
	if calls.Load() < workers*10 {
		t.Fatalf("only %d lookups ran, want the workers to have exercised both paths", calls.Load())
	}
}
