// QA tests for the silence API across ownership handovers: fingerprint
// creates that hit the fetch path because the replica lost the target, the
// shared-upstream limiter staying balanced across the storm, and the
// collapsed-twin override rule resolved identically through the non-owner
// fetch path.
package silences

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/limit"
	"github.com/BigKAA/amrelay/internal/poller"
	"github.com/BigKAA/amrelay/internal/state"
)

// qaCoordinatedHarness builds a coordinated-poller harness with the given
// target labels (newCoordinatedHarnessWithOptions fixes them to nil): the
// poller runs with Coordinated set and nothing granted, so every lookup
// takes the fetch path until the test grants the target.
func qaCoordinatedHarness(t *testing.T, labels map[string]string, apply func(*Options)) *harness {
	t.Helper()
	am := newAMStub(t)
	target := config.Target{
		Name:    "billing",
		URLs:    []string{am.url()},
		Timeout: config.Duration{Duration: 2 * time.Second},
		// A minute interval keeps the request counting deterministic: the
		// grant polls immediately, the ticker never fires during a test.
		PollInterval: config.Duration{Duration: time.Minute},
		Labels:       labels,
	}
	cfg := &config.Config{
		Mode:         state.ModeFork,
		ResolveAfter: 2,
		Targets:      []config.Target{target},
	}
	reg := prometheus.NewRegistry()
	p, err := poller.New(poller.Options{Config: cfg, Registry: reg, Logger: testLogger(), Coordinated: true})
	if err != nil {
		t.Fatalf("poller.New: %v", err)
	}
	opts := Options{Poller: p, Logger: testLogger(), Now: func() time.Time { return testNow }}
	if apply != nil {
		apply(&opts)
	}
	h, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	hs := &harness{am: am, poller: p, reg: reg, logs: &syncBuffer{}, h: h, close: func() {}}
	hs.start(t)
	return hs
}

// TestQAFingerprintCreateAcrossLossStorm fires fingerprint creates while the
// replica's ownership flips under it. The deterministic phases alternate the
// owner path (granted, populated snapshot) with the fetch path (lost: Lost
// flips the ownership flag synchronously, so the create is guaranteed to see
// it). Whatever the phase, the create must answer 200 - never the empty
// snapshot of the cleared state - and every success writes exactly one
// silence. The concurrent tail repeats the request under live handovers,
// where the documented one-poll window may answer 404. At the end the shared
// limiter must hold every slot: the lookup and write paths must not leak one.
func TestQAFingerprintCreateAcrossLossStorm(t *testing.T) {
	lim := limit.New(8)
	hs := qaCoordinatedHarness(t, nil, func(o *Options) { o.Limiter = lim })
	hs.am.setAlerts(mkAlert("fp-a"))
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"sil-storm"}`
	})

	const createBody = `{"target":"billing","createdBy":"ops","comment":"handover storm","duration":"1h","fingerprint":"fp-a"}`
	silencePosts := func() int { return len(hs.am.requests(http.MethodPost, "/api/v2/silences")) }

	// The deterministic phases.
	for i := 0; i < 20; i++ {
		if i%2 == 0 {
			hs.poller.Acquired("billing")
			waitBillingAlerts(t, hs.poller, func(alerts []alertmanager.Alert) bool { return len(alerts) == 1 })
		} else {
			hs.poller.Lost("billing")
		}
		code, _, body := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", createBody)
		if code != http.StatusOK {
			t.Fatalf("phase %d: create status = %d, want 200; answer %v", i, code, body)
		}
		if id := body["data"].(map[string]any)["id"]; id != "sil-storm" {
			t.Errorf("phase %d: answer id = %v, want sil-storm", i, id)
		}
	}
	if got := silencePosts(); got != 20 {
		t.Fatalf("the stub served %d silence writes after the phases, want one per success (20)", got)
	}
	if got := len(hs.am.requests(http.MethodGet, "/api/v2/alerts")); got < 10 {
		t.Fatalf("the fetch path served only %d lookups, want the lost phases to fetch", got)
	}

	// The concurrent tail: creates against live handovers.
	const (
		workers   = 8
		perWorker = 3
	)
	codes := make(chan int, workers*perWorker)
	var wg sync.WaitGroup
	stopFlips := make(chan struct{})
	flipDone := make(chan struct{})
	go func() {
		defer close(flipDone)
		grant := true
		for {
			select {
			case <-stopFlips:
				return
			default:
			}
			if grant {
				hs.poller.Acquired("billing")
			} else {
				hs.poller.Lost("billing")
			}
			grant = !grant
			time.Sleep(20 * time.Millisecond)
		}
	}()
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				code, _, _ := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", createBody)
				codes <- code
			}
		}()
	}
	wg.Wait()
	close(stopFlips)
	<-flipDone
	close(codes)

	okTail := 0
	for code := range codes {
		// 404 is the documented one-poll window right after a grant; the
		// healthy upstream excludes every other failure shape.
		if code != http.StatusOK && code != http.StatusNotFound {
			t.Fatalf("concurrent create status = %d, want 200 or the one-poll-window 404", code)
		}
		if code == http.StatusOK {
			okTail++
		}
	}
	if want := 20 + okTail; silencePosts() != want {
		t.Fatalf("the stub served %d silence writes, want %d (one per 200 answer)", silencePosts(), want)
	}

	// The limiter accounting stays balanced: every slot is back.
	for i := 0; i < 8; i++ {
		if !lim.TryAcquire() {
			t.Fatalf("limiter slot %d unavailable after the storm: a lookup or write leaked its slot", i+1)
		}
	}
	for i := 0; i < 8; i++ {
		lim.Release()
	}
}

// TestQANonOwnerCreateSharedRelayedFingerprint pins the collapsed-twin rule
// on the fetch path: two source alerts collapsed by the override policy into
// one relayed fingerprint must be resolved exactly as on the owner path -
// the shared fingerprint names no single original (the request must use the
// source fingerprint), and a source fingerprint builds the silence from the
// pristine labels.
func TestQANonOwnerCreateSharedRelayedFingerprint(t *testing.T) {
	hs := qaCoordinatedHarness(t, map[string]string{"env": "prod", "instance": "same"}, nil)
	twinA := mkAlert("fp-a")
	twinA.Labels["env"] = "staging"
	twinB := mkAlert("fp-b")
	twinB.Labels["env"] = "staging"
	hs.am.setAlerts(twinA, twinB)
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"sil-twin"}`
	})

	// The fetch path collapses the twins: both decorated alerts share one
	// relayed fingerprint and keep the pristine source identity.
	code, _, body := getJSON(t, hs.h, http.MethodGet, "/api/v1/targets/billing/alerts", "")
	if code != http.StatusOK {
		t.Fatalf("alerts view status = %d, want 200", code)
	}
	data, ok := body["data"].([]any)
	if !ok || len(data) != 2 {
		t.Fatalf("data = %v, want the two collapsed twins", body["data"])
	}
	shared := ""
	sources := map[string]bool{}
	for _, entry := range data {
		alert := entry.(map[string]any)
		fp, _ := alert["fingerprint"].(string)
		if shared == "" {
			shared = fp
		}
		if fp != shared {
			t.Fatalf("twins carry different relayed fingerprints %q and %q, want the shared one", shared, fp)
		}
		source, _ := alert["sourceFingerprint"].(string)
		sources[source] = true
	}
	if !sources["fp-a"] || !sources["fp-b"] {
		t.Fatalf("source fingerprints = %v, want the pristine fp-a and fp-b", sources)
	}

	// The shared relayed fingerprint is refused with the source hint.
	sharedBody := `{"target":"billing","createdBy":"ops","comment":"twin","duration":"1h","fingerprint":"` + shared + `"}`
	code, _, body = getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", sharedBody)
	if code != http.StatusBadRequest || body["errorType"] != errTypeBadData {
		t.Fatalf("shared fingerprint create = (%d, %v), want 400 %q", code, body, errTypeBadData)
	}
	if text, _ := body["error"].(string); !strings.Contains(text, "shared by 2 alerts, use sourceFingerprint") {
		t.Fatalf("shared fingerprint error = %v, want the sourceFingerprint hint", body["error"])
	}

	// The source fingerprint resolves exactly as on the owner path: the
	// matchers come from the pristine labels of that one alert.
	sourceBody := `{"target":"billing","createdBy":"ops","comment":"twin","duration":"1h","fingerprint":"fp-a"}`
	code, _, body = getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", sourceBody)
	if code != http.StatusOK {
		t.Fatalf("source fingerprint create = (%d, %v), want 200", code, body)
	}
	sent := hs.am.requests(http.MethodPost, "/api/v2/silences")
	if len(sent) != 1 {
		t.Fatalf("the stub served %d silence writes, want 1", len(sent))
	}
	var payload struct {
		Matchers []struct {
			Name    string `json:"name"`
			Value   string `json:"value"`
			IsRegex bool   `json:"isRegex"`
		} `json:"matchers"`
	}
	if err := json.Unmarshal([]byte(sent[0].body), &payload); err != nil {
		t.Fatalf("decode write body %s: %v", sent[0].body, err)
	}
	if len(payload.Matchers) != 3 {
		t.Fatalf("write matchers = %+v, want the three pristine label pairs", payload.Matchers)
	}
	if payload.Matchers[0].Name != "alertname" || payload.Matchers[0].Value != "HighErrorRate" ||
		payload.Matchers[1].Name != "env" || payload.Matchers[1].Value != "staging" ||
		payload.Matchers[2].Name != "instance" || payload.Matchers[2].Value != "fp-a" {
		t.Errorf("write matchers = %+v, want the sorted pristine pairs of fp-a", payload.Matchers)
	}
}
