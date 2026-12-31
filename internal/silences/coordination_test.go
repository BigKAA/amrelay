// Tests for the silence API under replica coordination: the owned flag and
// the unowned state in the target list, the fresh alerts view and the
// fingerprint create on a replica that does not own the target, the owner
// path without a fetch, and the upstream mapping of a failed lookup.
package silences

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/poller"
	"github.com/BigKAA/amrelay/internal/state"
)

// newCoordinatedHarness builds a harness whose poller runs with
// Coordinated set and is never granted the target: the replica answers as a
// non-owner. The poller loop runs, so Acquired can flip the harness into
// the owner role inside a test. The optional urls replace the stub URL (a
// dead upstream, for the failure paths).
func newCoordinatedHarness(t *testing.T, urls ...string) *harness {
	return newCoordinatedHarnessWithOptions(t, nil, urls...)
}

// newCoordinatedHarnessWithOptions is newCoordinatedHarness with handler
// Options tweaks applied before the handler is built (test knob: the shared
// limiter).
func newCoordinatedHarnessWithOptions(t *testing.T, apply func(*Options), urls ...string) *harness {
	t.Helper()
	am := newAMStub(t)
	targetURLs := []string{am.url()}
	if len(urls) > 0 {
		targetURLs = urls
	}
	target := config.Target{
		Name:    "billing",
		URLs:    targetURLs,
		Timeout: config.Duration{Duration: 2 * time.Second},
		// A minute interval keeps the request counting deterministic: the
		// ownership grant polls immediately, the ticker never fires during
		// a test.
		PollInterval: config.Duration{Duration: time.Minute},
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
	// The loop runs, but nothing is owned: no poll reaches the stub until
	// the test grants the target.
	hs.start(t)
	return hs
}

func targetsOf(t *testing.T, body map[string]any) []map[string]any {
	t.Helper()
	data, ok := body["data"].([]any)
	if !ok || len(data) == 0 {
		t.Fatalf("data = %v, want a target list", body["data"])
	}
	out := make([]map[string]any, 0, len(data))
	for _, entry := range data {
		out = append(out, entry.(map[string]any))
	}
	return out
}

func TestTargetsShowUnownedUntilAcquired(t *testing.T) {
	hs := newCoordinatedHarness(t)
	hs.am.setAlerts(mkAlert("fp-a"))

	code, _, body := getJSON(t, hs.h, http.MethodGet, "/api/v1/targets", "")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	target := targetsOf(t, body)[0]
	if target["state"] != targetStateUnowned {
		t.Errorf("state = %v, want %q before the grant", target["state"], targetStateUnowned)
	}
	if owned, ok := target["owned"].(bool); !ok || owned {
		t.Errorf("owned = %v, want false before the grant", target["owned"])
	}

	// The grant flips the ownership: the target polls and reports the
	// regular state with owned true.
	hs.poller.Acquired("billing")
	hs.waitState(t, "billing", targetStateActive)

	code, _, body = getJSON(t, hs.h, http.MethodGet, "/api/v1/targets", "")
	if code != http.StatusOK {
		t.Fatalf("status after the grant = %d, want 200", code)
	}
	target = targetsOf(t, body)[0]
	if target["state"] != targetStateActive {
		t.Errorf("state = %v, want %q after the grant", target["state"], targetStateActive)
	}
	if owned, ok := target["owned"].(bool); !ok || !owned {
		t.Errorf("owned = %v, want true after the grant", target["owned"])
	}
}

func TestNonOwnerServesFreshAlertsView(t *testing.T) {
	hs := newCoordinatedHarness(t)
	hs.am.setAlerts(mkAlert("fp-a"))

	// The replica owns nothing, so the snapshot is empty: the endpoint must
	// fetch fresh from Alertmanager.
	code, _, body := getJSON(t, hs.h, http.MethodGet, "/api/v1/targets/billing/alerts", "")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	data, ok := body["data"].([]any)
	if !ok || len(data) != 1 {
		t.Fatalf("data = %v, want the fetched alert", body["data"])
	}
	alert := data[0].(map[string]any)
	// No labels are configured, so the fetched alert passes through
	// untouched: the Alertmanager fingerprint stays as it came.
	if alert["fingerprint"] != "fp-a" {
		t.Errorf("fingerprint = %v, want fp-a", alert["fingerprint"])
	}
	if n := len(hs.am.requests(http.MethodGet, "/api/v2/alerts")); n == 0 {
		t.Error("the alerts view never reached Alertmanager")
	}
}

func TestOwnerServesAlertsViewWithoutFetch(t *testing.T) {
	hs := newCoordinatedHarness(t)
	hs.am.setAlerts(mkAlert("fp-a"))
	hs.poller.Acquired("billing")
	hs.waitState(t, "billing", targetStateActive)

	n0 := len(hs.am.requests(http.MethodGet, "/api/v2/alerts"))
	code, _, body := getJSON(t, hs.h, http.MethodGet, "/api/v1/targets/billing/alerts", "")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	if data, ok := body["data"].([]any); !ok || len(data) != 1 {
		t.Fatalf("data = %v, want the snapshot alert", body["data"])
	}
	if n := len(hs.am.requests(http.MethodGet, "/api/v2/alerts")); n != n0 {
		t.Errorf("the owner view served %d - %d new alerts requests, want none", n, n-n0)
	}
}

func TestNonOwnerFingerprintCreateResolvesThroughLookup(t *testing.T) {
	hs := newCoordinatedHarness(t)
	hs.am.setAlerts(mkAlert("fp-a"))
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"sil-nonowner"}`
	})

	body := `{"target":"billing","createdBy":"ops","comment":"handover silence","duration":"1h","fingerprint":"fp-a"}`
	code, _, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200; answer %v", code, resp)
	}
	if resp["data"].(map[string]any)["id"] != "sil-nonowner" {
		t.Errorf("answer = %v, want the created silence id", resp)
	}
	// The matchers came from a fresh fetch: the lookup hit Alertmanager
	// before the write did.
	lookups := hs.am.requests(http.MethodGet, "/api/v2/alerts")
	if len(lookups) == 0 {
		t.Fatal("the fingerprint create never fetched the alerts")
	}
	if len(lookups[0].query["filter"]) != 0 {
		t.Errorf("lookup query = %v, want the unfiltered alert list", lookups[0].query)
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
	if len(payload.Matchers) != 2 || payload.Matchers[0].Name != "alertname" ||
		payload.Matchers[0].Value != "HighErrorRate" || payload.Matchers[1].Name != "instance" ||
		payload.Matchers[1].Value != "fp-a" {
		t.Errorf("write matchers = %+v, want the original alert labels as exact pairs", payload.Matchers)
	}
}

func TestNonOwnerLookupFailureAnswersUpstream(t *testing.T) {
	// A dead upstream: the lookup of the non-owner fails, and both the
	// alerts view and the fingerprint create answer 502 upstream.
	dead := httptest.NewServer(http.HandlerFunc(http.NotFound))
	dead.Close()
	hs := newCoordinatedHarness(t, dead.URL)

	code, _, body := getJSON(t, hs.h, http.MethodGet, "/api/v1/targets/billing/alerts", "")
	if code != http.StatusBadGateway || body["errorType"] != errTypeUpstream {
		t.Errorf("alerts view = (%d, %v), want 502 %q", code, body["errorType"], errTypeUpstream)
	}

	// The same failure through the fingerprint create, with the handler
	// that records the operation metric.
	h := hs.handlerWithLogs(t)
	createBody := `{"target":"billing","createdBy":"ops","comment":"c","duration":"1h","fingerprint":"fp-a"}`
	code, _, body = getJSON(t, h, http.MethodPost, "/api/v1/silences", createBody)
	if code != http.StatusBadGateway || body["errorType"] != errTypeUpstream {
		t.Errorf("fingerprint create = (%d, %v), want 502 %q", code, body["errorType"], errTypeUpstream)
	}
	if v := opSeriesValue(t, hs.reg, "billing", opCreate, resultError); v != 1 {
		t.Errorf("create error series = %v, want 1", v)
	}
}
