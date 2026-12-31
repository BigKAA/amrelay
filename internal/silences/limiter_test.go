// Tests for the shared upstream concurrency limit of the silence API: the
// list refuses over-limit callers with the unavailable envelope, the bound
// matches the facade's (one limiter width for the whole process), a refused
// write counts as a failed operation without an audit record, because
// nothing reached Alertmanager, and the fresh lookups of a replica without
// ownership are bounded the same way.
package silences

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/limit"
)

// result is one finished test request: status code and body.
type result struct {
	code int
	body string
}

// fetch performs one request without any t calls, so it is safe to call
// from test goroutines; failures travel through the channel as code -1.
func fetch(client *http.Client, url, method, body string, results chan<- result) {
	var payload io.Reader
	if body != "" {
		payload = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, payload)
	if err != nil {
		results <- result{code: -1}
		return
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		results <- result{code: -1}
		return
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	results <- result{code: resp.StatusCode, body: string(raw)}
}

// waitUntil polls cond until it holds or the timeout passes.
func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition never held within the timeout")
}

// TestSilenceListUpstreamConcurrencyBounded pins the shared upstream bound
// of the list endpoint: of limit.MaxConcurrentForwards+1 concurrent slow
// lists exactly limit.MaxConcurrentForwards reach Alertmanager and one is
// answered 503 with the unavailable envelope at once; after they finish the
// next request passes.
func TestSilenceListUpstreamConcurrencyBounded(t *testing.T) {
	hs := newHarnessWithOptions(t, nil, func(o *Options) {
		o.Limiter = limit.New(limit.MaxConcurrentForwards)
	})

	var mu sync.Mutex
	inFlight := 0
	release := make(chan struct{})
	hs.am.setScript(func(_ *http.Request, _ []byte) (int, string) {
		mu.Lock()
		inFlight++
		mu.Unlock()
		select {
		case <-release:
		case <-time.After(5 * time.Second):
		}
		mu.Lock()
		inFlight--
		mu.Unlock()
		return http.StatusOK, `[]`
	})

	mux := http.NewServeMux()
	hs.h.Register(mux)
	srv := newTestServer(t, mux)
	client := &http.Client{Timeout: 5 * time.Second}

	requests := limit.MaxConcurrentForwards + 1
	results := make(chan result, requests)
	for range requests {
		go fetch(client, srv.URL+"/api/v1/silences?target=billing", http.MethodGet, "", results)
	}

	// Wait until the upstream is at full width: all slots are held.
	waitUntil(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return inFlight == limit.MaxConcurrentForwards
	})

	// Exactly one request is answered 503 while the upstream stays
	// saturated; no other request finishes in that window.
	saturated := true
	var overLimit result
	deadline := time.Now().Add(2 * time.Second)
	for saturated && time.Now().Before(deadline) {
		select {
		case r := <-results:
			overLimit = r
			saturated = false
		default:
			time.Sleep(10 * time.Millisecond)
		}
	}
	if saturated {
		t.Fatal("no over-limit answer while the upstream was saturated")
	}
	if overLimit.code != http.StatusServiceUnavailable {
		t.Fatalf("the over-limit request answered %d, want 503", overLimit.code)
	}
	var decoded map[string]string
	if err := json.Unmarshal([]byte(overLimit.body), &decoded); err != nil ||
		decoded["status"] != "error" || decoded["errorType"] != errTypeUnavailable ||
		decoded["error"] != errorTooManyConcurrent {
		t.Errorf("503 body = %q, want the unavailable envelope with %q", overLimit.body, errorTooManyConcurrent)
	}
	select {
	case r := <-results:
		t.Fatalf("a second request finished while the upstream was saturated: %d", r.code)
	default:
	}

	// Release: every forwarded request completes and the slots free up.
	close(release)
	for i := 0; i < requests-1; i++ {
		if r := <-results; r.code != http.StatusOK {
			t.Errorf("forwarded request answered %d, want 200", r.code)
		}
	}
	// The slots are free again: the next request passes.
	code, _, resp := getJSON(t, hs.h, http.MethodGet, "/api/v1/silences?target=billing", "")
	if code != http.StatusOK {
		t.Errorf("a request after the burst answered %d (%v), want 200", code, resp)
	}
}

// TestSilenceOverLimitWriteCountsErrorWithoutAudit pins the write refusal
// shape of the shared limit: with the only slot held by a slow list, a
// create and a delete are answered 503 at once, each counted as a failed
// operation, with no audit record and nothing sent to Alertmanager - the
// delete's prefetch included.
func TestSilenceOverLimitWriteCountsErrorWithoutAudit(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	handler, err := New(Options{
		Poller:   hs.poller,
		Registry: hs.reg,
		Logger:   slog.New(slog.NewJSONHandler(hs.logs, nil)),
		Now:      func() time.Time { return testNow },
		Limiter:  limit.New(1),
	})
	if err != nil {
		t.Fatalf("New with metrics and a one-slot limiter: %v", err)
	}

	release := make(chan struct{})
	hs.am.setScript(func(_ *http.Request, _ []byte) (int, string) {
		<-release
		return http.StatusOK, `[]`
	})
	mux := http.NewServeMux()
	handler.Register(mux)
	srv := newTestServer(t, mux)

	// Hold the only slot with a slow list request.
	done := make(chan result, 1)
	go fetch(&http.Client{Timeout: 5 * time.Second}, srv.URL+"/api/v1/silences?target=billing", http.MethodGet, "", done)
	waitUntil(t, 2*time.Second, func() bool {
		return len(hs.am.requests(http.MethodGet, "/api/v2/silences")) == 1
	})

	// The create is refused at once, counted as an error, not audited.
	createBody := `{"target":"billing","createdBy":"ops","comment":"c","duration":"1h",` +
		`"matchers":[{"name":"team","value":"ops"}]}`
	code, _, resp := getJSON(t, handler, http.MethodPost, "/api/v1/silences", createBody)
	if code != http.StatusServiceUnavailable || resp["errorType"] != errTypeUnavailable {
		t.Fatalf("over-limit create = (%d, %v), want 503 with errorType %q", code, resp["errorType"], errTypeUnavailable)
	}
	if v := opSeriesValue(t, hs.reg, "billing", "create", "error"); v != 1 {
		t.Errorf("create error series = %v, want 1", v)
	}
	if v := opSeriesValue(t, hs.reg, "billing", "create", "success"); v != 0 {
		t.Errorf("create success series = %v, want 0", v)
	}

	// The delete is refused before its prefetch, counted as an error, not
	// audited.
	code, _, resp = getJSON(t, handler, http.MethodDelete, "/api/v1/silences/billing/sil-42", "")
	if code != http.StatusServiceUnavailable || resp["errorType"] != errTypeUnavailable {
		t.Fatalf("over-limit delete = (%d, %v), want 503 with errorType %q", code, resp["errorType"], errTypeUnavailable)
	}
	if v := opSeriesValue(t, hs.reg, "billing", "delete", "error"); v != 1 {
		t.Errorf("delete error series = %v, want 1", v)
	}

	// Nothing reached Alertmanager beyond the holding list request, and no
	// audit record was written: there is nothing to audit.
	if sent := hs.am.requests(http.MethodGet, "/api/v2/silence/sil-42"); len(sent) != 0 {
		t.Errorf("the delete prefetch reached Alertmanager %d times, want 0", len(sent))
	}
	if sent := hs.am.requests(http.MethodDelete, "/api/v2/silence/sil-42"); len(sent) != 0 {
		t.Errorf("the delete reached Alertmanager %d times, want 0", len(sent))
	}
	if sent := hs.am.requests(http.MethodPost, "/api/v2/silences"); len(sent) != 0 {
		t.Errorf("the create reached Alertmanager %d times, want 0", len(sent))
	}
	if records := hs.logs.String(); records != "" {
		t.Errorf("audit records were written for refused operations: %s", records)
	}

	// Release the slot: the holding list completes.
	close(release)
	if r := <-done; r.code != http.StatusOK {
		t.Errorf("the holding list answered %d, want 200", r.code)
	}
}

// TestNonOwnerLookupRefusedWhenLimiterSaturated pins the limiter bound of
// the fresh lookups on a replica that does not own the target: with the
// only slot held, the alerts view and the fingerprint create answer 503
// unavailable at once, the create is counted as a failed operation, and
// nothing reaches Alertmanager - the lookup fetch included.
func TestNonOwnerLookupRefusedWhenLimiterSaturated(t *testing.T) {
	lim := limit.New(1)
	if !lim.TryAcquire() {
		t.Fatal("a fresh one-slot limiter had no free slot")
	}
	t.Cleanup(lim.Release)

	hs := newCoordinatedHarnessWithOptions(t, func(o *Options) { o.Limiter = lim })

	// The alerts view on the non-owner is refused before the fetch.
	code, _, body := getJSON(t, hs.h, http.MethodGet, "/api/v1/targets/billing/alerts", "")
	if code != http.StatusServiceUnavailable || body["errorType"] != errTypeUnavailable {
		t.Fatalf("non-owner alerts view = (%d, %v), want 503 with errorType %q", code, body["errorType"], errTypeUnavailable)
	}

	// The same refusal through the fingerprint create, counted as a failed
	// operation by the handler that records the metric.
	handler, err := New(Options{
		Poller:   hs.poller,
		Registry: hs.reg,
		Logger:   slog.New(slog.NewJSONHandler(hs.logs, nil)),
		Now:      func() time.Time { return testNow },
		Limiter:  lim,
	})
	if err != nil {
		t.Fatalf("New with metrics and the shared limiter: %v", err)
	}
	createBody := `{"target":"billing","createdBy":"ops","comment":"c","duration":"1h","fingerprint":"fp-a"}`
	code, _, body = getJSON(t, handler, http.MethodPost, "/api/v1/silences", createBody)
	if code != http.StatusServiceUnavailable || body["errorType"] != errTypeUnavailable {
		t.Fatalf("non-owner fingerprint create = (%d, %v), want 503 with errorType %q", code, body["errorType"], errTypeUnavailable)
	}
	if v := opSeriesValue(t, hs.reg, "billing", opCreate, resultError); v != 1 {
		t.Errorf("create error series = %v, want 1", v)
	}
	if v := opSeriesValue(t, hs.reg, "billing", opCreate, resultSuccess); v != 0 {
		t.Errorf("create success series = %v, want 0", v)
	}

	// The refusals happened before any Alertmanager fetch: the replica owns
	// nothing, so the poller is quiet too.
	if sent := hs.am.requests(http.MethodGet, "/api/v2/alerts"); len(sent) != 0 {
		t.Errorf("the lookup reached Alertmanager %d times, want 0", len(sent))
	}
	if sent := hs.am.requests(http.MethodPost, "/api/v2/silences"); len(sent) != 0 {
		t.Errorf("the create reached Alertmanager %d times, want 0", len(sent))
	}
}

// TestNonOwnerLookupReleasesSlotOnUpstreamFailure pins the slot release on
// the lookup error path: a failed fresh fetch on a non-owner releases its
// limiter slot, so with a one-slot limiter the next request reaches the
// still dead upstream again instead of being refused with 503 - the lookup
// must not wedge the shared limit.
func TestNonOwnerLookupReleasesSlotOnUpstreamFailure(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(http.NotFound))
	dead.Close()
	hs := newCoordinatedHarnessWithOptions(t, func(o *Options) { o.Limiter = limit.New(1) }, dead.URL)

	for i := 1; i <= 2; i++ {
		code, _, body := getJSON(t, hs.h, http.MethodGet, "/api/v1/targets/billing/alerts", "")
		if code != http.StatusBadGateway || body["errorType"] != errTypeUpstream {
			t.Fatalf("alerts view %d = (%d, %v), want 502 %q (a refused request would answer 503 %q)",
				i, code, body["errorType"], errTypeUpstream, errTypeUnavailable)
		}
	}
}
