// Tests for the facade audit records: the create record built from the
// forwarded body and the upstream answer, the delete record with its
// prefetch, and the rule that reads are never audited.
package facade

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/audit"
	"github.com/BigKAA/amrelay/internal/auth"
	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/poller"
	"github.com/BigKAA/amrelay/internal/state"
)

// syncBuffer is a thread-safe log capture.
type syncBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// newSlogJSON builds a JSON logger writing into the capture.
func newSlogJSON(buf *syncBuffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(buf, nil))
}

// auditHarness is a facade harness whose handler writes audit records into
// a captured log.
type auditHarness struct {
	harness
	logs *syncBuffer
}

func newAuditHarness(t *testing.T) *auditHarness {
	t.Helper()
	am := newAMStub(t, nil)
	target := config.Target{
		Name:         "billing",
		URLs:         []string{am.url()},
		Timeout:      config.Duration{Duration: 2 * time.Second},
		PollInterval: config.Duration{Duration: time.Hour},
	}
	cfg := &config.Config{Mode: state.ModeFork, ResolveAfter: 2, Targets: []config.Target{target}}
	reg := prometheus.NewRegistry()
	logs := &syncBuffer{}
	p, err := poller.New(poller.Options{Config: cfg, Registry: reg, Logger: testLogger()})
	if err != nil {
		t.Fatalf("poller.New: %v", err)
	}
	h, err := New(Options{Poller: p, Registry: reg, Logger: newSlogJSON(logs)})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	mux := http.NewServeMux()
	h.Mount(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &auditHarness{harness: harness{am: am, poller: p, reg: reg, url: srv.URL}, logs: logs}
}

// decodeLastAudit parses the last captured log record.
func decodeLastAudit(t *testing.T, logs string) map[string]any {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(logs), "\n")
	if len(lines) == 0 || lines[0] == "" {
		t.Fatalf("no log records captured")
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &record); err != nil {
		t.Fatalf("last log record %q is not JSON: %v", lines[len(lines)-1], err)
	}
	return record
}

func TestFacadeCreateAudited(t *testing.T) {
	hs := newAuditHarness(t)
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"sil-facade-1"}`
	})

	body := `{"matchers":[{"name":"alertname","value":"DiskFull"},{"name":"team","value":"ops","isRegex":false}],` +
		`"createdBy":"keep-provider","comment":"silenced from keep"}`
	code, _, _ := call(t, hs.url, http.MethodPost, "/am/billing/api/v2/silences", body, nil)
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}

	record := decodeLastAudit(t, hs.logs.String())
	want := map[string]any{
		"audit":      true,
		"event":      "silence_created",
		"source":     "facade",
		"target":     "billing",
		"silence_id": "sil-facade-1",
		"matchers":   "alertname=DiskFull, team=ops",
		"created_by": "keep-provider",
		"comment":    "silenced from keep",
		"result":     "created",
	}
	for key, value := range want {
		if record[key] != value {
			t.Errorf("audit attribute %q = %v, want %v", key, record[key], value)
		}
	}
	if _, present := record["remote"]; !present {
		t.Errorf("audit record misses the remote attribute: %v", record)
	}
}

func TestFacadeCreateAuditedOnUpstreamError(t *testing.T) {
	hs := newAuditHarness(t)
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusBadRequest, `{"error":"bad matchers"}`
	})

	code, _, _ := call(t, hs.url, http.MethodPost, "/am/billing/api/v2/silences", `{"createdBy":"x","comment":"c"}`, nil)
	if code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", code)
	}
	record := decodeLastAudit(t, hs.logs.String())
	if record["result"] != "error: 400" {
		t.Errorf("result = %v, want error: 400", record["result"])
	}
	if record["event"] != "silence_created" || record["source"] != "facade" {
		t.Errorf("record = %v, want the facade create event", record)
	}
}

func TestFacadeDeleteAuditedWithPrefetch(t *testing.T) {
	hs := newAuditHarness(t)
	hs.am.setScript(func(r *http.Request, _ []byte) (int, string) {
		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v2/silence/"):
			return http.StatusOK, `{"id":"sil-del","matchers":[{"name":"team","value":"ops"}],"createdBy":"oncall","comment":"maintenance"}`
		case r.Method == http.MethodDelete:
			return http.StatusOK, `{}`
		default:
			return http.StatusOK, `{}`
		}
	})

	code, _, _ := call(t, hs.url, http.MethodDelete, "/am/billing/api/v2/silence/sil-del", "", nil)
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	record := decodeLastAudit(t, hs.logs.String())
	for key, want := range map[string]any{
		"event":      "silence_deleted",
		"source":     "facade",
		"target":     "billing",
		"silence_id": "sil-del",
		"matchers":   "team=ops",
		"created_by": "oncall",
		"comment":    "maintenance",
		"result":     "deleted",
	} {
		if record[key] != want {
			t.Errorf("audit attribute %q = %v, want %v", key, record[key], want)
		}
	}
}

// TestFacadeDeleteAuditedWithNotEqualMatchers pins that a prefetched silence
// carrying Alertmanager's isEqual false is audited with the != operator, the
// notation the record was written with.
func TestFacadeDeleteAuditedWithNotEqualMatchers(t *testing.T) {
	hs := newAuditHarness(t)
	hs.am.setScript(func(r *http.Request, _ []byte) (int, string) {
		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v2/silence/"):
			return http.StatusOK, `{"id":"sil-neq","matchers":[{"name":"env","value":"staging","isEqual":false},{"name":"team","value":"ops","isRegex":true}],"createdBy":"oncall","comment":"c"}`
		case r.Method == http.MethodDelete:
			return http.StatusOK, `{}`
		default:
			return http.StatusOK, `{}`
		}
	})

	code, _, _ := call(t, hs.url, http.MethodDelete, "/am/billing/api/v2/silence/sil-neq", "", nil)
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	record := decodeLastAudit(t, hs.logs.String())
	if record["matchers"] != "env!=staging, team=~ops" {
		t.Errorf("matchers = %v, want the not-equal and not-regex notation", record["matchers"])
	}
}

func TestFacadeDeleteAlreadyAbsentAudited(t *testing.T) {
	hs := newAuditHarness(t)
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusNotFound, `{"error":"not found"}`
	})

	code, _, _ := call(t, hs.url, http.MethodDelete, "/am/billing/api/v2/silence/sil-gone", "", nil)
	if code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 passed through", code)
	}
	record := decodeLastAudit(t, hs.logs.String())
	if record["result"] != "already_absent" {
		t.Errorf("result = %v, want already_absent", record["result"])
	}
	if record["silence_id"] != "sil-gone" {
		t.Errorf("silence_id = %v, want the id", record["silence_id"])
	}
}

// TestFacadeDeleteAlreadyExpiredAudited pins the repeated-delete outcome
// through the facade: Alertmanager never removes a silence on DELETE, it
// expires it and answers 200 again for a second DELETE, so a prefetched
// silence already in the expired state is audited as already_expired.
func TestFacadeDeleteAlreadyExpiredAudited(t *testing.T) {
	hs := newAuditHarness(t)
	hs.am.setScript(func(r *http.Request, _ []byte) (int, string) {
		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v2/silence/"):
			return http.StatusOK, `{"id":"sil-old","matchers":[{"name":"team","value":"ops"}],"createdBy":"oncall","comment":"c","status":{"state":"expired"}}`
		case r.Method == http.MethodDelete:
			return http.StatusOK, `{}`
		default:
			return http.StatusOK, `{}`
		}
	})

	code, _, _ := call(t, hs.url, http.MethodDelete, "/am/billing/api/v2/silence/sil-old", "", nil)
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	record := decodeLastAudit(t, hs.logs.String())
	if record["result"] != "already_expired" {
		t.Errorf("result = %v, want already_expired", record["result"])
	}
	if record["matchers"] != "team=ops" {
		t.Errorf("matchers = %v, want the prefetched matcher expressions", record["matchers"])
	}
}

func TestFacadeReadsAreNeverAudited(t *testing.T) {
	hs := newAuditHarness(t)
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{}`
	})
	for _, rt := range []struct {
		method, path string
	}{
		{http.MethodGet, "/am/billing/api/v2/alerts"},
		{http.MethodGet, "/am/billing/api/v2/silences"},
		{http.MethodGet, "/am/billing/api/v2/silence/sil-1"},
		{http.MethodGet, "/am/billing/api/v2/status"},
		{http.MethodGet, "/am/billing/api/v2/nothing"},
	} {
		call(t, hs.url, rt.method, rt.path, "", nil)
	}
	if hs.logs.String() != "" {
		t.Errorf("read requests were audited: %s", hs.logs.String())
	}
}

func TestFacadeCreateSubjectFromContext(t *testing.T) {
	// The subject never crosses a real HTTP round trip (the auth middleware
	// sets it server-side), so this test invokes the route handler directly
	// with the context the middleware would provide.
	am := newAMStub(t, func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"sil-sub"}`
	})
	target := config.Target{
		Name:         "billing",
		URLs:         []string{am.url()},
		Timeout:      config.Duration{Duration: 2 * time.Second},
		PollInterval: config.Duration{Duration: time.Hour},
	}
	cfg := &config.Config{Mode: state.ModeFork, ResolveAfter: 2, Targets: []config.Target{target}}
	logs := &syncBuffer{}
	p, err := poller.New(poller.Options{Config: cfg, Logger: testLogger()})
	if err != nil {
		t.Fatalf("poller.New: %v", err)
	}
	h, err := New(Options{Poller: p, Logger: newSlogJSON(logs)})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/am/billing/api/v2/silences", strings.NewReader(`{"createdBy":"keep","comment":"c"}`))
	req = req.WithContext(auth.WithSubject(req.Context(), "keep-token"))
	rec := httptest.NewRecorder()
	h.silences(rec, req, "billing")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	record := decodeLastAudit(t, logs.String())
	if record["subject"] != "keep-token" {
		t.Errorf("subject = %v, want keep-token from the auth context", record["subject"])
	}
}

// TestFacadeCreateBoundsAuditFields pins the audit bound on the facade: a
// forwarded body may carry up to 1 MiB, and a 10,000-rune author still
// reaches the record capped at 500 runes.
func TestFacadeCreateBoundsAuditFields(t *testing.T) {
	hs := newAuditHarness(t)
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"sil-facade-bounded"}`
	})

	body := fmt.Sprintf(`{"matchers":[{"name":"alertname","value":"DiskFull"}],"createdBy":%q,"comment":"c"}`,
		strings.Repeat("u", 10_000))
	code, _, _ := call(t, hs.url, http.MethodPost, "/am/billing/api/v2/silences", body, nil)
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	record := decodeLastAudit(t, hs.logs.String())
	createdBy, _ := record["created_by"].(string)
	if runes := utf8.RuneCountInString(createdBy); runes != audit.MaxCallerFieldRunes {
		t.Errorf("facade audit created_by = %d runes, want %d", runes, audit.MaxCallerFieldRunes)
	}
}
