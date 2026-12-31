// Tests for the silence list endpoint: the required target parameter, the
// unknown target answer, the passthrough of the Alertmanager filter
// parameters, the raw body forwarding, and the upstream error mapping.
package silences

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/config"
)

func TestSilencesListRequiresTarget(t *testing.T) {
	h := newHarnessWithTargets(t, nil).h
	code, _, body := getJSON(t, h, http.MethodGet, "/api/v1/silences", "")
	if code != http.StatusBadRequest || body["errorType"] != errTypeBadData {
		t.Errorf("missing target = (%d, %v), want 400 %q", code, body["errorType"], errTypeBadData)
	}

	code, _, body = getJSON(t, h, http.MethodGet, "/api/v1/silences?target=", "")
	if code != http.StatusBadRequest || body["errorType"] != errTypeBadData {
		t.Errorf("empty target = (%d, %v), want 400 %q", code, body["errorType"], errTypeBadData)
	}
}

func TestSilencesListUnknownTarget(t *testing.T) {
	h := newHarnessWithTargets(t, nil).h
	code, _, body := getJSON(t, h, http.MethodGet, "/api/v1/silences?target=unknown", "")
	if code != http.StatusNotFound || body["errorType"] != errTypeNotFound {
		t.Errorf("unknown target = (%d, %v), want 404 %q", code, body["errorType"], errTypeNotFound)
	}
}

func TestSilencesListPassesFilterParametersThrough(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	const list = `[{"id":"s1","status":{"state":"active"}},{"id":"s2","status":{"state":"pending"},"extra":"kept"}]`
	hs.am.setScript(func(r *http.Request, _ []byte) (int, string) {
		return http.StatusOK, list
	})

	code, _, body := getJSON(t, hs.h, http.MethodGet,
		"/api/v1/silences?target=billing&sort=name&filter=team%3D%22ops%22&active=true&rogue=nope", "")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	if body["status"] != "success" {
		t.Errorf("status = %v, want success", body["status"])
	}
	// The list is Alertmanager's raw JSON: fields amrelay does not model
	// survive untouched.
	data, _ := body["data"].([]any)
	if len(data) != 2 {
		t.Fatalf("data = %v, want two silences", body["data"])
	}
	second := data[1].(map[string]any)
	if second["extra"] != "kept" {
		t.Errorf("field extra = %v, want the raw passthrough value", second["extra"])
	}

	sent := hs.am.requests(http.MethodGet, "/api/v2/silences")
	if len(sent) != 1 {
		t.Fatalf("upstream GET /api/v2/silences requests = %d, want 1", len(sent))
	}
	got := sent[0].query.Encode()
	for _, want := range []string{"sort=name", "filter=team%3D%22ops%22", "active=true"} {
		if !strings.Contains(got, want) {
			t.Errorf("upstream query %q misses %q", got, want)
		}
	}
	if strings.Contains(got, "rogue") {
		t.Errorf("upstream query %q carries the dropped parameter rogue", got)
	}
	if strings.Contains(got, "target=") {
		t.Errorf("upstream query %q carries the amrelay-side target parameter", got)
	}
}

func TestSilencesListWithoutParametersSendsNoQuery(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	hs.am.setScript(func(*http.Request, []byte) (int, string) { return http.StatusOK, `[]` })

	if code, _, _ := getJSON(t, hs.h, http.MethodGet, "/api/v1/silences?target=billing", ""); code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	sent := hs.am.requests(http.MethodGet, "/api/v2/silences")
	if len(sent) != 1 {
		t.Fatalf("upstream requests = %d, want 1", len(sent))
	}
	if len(sent[0].query) != 0 {
		t.Errorf("upstream query = %v, want empty", sent[0].query)
	}
}

func TestSilencesListUpstreamErrors(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusBadRequest, `{"error":"bad filter expression"}`
	})
	code, _, body := getJSON(t, hs.h, http.MethodGet, "/api/v1/silences?target=billing&filter=broken", "")
	if code != http.StatusBadRequest || body["errorType"] != errTypeBadData {
		t.Fatalf("upstream 400 = (%d, %v), want 400 %q", code, body["errorType"], errTypeBadData)
	}
	if body["error"] != "alertmanager: bad filter expression" {
		t.Errorf("error = %v, want the upstream message with the alertmanager prefix", body["error"])
	}

	// A 5xx is upstream 502 with the sanitized status text, not the body.
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusServiceUnavailable, `{"error":"overloaded"}`
	})
	code, _, body = getJSON(t, hs.h, http.MethodGet, "/api/v1/silences?target=billing", "")
	if code != http.StatusBadGateway || body["errorType"] != errTypeUpstream {
		t.Errorf("upstream 503 = (%d, %v), want 502 %q", code, body["errorType"], errTypeUpstream)
	}
	if strings.Contains(body["error"].(string), "overloaded") {
		t.Errorf("error text %v leaks the upstream body", body["error"])
	}

	// A broken 2xx body cannot be passed on.
	hs.am.setScript(func(*http.Request, []byte) (int, string) { return http.StatusOK, `<html>` })
	code, _, body = getJSON(t, hs.h, http.MethodGet, "/api/v1/silences?target=billing", "")
	if code != http.StatusBadGateway || body["errorType"] != errTypeUpstream {
		t.Errorf("malformed body = (%d, %v), want 502 %q", code, body["errorType"], errTypeUpstream)
	}
}

func TestSilencesListUnreachableTarget(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(http.NotFound))
	dead.Close()
	hs := newHarnessWithTargets(t, nil, config.Target{
		Name:         "offline",
		URLs:         []string{dead.URL},
		Timeout:      config.Duration{Duration: 300 * time.Millisecond},
		PollInterval: config.Duration{Duration: time.Hour},
	})

	code, _, body := getJSON(t, hs.h, http.MethodGet, "/api/v1/silences?target=offline", "")
	if code != http.StatusBadGateway || body["errorType"] != errTypeUpstream {
		t.Errorf("unreachable target = (%d, %v), want 502 %q", code, body["errorType"], errTypeUpstream)
	}
	if text := body["error"].(string); text == "" || strings.Contains(text, "Authorization") {
		t.Errorf("error text = %q, want a sanitized transport error", text)
	}
}

// TestSilencesListUnreachableTargetKeepsQueryOutOfAnswer pins the transport
// error discipline: the 502 text names the method, the URL path and the
// cause, but never the forwarded query, however long the caller made it.
func TestSilencesListUnreachableTargetKeepsQueryOutOfAnswer(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(http.NotFound))
	dead.Close()
	hs := newHarnessWithTargets(t, nil, config.Target{
		Name:         "offline",
		URLs:         []string{dead.URL},
		Timeout:      config.Duration{Duration: 300 * time.Millisecond},
		PollInterval: config.Duration{Duration: time.Hour},
	})

	query := "filter=" + strings.Repeat("q", 8000)
	code, _, body := getJSON(t, hs.h, http.MethodGet, "/api/v1/silences?target=offline&"+query, "")
	if code != http.StatusBadGateway || body["errorType"] != errTypeUpstream {
		t.Fatalf("unreachable target = (%d, %v), want 502 %q", code, body["errorType"], errTypeUpstream)
	}
	text := body["error"].(string)
	if strings.Contains(text, strings.Repeat("q", 100)) {
		t.Errorf("error text %q carries the 8000 character query", text)
	}
	if !strings.Contains(text, "/api/v2/silences") {
		t.Errorf("error text %q misses the upstream path", text)
	}
	if !strings.Contains(text, "dial tcp") {
		t.Errorf("error text %q misses the transport cause", text)
	}
}

func TestSilencesListWrongMethod(t *testing.T) {
	h := newHarnessWithTargets(t, nil).h
	code, header, body := getJSON(t, h, http.MethodPut, "/api/v1/silences?target=billing", "{}")
	if code != http.StatusMethodNotAllowed || body["errorType"] != errTypeMethodNotAllowed {
		t.Errorf("PUT = (%d, %v), want 405 %q", code, body["errorType"], errTypeMethodNotAllowed)
	}
	if got := header.Get("Allow"); got != "GET, POST" {
		t.Errorf("Allow = %q, want GET, POST", got)
	}
}
