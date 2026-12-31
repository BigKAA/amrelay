// Tests for the silence delete endpoint: the success path with the prefetched
// audit fields, the already-absent case, the invalid id and unknown target
// answers, and the upstream error mapping with its audit record.
package silences

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/config"
)

// scriptedDelete wires the stub for a delete flow: GET /api/v2/silence/{id}
// answers prefetchGet, DELETE answers deleteAnswer.
func scriptedDelete(hs *harness, prefetchStatus int, prefetchBody string, deleteStatus int, deleteBody string) {
	hs.am.setScript(func(r *http.Request, _ []byte) (int, string) {
		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v2/silence/"):
			return prefetchStatus, prefetchBody
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/api/v2/silence/"):
			return deleteStatus, deleteBody
		default:
			return http.StatusOK, `{}`
		}
	})
}

func TestSilenceDeleteSuccess(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	hs.start(t)
	hs.waitState(t, "billing", targetStateActive)
	handler := hs.handlerWithLogs(t)
	const silence = `{"id":"sil-42","matchers":[{"name":"alertname","value":"DiskFull"}],` +
		`"createdBy":"oncall","comment":"maintenance","status":{"state":"active"}}`
	scriptedDelete(hs, http.StatusOK, silence, http.StatusOK, `{}`)

	code, _, resp := getJSON(t, handler, http.MethodDelete, "/api/v1/silences/billing/sil-42", "")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (%v)", code, resp)
	}
	if resp["status"] != "success" {
		t.Errorf("status = %v, want success", resp["status"])
	}
	if value, present := resp["data"]; !present || value != nil {
		t.Errorf("data = %v (present: %v), want null", resp["data"], present)
	}

	sent := hs.am.requests(http.MethodDelete, "/api/v2/silence/sil-42")
	if len(sent) != 1 {
		t.Fatalf("upstream DELETEs = %d, want 1", len(sent))
	}

	record := decodeLastRecord(t, hs.logs.String())
	want := map[string]any{
		"event":      "silence_deleted",
		"source":     "api",
		"target":     "billing",
		"silence_id": "sil-42",
		"matchers":   "alertname=DiskFull",
		"created_by": "oncall",
		"comment":    "maintenance",
		"result":     "deleted",
	}
	for key, value := range want {
		if record[key] != value {
			t.Errorf("audit attribute %q = %v, want %v", key, record[key], value)
		}
	}
	if got := opSeriesValue(t, hs.reg, "billing", "delete", "success"); got != 1 {
		t.Errorf("delete success series = %v, want 1", got)
	}
	if got := opSeriesValue(t, hs.reg, "billing", "delete", "error"); got != 0 {
		t.Errorf("delete error series = %v, want 0", got)
	}
}

func TestSilenceDeleteAlreadyAbsent(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	hs.start(t)
	hs.waitState(t, "billing", targetStateActive)
	handler := hs.handlerWithLogs(t)
	scriptedDelete(hs,
		http.StatusNotFound, `{"error":"not found"}`,
		http.StatusNotFound, `{"error":"not found"}`)

	code, _, resp := getJSON(t, handler, http.MethodDelete, "/api/v1/silences/billing/sil-gone", "")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200: Alertmanager's 404 counts as success", code)
	}
	if value, present := resp["data"]; !present || value != nil {
		t.Errorf("data = %v (present: %v), want null", resp["data"], present)
	}

	record := decodeLastRecord(t, hs.logs.String())
	if record["result"] != "already_absent" {
		t.Errorf("result = %v, want already_absent", record["result"])
	}
	if record["silence_id"] != "sil-gone" {
		t.Errorf("silence_id = %v, want the id of the missing silence", record["silence_id"])
	}
	if got := opSeriesValue(t, hs.reg, "billing", "delete", "success"); got != 1 {
		t.Errorf("delete success series = %v, want 1 (already absent is a success)", got)
	}
}

// TestSilenceCreateTransportErrorAuditText pins the audit result of an
// attempted create against an unreachable Alertmanager: the sanitized
// transport error (method, path, cause) and never the raw url.Error text.
func TestSilenceCreateTransportErrorAuditText(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(http.NotFound))
	dead.Close()
	hs := newHarnessWithTargets(t, nil, config.Target{
		Name:         "offline",
		URLs:         []string{dead.URL},
		Timeout:      config.Duration{Duration: 300 * time.Millisecond},
		PollInterval: config.Duration{Duration: time.Hour},
	})
	handler := hs.handlerWithLogs(t)

	body := `{"target":"offline","createdBy":"ops","comment":"c","duration":"1h","matchers":[{"name":"a","value":"b"}]}`
	code, _, resp := getJSON(t, handler, http.MethodPost, "/api/v1/silences", body)
	if code != http.StatusBadGateway || resp["errorType"] != errTypeUpstream {
		t.Fatalf("create on an unreachable target = (%d, %v), want 502 %q", code, resp["errorType"], errTypeUpstream)
	}

	record := decodeLastRecord(t, hs.logs.String())
	result, _ := record["result"].(string)
	if !strings.Contains(result, "Post http://") || !strings.Contains(result, "/api/v2/silences") || !strings.Contains(result, "dial tcp") {
		t.Errorf("audit result = %q, want the sanitized method, path and cause", result)
	}
	if strings.Contains(result, "Authorization") || strings.Contains(result, "secret") {
		t.Errorf("audit result = %q leaks credential-shaped text", result)
	}
}

// TestSilenceDeleteAlreadyExpired pins the repeated-delete outcome:
// Alertmanager never removes a silence on DELETE, it expires it and answers
// 200 again for a second DELETE, so a prefetched silence already in the
// expired state is audited as already_expired, not as deleted.
func TestSilenceDeleteAlreadyExpired(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	hs.start(t)
	hs.waitState(t, "billing", targetStateActive)
	handler := hs.handlerWithLogs(t)
	const expired = `{"id":"sil-old","matchers":[{"name":"alertname","value":"DiskFull"}],` +
		`"createdBy":"oncall","comment":"maintenance","status":{"state":"expired"}}`
	scriptedDelete(hs, http.StatusOK, expired, http.StatusOK, `{}`)

	code, _, resp := getJSON(t, handler, http.MethodDelete, "/api/v1/silences/billing/sil-old", "")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (%v)", code, resp)
	}
	record := decodeLastRecord(t, hs.logs.String())
	if record["result"] != "already_expired" {
		t.Errorf("result = %v, want already_expired", record["result"])
	}
	if record["silence_id"] != "sil-old" {
		t.Errorf("silence_id = %v, want the id of the expired silence", record["silence_id"])
	}
	if got := opSeriesValue(t, hs.reg, "billing", "delete", "success"); got != 1 {
		t.Errorf("delete success series = %v, want 1 (already expired is a success)", got)
	}
}

func TestSilenceDeleteValidation(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)

	code, _, resp := getJSON(t, hs.h, http.MethodDelete, "/api/v1/silences/unknown/sil-1", "")
	if code != http.StatusNotFound || resp["errorType"] != errTypeNotFound {
		t.Errorf("unknown target = (%d, %v), want 404 %q", code, resp["errorType"], errTypeNotFound)
	}
	code, _, resp = getJSON(t, hs.h, http.MethodDelete, "/api/v1/silences/billing/abc..def", "")
	if code != http.StatusBadRequest || resp["errorType"] != errTypeBadData {
		t.Errorf("invalid id = (%d, %v), want 400 %q", code, resp["errorType"], errTypeBadData)
	}
	code, header, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences/billing/sil-1", "{}")
	if code != http.StatusMethodNotAllowed || header.Get("Allow") != http.MethodDelete {
		t.Errorf("wrong method = (%d, %q), want 405 with Allow DELETE", code, header.Get("Allow"))
	}
	if resp["errorType"] != errTypeMethodNotAllowed {
		t.Errorf("errorType = %v, want %q", resp["errorType"], errTypeMethodNotAllowed)
	}
	// Nothing reached Alertmanager.
	if sent := hs.am.requests(http.MethodDelete, "/api/v2/silence/sil-1"); len(sent) != 0 {
		t.Errorf("rejected deletes produced %d upstream requests, want 0", len(sent))
	}
}

func TestSilenceDeleteUpstreamError(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(http.NotFound))
	dead.Close()
	hs := newHarnessWithTargets(t, nil, config.Target{
		Name:         "offline",
		URLs:         []string{dead.URL},
		Timeout:      config.Duration{Duration: 300 * time.Millisecond},
		PollInterval: config.Duration{Duration: time.Hour},
	})
	handler := hs.handlerWithLogs(t)

	code, _, resp := getJSON(t, handler, http.MethodDelete, "/api/v1/silences/offline/sil-1", "")
	if code != http.StatusBadGateway || resp["errorType"] != errTypeUpstream {
		t.Fatalf("unreachable target = (%d, %v), want 502 %q", code, resp["errorType"], errTypeUpstream)
	}
	// The failed delete is audited with the id and the sanitized error.
	record := decodeLastRecord(t, hs.logs.String())
	if record["silence_id"] != "sil-1" || record["target"] != "offline" {
		t.Errorf("audit record = %v, want the id and target despite the prefetch failure", record)
	}
	if result, _ := record["result"].(string); result == "" || strings.Contains(result, "Authorization") {
		t.Errorf("audit result = %v, want a sanitized error text", record["result"])
	}
	if got := opSeriesValue(t, hs.reg, "offline", "delete", "error"); got != 1 {
		t.Errorf("delete error series = %v, want 1", got)
	}
}
