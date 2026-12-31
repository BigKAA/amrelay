// Tests for the silence create endpoint: the validation matrix, the
// fingerprint lookup with original-label matchers, the request that reaches
// Alertmanager, the audit record and the operation metric.
package silences

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/audit"
	"github.com/BigKAA/amrelay/internal/auth"
	"github.com/BigKAA/amrelay/internal/labels"
)

// callHandlerWithSubject invokes the create handler directly with an
// authenticated subject in the request context, the way the auth middleware
// would provide it. The call is direct on purpose: context values set on
// the client side never cross a real HTTP round trip.
func callHandlerWithSubject(t *testing.T, h *Handler, body, subject string) int {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/silences", strings.NewReader(body))
	if subject != "" {
		req = req.WithContext(auth.WithSubject(req.Context(), subject))
	}
	rec := httptest.NewRecorder()
	h.createSilence(rec, req)
	return rec.Code
}

// silencedTwins builds a harness whose target collapses two Alertmanager
// alerts onto one relayed fingerprint: the configured team label overrides
// the differing values, so only the source fingerprints tell the twins
// apart. It returns the harness and the shared relayed fingerprint.
func silencedTwins(t *testing.T) (*harness, string) {
	t.Helper()
	hs := newHarnessWithTargets(t, map[string]string{"team": "ops"})
	dev := mkAlert("fp-dev")
	dev.Labels["team"] = "dev"
	dev.Labels["instance"] = "web-1"
	prod := mkAlert("fp-prod")
	prod.Labels["team"] = "prod"
	prod.Labels["instance"] = "web-1"
	hs.am.setAlerts(dev, prod)
	hs.start(t)
	hs.waitState(t, "billing", targetStateActive)
	// The override collapses both alerts onto one final label set and one
	// relayed fingerprint; only the source fingerprints tell them apart.
	relayed := labels.Fingerprint("billing", map[string]string{"alertname": "HighErrorRate", "instance": "web-1", "team": "ops"})
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"sil-twins"}`
	})
	return hs, relayed
}

// TestSilenceCreateRejectsIsEqual pins the strict request contract: isEqual
// belongs to Alertmanager's silence objects, not to a create request, so a
// body carrying it answers bad_data as an unknown field.
func TestSilenceCreateRejectsIsEqual(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	body := `{"target":"billing","createdBy":"ops","comment":"c","duration":"1h",` +
		`"matchers":[{"name":"team","value":"ops","isEqual":false}]}`
	code, _, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
	if code != http.StatusBadRequest || resp["errorType"] != errTypeBadData {
		t.Fatalf("isEqual in request = (%d, %v), want 400 %q", code, resp["errorType"], errTypeBadData)
	}
	// Nothing reached Alertmanager.
	if sent := hs.am.requests(http.MethodPost, "/api/v2/silences"); len(sent) != 0 {
		t.Errorf("the rejected request reached Alertmanager %d times, want 0", len(sent))
	}
}

// TestSilenceCreateMatchersCarryNoIsEqual pins that the POST body amrelay
// builds for Alertmanager carries no isEqual field even though the shared
// Matcher shape can hold it.
func TestSilenceCreateMatchersCarryNoIsEqual(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	hs.start(t)
	hs.waitState(t, "billing", targetStateActive)
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"sil-neq"}`
	})

	body := `{"target":"billing","createdBy":"ops","comment":"c","duration":"1h",` +
		`"matchers":[{"name":"team","value":"ops","isRegex":true}]}`
	code, _, _ := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	sent := hs.am.requests(http.MethodPost, "/api/v2/silences")
	if len(sent) != 1 {
		t.Fatalf("upstream POSTs = %d, want 1", len(sent))
	}
	if strings.Contains(sent[0].body, "isEqual") {
		t.Errorf("upstream body %q carries isEqual", sent[0].body)
	}
	if !strings.Contains(sent[0].body, `"isRegex":true`) {
		t.Errorf("upstream body %q misses isRegex true", sent[0].body)
	}
}

// TestSilenceCreateSlowBodyReadDeadline pins that a client which sends the
// headers of a create request and then stalls is answered 400 within the
// body read deadline instead of holding the handler goroutine forever. The
// deadline comes from Options.BodyReadTimeout; the short value goes through
// the options, there is no package-level knob left.
func TestSilenceCreateSlowBodyReadDeadline(t *testing.T) {
	hs := newHarnessWithOptions(t, nil, func(o *Options) {
		o.BodyReadTimeout = 150 * time.Millisecond
	})

	mux := http.NewServeMux()
	hs.h.Register(mux)
	srv := newTestServer(t, mux)
	host := srv.URL[len("http://"):]

	conn, err := net.Dial("tcp", host)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	// Declare a body longer than what is sent: the read stalls until the
	// deadline, the request was never completed by the client.
	request := "POST /api/v1/silences HTTP/1.1\r\n" +
		"Host: " + host + "\r\n" +
		"Content-Type: application/json\r\n" +
		"Content-Length: 1000\r\n\r\n"
	if _, err := io.WriteString(conn, request); err != nil {
		t.Fatalf("write request: %v", err)
	}

	start := time.Now()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	raw, err := io.ReadAll(conn)
	elapsed := time.Since(start)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("read answer: %v", err)
	}
	answer := string(raw)
	if !strings.Contains(answer, "400 Bad Request") || !strings.Contains(answer, "cannot read the request body") {
		t.Fatalf("answer = %q, want 400 with the body read failure", answer)
	}
	if elapsed > 2500*time.Millisecond {
		t.Errorf("the stalled body held the request for %s, want an answer within the deadline", elapsed)
	}
}

func TestSilenceCreateWithDuration(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	hs.start(t)
	hs.waitState(t, "billing", targetStateActive)
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"sil-777"}`
	})

	body := `{"target":"billing","createdBy":"ops","comment":"planned work",` +
		`"duration":"2h","matchers":[{"name":"alertname","value":"DiskFull"},{"name":"team","value":"ops","isRegex":false}]}`
	code, _, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (%v)", code, resp)
	}
	data := resp["data"].(map[string]any)
	if data["id"] != "sil-777" || data["target"] != "billing" {
		t.Errorf("data = %v, want id sil-777 for billing", data)
	}
	if data["endsAt"] != "2026-06-01T14:00:00Z" {
		t.Errorf("endsAt = %v, want now plus 2h", data["endsAt"])
	}

	sent := hs.am.requests(http.MethodPost, "/api/v2/silences")
	if len(sent) != 1 {
		t.Fatalf("upstream POSTs = %d, want 1", len(sent))
	}
	var payload alertmanager.PostSilence
	if err := json.Unmarshal([]byte(sent[0].body), &payload); err != nil {
		t.Fatalf("decode sent body %q: %v", sent[0].body, err)
	}
	wantMatchers := []alertmanager.Matcher{
		{Name: "alertname", Value: "DiskFull"},
		{Name: "team", Value: "ops"},
	}
	if len(payload.Matchers) != 2 || !matchersEqual(payload.Matchers, wantMatchers) {
		t.Errorf("sent matchers = %+v, want %+v with isRegex false", payload.Matchers, wantMatchers)
	}
	if !payload.StartsAt.Equal(testNow) {
		t.Errorf("sent startsAt = %s, want the request time", payload.StartsAt)
	}
	if !payload.EndsAt.Equal(testNow.Add(2 * time.Hour)) {
		t.Errorf("sent endsAt = %s, want now plus 2h", payload.EndsAt)
	}
	if payload.CreatedBy != "ops" || payload.Comment != "planned work" {
		t.Errorf("sent author fields = %+v, want the request values", payload)
	}
}

func TestSilenceCreateWithAbsoluteEndsAt(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	hs.am.setAlerts(mkAlert("fp-a"))
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"sil-1"}`
	})
	hs.start(t)
	waitBillingAlerts(t, hs.poller, func(alerts []alertmanager.Alert) bool { return len(alerts) == 1 })

	body := `{"target":"billing","createdBy":"ops","comment":"c",` +
		`"endsAt":"2026-12-31T00:00:00Z","fingerprint":"fp-a"}`
	code, _, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (%v)", code, resp)
	}
	if resp["data"].(map[string]any)["endsAt"] != "2026-12-31T00:00:00Z" {
		t.Errorf("endsAt = %v, want the request value", resp["data"])
	}
}

func TestSilenceCreateMatchersFromSourceFingerprint(t *testing.T) {
	hs, relayed := silencedTwins(t)

	// The source fingerprint wins: each twin yields its own original labels.
	for _, tc := range []struct{ fingerprint, team string }{
		{"fp-dev", "dev"},
		{"fp-prod", "prod"},
	} {
		body := `{"target":"billing","createdBy":"ops","comment":"c","duration":"1h","fingerprint":"` + tc.fingerprint + `"}`
		code, _, _ := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
		if code != http.StatusOK {
			t.Fatalf("fingerprint %s: status = %d, want 200", tc.fingerprint, code)
		}
		sent := hs.am.requests(http.MethodPost, "/api/v2/silences")
		last := sent[len(sent)-1]
		var payload alertmanager.PostSilence
		if err := json.Unmarshal([]byte(last.body), &payload); err != nil {
			t.Fatalf("decode sent body: %v", err)
		}
		want := []alertmanager.Matcher{
			{Name: "alertname", Value: "HighErrorRate"},
			{Name: "instance", Value: "web-1"},
			{Name: "team", Value: tc.team},
		}
		if payload.Matchers == nil || !matchersEqual(payload.Matchers, want) {
			t.Errorf("fingerprint %s: matchers = %+v, want the original labels %+v", tc.fingerprint, payload.Matchers, want)
		}
	}

	// The shared relayed fingerprint is ambiguous on purpose: the request
	// must name a source fingerprint.
	body := `{"target":"billing","createdBy":"ops","comment":"c","duration":"1h","fingerprint":"` + relayed + `"}`
	code, _, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
	if code != http.StatusBadRequest || resp["errorType"] != errTypeBadData {
		t.Fatalf("relayed twin fingerprint = (%d, %v), want 400 %q", code, resp["errorType"], errTypeBadData)
	}
	if got := resp["error"].(string); !strings.Contains(got, "shared by 2 alerts") {
		t.Errorf("error = %q, want the shared-by count", got)
	}
}

func TestSilenceCreateMatchersFromRelayedFingerprint(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	hs.am.setAlerts(mkAlert("fp-x"))
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"sil-1"}`
	})
	hs.start(t)
	waitBillingAlerts(t, hs.poller, func(alerts []alertmanager.Alert) bool { return len(alerts) == 1 })

	// A raw alert carries no source fields, so its own (relayed) fingerprint
	// is used and the matchers come from the final labels.
	body := `{"target":"billing","createdBy":"ops","comment":"c","duration":"30m","fingerprint":"fp-x"}`
	code, _, _ := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	sent := hs.am.requests(http.MethodPost, "/api/v2/silences")
	var payload alertmanager.PostSilence
	if err := json.Unmarshal([]byte(sent[len(sent)-1].body), &payload); err != nil {
		t.Fatalf("decode sent body: %v", err)
	}
	want := []alertmanager.Matcher{
		{Name: "alertname", Value: "HighErrorRate"},
		{Name: "instance", Value: "fp-x"},
	}
	if !matchersEqual(payload.Matchers, want) {
		t.Errorf("matchers = %+v, want %+v sorted by name", payload.Matchers, want)
	}
}

// matchersEqual compares matcher slices including the isRegex flag.
func matchersEqual(got, want []alertmanager.Matcher) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func TestSilenceCreateUnknownFingerprint(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	hs.start(t)
	hs.waitState(t, "billing", targetStateActive)

	body := `{"target":"billing","createdBy":"ops","comment":"c","duration":"1h","fingerprint":"nope"}`
	code, _, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
	if code != http.StatusNotFound || resp["errorType"] != errTypeNotFound {
		t.Fatalf("unknown fingerprint = (%d, %v), want 404 %q", code, resp["errorType"], errTypeNotFound)
	}
	if !strings.Contains(resp["error"].(string), "unknown fingerprint") {
		t.Errorf("error = %v, want the unknown fingerprint text", resp["error"])
	}
	// Nothing reached Alertmanager.
	if sent := hs.am.requests(http.MethodPost, "/api/v2/silences"); len(sent) != 0 {
		t.Errorf("unknown fingerprint produced %d upstream POSTs, want 0", len(sent))
	}
}

func TestSilenceCreateValidationMatrix(t *testing.T) {
	tests := []struct {
		name     string
		body     string
		wantCode int
		wantType string
		wantText string // substring of the error text, empty means any
		notFound bool
	}{
		{name: "unknown field", body: `{"target":"billing","createdBy":"o","comment":"c","duration":"1h","matchers":[{"name":"a","value":"b"}],"extra":1}`, wantCode: 400, wantType: errTypeBadData},
		{name: "trailing data", body: `{"target":"billing","createdBy":"o","comment":"c","duration":"1h","matchers":[{"name":"a","value":"b"}]} {}`, wantCode: 400, wantType: errTypeBadData},
		{name: "broken json", body: `{`, wantCode: 400, wantType: errTypeBadData},
		{name: "missing target", body: `{"createdBy":"o","comment":"c","duration":"1h","matchers":[{"name":"a","value":"b"}]}`, wantCode: 400, wantType: errTypeBadData, wantText: "target is required"},
		{name: "unknown target", body: `{"target":"ghost","createdBy":"o","comment":"c","duration":"1h","matchers":[{"name":"a","value":"b"}]}`, wantCode: 404, wantType: errTypeNotFound},
		{name: "blank createdBy", body: `{"target":"billing","createdBy":"  ","comment":"c","duration":"1h","matchers":[{"name":"a","value":"b"}]}`, wantCode: 400, wantType: errTypeBadData},
		{name: "blank comment", body: `{"target":"billing","createdBy":"o","comment":"","duration":"1h","matchers":[{"name":"a","value":"b"}]}`, wantCode: 400, wantType: errTypeBadData},
		{name: "duration and endsAt", body: `{"target":"billing","createdBy":"o","comment":"c","duration":"1h","endsAt":"2026-12-31T00:00:00Z","matchers":[{"name":"a","value":"b"}]}`, wantCode: 400, wantType: errTypeBadData},
		{name: "neither duration nor endsAt", body: `{"target":"billing","createdBy":"o","comment":"c","matchers":[{"name":"a","value":"b"}]}`, wantCode: 400, wantType: errTypeBadData},
		{name: "invalid duration", body: `{"target":"billing","createdBy":"o","comment":"c","duration":"abc","matchers":[{"name":"a","value":"b"}]}`, wantCode: 400, wantType: errTypeBadData},
		{name: "zero duration", body: `{"target":"billing","createdBy":"o","comment":"c","duration":"0s","matchers":[{"name":"a","value":"b"}]}`, wantCode: 400, wantType: errTypeBadData},
		{name: "negative duration", body: `{"target":"billing","createdBy":"o","comment":"c","duration":"-1h","matchers":[{"name":"a","value":"b"}]}`, wantCode: 400, wantType: errTypeBadData},
		{name: "past endsAt", body: `{"target":"billing","createdBy":"o","comment":"c","endsAt":"2020-01-01T00:00:00Z","matchers":[{"name":"a","value":"b"}]}`, wantCode: 400, wantType: errTypeBadData},
		{name: "invalid endsAt format", body: `{"target":"billing","createdBy":"o","comment":"c","endsAt":"tomorrow","matchers":[{"name":"a","value":"b"}]}`, wantCode: 400, wantType: errTypeBadData},
		{name: "fingerprint and matchers", body: `{"target":"billing","createdBy":"o","comment":"c","duration":"1h","fingerprint":"fp-a","matchers":[{"name":"a","value":"b"}]}`, wantCode: 400, wantType: errTypeBadData},
		{name: "neither fingerprint nor matchers", body: `{"target":"billing","createdBy":"o","comment":"c","duration":"1h"}`, wantCode: 400, wantType: errTypeBadData},
		{name: "empty matchers array", body: `{"target":"billing","createdBy":"o","comment":"c","duration":"1h","matchers":[]}`, wantCode: 400, wantType: errTypeBadData},
		{name: "matcher without name", body: `{"target":"billing","createdBy":"o","comment":"c","duration":"1h","matchers":[{"value":"b"}]}`, wantCode: 400, wantType: errTypeBadData},
		{name: "matcher with blank name", body: `{"target":"billing","createdBy":"o","comment":"c","duration":"1h","matchers":[{"name":"  ","value":"b"}]}`, wantCode: 400, wantType: errTypeBadData},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hs := newHarnessWithTargets(t, nil)
			code, _, resp := getJSON(t, hs.handlerWithLogs(t), http.MethodPost, "/api/v1/silences", tt.body)
			if code != tt.wantCode || resp["errorType"] != tt.wantType {
				t.Fatalf("status = (%d, %v), want (%d, %q)", code, resp["errorType"], tt.wantCode, tt.wantType)
			}
			if tt.wantText != "" && !strings.Contains(resp["error"].(string), tt.wantText) {
				t.Errorf("error = %v, want it to contain %q", resp["error"], tt.wantText)
			}
			// Rejected requests are not audited and never reach Alertmanager.
			if strings.Contains(hs.logs.String(), "audit") {
				t.Errorf("a rejected create must not be audited: %s", hs.logs.String())
			}
		})
	}
}

func TestSilenceCreateBodyTooLarge(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	blob := strings.Repeat("x", 64<<10) // the body itself stays over the cap
	body := `{"target":"billing","createdBy":"o","comment":"` + blob + `","duration":"1h","matchers":[{"name":"a","value":"b"}]}`
	code, _, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
	if code != http.StatusRequestEntityTooLarge || resp["errorType"] != errTypePayloadTooLarge {
		t.Errorf("oversized body = (%d, %v), want 413 %q", code, resp["errorType"], errTypePayloadTooLarge)
	}
}

func TestSilenceCreateUpstreamErrors(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	hs.start(t)
	hs.waitState(t, "billing", targetStateActive)
	body := `{"target":"billing","createdBy":"o","comment":"c","duration":"1h","matchers":[{"name":"a","value":"b"}]}`

	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusBadRequest, `{"error":"matchers must not be empty"}`
	})
	code, _, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
	if code != http.StatusBadRequest || resp["errorType"] != errTypeBadData {
		t.Fatalf("upstream 400 = (%d, %v), want 400 %q", code, resp["errorType"], errTypeBadData)
	}
	if resp["error"] != "alertmanager: matchers must not be empty" {
		t.Errorf("error = %v, want the upstream message", resp["error"])
	}

	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusInternalServerError, `{"error":"boom"}`
	})
	code, _, resp = getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
	if code != http.StatusBadGateway || resp["errorType"] != errTypeUpstream {
		t.Errorf("upstream 500 = (%d, %v), want 502 %q", code, resp["errorType"], errTypeUpstream)
	}
}

func TestSilenceCreateAuditAndMetric(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	hs.start(t)
	hs.waitState(t, "billing", targetStateActive)
	handler := hs.handlerWithLogs(t)
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"sil-42"}`
	})

	body := `{"target":"billing","createdBy":"oncall","comment":"maintenance window","duration":"2h",` +
		`"matchers":[{"name":"alertname","value":"DiskFull","isRegex":false}]}`
	code := callHandlerWithSubject(t, handler, body, "ops-user")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}

	// The audit record carries the whole operation, including the subject
	// the auth middleware set.
	record := decodeLastRecord(t, hs.logs.String())
	want := map[string]any{
		"audit":      true,
		"event":      "silence_created",
		"source":     "api",
		"target":     "billing",
		"silence_id": "sil-42",
		"matchers":   "alertname=DiskFull",
		"created_by": "oncall",
		"comment":    "maintenance window",
		"subject":    "ops-user",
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

	// The metric counted the success; the error series stays at zero.
	if got := opSeriesValue(t, hs.reg, "billing", "create", "success"); got != 1 {
		t.Errorf("create success series = %v, want 1", got)
	}
	if got := opSeriesValue(t, hs.reg, "billing", "create", "error"); got != 0 {
		t.Errorf("create error series = %v, want 0", got)
	}

	// A failed create is audited with the sanitized error text and counted.
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusInternalServerError, `{"error":"boom"}`
	})
	if code := callHandlerWithSubject(t, handler, body, "ops-user"); code != http.StatusBadGateway {
		t.Fatalf("failed create status = %d, want 502", code)
	}
	record = decodeLastRecord(t, hs.logs.String())
	if result, _ := record["result"].(string); !strings.Contains(result, "500") {
		t.Errorf("failed create audit result = %v, want the upstream status", record["result"])
	}
	if got := opSeriesValue(t, hs.reg, "billing", "create", "error"); got != 1 {
		t.Errorf("create error series = %v, want 1", got)
	}
	// A create never touches the other silence endpoints.
	if sent := hs.am.requests(http.MethodDelete, "/api/v2/silence/sil-42"); len(sent) != 0 {
		t.Errorf("create produced %d DELETE requests, want 0", len(sent))
	}
}

// TestSilenceCreateBoundsAuditFields pins the audit field bound: an author
// and a comment of 10,000 runes reach the record capped at 500, so a
// request body cannot bloat every audit line - of a failed create too. The
// silence itself keeps the full texts: only the record is bounded.
func TestSilenceCreateBoundsAuditFields(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	hs.start(t)
	hs.waitState(t, "billing", targetStateActive)
	handler := hs.handlerWithLogs(t)
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"sil-bounded"}`
	})

	body := fmt.Sprintf(`{"target":"billing","createdBy":%q,"comment":%q,"duration":"1h",`+
		`"matchers":[{"name":"team","value":"ops"}]}`, strings.Repeat("a", 10_000), strings.Repeat("c", 10_000))
	if code := callHandlerWithSubject(t, handler, body, "qa-user"); code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}

	// The silence for Alertmanager carries the full comment.
	sent := hs.am.requests(http.MethodPost, "/api/v2/silences")
	if len(sent) != 1 || !strings.Contains(sent[0].body, strings.Repeat("c", 10_000)) {
		t.Fatalf("the silence built for Alertmanager lost the full comment")
	}

	record := decodeLastRecord(t, hs.logs.String())
	for _, field := range []string{"created_by", "comment"} {
		text, _ := record[field].(string)
		if runes := utf8.RuneCountInString(text); runes != audit.MaxCallerFieldRunes {
			t.Errorf("audit %q = %d runes, want %d", field, runes, audit.MaxCallerFieldRunes)
		}
	}

	// A failed create audits the same bounded fields.
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusInternalServerError, `{"error":"boom"}`
	})
	if code := callHandlerWithSubject(t, handler, body, "qa-user"); code != http.StatusBadGateway {
		t.Fatalf("failed create status = %d, want 502", code)
	}
	record = decodeLastRecord(t, hs.logs.String())
	comment, _ := record["comment"].(string)
	if runes := utf8.RuneCountInString(comment); runes != audit.MaxCallerFieldRunes {
		t.Errorf("failed create audit comment = %d runes, want %d", runes, audit.MaxCallerFieldRunes)
	}
}

// TestSilenceCreateBoundsDurationEcho pins the bounded echo of an invalid
// duration: the value is caller input that reaches the bad_data answer body
// and the logs, so it arrives capped and control-free.
func TestSilenceCreateBoundsDurationEcho(t *testing.T) {
	hs := newHarnessWithTargets(t, nil)
	longDuration := strings.Repeat("9", maxDurationEchoRunes+100)
	body := fmt.Sprintf(`{"target":"billing","createdBy":"ops","comment":"c","duration":%q,`+
		`"matchers":[{"name":"team","value":"ops"}]}`, longDuration)
	code, _, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
	if code != http.StatusBadRequest || resp["errorType"] != errTypeBadData {
		t.Fatalf("invalid duration = (%d, %v), want 400 %q", code, resp["errorType"], errTypeBadData)
	}
	text, _ := resp["error"].(string)
	if strings.Contains(text, strings.Repeat("9", maxDurationEchoRunes+1)) {
		t.Errorf("the invalid duration echo is not capped: %q", text)
	}
	if !strings.Contains(text, strings.Repeat("9", maxDurationEchoRunes)) {
		t.Errorf("the invalid duration echo lost the capped value: %q", text)
	}
	// A rejected request never reaches Alertmanager.
	if sent := hs.am.requests(http.MethodPost, "/api/v2/silences"); len(sent) != 0 {
		t.Errorf("the rejected request reached Alertmanager %d times, want 0", len(sent))
	}
}
