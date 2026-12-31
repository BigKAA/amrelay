// Adversarial tests for the silence create endpoint: duration and endsAt
// edge cases (overflow, missing unit, boundary instants, exotic formats),
// matcher edge cases (empty value, isRegex passthrough, Unicode round trip),
// the fingerprint collision where a source fingerprint equals another
// alert's relayed fingerprint, twins with identical source label sets, and
// the audit record under hostile comment content and exotic remote
// addresses.
package silences

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/auth"
	"github.com/BigKAA/amrelay/internal/labels"
)

// readyHarness starts the poller of a plain harness and wires the stub to
// answer creates with the given id.
func readyHarness(t *testing.T, labels map[string]string) *harness {
	t.Helper()
	hs := newHarnessWithTargets(t, labels)
	hs.start(t)
	hs.waitState(t, "billing", targetStateActive)
	hs.am.setScript(func(*http.Request, []byte) (int, string) {
		return http.StatusOK, `{"silenceID":"sil-qa"}`
	})
	return hs
}

// TestSilenceCreateDurationEdgeCases pins the duration term parsing: an
// overflow is rejected, a unitless number is rejected, and compound, sub
// second and fractional-unit durations are accepted with the exact endsAt.
func TestSilenceCreateDurationEdgeCases(t *testing.T) {
	tests := []struct {
		name       string
		duration   string
		wantCode   int
		wantEndsAt string // exact data.endsAt for the accepted cases
	}{
		{name: "overflow duration", duration: "999999999h", wantCode: http.StatusBadRequest},
		{name: "unitless number", duration: "1", wantCode: http.StatusBadRequest},
		{name: "compound duration", duration: "1h30m", wantCode: http.StatusOK, wantEndsAt: "2026-06-01T13:30:00Z"},
		{name: "sub second duration", duration: "500ms", wantCode: http.StatusOK, wantEndsAt: "2026-06-01T12:00:00.5Z"},
		{name: "fractional hours", duration: "0.5h", wantCode: http.StatusOK, wantEndsAt: "2026-06-01T12:30:00Z"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hs := readyHarness(t, nil)
			body := `{"target":"billing","createdBy":"qa","comment":"c","duration":"` + tt.duration +
				`","matchers":[{"name":"alertname","value":"DiskFull"}]}`
			code, _, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
			if code != tt.wantCode {
				t.Fatalf("duration %q: status = %d (%v), want %d", tt.duration, code, resp, tt.wantCode)
			}
			if tt.wantCode != http.StatusOK {
				if resp["errorType"] != errTypeBadData {
					t.Errorf("errorType = %v, want %q", resp["errorType"], errTypeBadData)
				}
				return
			}
			data := resp["data"].(map[string]any)
			if data["endsAt"] != tt.wantEndsAt {
				t.Errorf("endsAt = %v, want %v", data["endsAt"], tt.wantEndsAt)
			}
		})
	}
}

// TestSilenceCreateEndsAtEdgeCases pins the endsAt term handling: boundary
// instants, the far future, fractional seconds and the formats the JSON
// decoder must reject.
func TestSilenceCreateEndsAtEdgeCases(t *testing.T) {
	tests := []struct {
		name       string
		endsAt     string
		wantCode   int
		wantEndsAt string
		wantText   string
	}{
		{name: "equal to now", endsAt: "2026-06-01T12:00:00Z", wantCode: http.StatusBadRequest, wantText: "endsAt must be in the future"},
		{name: "one second in the past", endsAt: "2026-06-01T11:59:59Z", wantCode: http.StatusBadRequest, wantText: "endsAt must be in the future"},
		{name: "year 9999", endsAt: "9999-12-31T23:59:59Z", wantCode: http.StatusOK, wantEndsAt: "9999-12-31T23:59:59Z"},
		{name: "fractional second", endsAt: "2026-12-31T00:00:00.500Z", wantCode: http.StatusOK, wantEndsAt: "2026-12-31T00:00:00.5Z"},
		{name: "without timezone", endsAt: "2026-12-31T00:00:00", wantCode: http.StatusBadRequest},
		{name: "date only", endsAt: "2026-12-31", wantCode: http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hs := readyHarness(t, nil)
			body := `{"target":"billing","createdBy":"qa","comment":"c","endsAt":"` + tt.endsAt +
				`","matchers":[{"name":"alertname","value":"DiskFull"}]}`
			code, _, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
			if code != tt.wantCode {
				t.Fatalf("endsAt %q: status = %d (%v), want %d", tt.endsAt, code, resp, tt.wantCode)
			}
			if tt.wantCode != http.StatusOK {
				if tt.wantText != "" && !strings.Contains(resp["error"].(string), tt.wantText) {
					t.Errorf("error = %v, want it to contain %q", resp["error"], tt.wantText)
				}
				return
			}
			data := resp["data"].(map[string]any)
			if data["endsAt"] != tt.wantEndsAt {
				t.Errorf("endsAt = %v, want %v", data["endsAt"], tt.wantEndsAt)
			}
		})
	}
}

// TestSilenceCreateMatcherEdgeCases pins the matcher passthrough: an empty
// value is allowed, isRegex survives, and Unicode names and values round
// trip into the POST body Alertmanager receives.
func TestSilenceCreateMatcherEdgeCases(t *testing.T) {
	t.Run("empty value allowed", func(t *testing.T) {
		hs := readyHarness(t, nil)
		body := `{"target":"billing","createdBy":"qa","comment":"c","duration":"1h",` +
			`"matchers":[{"name":"team","value":""}]}`
		code, _, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
		if code != http.StatusOK {
			t.Fatalf("status = %d (%v), want 200", code, resp)
		}
		sent := hs.am.requests(http.MethodPost, "/api/v2/silences")
		if len(sent) != 1 {
			t.Fatalf("upstream POSTs = %d, want 1", len(sent))
		}
		var payload alertmanager.PostSilence
		if err := json.Unmarshal([]byte(sent[0].body), &payload); err != nil {
			t.Fatalf("decode sent body %q: %v", sent[0].body, err)
		}
		want := alertmanager.Matcher{Name: "team", Value: ""}
		if len(payload.Matchers) != 1 {
			t.Fatalf("sent matchers = %+v, want exactly one", payload.Matchers)
		}
		if payload.Matchers[0] != want {
			t.Errorf("sent matcher = %+v, want %+v", payload.Matchers[0], want)
		}
	})

	t.Run("isRegex true forwarded", func(t *testing.T) {
		hs := readyHarness(t, nil)
		body := `{"target":"billing","createdBy":"qa","comment":"c","duration":"1h",` +
			`"matchers":[{"name":"team","value":"ops.*","isRegex":true}]}`
		code, _, _ := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
		if code != http.StatusOK {
			t.Fatalf("status = %d, want 200", code)
		}
		sent := hs.am.requests(http.MethodPost, "/api/v2/silences")
		if len(sent) != 1 || !strings.Contains(sent[0].body, `"isRegex":true`) {
			t.Errorf("upstream body = %q, want isRegex true preserved", sent[0].body)
		}
	})

	t.Run("unicode names and values round trip", func(t *testing.T) {
		hs := readyHarness(t, nil)
		body := `{"target":"billing","createdBy":"qa","comment":"c","duration":"1h",` +
			`"matchers":[{"name":"команда","value":"значение"},{"name":"имя","value":"подразделение"}]}`
		code, _, _ := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
		if code != http.StatusOK {
			t.Fatalf("status = %d, want 200", code)
		}
		sent := hs.am.requests(http.MethodPost, "/api/v2/silences")
		if len(sent) != 1 {
			t.Fatalf("upstream POSTs = %d, want 1", len(sent))
		}
		var payload alertmanager.PostSilence
		if err := json.Unmarshal([]byte(sent[0].body), &payload); err != nil {
			t.Fatalf("decode sent body %q: %v", sent[0].body, err)
		}
		// The decoded matcher names and values keep every multi-byte rune.
		values := map[string]string{}
		for _, m := range payload.Matchers {
			values[m.Name] = m.Value
		}
		if values["команда"] != "значение" || values["имя"] != "подразделение" {
			t.Errorf("unicode matchers round trip broken: %+v", payload.Matchers)
		}
	})
}

// TestSilenceCreateFingerprintSourceWinsOverRelayed pins the priority inside
// matchersForFingerprint: one alert whose source fingerprint equals another
// alert's relayed fingerprint must resolve by the source identity first, so
// the matchers come from the source alert's pristine labels.
func TestSilenceCreateFingerprintSourceWinsOverRelayed(t *testing.T) {
	hs := readyHarness(t, map[string]string{"team": "ops"})

	// Alert B decorates onto final labels whose relayed fingerprint is
	// computed below; alert A carries that same value as its own source
	// fingerprint (as Alertmanager would have assigned it).
	finalB := map[string]string{"alertname": "RelayedB", "instance": "web-9", "team": "ops"}
	relayed := labels.Fingerprint("billing", finalB)
	b := alertmanager.Alert{
		Labels:      map[string]string{"alertname": "RelayedB", "instance": "web-9"},
		Fingerprint: "am-fp-b",
		Status:      alertmanager.Status{State: "active"},
	}
	a := alertmanager.Alert{
		Labels:      map[string]string{"alertname": "SourceA", "instance": "host-1"},
		Fingerprint: relayed,
		Status:      alertmanager.Status{State: "active"},
	}
	hs.am.setAlerts(b, a)
	waitBillingAlerts(t, hs.poller, func(alerts []alertmanager.Alert) bool { return len(alerts) == 2 })

	body := `{"target":"billing","createdBy":"qa","comment":"c","duration":"1h","fingerprint":"` + relayed + `"}`
	code, _, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
	if code != http.StatusOK {
		t.Fatalf("status = %d (%v), want 200: the source fingerprint must win", code, resp)
	}
	sent := hs.am.requests(http.MethodPost, "/api/v2/silences")
	if len(sent) != 1 {
		t.Fatalf("upstream POSTs = %d, want 1", len(sent))
	}
	var payload alertmanager.PostSilence
	if err := json.Unmarshal([]byte(sent[0].body), &payload); err != nil {
		t.Fatalf("decode sent body %q: %v", sent[0].body, err)
	}
	want := []alertmanager.Matcher{
		{Name: "alertname", Value: "SourceA"},
		{Name: "instance", Value: "host-1"},
	}
	if !matchersEqual(payload.Matchers, want) {
		t.Errorf("matchers = %+v, want the source alert's original labels %+v", payload.Matchers, want)
	}
}

// TestSilenceCreateIdenticalSourceLabelTwins pins the twin corner: two
// alerts whose source label sets are identical but whose source
// fingerprints differ. Each source fingerprint resolves to the same matcher
// set (silencing either twin silences the same thing), while their shared
// relayed fingerprint stays ambiguous and is rejected.
func TestSilenceCreateIdenticalSourceLabelTwins(t *testing.T) {
	hs := readyHarness(t, map[string]string{"env": "prod"})

	twinLabels := map[string]string{"alertname": "TwinAlert", "site": "dc-1"}
	a1 := alertmanager.Alert{
		Labels:      cloneLabels(twinLabels),
		Fingerprint: "sfp-1",
		Status:      alertmanager.Status{State: "active"},
	}
	a2 := alertmanager.Alert{
		Labels:      cloneLabels(twinLabels),
		Fingerprint: "sfp-2",
		Status:      alertmanager.Status{State: "active"},
	}
	hs.am.setAlerts(a1, a2)
	waitBillingAlerts(t, hs.poller, func(alerts []alertmanager.Alert) bool { return len(alerts) == 2 })

	final := map[string]string{"alertname": "TwinAlert", "site": "dc-1", "env": "prod"}
	relayed := labels.Fingerprint("billing", final)

	for _, fp := range []string{"sfp-1", "sfp-2"} {
		body := `{"target":"billing","createdBy":"qa","comment":"c","duration":"1h","fingerprint":"` + fp + `"}`
		code, _, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
		if code != http.StatusOK {
			t.Fatalf("fingerprint %s: status = %d (%v), want 200", fp, code, resp)
		}
		sent := hs.am.requests(http.MethodPost, "/api/v2/silences")
		last := sent[len(sent)-1]
		var payload alertmanager.PostSilence
		if err := json.Unmarshal([]byte(last.body), &payload); err != nil {
			t.Fatalf("decode sent body %q: %v", last.body, err)
		}
		want := []alertmanager.Matcher{
			{Name: "alertname", Value: "TwinAlert"},
			{Name: "site", Value: "dc-1"},
		}
		if !matchersEqual(payload.Matchers, want) {
			t.Errorf("fingerprint %s: matchers = %+v, want the shared source labels %+v", fp, payload.Matchers, want)
		}
	}

	// The shared relayed fingerprint names both twins: no single original.
	body := `{"target":"billing","createdBy":"qa","comment":"c","duration":"1h","fingerprint":"` + relayed + `"}`
	code, _, resp := getJSON(t, hs.h, http.MethodPost, "/api/v1/silences", body)
	if code != http.StatusBadRequest || resp["errorType"] != errTypeBadData {
		t.Fatalf("shared relayed fingerprint = (%d, %v), want 400", code, resp["errorType"])
	}
	if got := resp["error"].(string); !strings.Contains(got, "shared by 2 alerts") {
		t.Errorf("error = %q, want the shared-by count", got)
	}
}

// cloneLabels copies a label map so the two twin alerts cannot alias one
// map.
func cloneLabels(src map[string]string) map[string]string {
	out := make(map[string]string, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

// TestSilenceCreateCommentAuditStaysOneLine pins that a comment carrying
// newlines and quotes cannot break the audit record: the audit bound strips
// the control characters, so a multi-line comment reaches the record as one
// flattened line, and the JSON and text handlers each keep one decodable
// record per operation.
func TestSilenceCreateCommentAuditStaysOneLine(t *testing.T) {
	hs := readyHarness(t, nil)
	handler := hs.handlerWithLogs(t)

	const comment = "line one\nline two \"quoted\" 'single' \\ backslash"
	// The record carries the comment without its newline: control
	// characters are stripped, quotes and backslashes stay.
	const flattened = "line oneline two \"quoted\" 'single' \\ backslash"
	body := `{"target":"billing","createdBy":"qa-author","comment":` +
		jsonCommentLiteral(comment) + `,"duration":"1h","matchers":[{"name":"a","value":"b"}]}`

	req := httptest.NewRequest(http.MethodPost, "/api/v1/silences", strings.NewReader(body))
	req = req.WithContext(auth.WithSubject(req.Context(), "qa-subject"))
	rec := httptest.NewRecorder()
	handler.createSilence(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}

	// JSON handler: exactly one record line, decodable, comment flattened.
	lines := strings.Split(strings.TrimSpace(hs.logs.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("JSON handler wrote %d lines, want 1 (the comment broke the record):\n%s", len(lines), hs.logs.String())
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
		t.Fatalf("the record is not valid JSON: %v\n%s", err, lines[0])
	}
	if record["comment"] != flattened {
		t.Errorf("comment = %q, want the flattened text %q", record["comment"], flattened)
	}

	// Text handler: a second handler on the same poller without metrics.
	textLogs := &syncBuffer{}
	textHandler, err := New(Options{Poller: hs.poller, Logger: slog.New(slog.NewTextHandler(textLogs, nil))})
	if err != nil {
		t.Fatalf("New text handler: %v", err)
	}
	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/silences", strings.NewReader(body))
	req2 = req2.WithContext(auth.WithSubject(req2.Context(), "qa-subject"))
	rec2 := httptest.NewRecorder()
	textHandler.createSilence(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("text handler status = %d, want 200", rec2.Code)
	}
	textLines := strings.Split(strings.TrimSpace(textLogs.String()), "\n")
	if len(textLines) != 1 {
		t.Fatalf("text handler wrote %d lines, want 1:\n%s", len(textLines), textLogs.String())
	}
	if !strings.Contains(textLines[0], `comment="line oneline two \"quoted\" 'single' \\ backslash"`) {
		t.Errorf("text record = %q, want the flattened comment", textLines[0])
	}
}

// jsonCommentLiteral renders one string as a JSON string literal with the
// escapes a client would send.
func jsonCommentLiteral(s string) string {
	data, err := json.Marshal(s)
	if err != nil {
		return `""`
	}
	return string(data)
}

// TestSilenceCreateAuditSubjectAndRemote pins the audit attributes that come
// from the request: the subject is empty when authentication is off, the
// username passes through as the subject, and the remote attribute carries
// the host without the port, including IPv6 literals and portless
// addresses.
func TestSilenceCreateAuditSubjectAndRemote(t *testing.T) {
	hs := readyHarness(t, nil)
	handler := hs.handlerWithLogs(t)
	const body = `{"target":"billing","createdBy":"qa","comment":"c","duration":"1h","matchers":[{"name":"a","value":"b"}]}`

	// Authentication off: the subject attribute exists but is empty.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/silences", strings.NewReader(body))
	req.RemoteAddr = "192.0.2.10:51515"
	rec := httptest.NewRecorder()
	handler.createSilence(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	record := decodeLastRecord(t, hs.logs.String())
	subject, present := record["subject"].(string)
	if !present || subject != "" {
		t.Errorf("subject = %v (present %v), want the empty string when auth is off", record["subject"], present)
	}
	if record["remote"] != "192.0.2.10" {
		t.Errorf("remote = %v, want the host without the port", record["remote"])
	}

	// An authenticated subject passes through untouched.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/silences", strings.NewReader(body))
	req = req.WithContext(auth.WithSubject(req.Context(), "bearer"))
	req.RemoteAddr = "[2001:db8::10]:443"
	rec = httptest.NewRecorder()
	handler.createSilence(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	record = decodeLastRecord(t, hs.logs.String())
	if record["subject"] != "bearer" {
		t.Errorf("subject = %v, want the authenticated subject", record["subject"])
	}
	if record["remote"] != "2001:db8::10" {
		t.Errorf("remote = %v, want the IPv6 host without brackets and port", record["remote"])
	}

	// A remote address without a port is kept as it is.
	req = httptest.NewRequest(http.MethodPost, "/api/v1/silences", strings.NewReader(body))
	req.RemoteAddr = "192.0.2.10"
	rec = httptest.NewRecorder()
	handler.createSilence(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	record = decodeLastRecord(t, hs.logs.String())
	if record["remote"] != "192.0.2.10" {
		t.Errorf("remote = %v, want the portless address unchanged", record["remote"])
	}
}
