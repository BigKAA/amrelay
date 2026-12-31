// Tests for the typed silence calls and the failover policy of
// single-request operations: request shape, response parsing, 404
// semantics, the UpstreamError mapping, and the rule that a GET may be
// replayed on the next URL after any failure while a write is replayed only
// when the transport never handed a connection to it. Alertmanagers are
// emulated with httptest servers, no real network is touched.
package alertmanager

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// silenceStub emulates one Alertmanager URL for the silence calls: it
// records every request (method, path, query, headers, body) and answers
// with a scriptable status and body.
type silenceStub struct {
	srv     *httptest.Server
	mu      sync.Mutex
	methods map[string]int
	path    string
	query   url.Values
	header  http.Header
	body    string
}

// newSilenceStub starts a stub answering with answer's status (0 means 200)
// and body for every request.
func newSilenceStub(t *testing.T, answer func(r *http.Request) (int, string)) *silenceStub {
	t.Helper()
	s := &silenceStub{methods: map[string]int{}}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.methods[r.Method]++
		s.path = r.URL.Path
		s.query = r.URL.Query()
		s.header = r.Header.Clone()
		s.body = string(raw)
		s.mu.Unlock()
		code, out := answer(r)
		if code == 0 {
			code = http.StatusOK
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = io.WriteString(w, out)
	}))
	t.Cleanup(s.srv.Close)
	return s
}

// deadURL returns a base URL whose server is already closed, so every dial
// fails with connection refused.
func deadURL(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := srv.URL
	srv.Close()
	return url
}

func (s *silenceStub) url() string { return s.srv.URL }

func (s *silenceStub) count(method string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.methods[method]
}

func (s *silenceStub) lastPath() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.path
}

func (s *silenceStub) lastQuery() url.Values {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.query
}

func (s *silenceStub) lastHeader() http.Header {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.header
}

func (s *silenceStub) lastBody() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.body
}

// okAnswer answers 200 with the given body.
func okAnswer(body string) func(*http.Request) (int, string) {
	return func(*http.Request) (int, string) { return http.StatusOK, body }
}

// statusAnswer answers every request with the given status and body.
func statusAnswer(status int, body string) func(*http.Request) (int, string) {
	return func(*http.Request) (int, string) { return status, body }
}

// samplePost is the PostSilence the create tests send.
func samplePost() PostSilence {
	return PostSilence{
		Matchers:  []Matcher{{Name: "alertname", Value: "DiskFull"}},
		StartsAt:  time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC),
		EndsAt:    time.Date(2026, 1, 1, 14, 0, 0, 0, time.UTC),
		CreatedBy: "ops",
		Comment:   "planned maintenance",
	}
}

func TestCreateSilenceRequestShapeAndID(t *testing.T) {
	stub := newSilenceStub(t, okAnswer(`{"silenceID":"sil-abc-123"}`))
	client := mustClient(t, Options{
		URLs:     []string{stub.url()},
		Username: "am",
		Password: "secret",
		Timeout:  5 * time.Second,
	})

	id, err := client.CreateSilence(context.Background(), samplePost())
	if err != nil {
		t.Fatalf("CreateSilence: %v", err)
	}
	if id != "sil-abc-123" {
		t.Errorf("silenceID = %q, want %q", id, "sil-abc-123")
	}
	if got := stub.count(http.MethodPost); got != 1 {
		t.Fatalf("POST requests = %d, want 1", got)
	}
	if got := stub.lastPath(); got != "/api/v2/silences" {
		t.Errorf("path = %q, want /api/v2/silences", got)
	}
	header := stub.lastHeader()
	if got := header.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	if got := header.Get("Authorization"); !strings.HasPrefix(got, "Basic ") {
		t.Errorf("Authorization = %q, want a Basic credential", got)
	}

	var sent PostSilence
	if err := json.Unmarshal([]byte(stub.lastBody()), &sent); err != nil {
		t.Fatalf("decode sent body %q: %v", stub.lastBody(), err)
	}
	want := samplePost()
	if len(sent.Matchers) != 1 || sent.Matchers[0] != want.Matchers[0] {
		t.Errorf("sent matchers = %+v, want %+v", sent.Matchers, want.Matchers)
	}
	if !sent.StartsAt.Equal(want.StartsAt) || !sent.EndsAt.Equal(want.EndsAt) {
		t.Errorf("sent times = %s..%s, want %s..%s", sent.StartsAt, sent.EndsAt, want.StartsAt, want.EndsAt)
	}
	if sent.CreatedBy != want.CreatedBy || sent.Comment != want.Comment {
		t.Errorf("sent author fields = %q/%q, want %q/%q", sent.CreatedBy, sent.Comment, want.CreatedBy, want.Comment)
	}
}

func TestCreateSilenceWithoutSilenceID(t *testing.T) {
	stub := newSilenceStub(t, okAnswer(`{"status":"success"}`))
	client := mustClient(t, Options{URLs: []string{stub.url()}, Timeout: 5 * time.Second})
	if _, err := client.CreateSilence(context.Background(), samplePost()); err == nil {
		t.Fatal("CreateSilence without silenceID in the answer must fail")
	}
}

func TestSilencesListParses(t *testing.T) {
	const payload = `[{"id":"s1","matchers":[{"name":"team","value":"ops","isRegex":false}],` +
		`"createdBy":"ops","comment":"c","status":{"state":"active"}}]`
	stub := newSilenceStub(t, okAnswer(payload))
	client := mustClient(t, Options{URLs: []string{stub.url()}, Timeout: 5 * time.Second})

	silences, err := client.Silences(context.Background())
	if err != nil {
		t.Fatalf("Silences: %v", err)
	}
	if len(silences) != 1 || silences[0].ID != "s1" || silences[0].Status.State != "active" {
		t.Fatalf("silences decoded wrong: %+v", silences)
	}
	if got := stub.count(http.MethodGet); got != 1 {
		t.Errorf("GET requests = %d, want 1", got)
	}
}

func TestGetSilenceParsesAndAnswers404(t *testing.T) {
	stub := newSilenceStub(t, func(r *http.Request) (int, string) {
		if r.URL.Path == "/api/v2/silence/sil-abc" {
			return http.StatusOK, `{"id":"sil-abc","comment":"c","status":{"state":"pending"}}`
		}
		return http.StatusNotFound, `{"error":"not found"}`
	})
	client := mustClient(t, Options{URLs: []string{stub.url()}, Timeout: 5 * time.Second})

	silence, err := client.GetSilence(context.Background(), "sil-abc")
	if err != nil {
		t.Fatalf("GetSilence: %v", err)
	}
	if silence.ID != "sil-abc" || silence.Status.State != "pending" {
		t.Errorf("silence decoded wrong: %+v", silence)
	}

	if _, err := client.GetSilence(context.Background(), "sil-missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetSilence 404 error = %v, want ErrNotFound", err)
	}
}

func TestSilenceCallsRejectInvalidIDs(t *testing.T) {
	stub := newSilenceStub(t, okAnswer(`{}`))
	client := mustClient(t, Options{URLs: []string{stub.url()}, Timeout: 5 * time.Second})

	if _, err := client.GetSilence(context.Background(), "../alerts"); err == nil {
		t.Error("GetSilence with a path-traversal id must fail")
	}
	if err := client.DeleteSilence(context.Background(), "abc?x=1"); err == nil {
		t.Error("DeleteSilence with a query-injection id must fail")
	}
	if got := stub.count(http.MethodGet) + stub.count(http.MethodDelete); got != 0 {
		t.Errorf("a rejected id must never reach Alertmanager, saw %d requests", got)
	}
}

func TestDeleteSilence404IsSuccess(t *testing.T) {
	stub := newSilenceStub(t, statusAnswer(http.StatusNotFound, `{"error":"not found"}`))
	client := mustClient(t, Options{URLs: []string{stub.url()}, Timeout: 5 * time.Second})
	if err := client.DeleteSilence(context.Background(), "sil-abc"); err != nil {
		t.Fatalf("DeleteSilence on 404 = %v, want nil", err)
	}
}

func TestUpstreamNon2xxBecomesUpstreamError(t *testing.T) {
	stub := newSilenceStub(t, statusAnswer(http.StatusBadRequest, `{"error":"bad matchers"}`))
	client := mustClient(t, Options{URLs: []string{stub.url()}, Timeout: 5 * time.Second})

	_, err := client.CreateSilence(context.Background(), samplePost())
	var ue *UpstreamError
	if !errors.As(err, &ue) {
		t.Fatalf("CreateSilence error = %v, want *UpstreamError", err)
	}
	if ue.StatusCode != http.StatusBadRequest || ue.Message != "bad matchers" {
		t.Errorf("UpstreamError = %+v, want status 400 message %q", ue, "bad matchers")
	}

	// A non-JSON body yields an empty message, not the raw body.
	stub2 := newSilenceStub(t, statusAnswer(http.StatusBadGateway, `<html>bad gateway</html>`))
	client2 := mustClient(t, Options{URLs: []string{stub2.url()}, Timeout: 5 * time.Second})
	_, err = client2.Silences(context.Background())
	if !errors.As(err, &ue) || ue.StatusCode != http.StatusBadGateway || ue.Message != "" {
		t.Errorf("Silences error = %v (%+v), want UpstreamError 502 with empty message", err, ue)
	}
	if !errors.Is(err, ErrAllDown) {
		t.Errorf("a list where every URL failed must wrap ErrAllDown, got %v", err)
	}
}

func TestRedirectIsAnUpstreamError(t *testing.T) {
	// The shared transport never follows redirects, so the 302 surfaces as
	// the last response and must be an error without a message.
	stub := newSilenceStub(t, statusAnswer(http.StatusFound, ""))
	client := mustClient(t, Options{URLs: []string{stub.url()}, Timeout: 5 * time.Second})

	_, err := client.Silences(context.Background())
	var ue *UpstreamError
	if !errors.As(err, &ue) || ue.StatusCode != http.StatusFound || ue.Message != "" {
		t.Errorf("Silences error = %v (%+v), want UpstreamError 302 with empty message", err, ue)
	}

	err = client.DeleteSilence(context.Background(), "sil-abc")
	if !errors.As(err, &ue) || ue.StatusCode != http.StatusFound {
		t.Errorf("DeleteSilence error = %v, want UpstreamError 302", err)
	}
}

func TestGETFailsOverAfterAnyError(t *testing.T) {
	failing := newSilenceStub(t, statusAnswer(http.StatusInternalServerError, `{"error":"boom"}`))
	healthy := newSilenceStub(t, okAnswer(`[]`))
	client := mustClient(t, Options{
		URLs:    []string{failing.url(), healthy.url()},
		Timeout: 5 * time.Second,
	})

	silences, err := client.Silences(context.Background())
	if err != nil {
		t.Fatalf("Silences with a failing first URL: %v", err)
	}
	if len(silences) != 0 {
		t.Errorf("silences = %+v, want empty", silences)
	}
	if got := healthy.count(http.MethodGet); got != 1 {
		t.Errorf("second URL GET requests = %d, want 1", got)
	}
}

func TestGETFailsOverAfterDialError(t *testing.T) {
	healthy := newSilenceStub(t, okAnswer(`[]`))
	client := mustClient(t, Options{
		URLs:    []string{deadURL(t), healthy.url()},
		Timeout: 5 * time.Second,
	})
	if _, err := client.Silences(context.Background()); err != nil {
		t.Fatalf("Silences with a dead first URL: %v", err)
	}
	if got := healthy.count(http.MethodGet); got != 1 {
		t.Errorf("second URL GET requests = %d, want 1", got)
	}
}

func TestPOSTFailsOverAfterDialError(t *testing.T) {
	healthy := newSilenceStub(t, okAnswer(`{"silenceID":"s2"}`))
	client := mustClient(t, Options{
		URLs:    []string{deadURL(t), healthy.url()},
		Timeout: 5 * time.Second,
	})
	id, err := client.CreateSilence(context.Background(), samplePost())
	if err != nil {
		t.Fatalf("CreateSilence with a dead first URL: %v", err)
	}
	if id != "s2" {
		t.Errorf("silenceID = %q, want s2", id)
	}
	if got := healthy.count(http.MethodPost); got != 1 {
		t.Errorf("second URL POST requests = %d, want 1", got)
	}
}

func TestWriteTimeoutIsNotReplayedOnNextURL(t *testing.T) {
	stalled := newSilenceStub(t, func(*http.Request) (int, string) {
		time.Sleep(time.Second)
		return http.StatusOK, `{"silenceID":"s"}`
	})
	second := newSilenceStub(t, okAnswer(`{"silenceID":"s2"}`))
	client := mustClient(t, Options{
		URLs:    []string{stalled.url(), second.url()},
		Timeout: 150 * time.Millisecond,
	})

	_, err := client.CreateSilence(context.Background(), samplePost())
	if err == nil {
		t.Fatal("CreateSilence past the timeout must fail")
	}
	if errors.Is(err, ErrAllDown) {
		t.Errorf("a write that reached a server must not report ErrAllDown, got %v", err)
	}
	if got := second.count(http.MethodPost); got != 0 {
		t.Errorf("second URL saw %d POST requests, want 0: a timed-out write must not be replayed", got)
	}
}

func TestWrite5xxIsNotReplayedOnNextURL(t *testing.T) {
	failing := newSilenceStub(t, statusAnswer(http.StatusInternalServerError, `{"error":"boom"}`))
	second := newSilenceStub(t, okAnswer(`{"silenceID":"s2"}`))
	client := mustClient(t, Options{
		URLs:    []string{failing.url(), second.url()},
		Timeout: 5 * time.Second,
	})

	_, err := client.CreateSilence(context.Background(), samplePost())
	var ue *UpstreamError
	if !errors.As(err, &ue) || ue.StatusCode != http.StatusInternalServerError {
		t.Fatalf("CreateSilence error = %v, want UpstreamError 500", err)
	}
	if errors.Is(err, ErrAllDown) {
		t.Errorf("a write that reached a server must not report ErrAllDown, got %v", err)
	}
	if got := second.count(http.MethodPost); got != 0 {
		t.Errorf("second URL saw %d POST requests, want 0", got)
	}
}

// TestPOSTAfterPostHandshakeTLSAlertIsNotReplayed pins the TLS 1.3 shape of
// a rejected write: with a server that requires a client certificate and a
// client that presents none, the peer's alert ("certificate required")
// arrives only after the client completed the handshake and wrote the
// request (the hook order on Go 1.25 is TLSHandshakeDone(ok) -> GotConn ->
// WroteHeaders -> error). The transport handed a connection over and the
// bytes left the process, so under the connection-based replay policy the
// write is never replayed on the next URL - replaying here could duplicate
// an operation whose bytes the peer already received. A handshake that
// fails outright (an untrusted certificate) never hands a connection over
// and is replayed instead; TestPOSTTLSHandshakeFailureIsReplayed pins that.
func TestPOSTAfterPostHandshakeTLSAlertIsNotReplayed(t *testing.T) {
	rejecting := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"silenceID":"never-reached"}`))
	}))
	rejecting.TLS = &tls.Config{
		MinVersion: tls.VersionTLS12,
		ClientAuth: tls.RequireAndVerifyClientCert,
	}
	rejecting.StartTLS()
	t.Cleanup(rejecting.Close)

	healthy := newSilenceStub(t, okAnswer(`{"silenceID":"s2"}`))
	client := mustClient(t, Options{
		URLs:    []string{rejecting.URL, healthy.url()},
		Timeout: 5 * time.Second,
		CAFile:  writeCertPEM(t, rejecting),
	})

	if _, err := client.CreateSilence(context.Background(), samplePost()); err == nil {
		t.Fatal("CreateSilence against a server rejecting the client certificate must fail")
	}
	if got := healthy.count(http.MethodPost); got != 0 {
		t.Errorf("second URL saw %d POST requests, want 0: the request was written before the alert arrived", got)
	}
}

func TestEveryURLDownWrapsErrAllDown(t *testing.T) {
	client := mustClient(t, Options{
		URLs:    []string{deadURL(t), deadURL(t)},
		Timeout: 2 * time.Second,
	})
	if _, err := client.Silences(context.Background()); !errors.Is(err, ErrAllDown) {
		t.Errorf("Silences error = %v, want ErrAllDown", err)
	}
	if err := client.DeleteSilence(context.Background(), "sil-abc"); !errors.Is(err, ErrAllDown) {
		t.Errorf("DeleteSilence error = %v, want ErrAllDown", err)
	}
}

func TestSingleRequestCancellation(t *testing.T) {
	stub := newSilenceStub(t, okAnswer(`[]`))
	client := mustClient(t, Options{URLs: []string{stub.url()}, Timeout: 5 * time.Second})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.Silences(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Silences with a canceled context = %v, want context.Canceled", err)
	}
	if got := stub.count(http.MethodGet); got != 0 {
		t.Errorf("canceled context produced %d requests, want 0", got)
	}
}
