// Adversarial tests for the single-request replay policy and the facade
// forwarder: a write whose connection was closed after the server read the
// body is never replayed, a write failing at the TLS handshake is replayed,
// a write dying on a reused keep-alive connection is never replayed while a
// GET under the same failure is, 429 answers and cancelled contexts stop the
// loop, the upstream error message stays capped over a real HTTP round trip,
// and Forward carries the raw query and the caller's content type
// byte-for-byte.
package alertmanager

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// rawQueryStub emulates one Alertmanager URL and records the RAW query
// string of the last request (the silenceStub records the decoded form,
// which cannot pin byte-exact forwarding).
type rawQueryStub struct {
	srv      *httptest.Server
	mu       sync.Mutex
	lastRaw  string
	lastPath string
	lastCT   string
	posts    int
	deletes  int
	gets     int
}

func newRawQueryStub(t *testing.T, answer func(r *http.Request) (int, string)) *rawQueryStub {
	t.Helper()
	s := &rawQueryStub{}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		s.mu.Lock()
		s.lastRaw = r.URL.RawQuery
		s.lastPath = r.URL.Path
		s.lastCT = r.Header.Get("Content-Type")
		switch r.Method {
		case http.MethodPost:
			s.posts++
		case http.MethodDelete:
			s.deletes++
		case http.MethodGet:
			s.gets++
		}
		s.mu.Unlock()
		code, out := http.StatusOK, `{}`
		if answer != nil {
			code, out = answer(r)
			if code == 0 {
				code = http.StatusOK
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = io.WriteString(w, out)
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *rawQueryStub) url() string { return s.srv.URL }

func (s *rawQueryStub) snapshot() (rawQuery, path, contentType string, posts, deletes, gets int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastRaw, s.lastPath, s.lastCT, s.posts, s.deletes, s.gets
}

// readBodyThenClose emulates an Alertmanager that reads the whole request
// body, then closes the connection without answering: the write reached a
// server, so a replay would duplicate it.
func readBodyThenClose(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		hj, ok := w.(http.Hijacker)
		if !ok {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		conn, _, err := hj.Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestPOSTReadThenDisconnectIsNotReplayed pins the write replay policy for
// the hardest shape: the server received and read the body and then dropped
// the connection without answering. The transport handed a connection over,
// so neither POST nor DELETE may be replayed on the second URL.
func TestPOSTReadThenDisconnectIsNotReplayed(t *testing.T) {
	hijack := readBodyThenClose(t)
	fallback := newRawQueryStub(t, func(*http.Request) (int, string) {
		return http.StatusOK, `{"silenceID":"replayed"}`
	})
	client := mustClient(t, Options{
		URLs:    []string{hijack.URL, fallback.url()},
		Timeout: 5 * time.Second,
	})

	if _, err := client.CreateSilence(context.Background(), samplePost()); err == nil {
		t.Fatal("CreateSilence against a server that dropped the connection must fail")
	}
	_, _, _, posts, _, _ := fallback.snapshot()
	if posts != 0 {
		t.Errorf("the dropped POST was replayed %d times on the second URL, want 0", posts)
	}

	if err := client.DeleteSilence(context.Background(), "sil-abc"); err == nil {
		t.Fatal("DeleteSilence against a server that dropped the connection must fail")
	}
	_, _, _, _, deletes, _ := fallback.snapshot()
	if deletes != 0 {
		t.Errorf("the dropped DELETE was replayed %d times on the second URL, want 0", deletes)
	}
}

// keepAliveDropStub answers the first request of the connection with 200
// (so the transport pools the keep-alive connection) and drops every further
// request by hijacking the connection and closing it after the request was
// fully written and read: the write reached a server, a replay would
// duplicate it.
func keepAliveDropStub(t *testing.T, firstAnswer string) *httptest.Server {
	t.Helper()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, firstAnswer)
			return
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		conn, _, err := hj.Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestWriteOnReusedConnectionIsNotReplayed pins the write replay policy for
// a reused keep-alive connection: the first POST succeeds and pools the
// connection, the second POST reuses it and the server drops the connection
// after reading the request. The transport handed a connection over, so the
// failed write is never replayed on the second URL.
func TestWriteOnReusedConnectionIsNotReplayed(t *testing.T) {
	dropping := keepAliveDropStub(t, `{"silenceID":"first"}`)
	fallback := newRawQueryStub(t, func(*http.Request) (int, string) {
		return http.StatusOK, `{"silenceID":"replayed"}`
	})
	client := mustClient(t, Options{
		URLs:    []string{dropping.URL, fallback.url()},
		Timeout: 5 * time.Second,
	})

	id, err := client.CreateSilence(context.Background(), samplePost())
	if err != nil || id != "first" {
		t.Fatalf("the first CreateSilence = (%q, %v), want success on the first URL", id, err)
	}
	if _, err := client.CreateSilence(context.Background(), samplePost()); err == nil {
		t.Fatal("the second CreateSilence on a dropped connection must fail")
	}
	if _, _, _, posts, deletes, _ := fallback.snapshot(); posts != 0 || deletes != 0 {
		t.Errorf("the dropped write on a reused connection was replayed (posts=%d, deletes=%d), want none", posts, deletes)
	}

	// DELETE follows the same rule on the already-warmed connection.
	if err := client.DeleteSilence(context.Background(), "sil-abc"); err == nil {
		t.Fatal("the DELETE on a dropped connection must fail")
	}
	if _, _, _, posts, deletes, _ := fallback.snapshot(); posts != 0 || deletes != 0 {
		t.Errorf("the dropped DELETE on a reused connection was replayed (posts=%d, deletes=%d), want none", posts, deletes)
	}
}

// TestGETOnReusedConnectionIsReplayed pins that a GET is replayed on the
// next URL even when it died on a pooled keep-alive connection after being
// written: reads have no side effects, so the connection-based exception
// does not apply to them.
func TestGETOnReusedConnectionIsReplayed(t *testing.T) {
	dropping := keepAliveDropStub(t, `[]`)
	fallback := newRawQueryStub(t, func(*http.Request) (int, string) {
		return http.StatusOK, `[]`
	})
	client := mustClient(t, Options{
		URLs:    []string{dropping.URL, fallback.url()},
		Timeout: 5 * time.Second,
	})

	if _, err := client.Silences(context.Background()); err != nil {
		t.Fatalf("the first Silences call = %v, want success on the first URL", err)
	}
	if _, err := client.Silences(context.Background()); err != nil {
		t.Fatalf("Silences past a dropped reused connection: %v, want the fallback answer", err)
	}
	if _, _, _, _, _, gets := fallback.snapshot(); gets != 1 {
		t.Errorf("second URL GET requests = %d, want 1: a GET is always replayed", gets)
	}
}

// TestPOSTTLSHandshakeFailureIsReplayed pins that a write which never got
// past the TLS handshake is replayed on the next URL: the first server runs
// TLS with a certificate the client does not trust, so the handshake fails
// and the transport never hands a connection to the request - not a single
// byte of it was written anywhere.
func TestPOSTTLSHandshakeFailureIsReplayed(t *testing.T) {
	tlsStub := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"silenceID":"never-reached"}`)
	}))
	t.Cleanup(tlsStub.Close)

	healthy := newRawQueryStub(t, func(*http.Request) (int, string) {
		return http.StatusOK, `{"silenceID":"s2"}`
	})
	client := mustClient(t, Options{
		URLs:    []string{tlsStub.URL, healthy.url()},
		Timeout: 5 * time.Second,
	})

	id, err := client.CreateSilence(context.Background(), samplePost())
	if err != nil {
		t.Fatalf("CreateSilence past an untrusted TLS endpoint: %v", err)
	}
	if id != "s2" {
		t.Errorf("silenceID = %q, want the second URL's answer", id)
	}
	_, _, _, posts, _, _ := healthy.snapshot()
	if posts != 1 {
		t.Errorf("second URL POST requests = %d, want 1: a failed handshake must be replayed", posts)
	}
}

// TestWrite429IsNotReplayed pins that a rate-limited write (the server
// answered) stops the loop for POST and DELETE, and that the error carries
// Alertmanager's own status without being dressed up as an outage.
func TestWrite429IsNotReplayed(t *testing.T) {
	rateLimited := newRawQueryStub(t, func(*http.Request) (int, string) {
		return http.StatusTooManyRequests, `{"error":"rate limited"}`
	})
	fallback := newRawQueryStub(t, func(*http.Request) (int, string) {
		return http.StatusOK, `{"silenceID":"replayed"}`
	})
	client := mustClient(t, Options{
		URLs:    []string{rateLimited.url(), fallback.url()},
		Timeout: 5 * time.Second,
	})

	_, err := client.CreateSilence(context.Background(), samplePost())
	var ue *UpstreamError
	if !errors.As(err, &ue) || ue.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("CreateSilence error = %v, want UpstreamError 429", err)
	}
	if errors.Is(err, ErrAllDown) {
		t.Error("a 429 answer is not an outage and must not wrap ErrAllDown")
	}
	_, _, _, posts, _, _ := fallback.snapshot()
	if posts != 0 {
		t.Errorf("the 429 POST was replayed %d times on the second URL, want 0", posts)
	}

	if err := client.DeleteSilence(context.Background(), "sil-abc"); !errors.As(err, &ue) || ue.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("DeleteSilence error = %v, want UpstreamError 429", err)
	}
	_, _, _, _, deletes, _ := fallback.snapshot()
	if deletes != 0 {
		t.Errorf("the 429 DELETE was replayed %d times on the second URL, want 0", deletes)
	}
}

// TestDELETEFailsOverAfterDialError pins the connect-phase failover for
// DELETE: a dead first URL must not swallow the delete.
func TestDELETEFailsOverAfterDialError(t *testing.T) {
	healthy := newRawQueryStub(t, nil)
	client := mustClient(t, Options{
		URLs:    []string{deadURL(t), healthy.url()},
		Timeout: 5 * time.Second,
	})
	if err := client.DeleteSilence(context.Background(), "sil-abc"); err != nil {
		t.Fatalf("DeleteSilence past a dead first URL: %v", err)
	}
	_, _, _, _, deletes, _ := healthy.snapshot()
	if deletes != 1 {
		t.Errorf("second URL DELETE requests = %d, want 1", deletes)
	}
}

// TestContextCancelledBetweenURLsStopsTheLoop pins that a cancelled context
// is shutdown, not an outage: the first URL's failure must not be retried on
// the second URL, and the answer reports the cancellation instead of
// ErrAllDown.
func TestContextCancelledBetweenURLsStopsTheLoop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	second := newRawQueryStub(t, func(*http.Request) (int, string) {
		return http.StatusOK, `[]`
	})
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cancel() // the context dies while the first URL is being served
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(first.Close)

	client := mustClient(t, Options{
		URLs:    []string{first.URL, second.url()},
		Timeout: 5 * time.Second,
	})

	if _, err := client.Silences(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Silences error = %v, want context.Canceled", err)
	}
	_, _, _, _, _, gets := second.snapshot()
	if gets != 0 {
		t.Errorf("the cancelled request reached the second URL %d times, want 0", gets)
	}
	if err := client.DeleteSilence(ctx, "sil-abc"); !errors.Is(err, context.Canceled) {
		t.Errorf("DeleteSilence error = %v, want context.Canceled without any request", err)
	}
}

// TestUpstreamMessageCappedOverHTTP pins the message handling of
// UpstreamError over a real round trip: a 10 000 character error field with
// control characters arrives as 500 clean runes.
func TestUpstreamMessageCappedOverHTTP(t *testing.T) {
	value := strings.Repeat("a", 400) + "\u0007\u001b\n" + strings.Repeat("b", 10000)
	body, err := json.Marshal(map[string]string{"error": value})
	if err != nil {
		t.Fatalf("marshal stub body: %v", err)
	}
	stub := newSilenceStub(t, statusAnswer(http.StatusBadRequest, string(body)))
	client := mustClient(t, Options{URLs: []string{stub.url()}, Timeout: 5 * time.Second})

	_, err = client.Silences(context.Background())
	var ue *UpstreamError
	if !errors.As(err, &ue) {
		t.Fatalf("Silences error = %v, want UpstreamError", err)
	}
	if ue.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", ue.StatusCode)
	}
	if len([]rune(ue.Message)) != maxUpstreamMessageChars {
		t.Errorf("message length = %d, want %d", len([]rune(ue.Message)), maxUpstreamMessageChars)
	}
	for _, r := range ue.Message {
		if r < 0x20 || r == 0x7f {
			t.Errorf("message contains control character %q", r)
		}
	}
	want := strings.Repeat("a", 400) + strings.Repeat("b", 100)
	if ue.Message != want {
		t.Errorf("message = %.80s..., want the stripped and capped prefix", ue.Message)
	}
}

// TestForwardQueryAndContentTypePassThrough pins the forwarder's fidelity
// contract over the wire: the raw query is forwarded byte-for-byte (the
// Alertmanager filter parameters active=false and silenced=true among them)
// and the caller's Content-Type reaches the upstream as it came.
func TestForwardQueryAndContentTypePassThrough(t *testing.T) {
	stub := newRawQueryStub(t, okAnswer(`[]`))
	client := mustClient(t, Options{URLs: []string{stub.url()}, Timeout: 5 * time.Second})

	const rawQuery = "active=false&silenced=true&filter=team%3D%22ops%22&probe=x%20y%2Fz"
	if _, err := client.Forward(context.Background(), http.MethodGet, "/api/v2/silences?"+rawQuery, nil, ""); err != nil {
		t.Fatalf("Forward silences: %v", err)
	}
	gotQuery, gotPath, _, _, _, _ := stub.snapshot()
	if gotPath != "/api/v2/silences" {
		t.Errorf("upstream path = %q, want /api/v2/silences", gotPath)
	}
	if gotQuery != rawQuery {
		t.Errorf("upstream raw query = %q, want %q unchanged", gotQuery, rawQuery)
	}

	if _, err := client.Forward(context.Background(), http.MethodGet, "/api/v2/alerts?active=false&silenced=true", nil, ""); err != nil {
		t.Fatalf("Forward alerts: %v", err)
	}
	gotQuery, gotPath, _, _, _, _ = stub.snapshot()
	if gotPath != "/api/v2/alerts" || gotQuery != "active=false&silenced=true" {
		t.Errorf("alerts forward = (%q, %q), want the raw query unchanged", gotPath, gotQuery)
	}

	const body = `{"matchers":[{"name":"alertname","value":"DiskFull"}],"comment":"c"}`
	if _, err := client.Forward(context.Background(), http.MethodPost, "/api/v2/silences", []byte(body), "text/plain"); err != nil {
		t.Fatalf("Forward create: %v", err)
	}
	_, gotPath, gotCT, _, _, _ := stub.snapshot()
	if gotCT != "text/plain" {
		t.Errorf("upstream Content-Type = %q, want the caller's text/plain", gotCT)
	}
	if gotPath != "/api/v2/silences" {
		t.Errorf("upstream path = %q, want /api/v2/silences", gotPath)
	}
}
