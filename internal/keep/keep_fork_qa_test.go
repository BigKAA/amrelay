// QA tests for the generic event path (fork mode): the failure shapes the
// dispatcher meets in production - a per-request timeout, a redirect answer
// and a garbage 2xx body - must keep the API key and response bodies out of
// every error text, exactly like the classic path (keep_qa_test.go).
package keep

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestQAGenericTimeoutErrorStaysSecretFree pins the timeout path of the
// generic endpoint: the error is retryable, names the timeout and never
// quotes the API key.
func TestQAGenericTimeoutErrorStaysSecretFree(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(5 * time.Second):
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)

	c := mustClient(t, Options{URL: srv.URL, APIKey: testAPIKey, Timeout: 150 * time.Millisecond})
	err := sendGeneric(t, c, Provider{ID: "prov-fork"}, `[{"id":"TimeoutProbe"}]`)
	if err == nil {
		t.Fatal("send succeeded past the client timeout, want an error")
	}
	if !Retryable(err) {
		t.Errorf("err = %v, want a retryable timeout", err)
	}
	if !strings.Contains(err.Error(), "Timeout") && !strings.Contains(err.Error(), "deadline") {
		t.Errorf("err = %v, want it to name the timeout", err)
	}
	sweepAPIKey(t, err, "generic timeout")
}

// TestQAGenericRedirectErrorStaysSecretFree pins the redirect path of the
// generic endpoint: the 302 surfaces as a permanent HTTPError carrying no
// API key, and the redirect target is never contacted.
func TestQAGenericRedirectErrorStaysSecretFree(t *testing.T) {
	t.Parallel()
	target := &capturedRequest{}
	targetSrv := httptest.NewServer(captureHandler(target, http.StatusAccepted, "{}"))
	t.Cleanup(targetSrv.Close)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, targetSrv.URL+"/login", http.StatusFound)
	}))
	t.Cleanup(srv.Close)

	c := mustClient(t, Options{URL: srv.URL, APIKey: testAPIKey, Timeout: 5 * time.Second})
	err := sendGeneric(t, c, Provider{ID: "prov-fork"}, `[{"id":"RedirectProbe"}]`)
	if err == nil {
		t.Fatal("send followed a redirect, want an error")
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusFound {
		t.Fatalf("err = %v, want an *HTTPError with status 302", err)
	}
	if Retryable(err) {
		t.Errorf("a 302 must be permanent, Retryable(%v) = true", err)
	}
	if target.requests != 0 {
		t.Errorf("redirect target received %d requests, want 0", target.requests)
	}
	sweepAPIKey(t, err, "generic redirect")
}

// TestQAGenericGarbageAcceptedBodyIsIgnored pins the success path of the
// generic endpoint with a garbage body: a 2xx answer counts as delivered and
// the body is never inspected, so its content cannot leak anywhere.
func TestQAGenericGarbageAcceptedBodyIsIgnored(t *testing.T) {
	t.Parallel()
	const secretGarbage = "qa-keep-generic-garbage-secret-4477"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("<html>" + secretGarbage + "</html>"))
	}))
	t.Cleanup(srv.Close)

	c := mustClient(t, Options{URL: srv.URL, APIKey: testAPIKey, Timeout: 5 * time.Second})
	if err := sendGeneric(t, c, Provider{ID: "prov-fork"}, `[{"id":"GarbageProbe"}]`); err != nil {
		t.Fatalf("SendGenericEvent: %v", err)
	}
}
