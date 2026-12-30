// Tests for the Keep API client: request shape, status code handling, the
// retryable classification, TLS and constructor validation. Everything runs
// against httptest servers, no real network is touched.
package keep

import (
	"context"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

const testAPIKey = "keep-api-key-for-tests"

// validOptions returns options that New accepts, pointing at example.com.
func validOptions() Options {
	return Options{
		URL:     "http://keep.example:8080",
		APIKey:  testAPIKey,
		Timeout: 5 * time.Second,
	}
}

// mustClient builds a client from already valid options.
func mustClient(t *testing.T, opts Options) *Client {
	t.Helper()
	c, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// capturedRequest is what the test servers record about a request.
type capturedRequest struct {
	path     string
	query    url.Values
	header   http.Header
	body     string
	requests int
}

// captureHandler records every request and answers with status and body.
func captureHandler(cap *capturedRequest, status int, body string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cap.requests++
		cap.path = r.URL.Path
		cap.query = r.URL.Query()
		cap.header = r.Header.Clone()
		raw, _ := io.ReadAll(r.Body)
		cap.body = string(raw)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	})
}

// sendOne performs one SendPrometheusEvent with a short deadline.
func sendOne(t *testing.T, c *Client, provider Provider, body string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.SendPrometheusEvent(ctx, provider, []byte(body))
}

// TestSendRequestShape pins the request the client produces: POST to
// {base}/alerts/event/prometheus with the fixed headers and the body passed
// through unchanged.
func TestSendRequestShape(t *testing.T) {
	t.Parallel()
	cap := &capturedRequest{}
	srv := httptest.NewServer(captureHandler(cap, http.StatusAccepted, "{}"))
	t.Cleanup(srv.Close)

	c := mustClient(t, Options{URL: srv.URL, APIKey: testAPIKey, Timeout: 5 * time.Second, UserAgent: "amrelay/test"})
	payload := `{"version":"4","alerts":[]}`
	if err := sendOne(t, c, Provider{}, payload); err != nil {
		t.Fatalf("SendPrometheusEvent: %v", err)
	}

	if cap.requests != 1 {
		t.Fatalf("requests = %d, want 1", cap.requests)
	}
	if cap.path != "/alerts/event/prometheus" {
		t.Errorf("path = %q, want /alerts/event/prometheus", cap.path)
	}
	if got := cap.header.Get("X-API-KEY"); got != testAPIKey {
		t.Errorf("X-API-KEY = %q, want the api key", got)
	}
	if got := cap.header.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	if got := cap.header.Get("Accept"); got != "application/json" {
		t.Errorf("Accept = %q, want application/json", got)
	}
	if got := cap.header.Get("User-Agent"); got != "amrelay/test" {
		t.Errorf("User-Agent = %q, want amrelay/test", got)
	}
	if got := cap.header.Get("Authorization"); got != "" {
		t.Errorf("Authorization = %q, want unset", got)
	}
	if cap.body != payload {
		t.Errorf("body = %q, want the payload unchanged", cap.body)
	}
	if q := cap.query.Encode(); q != "" {
		t.Errorf("query = %q, want none without a provider", q)
	}
}

// TestSendPathPrefixKept checks that a path prefix of the base URL is kept.
func TestSendPathPrefixKept(t *testing.T) {
	t.Parallel()
	cap := &capturedRequest{}
	srv := httptest.NewServer(captureHandler(cap, http.StatusAccepted, "{}"))
	t.Cleanup(srv.Close)

	c := mustClient(t, Options{URL: srv.URL + "/keep-prefix", APIKey: testAPIKey, Timeout: 5 * time.Second})
	if err := sendOne(t, c, Provider{}, "{}"); err != nil {
		t.Fatalf("SendPrometheusEvent: %v", err)
	}
	if cap.path != "/keep-prefix/alerts/event/prometheus" {
		t.Errorf("path = %q, want the prefix kept", cap.path)
	}
}

// TestSendProviderQuery covers the provider_id and provider_name query
// parameters in both single forms, together and absent.
func TestSendProviderQuery(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		provider Provider
		wantID   string
		wantName string
		wantKeys int
	}{
		{"none", Provider{}, "", "", 0},
		{"id only", Provider{ID: "prov-1"}, "prov-1", "", 1},
		{"name only", Provider{Name: "Prometheus"}, "", "Prometheus", 1},
		{"both", Provider{ID: "prov-1", Name: "Prometheus"}, "prov-1", "Prometheus", 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cap := &capturedRequest{}
			srv := httptest.NewServer(captureHandler(cap, http.StatusAccepted, "{}"))
			t.Cleanup(srv.Close)

			c := mustClient(t, Options{URL: srv.URL, APIKey: testAPIKey, Timeout: 5 * time.Second})
			if err := sendOne(t, c, tc.provider, "{}"); err != nil {
				t.Fatalf("SendPrometheusEvent: %v", err)
			}
			if got := cap.query.Get("provider_id"); got != tc.wantID {
				t.Errorf("provider_id = %q, want %q", got, tc.wantID)
			}
			if got := cap.query.Get("provider_name"); got != tc.wantName {
				t.Errorf("provider_name = %q, want %q", got, tc.wantName)
			}
			if len(cap.query) != tc.wantKeys {
				t.Errorf("query has %d parameters (%v), want %d", len(cap.query), cap.query, tc.wantKeys)
			}
		})
	}
}

// TestSendStatusCodes walks the status code handling: 2xx succeeds, every
// other code fails with an HTTPError carrying the status.
func TestSendStatusCodes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		status int
		wantOK bool
	}{
		{http.StatusOK, true},
		{http.StatusAccepted, true},
		{http.StatusNoContent, true},
		{http.StatusBadRequest, false},
		{http.StatusUnauthorized, false},
		{http.StatusForbidden, false},
		{http.StatusNotFound, false},
		{http.StatusRequestTimeout, false},
		{http.StatusConflict, false},
		{http.StatusTooManyRequests, false},
		{http.StatusInternalServerError, false},
		{http.StatusBadGateway, false},
		{http.StatusServiceUnavailable, false},
	}
	for _, tc := range cases {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(captureHandler(&capturedRequest{}, tc.status, "answer body"))
			t.Cleanup(srv.Close)

			c := mustClient(t, Options{URL: srv.URL, APIKey: testAPIKey, Timeout: 5 * time.Second})
			err := sendOne(t, c, Provider{}, "{}")
			if tc.wantOK {
				if err != nil {
					t.Fatalf("SendPrometheusEvent with status %d: %v", tc.status, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("SendPrometheusEvent with status %d succeeded, want an error", tc.status)
			}
			var httpErr *HTTPError
			if !errors.As(err, &httpErr) {
				t.Fatalf("err = %v, want an *HTTPError", err)
			}
			if httpErr.StatusCode != tc.status {
				t.Errorf("StatusCode = %d, want %d", httpErr.StatusCode, tc.status)
			}
			if !strings.Contains(err.Error(), "status") {
				t.Errorf("err text %q does not name the status", err.Error())
			}
			// The body of the answer must never appear in the error text.
			if strings.Contains(err.Error(), "answer body") {
				t.Errorf("err text %q leaks the response body", err.Error())
			}
		})
	}
}

// TestRetryableClassifications pins the retryable classification: network
// errors, 5xx, 408 and 429 retry; other 4xx and 3xx do not.
func TestRetryableClassifications(t *testing.T) {
	t.Parallel()
	retryable := []int{
		http.StatusRequestTimeout,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusNotImplemented,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
	}
	for _, status := range retryable {
		err := &HTTPError{StatusCode: status}
		if !Retryable(err) {
			t.Errorf("status %d classified as permanent, want retryable", status)
		}
	}
	permanent := []int{
		http.StatusBadRequest,
		http.StatusUnauthorized,
		http.StatusForbidden,
		http.StatusNotFound,
		http.StatusMethodNotAllowed,
		http.StatusConflict,
		http.StatusGone,
		http.StatusPreconditionFailed,
		http.StatusUnsupportedMediaType,
	}
	for _, status := range permanent {
		err := &HTTPError{StatusCode: status}
		if Retryable(err) {
			t.Errorf("status %d classified as retryable, want permanent", status)
		}
	}
	if Retryable(nil) {
		t.Error("nil error classified as retryable")
	}
	if !Retryable(errors.New("dial tcp: connection refused")) {
		t.Error("a plain network error must be retryable")
	}
	if !Retryable(&net.OpError{Op: "dial", Err: errors.New("refused")}) {
		t.Error("an op error must be retryable")
	}
	if !Retryable(context.DeadlineExceeded) {
		t.Error("context deadline must be retryable")
	}
	if !Retryable(context.Canceled) {
		t.Error("context cancellation must be retryable")
	}
}

// TestRedirectsNotFollowed checks that a 3xx answer is an error and the
// redirect target is never contacted.
func TestRedirectsNotFollowed(t *testing.T) {
	t.Parallel()
	target := &capturedRequest{}
	targetSrv := httptest.NewServer(captureHandler(target, http.StatusAccepted, "{}"))
	t.Cleanup(targetSrv.Close)

	redirect := &capturedRequest{}
	redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirect.requests++
		http.Redirect(w, r, targetSrv.URL+"/elsewhere", http.StatusFound)
	}))
	t.Cleanup(redirectSrv.Close)

	c := mustClient(t, Options{URL: redirectSrv.URL, APIKey: testAPIKey, Timeout: 5 * time.Second})
	err := sendOne(t, c, Provider{}, "{}")
	if err == nil {
		t.Fatal("SendPrometheusEvent followed a redirect, want an error")
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusFound {
		t.Fatalf("err = %v, want an *HTTPError with status 302", err)
	}
	if Retryable(err) {
		t.Errorf("a 3xx must be permanent, Retryable(%v) = true", err)
	}
	if target.requests != 0 {
		t.Errorf("redirect target received %d requests, want 0", target.requests)
	}
}

// TestNetworkErrorIsRetryable points the client at a closed port: the send
// fails with a network error that classifies as retryable.
func TestNetworkErrorIsRetryable(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	c := mustClient(t, Options{URL: "http://" + addr, APIKey: testAPIKey, Timeout: 2 * time.Second})
	err = sendOne(t, c, Provider{}, "{}")
	if err == nil {
		t.Fatal("send to a closed port succeeded, want an error")
	}
	if !Retryable(err) {
		t.Errorf("err = %v, want a retryable network error", err)
	}
}

// TestContextCancellationIsRetryableAndPrompt checks that a canceled context
// returns promptly with a retryable error.
func TestContextCancellationIsRetryableAndPrompt(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(10 * time.Second):
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)

	c := mustClient(t, Options{URL: srv.URL, APIKey: testAPIKey, Timeout: time.Minute})
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := c.SendPrometheusEvent(ctx, Provider{}, []byte("{}"))
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("send succeeded with a canceled context, want an error")
	}
	if !Retryable(err) {
		t.Errorf("err = %v, want a retryable cancellation", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want errors.Is(err, context.DeadlineExceeded)", err)
	}
	if elapsed > 2*time.Second {
		t.Errorf("send returned after %s, want a prompt return on cancellation", elapsed)
	}
}

// TestErrorsNeverCarrySecrets triggers several failure shapes with a secret
// api key and a secret body fragment and checks that neither leaks into the
// error texts.
func TestErrorsNeverCarrySecrets(t *testing.T) {
	t.Parallel()
	const secretBody = "top-secret-body-fragment"

	cases := []struct {
		name string
		opts func(srvURL string) Options
	}{
		{"status error", func(u string) Options { return Options{URL: u, APIKey: testAPIKey, Timeout: 5 * time.Second} }},
		{"untrusted tls", func(u string) Options { return Options{URL: u, APIKey: testAPIKey, Timeout: 5 * time.Second} }},
	}

	// Status error with a secret body.
	srv := httptest.NewServer(captureHandler(&capturedRequest{}, http.StatusUnauthorized, secretBody))
	t.Cleanup(srv.Close)
	c := mustClient(t, cases[0].opts(srv.URL))
	err := sendOne(t, c, Provider{}, "{}")
	if err == nil {
		t.Fatal("send failed to fail")
	}
	if strings.Contains(err.Error(), secretBody) {
		t.Errorf("err text %q leaks the response body", err.Error())
	}
	if strings.Contains(err.Error(), testAPIKey) {
		t.Errorf("err text %q leaks the api key", err.Error())
	}

	// TLS rejection: the error names the certificate problem only.
	tlsSrv := httptest.NewTLSServer(captureHandler(&capturedRequest{}, http.StatusOK, "{}"))
	t.Cleanup(tlsSrv.Close)
	tlsClient := mustClient(t, cases[1].opts(tlsSrv.URL))
	err = sendOne(t, tlsClient, Provider{}, "{}")
	if err == nil {
		t.Fatal("send succeeded against an untrusted certificate, want an error")
	}
	if strings.Contains(err.Error(), testAPIKey) {
		t.Errorf("err text %q leaks the api key", err.Error())
	}

	// Connection refused.
	ln, lnErr := net.Listen("tcp", "127.0.0.1:0")
	if lnErr != nil {
		t.Fatalf("reserve port: %v", lnErr)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	deadClient := mustClient(t, Options{URL: "http://" + addr, APIKey: testAPIKey, Timeout: 2 * time.Second})
	err = sendOne(t, deadClient, Provider{}, "{}")
	if err == nil {
		t.Fatal("send to a dead port succeeded, want an error")
	}
	if strings.Contains(err.Error(), testAPIKey) {
		t.Errorf("err text %q leaks the api key", err.Error())
	}
}

// writeCertPEM writes the self-signed certificate of an httptest TLS server
// to a file usable as ca_file and returns its path.
func writeCertPEM(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	block := &pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(block), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestSendTLS covers ca_file, insecure_skip_verify and server_name.
func TestSendTLS(t *testing.T) {
	t.Run("custom ca accepted", func(t *testing.T) {
		t.Parallel()
		cap := &capturedRequest{}
		srv := httptest.NewTLSServer(captureHandler(cap, http.StatusAccepted, "{}"))
		t.Cleanup(srv.Close)

		c := mustClient(t, Options{
			URL:     srv.URL,
			APIKey:  testAPIKey,
			Timeout: 5 * time.Second,
			CAFile:  writeCertPEM(t, srv),
		})
		if err := sendOne(t, c, Provider{}, "{}"); err != nil {
			t.Fatalf("SendPrometheusEvent: %v", err)
		}
		if cap.requests != 1 {
			t.Fatalf("requests = %d, want 1", cap.requests)
		}
	})

	t.Run("untrusted ca rejected", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewTLSServer(captureHandler(&capturedRequest{}, http.StatusAccepted, "{}"))
		t.Cleanup(srv.Close)

		c := mustClient(t, Options{URL: srv.URL, APIKey: testAPIKey, Timeout: 5 * time.Second})
		err := sendOne(t, c, Provider{}, "{}")
		if err == nil {
			t.Fatal("send succeeded against an untrusted certificate, want an error")
		}
		if !strings.Contains(err.Error(), "x509") {
			t.Errorf("err = %v, want a certificate verification error", err)
		}
	})

	t.Run("insecure skip verify accepted", func(t *testing.T) {
		t.Parallel()
		cap := &capturedRequest{}
		srv := httptest.NewTLSServer(captureHandler(cap, http.StatusAccepted, "{}"))
		t.Cleanup(srv.Close)

		c := mustClient(t, Options{
			URL:                srv.URL,
			APIKey:             testAPIKey,
			Timeout:            5 * time.Second,
			InsecureSkipVerify: true,
		})
		if err := sendOne(t, c, Provider{}, "{}"); err != nil {
			t.Fatalf("SendPrometheusEvent: %v", err)
		}
		if cap.requests != 1 {
			t.Fatalf("requests = %d, want 1", cap.requests)
		}
	})

	t.Run("server name mismatch rejected", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewTLSServer(captureHandler(&capturedRequest{}, http.StatusAccepted, "{}"))
		t.Cleanup(srv.Close)

		// The Go test certificate carries example.com-shaped wildcard SANs,
		// so the override must be a name no SAN matches.
		c := mustClient(t, Options{
			URL:        srv.URL,
			APIKey:     testAPIKey,
			Timeout:    5 * time.Second,
			CAFile:     writeCertPEM(t, srv),
			ServerName: "mismatch.invalid",
		})
		err := sendOne(t, c, Provider{}, "{}")
		if err == nil || !strings.Contains(err.Error(), "mismatch.invalid") {
			t.Fatalf("err = %v, want a server name mismatch error", err)
		}
	})
}

// TestNewRejectsInvalidOptions walks every rejected Options shape. Error
// texts must never carry secret values.
func TestNewRejectsInvalidOptions(t *testing.T) {
	t.Parallel()

	pemFile := filepath.Join(t.TempDir(), "not-pem.txt")
	if err := os.WriteFile(pemFile, []byte("hello, not a certificate\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name    string
		mutate  func(o *Options)
		want    string
		notWant []string
	}{
		{
			name:   "empty url",
			mutate: func(o *Options) { o.URL = "" },
			want:   "url is required",
		},
		{
			name:   "url without host",
			mutate: func(o *Options) { o.URL = "http://" },
			want:   "must contain a host",
		},
		{
			name:   "ftp url",
			mutate: func(o *Options) { o.URL = "ftp://keep.example" },
			want:   "must be http or https",
		},
		{
			name:   "unparsable url",
			mutate: func(o *Options) { o.URL = "http://keep.example:port" },
			want:   "cannot parse url",
		},
		{
			name:    "credentials in url",
			mutate:  func(o *Options) { o.URL = "http://user:pass@keep.example" },
			want:    "credentials in URL are not allowed",
			notWant: []string{"user:pass"},
		},
		{
			name:   "empty api key",
			mutate: func(o *Options) { o.APIKey = "" },
			want:   "api_key is required",
		},
		{
			name:    "api key with newline",
			mutate:  func(o *Options) { o.APIKey = "key-secret\n" },
			want:    "not allowed in an HTTP header value",
			notWant: []string{"key-secret"},
		},
		{
			name:    "api key with carriage return",
			mutate:  func(o *Options) { o.APIKey = "key-secret\r" },
			want:    "not allowed in an HTTP header value",
			notWant: []string{"key-secret"},
		},
		{
			name:    "api key with NUL byte",
			mutate:  func(o *Options) { o.APIKey = "key-secret\x00" },
			want:    "not allowed in an HTTP header value",
			notWant: []string{"key-secret"},
		},
		{
			name:   "zero timeout",
			mutate: func(o *Options) { o.Timeout = 0 },
			want:   "timeout must be positive",
		},
		{
			name:   "negative timeout",
			mutate: func(o *Options) { o.Timeout = -time.Second },
			want:   "timeout must be positive",
		},
		{
			name:   "unreadable ca file",
			mutate: func(o *Options) { o.CAFile = "/nonexistent/ca.pem" },
			want:   "ca_file",
		},
		{
			name:   "ca file without pem certificate",
			mutate: func(o *Options) { o.CAFile = pemFile },
			want:   "PEM",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := validOptions()
			tc.mutate(&opts)
			c, err := New(opts)
			if err == nil {
				t.Fatalf("New accepted invalid options: %+v", opts)
			}
			if c != nil {
				t.Errorf("New returned a client together with an error: %v", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.want)
			}
			for _, forbidden := range tc.notWant {
				if strings.Contains(err.Error(), forbidden) {
					t.Fatalf("err = %v leaks %q", err, forbidden)
				}
			}
		})
	}
}

// TestNewAcceptsValidOptions builds clients over valid option sets.
func TestNewAcceptsValidOptions(t *testing.T) {
	t.Parallel()

	t.Run("minimal", func(t *testing.T) {
		t.Parallel()
		if _, err := New(validOptions()); err != nil {
			t.Fatalf("New: %v", err)
		}
	})

	t.Run("everything set", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusAccepted)
		}))
		t.Cleanup(srv.Close)
		opts := Options{
			URL:                srv.URL,
			APIKey:             testAPIKey,
			CAFile:             writeCertPEM(t, srv),
			InsecureSkipVerify: false,
			ServerName:         "",
			Timeout:            10 * time.Second,
			UserAgent:          "amrelay/test",
		}
		if _, err := New(opts); err != nil {
			t.Fatalf("New: %v", err)
		}
	})
}

// TestSendSequentialRequests checks that the client stays usable across many
// requests (connection reuse through the drained response bodies).
func TestSendSequentialRequests(t *testing.T) {
	t.Parallel()
	cap := &capturedRequest{}
	srv := httptest.NewServer(captureHandler(cap, http.StatusAccepted, "{}"))
	t.Cleanup(srv.Close)

	c := mustClient(t, Options{URL: srv.URL, APIKey: testAPIKey, Timeout: 5 * time.Second})
	for i := 0; i < 5; i++ {
		if err := sendOne(t, c, Provider{ID: "p"}, "{}"); err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
	}
	if cap.requests != 5 {
		t.Fatalf("requests = %d, want 5", cap.requests)
	}
}
