// Tests for the API server authentication wiring: the Authenticate option
// wraps every route registered through Handle and HandleFunc, route
// registration is closed after Start, the TLS listener verifies against a
// locally generated CA, mTLS requires a CA-signed client certificate and the
// telemetry server never requires authentication.
package server

import (
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/BigKAA/amrelay/internal/auth"
	"github.com/BigKAA/amrelay/internal/config"
)

// testAuthConfig returns a one-user basic auth configuration for the tests.
func testAuthConfig() config.Auth {
	return config.Auth{
		Type:  "basic",
		Users: []config.User{{Username: "ops", Password: "test-password"}},
	}
}

// testAuthHeader renders the Authorization header of the test user.
func testAuthHeader() string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte("ops:test-password"))
}

// getWithHeader performs a GET with one extra header and returns the status
// code.
func getWithHeader(t *testing.T, client *http.Client, url, key, value string) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("new request for %s: %v", url, err)
	}
	req.Header.Set(key, value)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

// fetch performs GET and returns status code, response headers and body.
// Unlike get it keeps the headers for challenge assertions.
func fetch(t *testing.T, client *http.Client, url string) (int, http.Header, string) {
	t.Helper()
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body of %s: %v", url, err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode, resp.Header, string(body)
}

// TestAPIAuthenticateWrapsAllRoutes: routes registered through HandleFunc and
// Handle answer 401 with the basic challenge without credentials and 200 with
// them, and the subject reaches the handlers through the request context.
func TestAPIAuthenticateWrapsAllRoutes(t *testing.T) {
	a, err := auth.New(testAuthConfig())
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}

	api := newAPI(t, APIOptions{Listen: "127.0.0.1:0", Authenticate: a.Wrap})

	subjects := make(chan string, 4)
	echo := func(w http.ResponseWriter, r *http.Request) {
		subject, _ := auth.Subject(r.Context())
		subjects <- subject
		w.WriteHeader(http.StatusOK)
	}
	api.HandleFunc("GET /hello", echo)
	api.Handle("GET /data", http.HandlerFunc(echo))
	api.Start()
	t.Cleanup(func() { _ = api.Shutdown(context.Background()) })

	base := "http://" + hostPort(api.Addr())

	for _, path := range []string{"/hello", "/data"} {
		code, header, body := fetch(t, plainClient(), base+path)
		if code != http.StatusUnauthorized {
			t.Errorf("%s without credentials = %d, want 401", path, code)
		}
		if got := header.Get("WWW-Authenticate"); got != `Basic realm="amrelay"` {
			t.Errorf("%s WWW-Authenticate = %q, want the basic challenge", path, got)
		}
		if body == "" {
			t.Errorf("%s 401 body is empty, want the JSON error envelope", path)
		}
	}

	for _, path := range []string{"/hello", "/data"} {
		code := getWithHeader(t, plainClient(), base+path, "Authorization", testAuthHeader())
		if code != http.StatusOK {
			t.Fatalf("%s with credentials = %d, want 200", path, code)
		}
		select {
		case subject := <-subjects:
			if subject != "ops" {
				t.Errorf("%s handler saw subject %q, want ops", path, subject)
			}
		default:
			t.Errorf("%s handler did not report a subject", path)
		}
	}
}

// TestAPIRouteRegistrationPanicsAfterStart pins the guard: Handle and
// HandleFunc panic with a message naming the before-Start rule once the
// server started.
func TestAPIRouteRegistrationPanicsAfterStart(t *testing.T) {
	api := newAPI(t, APIOptions{Listen: "127.0.0.1:0"})
	api.Start()
	t.Cleanup(func() { _ = api.Shutdown(context.Background()) })

	assertPanicNamesRule := func(t *testing.T, method string, call func()) {
		t.Helper()
		defer func() {
			r := recover()
			if r == nil {
				t.Errorf("%s after Start did not panic", method)
				return
			}
			msg, ok := r.(string)
			if !ok {
				t.Errorf("%s panic value %v is not a string", method, r)
				return
			}
			if !strings.Contains(msg, "before Start") {
				t.Errorf("%s panic message %q does not name the before-Start rule", method, msg)
			}
			if !strings.Contains(msg, method) {
				t.Errorf("%s panic message %q does not name the method", method, msg)
			}
		}()
		call()
	}

	assertPanicNamesRule(t, "Handle", func() {
		api.Handle("GET /late", http.NotFoundHandler())
	})
	assertPanicNamesRule(t, "HandleFunc", func() {
		api.HandleFunc("GET /late", func(w http.ResponseWriter, _ *http.Request) {})
	})
}

// TestAPITLSClientVerifiesGeneratedCA: a client that trusts the generated CA
// completes the handshake and reaches a registered route; a client without
// the CA fails the handshake.
func TestAPITLSClientVerifiesGeneratedCA(t *testing.T) {
	certs := makeTestCerts(t, t.TempDir())
	api := newAPI(t, APIOptions{
		Listen:   "127.0.0.1:0",
		CertFile: certs.ServerCert,
		KeyFile:  certs.ServerKey,
	})
	api.HandleFunc("GET /ping", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	api.Start()
	t.Cleanup(func() { _ = api.Shutdown(context.Background()) })

	url := "https://" + hostPort(api.Addr()) + "/ping"

	if code, _ := get(t, tlsClientTrustingCA(t, certs.CACert, nil), url); code != http.StatusOK {
		t.Fatalf("client trusting the test CA: status = %d, want 200", code)
	}

	// The default client uses the system roots and does not know the test CA:
	// the handshake must fail.
	if _, err := plainClient().Get(url); err == nil {
		t.Error("handshake without the test CA must fail")
	}
}

// TestAPIMTLSClientCertificateVerifiedAgainstCA: with ClientCAFile set, a
// client without a certificate fails the handshake and a client with a
// certificate signed by the CA gets through to the route.
func TestAPIMTLSClientCertificateVerifiedAgainstCA(t *testing.T) {
	certs := makeTestCerts(t, t.TempDir())
	api := newAPI(t, APIOptions{
		Listen:       "127.0.0.1:0",
		CertFile:     certs.ServerCert,
		KeyFile:      certs.ServerKey,
		ClientCAFile: certs.CACert,
	})
	api.HandleFunc("GET /ping", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	api.Start()
	t.Cleanup(func() { _ = api.Shutdown(context.Background()) })

	url := "https://" + hostPort(api.Addr()) + "/ping"

	if _, err := tlsClientTrustingCA(t, certs.CACert, nil).Get(url); err == nil {
		t.Error("handshake without a client certificate must fail under mTLS")
	}

	if code, _ := get(t, tlsClientTrustingCA(t, certs.CACert, certs.Client), url); code != http.StatusOK {
		t.Fatalf("mTLS client with a CA-signed certificate: status = %d, want 200", code)
	}
}

// TestTelemetryNeverRequiresAuthentication pins the design decision that the
// telemetry server works without authentication: with a basic authenticator
// wired into the API server of the same process, /healthz, /readyz and
// /metrics answer without an Authorization header while the API route stays
// guarded.
func TestTelemetryNeverRequiresAuthentication(t *testing.T) {
	a, err := auth.New(testAuthConfig())
	if err != nil {
		t.Fatalf("auth.New: %v", err)
	}

	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	api := newAPI(t, APIOptions{Listen: "127.0.0.1:0", Authenticate: a.Wrap})
	api.HandleFunc("GET /guarded", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	tel.Start()
	api.Start()
	t.Cleanup(func() {
		_ = api.Shutdown(context.Background())
		_ = tel.Shutdown(context.Background())
	})

	telBase := "http://" + hostPort(tel.Addr())
	for _, path := range []string{"/healthz", "/readyz", "/metrics"} {
		code, _ := get(t, plainClient(), telBase+path)
		if code != http.StatusOK {
			t.Errorf("telemetry %s without credentials = %d, want 200", path, code)
		}
	}

	code, _ := get(t, plainClient(), "http://"+hostPort(api.Addr())+"/guarded")
	if code != http.StatusUnauthorized {
		t.Errorf("api /guarded without credentials = %d, want 401", code)
	}
}
