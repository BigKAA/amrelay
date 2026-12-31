// QA tests for the API authentication wiring at the serve level: a bearer
// configuration rejects unauthenticated requests on the API port with 401
// and lets an authenticated one reach the (still empty) mux, the telemetry
// endpoints answer without any Authorization header, and the two fork-mode
// incompatibility warnings (bearer auth and client_ca_file against keep's
// basic-auth, certificate-less Prometheus provider) are logged exactly when
// they apply and never otherwise.
package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// qaBearerToken is a fake bearer token for the serve-level auth tests.
const qaBearerToken = "qa-serve-bearer-token-6604" //nolint:gosec // fake test value

// qaUnauthorizedBody is the exact JSON error envelope of an auth failure.
const qaUnauthorizedBody = `{"status":"error","errorType":"unauthorized","error":"authentication required"}`

// The two fork-mode warning lines, exactly as the wiring logs them.
const (
	qaBearerAuthWarning   = "the fork's Prometheus provider can only authenticate with basic auth; the facade will reject it with 401"              //nolint:gosec // warning text, not a credential
	qaClientCertCAWarning = "the fork's Prometheus provider presents no client certificate; client_ca_file will reject it during the TLS handshake" //nolint:gosec // warning text, not a credential
)

// TestQAServeAPIBearerAuth pins the end-to-end behavior of the API
// authentication: without a token the API answers 401 with the bearer
// challenge and the JSON envelope, with the token the request passes the
// middleware and reaches the empty mux (404), and the telemetry endpoints
// stay open without any Authorization header.
func TestQAServeAPIBearerAuth(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	keepURL := newKeepStub(t)
	am := qaAlternatingAlertsStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: billing
    urls: ["`+am.URL+`"]
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
  auth:
    type: bearer
    tokens: ["`+qaBearerToken+`"]
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	ctx, cancel := context.WithCancel(context.Background())
	sigs := make(chan os.Signal, 1)
	done := make(chan int, 1)
	go func() {
		done <- runServe(ctx, sigs, []string{"--config", path}, io.Discard, io.Discard)
	}()

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	waitHealthy(t, telemetryURL+"/healthz")

	apiURL := "http://127.0.0.1:" + strconv.Itoa(apiPort)
	client := &http.Client{Timeout: 5 * time.Second}

	// Without a token: 401, the bearer challenge and the exact JSON body.
	resp, err := client.Get(apiURL + "/api/v1/silences")
	if err != nil {
		t.Fatalf("GET %s: %v", apiURL+"/api/v1/silences", err)
	}
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		t.Fatalf("read 401 body: %v", readErr)
	}
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("API without a token: status = %d, want 401", resp.StatusCode)
	}
	if got := resp.Header.Get("WWW-Authenticate"); got != `Bearer realm="amrelay"` {
		t.Errorf("API without a token: WWW-Authenticate = %q, want the bearer challenge", got)
	}
	if got := strings.TrimSpace(string(body)); got != qaUnauthorizedBody {
		t.Errorf("API without a token: body = %q, want %q", got, qaUnauthorizedBody)
	}
	if got := resp.Header.Get("Content-Type"); got != "application/json" {
		t.Errorf("API without a token: Content-Type = %q, want application/json", got)
	}

	// With the token: through the middleware, 404 from the still empty mux.
	req, err := http.NewRequest(http.MethodGet, apiURL+"/api/v1/silences", nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+qaBearerToken)
	resp, err = client.Do(req)
	if err != nil {
		t.Fatalf("GET with a token: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("API with a token: status = %d, want 404 from the empty mux", resp.StatusCode)
	}

	// Telemetry stays unauthenticated by design.
	for _, p := range []string{"/healthz", "/readyz", "/metrics"} {
		assertStatus(t, telemetryURL+p, http.StatusOK)
	}

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit code = %d, want 0", code)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("serve did not stop after context cancellation")
	}
}

// writeSelfSignedTLSFiles generates a self-signed ECDSA P-256 certificate and
// writes the certificate, the key and a CA bundle (the same certificate: the
// warning-path server is never contacted, so only readability and PEM
// parseability matter) into dir and returns their paths.
func writeSelfSignedTLSFiles(t *testing.T, dir string) (cert, key, ca string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "amrelay-serve-auth-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	certPath := filepath.Join(dir, "cert.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	keyPath := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}
	return certPath, keyPath, certPath
}

// TestQAServeForkModeAuthWarnings pins the two startup warnings of the
// wiring: in fork mode a bearer-only API and an mTLS API each warn once
// against keep's Prometheus provider, and classic mode stays silent.
func TestQAServeForkModeAuthWarnings(t *testing.T) {
	t.Run("bearer auth warns in fork mode", func(t *testing.T) {
		ports := reservePorts(t, 2)
		telemetryPort, apiPort := ports[0], ports[1]

		keepURL := newKeepStub(t)
		am := qaAlternatingAlertsStub(t)
		path := writeTempConfig(t, `
mode: fork
keep:
  url: `+keepURL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: billing
    urls: ["`+am.URL+`"]
    keep:
      provider_id: prov-auth-1
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
  auth:
    type: bearer
    tokens: ["`+qaBearerToken+`"]
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

		buf, restore := captureServeStdout(t)

		ctx, cancel := context.WithCancel(context.Background())
		sigs := make(chan os.Signal, 1)
		done := make(chan int, 1)
		go func() {
			done <- runServe(ctx, sigs, []string{"--config", path}, io.Discard, io.Discard)
		}()

		waitHealthy(t, "http://127.0.0.1:"+strconv.Itoa(telemetryPort)+"/healthz")
		out := qaWaitForCapture(t, buf, qaBearerAuthWarning)

		if n := strings.Count(out, qaBearerAuthWarning); n != 1 {
			t.Errorf("the bearer warning was logged %d times, want exactly once:\n%s", n, out)
		}
		if strings.Contains(out, qaClientCertCAWarning) {
			t.Errorf("the client_ca_file warning appeared without client_ca_file:\n%s", out)
		}

		cancel()
		waitServeExitZero(t, done)
		restore()
	})

	t.Run("client ca warns in fork mode", func(t *testing.T) {
		ports := reservePorts(t, 2)
		telemetryPort, apiPort := ports[0], ports[1]

		certFile, keyFile, caFile := writeSelfSignedTLSFiles(t, t.TempDir())

		keepURL := newKeepStub(t)
		am := qaAlternatingAlertsStub(t)
		path := writeTempConfig(t, `
mode: fork
keep:
  url: `+keepURL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: billing
    urls: ["`+am.URL+`"]
    keep:
      provider_id: prov-auth-2
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
  tls:
    cert_file: `+certFile+`
    key_file: `+keyFile+`
    client_ca_file: `+caFile+`
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

		buf, restore := captureServeStdout(t)

		ctx, cancel := context.WithCancel(context.Background())
		sigs := make(chan os.Signal, 1)
		done := make(chan int, 1)
		go func() {
			done <- runServe(ctx, sigs, []string{"--config", path}, io.Discard, io.Discard)
		}()

		waitHealthy(t, "http://127.0.0.1:"+strconv.Itoa(telemetryPort)+"/healthz")
		out := qaWaitForCapture(t, buf, qaClientCertCAWarning)

		if n := strings.Count(out, qaClientCertCAWarning); n != 1 {
			t.Errorf("the client_ca_file warning was logged %d times, want exactly once:\n%s", n, out)
		}
		if strings.Contains(out, qaBearerAuthWarning) {
			t.Errorf("the bearer warning appeared with a none-type auth:\n%s", out)
		}

		cancel()
		waitServeExitZero(t, done)
		restore()
	})

	t.Run("classic mode stays silent", func(t *testing.T) {
		ports := reservePorts(t, 2)
		telemetryPort, apiPort := ports[0], ports[1]

		keepURL := newKeepStub(t)
		am := qaAlternatingAlertsStub(t)
		path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key: `+qaServeAPIKey+`
targets:
  - name: billing
    urls: ["`+am.URL+`"]
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
  auth:
    type: bearer
    tokens: ["`+qaBearerToken+`"]
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

		buf, restore := captureServeStdout(t)

		ctx, cancel := context.WithCancel(context.Background())
		sigs := make(chan os.Signal, 1)
		done := make(chan int, 1)
		go func() {
			done <- runServe(ctx, sigs, []string{"--config", path}, io.Discard, io.Discard)
		}()

		waitHealthy(t, "http://127.0.0.1:"+strconv.Itoa(telemetryPort)+"/healthz")

		// The warnings are logged before telemetry starts, so a healthy
		// telemetry endpoint proves they were never written.
		out := buf.String()
		if strings.Contains(out, qaBearerAuthWarning) || strings.Contains(out, qaClientCertCAWarning) {
			t.Errorf("classic mode produced fork-mode warnings:\n%s", out)
		}

		cancel()
		waitServeExitZero(t, done)
		restore()
	})
}

// waitServeExitZero waits for the serve exit code and requires 0.
func waitServeExitZero(t *testing.T, done chan int) {
	t.Helper()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit code = %d, want 0", code)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("serve did not stop after context cancellation")
	}
}
