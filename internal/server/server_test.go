// Tests for the two independent HTTP servers (telemetry and API),
// their probes, metrics endpoint and TLS options.
package server

import (
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/config"
)

// get performs GET and returns status code and body.
func get(t *testing.T, client *http.Client, url string) (int, string) {
	t.Helper()
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body of %s: %v", url, err)
	}
	return resp.StatusCode, string(body)
}

func TestTelemetryHealthzIsAlways200(t *testing.T) {
	tel := newTelemetry(t, TelemetryOptions{
		Listen: "127.0.0.1:0",
		Ready:  func() bool { return false }, // not ready, liveness must not care
	})
	tel.Start()
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	code, body := get(t, plainClient(), "http://"+hostPort(tel.Addr())+"/healthz")
	if code != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", code)
	}
	if strings.TrimSpace(body) == "" {
		t.Error("/healthz body is empty")
	}
}

func TestTelemetryReadyzFollowsCallback(t *testing.T) {
	ready := false
	tel := newTelemetry(t, TelemetryOptions{
		Listen: "127.0.0.1:0",
		Ready:  func() bool { return ready },
	})
	tel.Start()
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	base := "http://" + hostPort(tel.Addr())

	code, _ := get(t, plainClient(), base+"/readyz")
	if code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz before readiness = %d, want 503", code)
	}

	ready = true
	code, _ = get(t, plainClient(), base+"/readyz")
	if code != http.StatusOK {
		t.Fatalf("/readyz after readiness = %d, want 200", code)
	}

	// While /readyz flips, /healthz stays 200.
	code, _ = get(t, plainClient(), base+"/healthz")
	if code != http.StatusOK {
		t.Fatalf("/healthz = %d, want 200", code)
	}

	ready = false
	code, _ = get(t, plainClient(), base+"/readyz")
	if code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz after shutdown signal = %d, want 503", code)
	}
}

func TestTelemetryMetrics(t *testing.T) {
	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	tel.Start()
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	code, body := get(t, plainClient(), "http://"+hostPort(tel.Addr())+"/metrics")
	if code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", code)
	}
	// The registry must carry the Go and process collectors.
	for _, metric := range []string{"go_goroutines", "process_cpu_seconds_total"} {
		if !strings.Contains(body, metric) {
			t.Errorf("/metrics does not expose %s", metric)
		}
	}
}

func TestTelemetryUnknownPathIs404(t *testing.T) {
	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	tel.Start()
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	code, _ := get(t, plainClient(), "http://"+hostPort(tel.Addr())+"/nope")
	if code != http.StatusNotFound {
		t.Fatalf("unknown path status = %d, want 404", code)
	}
}

func TestAPIEmptyMuxIs404(t *testing.T) {
	api := newAPI(t, APIOptions{Listen: "127.0.0.1:0"})
	api.Start()
	t.Cleanup(func() { _ = api.Shutdown(context.Background()) })

	if api.Handler() == nil {
		t.Fatal("Handler() returned nil; later phases need the mux")
	}
	code, _ := get(t, plainClient(), "http://"+hostPort(api.Addr())+"/")
	if code != http.StatusNotFound {
		t.Fatalf("empty API mux status for / = %d, want 404", code)
	}
}

func TestAPIShutdownDoesNotAffectTelemetry(t *testing.T) {
	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	tel.Start()
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })
	api := newAPI(t, APIOptions{Listen: "127.0.0.1:0"})
	api.Start()

	telBase := "http://" + hostPort(tel.Addr())
	if code, _ := get(t, plainClient(), telBase+"/healthz"); code != http.StatusOK {
		t.Fatalf("telemetry /healthz before API shutdown = %d, want 200", code)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := api.Shutdown(ctx); err != nil {
		t.Fatalf("API shutdown: %v", err)
	}

	// FR-O3: stopping the main server must not affect probes and metrics.
	if code, _ := get(t, plainClient(), telBase+"/healthz"); code != http.StatusOK {
		t.Fatalf("telemetry /healthz after API shutdown = %d, want 200", code)
	}
	if code, _ := get(t, plainClient(), telBase+"/readyz"); code != http.StatusOK {
		t.Fatalf("telemetry /readyz after API shutdown = %d, want 200", code)
	}
	if code, _ := get(t, plainClient(), telBase+"/metrics"); code != http.StatusOK {
		t.Fatalf("telemetry /metrics after API shutdown = %d, want 200", code)
	}
}

func TestServersListenOnDifferentPorts(t *testing.T) {
	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	api := newAPI(t, APIOptions{Listen: "127.0.0.1:0"})
	telPort := tel.Addr().(*net.TCPAddr).Port
	apiPort := api.Addr().(*net.TCPAddr).Port
	if telPort == apiPort {
		t.Fatalf("both servers bound to the same port %d", telPort)
	}
}

func TestReadHeaderTimeoutIsSet(t *testing.T) {
	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	api := newAPI(t, APIOptions{Listen: "127.0.0.1:0"})
	if tel.server.ReadHeaderTimeout <= 0 {
		t.Error("telemetry server has no ReadHeaderTimeout")
	}
	if api.server.ReadHeaderTimeout <= 0 {
		t.Error("API server has no ReadHeaderTimeout")
	}
}

func TestBothServersFromSameConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	yamlDoc := `
mode: classic
keep:
  url: https://keep.example.com
  api_key: key
targets:
  - name: billing
    urls: ["https://am.example:9093"]
api:
  listen: "127.0.0.1:0"
telemetry:
  listen: "127.0.0.1:0"
`
	if err := os.WriteFile(path, []byte(yamlDoc), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load([]string{"--config", path})
	if err != nil {
		t.Fatalf("load config: %v", err)
	}

	tel := newTelemetry(t, TelemetryOptions{Listen: cfg.Telemetry.Listen, Ready: func() bool { return true }})
	tel.Start()
	api := newAPI(t, APIOptions{Listen: cfg.API.Listen})
	api.Start()

	if code, _ := get(t, plainClient(), "http://"+hostPort(tel.Addr())+"/healthz"); code != http.StatusOK {
		t.Fatalf("telemetry /healthz = %d, want 200", code)
	}
	if code, _ := get(t, plainClient(), "http://"+hostPort(api.Addr())+"/"); code != http.StatusNotFound {
		t.Fatalf("api / = %d, want 404", code)
	}

	// Clean shutdown in the production order: API first, telemetry last.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := api.Shutdown(ctx); err != nil {
		t.Fatalf("api shutdown: %v", err)
	}
	if err := tel.Shutdown(ctx); err != nil {
		t.Fatalf("telemetry shutdown: %v", err)
	}
}

func TestTLSServers(t *testing.T) {
	certs := makeTestCerts(t, t.TempDir())

	tel := newTelemetry(t, TelemetryOptions{
		Listen: "127.0.0.1:0", Ready: func() bool { return true },
		CertFile: certs.ServerCert, KeyFile: certs.ServerKey,
	})
	tel.Start()
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })
	api := newAPI(t, APIOptions{Listen: "127.0.0.1:0", CertFile: certs.ServerCert, KeyFile: certs.ServerKey})
	api.Start()
	t.Cleanup(func() { _ = api.Shutdown(context.Background()) })

	client := tlsClient(nil)
	base := "https://" + hostPort(tel.Addr())
	if code, _ := get(t, client, base+"/healthz"); code != http.StatusOK {
		t.Fatalf("telemetry over TLS /healthz = %d, want 200", code)
	}
	// The API mux is empty: a completed TLS request that reaches the mux
	// returns 404, proving the TLS listener works.
	if code, _ := get(t, client, "https://"+hostPort(api.Addr())+"/"); code != http.StatusNotFound {
		t.Fatalf("api over TLS / = %d, want 404", code)
	}
}

func TestAPIMTLSRequiresClientCertificate(t *testing.T) {
	certs := makeTestCerts(t, t.TempDir())

	api := newAPI(t, APIOptions{
		Listen: "127.0.0.1:0", CertFile: certs.ServerCert, KeyFile: certs.ServerKey, ClientCAFile: certs.CACert,
	})
	api.Start()
	t.Cleanup(func() { _ = api.Shutdown(context.Background()) })

	url := "https://" + hostPort(api.Addr()) + "/"

	// Without a client certificate the handshake must fail.
	resp, err := tlsClient(nil).Get(url)
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("request without a client certificate must fail")
	}

	// With a client certificate issued by the client CA the request goes through.
	code, _ := get(t, tlsClient(certs.Client), url)
	if code != http.StatusNotFound {
		t.Fatalf("api with client cert / = %d, want 404 (TLS handshake must succeed)", code)
	}
}

func TestTLSFilesMustComeTogether(t *testing.T) {
	certs := makeTestCerts(t, t.TempDir())

	if _, err := NewTelemetry(TelemetryOptions{Listen: "127.0.0.1:0", CertFile: certs.ServerCert}); err == nil {
		t.Error("telemetry accepted cert_file without key_file")
	}
	if _, err := NewAPI(APIOptions{Listen: "127.0.0.1:0", KeyFile: certs.ServerKey}); err == nil {
		t.Error("api accepted key_file without cert_file")
	}
	if _, err := NewAPI(APIOptions{Listen: "127.0.0.1:0", CertFile: "/nonexistent/cert.pem", KeyFile: certs.ServerKey}); err == nil {
		t.Error("api accepted an unreadable cert_file")
	}
}
