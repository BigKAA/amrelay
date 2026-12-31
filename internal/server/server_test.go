// Tests for the two independent HTTP servers (telemetry and API),
// their probes, metrics endpoint and TLS options.
package server

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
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

// TestTelemetryHandleBeforeStartServes pins the contract later phases rely
// on: a route registered through Handle before Start answers, and the
// telemetry server carries no Authenticate wrapper, so the handler itself
// is what serves.
func TestTelemetryHandleBeforeStartServes(t *testing.T) {
	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	tel.Handle("GET /mounted", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	tel.Start()
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	if code, _ := get(t, plainClient(), "http://"+hostPort(tel.Addr())+"/mounted"); code != http.StatusOK {
		t.Fatalf("telemetry /mounted = %d, want 200", code)
	}
}

// TestTelemetryHandlePanicsAfterStart pins the guard: like the API server,
// the telemetry server forbids route registration once it serves or after a
// shutdown, because mutating a ServeMux while it serves is unsafe.
func TestTelemetryHandlePanicsAfterStart(t *testing.T) {
	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	tel.Start()
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	assertPanicNamesRule := func(t *testing.T, call func()) {
		t.Helper()
		defer func() {
			r := recover()
			if r == nil {
				t.Error("Handle after Start did not panic")
				return
			}
			msg, ok := r.(string)
			if !ok {
				t.Errorf("panic value %v is not a string", r)
				return
			}
			if !strings.Contains(msg, "before Start") || !strings.Contains(msg, "Handle") {
				t.Errorf("panic message %q does not name the before-Start rule and the method", msg)
			}
		}()
		call()
	}

	assertPanicNamesRule(t, func() {
		tel.Handle("GET /late", http.NotFoundHandler())
	})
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

// TestServersBindDistinctEndpoints proves the two servers own separate
// listeners: different ports, telemetry routes only on the telemetry port,
// API port only serving the (still empty) API mux. Both servers are shut
// down before the test ends.
func TestServersBindDistinctEndpoints(t *testing.T) {
	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	tel.Start()
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })
	api := newAPI(t, APIOptions{Listen: "127.0.0.1:0"})
	api.Start()
	t.Cleanup(func() { _ = api.Shutdown(context.Background()) })

	telPort := tel.Addr().(*net.TCPAddr).Port
	apiPort := api.Addr().(*net.TCPAddr).Port
	if telPort == apiPort {
		t.Fatalf("both servers bound to the same port %d", telPort)
	}

	telBase := "http://127.0.0.1:" + strconv.Itoa(telPort)
	apiBase := "http://127.0.0.1:" + strconv.Itoa(apiPort)

	if code, _ := get(t, plainClient(), telBase+"/healthz"); code != http.StatusOK {
		t.Errorf("telemetry /healthz = %d, want 200", code)
	}
	if code, _ := get(t, plainClient(), apiBase+"/"); code != http.StatusNotFound {
		t.Errorf("api / = %d, want 404 from the empty mux", code)
	}
	// The route sets must not leak across listeners.
	if code, _ := get(t, plainClient(), apiBase+"/healthz"); code != http.StatusNotFound {
		t.Errorf("api /healthz = %d, want 404 (telemetry routes must stay off the API port)", code)
	}
	if code, _ := get(t, plainClient(), telBase+"/metrics"); code != http.StatusOK {
		t.Errorf("telemetry /metrics = %d, want 200", code)
	}
}

// TestServerTimeoutsAreConfigured asserts the timeouts decided at
// construction. A behavioral slowloris test would need multi-second waits,
// so the values are asserted directly; the error path of the server is
// covered by TestServerErrorsGoThroughSlog.
func TestServerTimeoutsAreConfigured(t *testing.T) {
	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })
	api := newAPI(t, APIOptions{Listen: "127.0.0.1:0"})
	t.Cleanup(func() { _ = api.Shutdown(context.Background()) })

	servers := map[string]*http.Server{"telemetry": tel.server, "api": api.server}
	for name, s := range servers {
		if s.ReadHeaderTimeout != 5*time.Second {
			t.Errorf("%s ReadHeaderTimeout = %v, want 5s", name, s.ReadHeaderTimeout)
		}
		if s.IdleTimeout != 120*time.Second {
			t.Errorf("%s IdleTimeout = %v, want 120s", name, s.IdleTimeout)
		}
		// Deliberately unset until the phase that adds real routes.
		if s.ReadTimeout != 0 || s.WriteTimeout != 0 {
			t.Errorf("%s ReadTimeout/WriteTimeout = %v/%v, want unset for now", name, s.ReadTimeout, s.WriteTimeout)
		}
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

// A TLS handshake failure must reach the application logger as a structured
// record, not fall out to the standard log on stderr bypassing redaction.
func TestServerErrorsGoThroughSlog(t *testing.T) {
	certs := makeTestCerts(t, t.TempDir())
	capture := &captureWriter{}
	logger := slog.New(slog.NewJSONHandler(capture, nil))

	api := newAPI(t, APIOptions{
		Listen:   "127.0.0.1:0",
		CertFile: certs.ServerCert,
		KeyFile:  certs.ServerKey,
		Logger:   logger,
	})
	api.Start()
	t.Cleanup(func() { _ = api.Shutdown(context.Background()) })

	// Plain HTTP against a TLS listener makes the server log a handshake
	// error and answer 400 ("Client sent an HTTP request to an HTTPS server").
	resp, err := plainClient().Get("http://" + hostPort(api.Addr()) + "/")
	if err != nil {
		t.Fatalf("unexpected transport error: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 for plain HTTP against TLS", resp.StatusCode)
	}

	// The error record is written concurrently with the 400 response; wait
	// for it instead of racing.
	out := ""
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		out = capture.String()
		if strings.Contains(out, `"msg":"http server error"`) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	// The record must carry the handshake failure through the injected JSON
	// logger; a raw standard-log line would bypass redaction.
	if !strings.Contains(out, `"msg":"http server error"`) || !strings.Contains(out, "TLS handshake error") {
		t.Errorf("structured error record with the handshake failure is missing:\n%s", out)
	}
	if !strings.Contains(out, `"level":"ERROR"`) {
		t.Errorf("error record is not at ERROR level:\n%s", out)
	}
	if !strings.HasPrefix(out, "{") {
		t.Errorf("error output is not JSON produced by the injected logger:\n%s", out)
	}
}

func TestServerErrorLogDefaultsToSlogDefault(t *testing.T) {
	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })
	api := newAPI(t, APIOptions{Listen: "127.0.0.1:0"})
	t.Cleanup(func() { _ = api.Shutdown(context.Background()) })
	if tel.server.ErrorLog == nil {
		t.Error("telemetry server has no ErrorLog; errors would go to the raw standard log")
	}
	if api.server.ErrorLog == nil {
		t.Error("api server has no ErrorLog; errors would go to the raw standard log")
	}
}
