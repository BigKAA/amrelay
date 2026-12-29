// Tests for the command dispatch: version, check-config and serve.
package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// writeTempConfig writes content into a temp file and returns its path.
func writeTempConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

const validConfigYAML = `
mode: classic
keep:
  url: https://keep.example.com
  api_key: keep-secret-value
targets:
  - name: billing
    urls: ["https://am-billing.example:9093"]
api:
  listen: "127.0.0.1:18080"
telemetry:
  listen: "127.0.0.1:18081"
`

func TestDispatchVersion(t *testing.T) {
	var out, errOut bytes.Buffer
	code := dispatch(context.Background(), []string{"version"}, &out, &errOut)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
	if !strings.Contains(out.String(), "amrelay version") {
		t.Errorf("version output %q does not contain \"amrelay version\"", out.String())
	}
	if errOut.Len() != 0 {
		t.Errorf("stderr = %q, want empty", errOut.String())
	}
}

func TestHelpIsHandled(t *testing.T) {
	var out bytes.Buffer
	code := dispatch(context.Background(), []string{"--help"}, &out, io.Discard)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
	if !strings.Contains(out.String(), "serve") {
		t.Errorf("help output %q does not mention subcommands", out.String())
	}
}

func TestCheckConfigSuccessPrintsRedactedYAML(t *testing.T) {
	path := writeTempConfig(t, validConfigYAML)
	out, err := checkConfig([]string{"--config", path})
	if err != nil {
		t.Fatalf("checkConfig: %v", err)
	}
	if !strings.Contains(out, "api_key: <redacted>") {
		t.Errorf("check-config output does not redact the api key:\n%s", out)
	}
	if strings.Contains(out, "keep-secret-value") {
		t.Errorf("check-config output leaks the api key:\n%s", out)
	}
	if !strings.Contains(out, "mode: classic") {
		t.Errorf("check-config output lost the mode key:\n%s", out)
	}

	// The command wrapper exits 0 and prints the YAML to stdout.
	var stdout, stderr bytes.Buffer
	code := dispatch(context.Background(), []string{"check-config", "--config", path}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr: %s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "api_key: <redacted>") {
		t.Errorf("check-config command output:\n%s", stdout.String())
	}
}

func TestCheckConfigFailureListsAllProblems(t *testing.T) {
	path := writeTempConfig(t, `
mode: mirror
keep:
  url: not-a-url
`)
	out, err := checkConfig([]string{"--config", path})
	if err == nil {
		t.Fatalf("checkConfig must fail, got output:\n%s", out)
	}
	if out != "" {
		t.Errorf("failed check-config must not return YAML, got:\n%s", out)
	}
	for _, problem := range []string{"mode", "keep.url", "targets"} {
		if !strings.Contains(err.Error(), problem) {
			t.Errorf("error %q does not mention %q (all problems must be listed)", err.Error(), problem)
		}
	}

	var stdout, stderr bytes.Buffer
	code := dispatch(context.Background(), []string{"check-config", "--config", path}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want empty on failure", stdout.String())
	}
	if !strings.Contains(stderr.String(), "mode") {
		t.Errorf("stderr %q does not list the problems", stderr.String())
	}
}

func TestServeBadConfigExitsWithOne(t *testing.T) {
	code := dispatch(context.Background(), []string{"--config", "/nonexistent/config.yaml"}, io.Discard, io.Discard)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
}

// reservePort binds a port and closes it again, returning the port number.
func reservePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func TestServeLifecycle(t *testing.T) {
	// The first argument is not a known subcommand: serve must run by default.
	telemetryPort := reservePort(t)
	apiPort := reservePort(t)

	path := writeTempConfig(t, `
mode: classic
keep:
  url: https://keep.example.com
  api_key: keep-secret-value
targets:
  - name: billing
    urls: ["https://am-billing.example:9093"]
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() {
		done <- dispatch(ctx, []string{"--config", path}, io.Discard, io.Discard)
	}()

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	apiURL := "http://127.0.0.1:" + strconv.Itoa(apiPort)

	waitHealthy(t, telemetryURL+"/healthz")
	waitHealthy(t, telemetryURL+"/readyz")
	assertStatus(t, apiURL+"/", http.StatusNotFound) // API mux is empty but serving

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit code = %d, want 0", code)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("serve did not stop after context cancellation")
	}

	// After shutdown the telemetry listener must be closed.
	if resp, err := http.Get(telemetryURL + "/healthz"); err == nil {
		_ = resp.Body.Close()
		t.Error("telemetry still answers after shutdown")
	}
}

func waitHealthy(t *testing.T, url string) {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s did not become healthy within 10s", url)
}

func assertStatus(t *testing.T, url string, want int) {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == want {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s never returned status %d", url, want)
}

func TestUnknownSubcommandIsRejected(t *testing.T) {
	var out, errOut bytes.Buffer
	code := dispatch(context.Background(), []string{"chekc-config"}, &out, &errOut)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1 for a typo in the subcommand", code)
	}
	if !strings.Contains(errOut.String(), `unknown command "chekc-config"`) {
		t.Errorf("stderr %q does not name the unknown command", errOut.String())
	}
	if !strings.Contains(errOut.String(), "serve") {
		t.Errorf("stderr %q does not show usage", errOut.String())
	}
	if out.Len() != 0 {
		t.Errorf("stdout = %q, want empty", out.String())
	}
}

func TestServeHelpGoesToInjectedWriter(t *testing.T) {
	var out, errOut bytes.Buffer
	code := dispatch(context.Background(), []string{"serve", "-h"}, &out, &errOut)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 for serve -h", code)
	}
	if !strings.Contains(out.String(), "Usage") {
		t.Errorf("serve -h usage did not reach the injected stdout writer: %q", out.String())
	}
	if errOut.Len() != 0 {
		t.Errorf("stderr = %q, want empty", errOut.String())
	}
}

// A second SIGINT while the graceful shutdown is still waiting must exit
// immediately with the conventional code 130 instead of draining the whole
// shutdown budget.
func TestServeSecondSignalExits130(t *testing.T) {
	telemetryPort := reservePort(t)
	apiPort := reservePort(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: https://keep.example.com
  api_key: k
targets:
  - name: billing
    urls: ["https://am.example:9093"]
shutdown_timeout: 12s
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	done := make(chan int, 1)
	go func() {
		done <- dispatch(context.Background(), []string{"--config", path}, io.Discard, io.Discard)
	}()

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	waitHealthy(t, telemetryURL+"/healthz")

	// Park an in-flight request on the API server so graceful shutdown has
	// something to wait for: a request with incomplete headers stays active
	// until ReadHeaderTimeout (5s) aborts it, well past the second signal.
	parked, err := net.Dial("tcp", "127.0.0.1:"+strconv.Itoa(apiPort))
	if err != nil {
		t.Fatalf("park connection: %v", err)
	}
	t.Cleanup(func() { _ = parked.Close() })
	if _, err := parked.Write([]byte("GET / HTTP/1.1\r\nHost: amrelay-test\r\n")); err != nil {
		t.Fatalf("send partial request: %v", err)
	}
	time.Sleep(150 * time.Millisecond) // let the server start reading it

	if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
		t.Fatalf("send first SIGINT: %v", err)
	}
	time.Sleep(300 * time.Millisecond)
	if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
		t.Fatalf("send second SIGINT: %v", err)
	}

	select {
	case code := <-done:
		if code != 130 {
			t.Fatalf("exit code = %d, want 130 after the second SIGINT", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not exit after the second SIGINT")
	}
}

// Regression for the first-signal delivery race: main() wires the context
// through signal.NotifyContext, so the first SIGINT arms ctx.Done() AND lands
// in runServe's own channel at the same time. When runServe's select woke on
// ctx.Done() and skipped the signal case, the second-signal fast exit was
// never armed and the process drained to exit code 0 despite Ctrl+C pressed
// again. The loop makes that racy first delivery happen repeatedly: without
// the re-check roughly half of the iterations return 0, so ten runs fail with
// near certainty.
func TestServeSignalThroughNotifyContextAlwaysExits130(t *testing.T) {
	for i := 0; i < 10; i++ {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			runOneNotifyContextIteration(t)
		})
	}
}

func runOneNotifyContextIteration(t *testing.T) {
	telemetryPort := reservePort(t)
	apiPort := reservePort(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: https://keep.example.com
  api_key: k
targets:
  - name: billing
    urls: ["https://am.example:9093"]
shutdown_timeout: 2s
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	// The same wiring as main(): the context cancels on the very signal that
	// also lands in runServe's own channel.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT)
	defer stop()

	done := make(chan int, 1)
	go func() {
		done <- dispatch(ctx, []string{"--config", path}, io.Discard, io.Discard)
	}()

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	waitHealthy(t, telemetryURL+"/healthz")

	// Park an in-flight request so the graceful wait outlasts the second
	// signal (ReadHeaderTimeout is 5s, the shutdown budget is 2s).
	parked, err := net.Dial("tcp", "127.0.0.1:"+strconv.Itoa(apiPort))
	if err != nil {
		t.Fatalf("park connection: %v", err)
	}
	t.Cleanup(func() { _ = parked.Close() })
	if _, err := parked.Write([]byte("GET / HTTP/1.1\r\nHost: amrelay-test\r\n")); err != nil {
		t.Fatalf("send partial request: %v", err)
	}
	time.Sleep(150 * time.Millisecond)

	if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
		t.Fatalf("send first SIGINT: %v", err)
	}
	time.Sleep(300 * time.Millisecond)
	if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
		t.Fatalf("send second SIGINT: %v", err)
	}

	select {
	case code := <-done:
		if code != 130 {
			t.Fatalf("exit code = %d, want 130", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not exit after the second SIGINT")
	}
}

// Deterministic regression for the first-signal delivery race: main() wires
// the context through signal.NotifyContext, so one SIGINT makes ctx.Done()
// and runServe's own channel ready at the same moment and the select may
// wake on either side. The injected channel reproduces that exactly: both
// stop sources are ready before the select runs, and the signal sits in the
// buffered channel when the context branch wins. Without the non-blocking
// re-check the select picks ctx.Done() about half of the time and the
// process drains to code 0, so twenty iterations fail with near certainty.
func TestSecondSignalArmsFastExitWhenContextCancelledToo(t *testing.T) {
	for i := 0; i < 20; i++ {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			telemetryPort := reservePort(t)
			apiPort := reservePort(t)
			path := writeTempConfig(t, `
mode: classic
keep:
  url: https://keep.example.com
  api_key: k
targets:
  - name: billing
    urls: ["https://am.example:9093"]
shutdown_timeout: 2s
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

			// Capacity 2: both signals are queued without blocking, whichever
			// select case runs first.
			sigs := make(chan os.Signal, 2)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			done := make(chan int, 1)
			go func() {
				done <- runServe(ctx, sigs, []string{"--config", path}, io.Discard, io.Discard)
			}()

			// Both stop sources ready at once: this is the exact race.
			cancel()
			sigs <- syscall.SIGINT
			sigs <- syscall.SIGINT

			select {
			case code := <-done:
				if code != 130 {
					t.Fatalf("exit code = %d, want 130", code)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("serve did not exit")
			}
		})
	}
}
