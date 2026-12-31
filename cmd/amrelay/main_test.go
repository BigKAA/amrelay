// Tests for the command dispatch: version, check-config and serve.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	lines := strings.Split(strings.TrimRight(out.String(), "\n"), "\n")
	if len(lines) != 4 {
		t.Fatalf("version printed %d lines, want 4 (version, commit, build date, go version):\n%s", len(lines), out.String())
	}
	if !strings.HasPrefix(lines[0], "amrelay version ") {
		t.Errorf("first line %q does not start with \"amrelay version \"", lines[0])
	}
	// Unset stamps print "unknown", never empty.
	if !strings.HasPrefix(lines[1], "commit ") || strings.TrimSpace(strings.TrimPrefix(lines[1], "commit ")) == "" {
		t.Errorf("commit line %q is missing or empty", lines[1])
	}
	if !strings.HasPrefix(lines[2], "build date ") || strings.TrimSpace(strings.TrimPrefix(lines[2], "build date ")) == "" {
		t.Errorf("build date line %q is missing or empty", lines[2])
	}
	if !strings.HasPrefix(lines[3], "go version ") || strings.TrimSpace(strings.TrimPrefix(lines[3], "go version ")) == "" {
		t.Errorf("go version line %q is missing or empty", lines[3])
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

// reservePorts opens n listeners on 127.0.0.1 at the same time, reads their
// ports and closes them all again. The OS hands out distinct ports to
// concurrently open listeners, so the returned ports are distinct; binding
// one port at a time and closing it before the next can return the same port
// twice (observed about 1 in 20000 runs, more often under churn), which made
// telemetry and the API collide and the serve tests fail with exit code 1.
func reservePorts(t *testing.T, n int) []int { //nolint:unparam // every serve test reserves the same telemetry and API pair
	t.Helper()
	listeners := make([]net.Listener, n)
	ports := make([]int, n)
	for i := range listeners {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("reserve port %d: %v", i, err)
		}
		listeners[i] = ln
		ports[i] = ln.Addr().(*net.TCPAddr).Port
	}
	for _, ln := range listeners {
		_ = ln.Close()
	}
	return ports
}

func TestServeLifecycle(t *testing.T) {
	// The first argument is not a known subcommand: serve must run by default.
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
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
	// 30s instead of a tighter bound: the ceiling only has to catch a serve
	// that never comes up, and a wrong binary still fails its own
	// assertions; under full-suite load startup can be slow.
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(30 * time.Second)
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
	t.Fatalf("%s did not become healthy within 30s", url)
}

// parkConnection opens a TCP connection to addr and retries until the peer
// accepts: the serve tests dial the API port right after the telemetry
// health check, but the API server is started after telemetry and under
// load a single dial can race its listener.
func parkConnection(t *testing.T, addr string) net.Conn {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			return conn
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("park connection to %s: %v", addr, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func assertStatus(t *testing.T, url string, want int) {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(30 * time.Second)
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
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]
	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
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
	parked := parkConnection(t, "127.0.0.1:"+strconv.Itoa(apiPort))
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

	waitForFastExit130(t, done)
}

// waitForFastExit130 waits for the dispatch exit code and requires 130. A
// process-wide SIGINT can be dropped when the one-slot signal buffer is
// still occupied under heavy machine load, so the second signal is re-sent
// every 2s while waiting: that is the same signal the fast exit expects,
// and under normal scheduling it is never needed. Any code other than 130
// fails at once.
//
// Right before every re-sent SIGINT the done channel is checked without
// blocking: once the serve goroutine has finished, dispatch no longer
// registers a signal handler, and a further SIGINT would take the default
// action - killing the whole test binary. That re-check cannot close the
// window completely: the serve goroutine can still exit between the check
// and the syscall.Kill, leaving a stray SIGINT with no registered handler.
// So the helper registers a test-owned signal sink for its duration: Go
// delivers a signal to every registered channel, so the serve goroutine
// keeps receiving its signals while a stray one lands harmlessly in the
// sink. The deadline is evaluated right after the 2s tick, so the effective
// wait can overshoot the documented 10s by up to 2s before the test fails:
// the ceiling only has to catch a serve that never exits.
func waitForFastExit130(t *testing.T, done chan int) {
	t.Helper()
	sink := make(chan os.Signal, 4)
	signal.Notify(sink, syscall.SIGINT)
	t.Cleanup(func() { signal.Stop(sink) })
	deadline := time.Now().Add(10 * time.Second)
	for {
		select {
		case code := <-done:
			requireExit130(t, code)
			return
		case <-time.After(2 * time.Second):
			// A finished serve must not receive another SIGINT, so check
			// once more without blocking before re-sending.
			select {
			case code := <-done:
				requireExit130(t, code)
				return
			default:
			}
			if time.Now().After(deadline) {
				t.Fatal("serve did not exit after the second SIGINT")
			}
			if err := syscall.Kill(os.Getpid(), syscall.SIGINT); err != nil {
				t.Fatalf("re-send SIGINT: %v", err)
			}
		}
	}
}

// requireExit130 fails the test on any exit code but the fast-exit 130.
func requireExit130(t *testing.T, code int) {
	t.Helper()
	if code != 130 {
		t.Fatalf("exit code = %d, want 130 after the second SIGINT", code)
	}
}

// Regression for the real process wiring: dispatch registers the only signal
// sink of the process, so the first SIGINT deterministically wakes the signal
// case of runServe and arms the second-signal fast exit, and the second SIGINT
// lands in the freed buffer slot. This exercises the production path end to
// end: dispatch with a Background context plus real SIGINTs delivered to the
// process. The loop repeats the delivery so a wiring regression cannot hide
// behind one lucky iteration. Signals are process-wide, so this test never
// runs in parallel with anything else that relies on them.
func TestServeRealWiringExits130(t *testing.T) {
	for i := 0; i < 10; i++ {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			runOneRealSignalIteration(t)
		})
	}
}

func runOneRealSignalIteration(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]
	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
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

	// The same wiring as main(): a Background context, so the channel
	// registered by dispatch is the only signal sink of the process.
	done := make(chan int, 1)
	go func() {
		done <- dispatch(context.Background(), []string{"--config", path}, io.Discard, io.Discard)
	}()

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	waitHealthy(t, telemetryURL+"/healthz")

	// Park an in-flight request so the graceful wait outlasts the second
	// signal (ReadHeaderTimeout is 5s, the shutdown budget is 2s).
	parked := parkConnection(t, "127.0.0.1:"+strconv.Itoa(apiPort))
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

	waitForFastExit130(t, done)
}

// The second-signal fast exit cancels the shutdown context through the
// deferred cancel on its way to exit 130, which makes the api and telemetry
// Shutdown calls return context.Canceled. That is the fast exit working as
// designed, so no shutdown warning may carry "context canceled".
func TestServeSecondSignalFastExitLogsNoContextCanceled(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]
	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key: k
targets:
  - name: billing
    urls: ["https://am.example:9093"]
shutdown_timeout: 10s
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	// runServe builds its logger on os.Stdout at startup, so capture the
	// output by swapping os.Stdout for a pipe for the duration of the run.
	// This test is serial: parallel tests are paused while it runs.
	pipeR, pipeW, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	savedStdout := os.Stdout
	os.Stdout = pipeW
	// Restore stdout on every exit path: a fatal in between would leave the
	// pipe in place for the rest of the package, and later tests would block
	// once its buffer fills.
	t.Cleanup(func() {
		os.Stdout = savedStdout
		_ = pipeW.Close()
		_ = pipeR.Close()
	})
	captured := make(chan []byte, 1)
	go func() {
		data, _ := io.ReadAll(pipeR)
		captured <- data
	}()

	sigs := make(chan os.Signal, 2)
	done := make(chan int, 1)
	go func() {
		done <- runServe(context.Background(), sigs, []string{"--config", path}, io.Discard, io.Discard)
	}()

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	waitHealthy(t, telemetryURL+"/healthz")

	// Park an in-flight request on the API server so api.Shutdown cannot
	// finish before the fast exit cancels the shutdown context: only then
	// do the warnings this test pins happen at all.
	parked := parkConnection(t, "127.0.0.1:"+strconv.Itoa(apiPort))
	t.Cleanup(func() { _ = parked.Close() })
	if _, err := parked.Write([]byte("GET / HTTP/1.1\r\nHost: amrelay-test\r\n")); err != nil {
		t.Fatalf("send partial request: %v", err)
	}
	time.Sleep(150 * time.Millisecond) // let the server start reading it

	sigs <- syscall.SIGINT
	time.Sleep(300 * time.Millisecond)
	sigs <- syscall.SIGINT

	select {
	case code := <-done:
		if code != 130 {
			t.Fatalf("exit code = %d, want 130", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not exit after the second signal")
	}

	// Telemetry is the last server the shutdown goroutine stops, and its
	// Shutdown closes the listener before anything else, so once the port
	// refuses connections both shutdown warnings (if the bug exists) are
	// already written. A blind sleep here could restore stdout too early and
	// pass while the warnings land on the real stdout.
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := http.Get(telemetryURL + "/healthz")
		if err == nil {
			_ = resp.Body.Close()
			if time.Now().After(deadline) {
				t.Fatal("telemetry listener still open after the fast exit")
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}
		break
	}
	time.Sleep(50 * time.Millisecond) // let the shutdown goroutine return
	os.Stdout = savedStdout
	_ = pipeW.Close()
	out := string(<-captured)

	if strings.Contains(out, "context canceled") {
		t.Fatalf("the fast exit logged context canceled warnings:\n%s", out)
	}
}

// Deterministic check of the combined stop path that still exists: a caller
// cancels the context and delivers signals at the same moment (orchestrator
// stop while an operator presses Ctrl+C). The injected channel reproduces
// that exactly: both stop sources are ready before the select runs, and the
// first signal sits in the buffered channel when the context branch wins.
// Without the non-blocking re-check the select wakes on ctx.Done() about half
// of the time, the second-signal fast exit stays unarmed and the process
// drains to code 0, so twenty iterations fail with near certainty.
func TestSecondSignalArmsFastExitWhenContextCancelledToo(t *testing.T) {
	for i := 0; i < 20; i++ {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			ports := reservePorts(t, 2)
			telemetryPort, apiPort := ports[0], ports[1]
			keepURL := newKeepStub(t)
			path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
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

			// Capacity 2: both signals are queued without blocking, whichever
			// select case runs first.
			sigs := make(chan os.Signal, 2)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			done := make(chan int, 1)
			go func() {
				done <- runServe(ctx, sigs, []string{"--config", path}, io.Discard, io.Discard)
			}()

			// Park an in-flight request on the API server so the graceful
			// shutdown cannot finish before the fast exit cancels it: only
			// then is exit 130 the only possible outcome (ReadHeaderTimeout
			// is 5s, the budget is 2s). Without the parked request a heavily
			// descheduled run can complete the whole graceful drain before
			// the fast-exit select executes and exit 0 legitimately.
			waitHealthy(t, "http://127.0.0.1:"+strconv.Itoa(telemetryPort)+"/healthz")
			parked := parkConnection(t, "127.0.0.1:"+strconv.Itoa(apiPort))
			t.Cleanup(func() { _ = parked.Close() })
			if _, err := parked.Write([]byte("GET / HTTP/1.1\r\nHost: amrelay-test\r\n")); err != nil {
				t.Fatalf("send partial request: %v", err)
			}
			time.Sleep(150 * time.Millisecond) // let the server start reading it

			// Both stop sources delivered to a serve already sitting in the
			// stop-request select: the two signals are queued first, then the
			// context is cancelled. Whichever select branch wins, at least one
			// signal is consumed as signalled and the second one stays queued
			// for the fast-exit select; cancelling first would open a window
			// where the select wakes before the signals are queued and the
			// run drains to code 0 instead.
			sigs <- syscall.SIGINT
			sigs <- syscall.SIGINT
			cancel()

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

// The remaining combined path: the context is cancelled first (orchestrator
// stop) and a SIGINT arrives only afterwards, while the graceful shutdown is
// already draining. runServe must still stop gracefully with exit code 0 and
// must not hang: a single late signal has no second-signal fast exit to arm.
func TestContextCancelledFirstLateSignalStopsGracefully(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]
	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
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

	sigs := make(chan os.Signal, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan int, 1)
	go func() {
		done <- runServe(ctx, sigs, []string{"--config", path}, io.Discard, io.Discard)
	}()

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	waitHealthy(t, telemetryURL+"/healthz")

	// Cancel first and give runServe time to observe it, so the signal below
	// arrives strictly after the shutdown started. The outcome is exit 0 for
	// every interleaving: with one signal in flight even an armed fast exit
	// still waits for the graceful shutdown to finish.
	cancel()
	time.Sleep(200 * time.Millisecond)

	sigs <- syscall.SIGINT

	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 for a graceful stop after context cancellation", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not stop after the cancelled context and the late signal")
	}
}

// oneAlertJSON is the response of the emulated Alertmanager: one active alert.
const oneAlertJSON = `[{"labels":{"alertname":"TestAlert","instance":"web-1"},"annotations":{"summary":"s"},"startsAt":"2026-01-01T12:00:00Z","status":{"state":"active","silencedBy":[],"inhibitedBy":[]},"fingerprint":"fp-serve-1"}]`

// newKeepStub serves 202 on every request. Serve tests that do not assert
// the delivery itself point keep.url at it, so the dispatcher drains
// instantly at shutdown instead of retrying an unreachable Keep.
func newKeepStub(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// newAlertmanagerStub serves a fixed body on every request.
func newAlertmanagerStub(t *testing.T, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// findMetricSample returns the value of the sample line that starts with the
// given metric name and labels in the Prometheus text format; found is false
// when no such line exists.
func findMetricSample(body, nameAndLabels string) (value float64, found bool) {
	prefix := nameAndLabels + " "
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, prefix) {
			continue
		}
		raw := strings.TrimSpace(strings.TrimPrefix(line, prefix))
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return 0, false
		}
		return v, true
	}
	return 0, false
}

// fetchMetricsBody fetches the /metrics output, retrying until the server
// answers.
func fetchMetricsBody(t *testing.T, url string) string {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr == nil && resp.StatusCode == http.StatusOK {
				return string(body)
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s did not answer within 10s", url)
	return ""
}

// waitMetricSample fetches /metrics until the sample with the given name and
// labels exists and pred accepts its value.
func waitMetricSample(t *testing.T, url, nameAndLabels string, pred func(float64) bool) float64 {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var body string
	for time.Now().Before(deadline) {
		body = fetchMetricsBody(t, url)
		if v, ok := findMetricSample(body, nameAndLabels); ok && pred(v) {
			return v
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("metric %q did not reach the expected value within 10s; last body:\n%s", nameAndLabels, body)
	return 0
}

// The poller runs inside serve: its first poll is immediate and the FR-O1
// per-target metrics appear on the telemetry /metrics endpoint.
func TestServeRunsPollerAndExposesMetrics(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]
	am := newAlertmanagerStub(t, oneAlertJSON)

	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key: keep-secret-value
targets:
  - name: billing
    urls: ["`+am.URL+`"]
    poll_interval: 20ms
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
	waitHealthy(t, telemetryURL+"/healthz")

	if v := waitMetricSample(t, telemetryURL+"/metrics", `amrelay_up{target="billing"}`, func(v float64) bool { return v == 1 }); v != 1 {
		t.Fatalf("amrelay_up = %v, want 1 after the first poll", v)
	}
	if v := waitMetricSample(t, telemetryURL+"/metrics", `amrelay_poll_total{result="success",target="billing"}`, func(v float64) bool { return v >= 1 }); v < 1 {
		t.Fatalf("amrelay_poll_total{result=success} = %v, want at least 1", v)
	}
	if v := waitMetricSample(t, telemetryURL+"/metrics", `amrelay_poll_duration_seconds_count{target="billing"}`, func(v float64) bool { return v >= 1 }); v < 1 {
		t.Fatalf("amrelay_poll_duration_seconds_count = %v, want at least 1", v)
	}
	if v := waitMetricSample(t, telemetryURL+"/metrics", `amrelay_events_sent_total{target="billing"}`, func(v float64) bool { return v >= 1 }); v < 1 {
		t.Fatalf("amrelay_events_sent_total = %v, want at least 1 delivered event", v)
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

// A hanging Alertmanager must not delay the stop: the poller requests are
// bound to the poller context, so cancellation aborts the in-flight poll and
// serve exits well under the 10s request timeout.
func TestServeStopsPromptlyWhenTargetHangs(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]
	arrived := make(chan struct{}, 1)
	hang := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case arrived <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-time.After(8 * time.Second):
		}
	}))
	t.Cleanup(hang.Close)

	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key: keep-secret-value
targets:
  - name: billing
    urls: ["`+hang.URL+`"]
    poll_interval: 20ms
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
	waitHealthy(t, telemetryURL+"/healthz")
	select {
	case <-arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("the poller never reached the hanging Alertmanager")
	}

	cancel()
	start := time.Now()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("serve exit code = %d, want 0", code)
		}
		if elapsed := time.Since(start); elapsed > 5*time.Second {
			t.Fatalf("serve took %s to stop; the hanging poll must be cancelled through the poller context", elapsed)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("serve did not stop after context cancellation")
	}
}

// A target the poller cannot build (basic auth without a password passes
// configuration validation but the Alertmanager client rejects it) fails
// serve with exit code 1 after shutting the servers down.
func TestServePollerFailureExitsWithOne(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]
	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key: keep-secret-value
targets:
  - name: billing
    urls: ["https://am.example:9093"]
    username: ops
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	done := make(chan int, 1)
	go func() {
		done <- dispatch(context.Background(), []string{"--config", path}, io.Discard, io.Discard)
	}()

	select {
	case code := <-done:
		if code != 1 {
			t.Fatalf("serve exit code = %d, want 1 when the poller cannot be built", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not exit after the poller failure")
	}
}

// keepEventRequest is one recorded event request of the Keep emulator.
type keepEventRequest struct {
	method string
	path   string
	query  url.Values
	apiKey string
	body   string
}

// TestServeDeliversEventsToKeep runs serve end to end against an httptest
// Alertmanager and an httptest Keep: the first poll produces one firing
// event that arrives as one POST to /alerts/event/prometheus with the API
// key header, the alert disappearing produces a resolved event with endsAt
// set, and the context stop exits 0.
func TestServeDeliversEventsToKeep(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	// The Alertmanager serves one alert on the first poll and an empty list
	// afterwards, so the second batch resolves it (resolve_after: 1).
	var amPolls atomic.Int64
	am := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		body := oneAlertJSON
		if amPolls.Add(1) > 1 {
			body = "[]"
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(am.Close)

	// The Keep emulator records the event requests and answers 202.
	var keepMu sync.Mutex
	var keepRequests []keepEventRequest
	keep := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		req := keepEventRequest{
			method: r.Method,
			path:   r.URL.Path,
			query:  r.URL.Query(),
			apiKey: r.Header.Get("X-API-KEY"),
			body:   string(raw),
		}
		keepMu.Lock()
		keepRequests = append(keepRequests, req)
		keepMu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(keep.Close)

	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keep.URL+`
  api_key: keep-secret-value
targets:
  - name: billing
    urls: ["`+am.URL+`"]
    poll_interval: 20ms
resolve_after: 1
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
	t.Cleanup(cancel)

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	waitHealthy(t, telemetryURL+"/healthz")

	// Two deliveries: the firing event of the first poll, then the resolved
	// event once the alert disappears.
	deadline := time.Now().Add(10 * time.Second)
	for {
		keepMu.Lock()
		n := len(keepRequests)
		keepMu.Unlock()
		if n >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("keep received %d requests within 10s, want 2", n)
		}
		time.Sleep(20 * time.Millisecond)
	}

	keepMu.Lock()
	first, second := keepRequests[0], keepRequests[1]
	keepMu.Unlock()

	if first.method != http.MethodPost {
		t.Errorf("first request method = %s, want POST", first.method)
	}
	if first.path != "/alerts/event/prometheus" {
		t.Errorf("first request path = %s, want /alerts/event/prometheus", first.path)
	}
	if first.apiKey != "keep-secret-value" {
		t.Errorf("first request X-API-KEY = %q, want the configured key", first.apiKey)
	}
	if len(first.query) != 0 {
		t.Errorf("first request query = %v, want none without a configured provider", first.query)
	}

	var firstPayload struct {
		Version string `json:"version"`
		Status  string `json:"status"`
		Alerts  []struct {
			Status      string `json:"status"`
			Fingerprint string `json:"fingerprint"`
		} `json:"alerts"`
	}
	if err := json.Unmarshal([]byte(first.body), &firstPayload); err != nil {
		t.Fatalf("decode first payload: %v\nbody: %s", err, first.body)
	}
	if firstPayload.Version != "4" {
		t.Errorf("first payload version = %q, want \"4\"", firstPayload.Version)
	}
	if firstPayload.Status != "firing" || len(firstPayload.Alerts) != 1 ||
		firstPayload.Alerts[0].Status != "firing" || firstPayload.Alerts[0].Fingerprint != "fp-serve-1" {
		t.Errorf("first payload = %+v, want the firing fp-serve-1 alert", firstPayload)
	}

	var secondPayload struct {
		Status string `json:"status"`
		Alerts []struct {
			Status      string  `json:"status"`
			Fingerprint string  `json:"fingerprint"`
			EndsAt      *string `json:"endsAt"`
		} `json:"alerts"`
	}
	if err := json.Unmarshal([]byte(second.body), &secondPayload); err != nil {
		t.Fatalf("decode second payload: %v\nbody: %s", err, second.body)
	}
	if secondPayload.Status != "resolved" || len(secondPayload.Alerts) != 1 ||
		secondPayload.Alerts[0].Status != "resolved" || secondPayload.Alerts[0].Fingerprint != "fp-serve-1" {
		t.Errorf("second payload = %+v, want the resolved fp-serve-1 alert", secondPayload)
	}
	if secondPayload.Alerts[0].EndsAt == nil || *secondPayload.Alerts[0].EndsAt == "" {
		t.Errorf("resolved alert endsAt = %v, want the detection time", secondPayload.Alerts[0].EndsAt)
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

// A keep.ca_file that passes configuration validation (the file is readable)
// but carries no PEM certificate fails the dispatcher constructor: serve
// must unwind like a poller failure with exit code 1.
func TestServeDispatcherFailureExitsWithOne(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	caFile := filepath.Join(t.TempDir(), "ca.txt")
	if err := os.WriteFile(caFile, []byte("not a certificate\n"), 0o600); err != nil {
		t.Fatalf("write ca file: %v", err)
	}

	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key: keep-secret-value
  ca_file: `+caFile+`
targets:
  - name: billing
    urls: ["https://am.example:9093"]
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	done := make(chan int, 1)
	go func() {
		done <- dispatch(context.Background(), []string{"--config", path}, io.Discard, io.Discard)
	}()

	select {
	case code := <-done:
		if code != 1 {
			t.Fatalf("serve exit code = %d, want 1 when the dispatcher cannot be built", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not exit after the dispatcher failure")
	}
}

// An api.tls cert_file that is readable but is not a certificate passes
// configuration validation and fails the API server constructor: serve must
// shut the telemetry server down and exit with code 1.
func TestServeAPICertFailureExitsWithOne(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	junk := filepath.Join(t.TempDir(), "junk.pem")
	if err := os.WriteFile(junk, []byte("not a certificate\n"), 0o600); err != nil {
		t.Fatalf("write junk cert file: %v", err)
	}

	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key: keep-secret-value
targets:
  - name: billing
    urls: ["https://am.example:9093"]
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
  tls:
    cert_file: `+junk+`
    key_file: `+junk+`
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	done := make(chan int, 1)
	go func() {
		done <- dispatch(context.Background(), []string{"--config", path}, io.Discard, io.Discard)
	}()

	select {
	case code := <-done:
		if code != 1 {
			t.Fatalf("serve exit code = %d, want 1 when the API server cannot start", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not exit after the API server failure")
	}
}

// A telemetry port occupied by another listener passes configuration
// validation and fails the telemetry bind: serve must exit with code 1.
func TestServeTelemetryBindFailureExitsWithOne(t *testing.T) {
	ports := reservePorts(t, 2)
	telemetryPort, apiPort := ports[0], ports[1]

	ln, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(telemetryPort))
	if err != nil {
		t.Fatalf("occupy the telemetry port: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	keepURL := newKeepStub(t)
	path := writeTempConfig(t, `
mode: classic
keep:
  url: `+keepURL+`
  api_key: keep-secret-value
targets:
  - name: billing
    urls: ["https://am.example:9093"]
api:
  listen: "127.0.0.1:`+strconv.Itoa(apiPort)+`"
telemetry:
  listen: "127.0.0.1:`+strconv.Itoa(telemetryPort)+`"
`)

	done := make(chan int, 1)
	go func() {
		done <- dispatch(context.Background(), []string{"--config", path}, io.Discard, io.Discard)
	}()

	select {
	case code := <-done:
		if code != 1 {
			t.Fatalf("serve exit code = %d, want 1 when the telemetry port is taken", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not exit after the telemetry bind failure")
	}
}

// check-config -h is a help request: usage goes to the injected stdout and
// the exit code is 0.
func TestCheckConfigHelpGoesToInjectedWriter(t *testing.T) {
	var out, errOut bytes.Buffer
	code := dispatch(context.Background(), []string{"check-config", "-h"}, &out, &errOut)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0 for check-config -h", code)
	}
	if !strings.Contains(out.String(), "Usage") {
		t.Errorf("check-config -h output %q does not show usage", out.String())
	}
	if errOut.Len() != 0 {
		t.Errorf("stderr = %q, want empty", errOut.String())
	}
}
