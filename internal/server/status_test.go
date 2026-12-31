// Tests for the telemetry status endpoints (FR-O4, FR-O5): the JSON shapes
// of the four routes, the envelope errors for an unknown path and a wrong
// method, and the dependency-free answers without a collector.
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"runtime"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/coordination"
	"github.com/BigKAA/amrelay/internal/poller"
	"github.com/BigKAA/amrelay/internal/status"
)

// endpointStatus is the success envelope of the status endpoints.
type endpointStatus struct {
	Status string          `json:"status"`
	Data   json.RawMessage `json:"data"`
}

// endpointError is the flat error envelope of the status endpoints.
type endpointError struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
}

// getStatus GETs one endpoint and decodes the success envelope.
func getStatus(t *testing.T, tel *Telemetry, path string) (int, endpointStatus) {
	t.Helper()
	code, body := get(t, plainClient(), "http://"+hostPort(tel.Addr())+path)
	var envelope endpointStatus
	if err := json.Unmarshal([]byte(body), &envelope); err != nil {
		t.Fatalf("decode %s answer %q: %v", path, body, err)
	}
	return code, envelope
}

// requestOnce performs one request and returns the status, body and the
// headers of the answer.
func requestOnce(t *testing.T, client *http.Client, method, url string) (int, string, http.Header) {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatalf("build %s %s: %v", method, url, err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body of %s: %v", url, err)
	}
	return resp.StatusCode, string(body), resp.Header
}

func TestStatusConfigServesRenderedYAML(t *testing.T) {
	tel := newStatusTelemetry(t)
	code, envelope := getStatus(t, tel, "/api/v1/status/config")
	if code != http.StatusOK || envelope.Status != "success" {
		t.Fatalf("config = (%d, %q), want 200 success", code, envelope.Status)
	}
	var data struct {
		YAML string `json:"yaml"`
	}
	if err := json.Unmarshal(envelope.Data, &data); err != nil {
		t.Fatalf("decode config data: %v", err)
	}
	if data.YAML != "mode: fork\nkeep:\n  api_key: <redacted>\n" {
		t.Errorf("config yaml = %q, want the rendered startup YAML", data.YAML)
	}
}

func TestStatusTargetsServesMergedView(t *testing.T) {
	tel := newStatusTelemetry(t)
	code, envelope := getStatus(t, tel, "/api/v1/status/targets")
	if code != http.StatusOK || envelope.Status != "success" {
		t.Fatalf("targets = (%d, %q), want 200 success", code, envelope.Status)
	}
	var data struct {
		Targets []struct {
			Name      string  `json:"name"`
			Owned     bool    `json:"owned"`
			LastPoll  *string `json:"lastPoll"`
			Reconcile struct {
				Enabled        bool   `json:"enabled"`
				DisabledReason string `json:"disabledReason"`
			} `json:"reconcile"`
		} `json:"targets"`
	}
	if err := json.Unmarshal(envelope.Data, &data); err != nil {
		t.Fatalf("decode targets data: %v", err)
	}
	if len(data.Targets) != 1 || data.Targets[0].Name != "billing" {
		t.Fatalf("targets = %+v, want one billing entry", data.Targets)
	}
	if data.Targets[0].LastPoll != nil {
		t.Errorf("lastPoll = %v, want null before the first poll", *data.Targets[0].LastPoll)
	}
	if data.Targets[0].Reconcile.Enabled || data.Targets[0].Reconcile.DisabledReason != "reconciliation is disabled" {
		t.Errorf("reconcile = %+v, want the disabled object", data.Targets[0].Reconcile)
	}
}

func TestStatusRuntimeInfoShape(t *testing.T) {
	tel := newStatusTelemetry(t)
	code, envelope := getStatus(t, tel, "/api/v1/status/runtimeinfo")
	if code != http.StatusOK || envelope.Status != "success" {
		t.Fatalf("runtimeinfo = (%d, %q), want 200 success", code, envelope.Status)
	}
	var data struct {
		StartTime    string `json:"startTime"`
		Mode         string `json:"mode"`
		Coordination struct {
			Type      string `json:"type"`
			Identity  string `json:"identity"`
			Namespace string `json:"namespace"`
			Ready     bool   `json:"ready"`
		} `json:"coordination"`
		Keep struct {
			URL   string `json:"url"`
			State string `json:"state"`
		} `json:"keep"`
	}
	if err := json.Unmarshal(envelope.Data, &data); err != nil {
		t.Fatalf("decode runtimeinfo data: %v", err)
	}
	if data.StartTime != "2026-05-01T08:00:00Z" {
		t.Errorf("startTime = %q, want the collector start time", data.StartTime)
	}
	if data.Mode != "fork" {
		t.Errorf("mode = %q, want fork", data.Mode)
	}
	if data.Coordination.Type != "k8s" || data.Coordination.Identity != "pod-1" ||
		data.Coordination.Namespace != "amrelay" || !data.Coordination.Ready {
		t.Errorf("coordination = %+v, want k8s/pod-1/amrelay/ready", data.Coordination)
	}
	if data.Keep.State != "unknown" {
		t.Errorf("keep state = %q, want unknown before any send", data.Keep.State)
	}
}

func TestStatusBuildInfoShape(t *testing.T) {
	tel := newStatusTelemetry(t)
	code, envelope := getStatus(t, tel, "/api/v1/status/buildinfo")
	if code != http.StatusOK || envelope.Status != "success" {
		t.Fatalf("buildinfo = (%d, %q), want 200 success", code, envelope.Status)
	}
	var data struct {
		Version   string `json:"version"`
		Commit    string `json:"commit"`
		BuildDate string `json:"buildDate"`
		GoVersion string `json:"goVersion"`
	}
	if err := json.Unmarshal(envelope.Data, &data); err != nil {
		t.Fatalf("decode buildinfo data: %v", err)
	}
	if data.Version != "1.2.3" || data.Commit != "abc1234" || data.BuildDate != "2026-04-01T00:00:00Z" {
		t.Errorf("build = %+v, want the collector build fields", data)
	}
	if data.GoVersion != runtime.Version() {
		t.Errorf("goVersion = %q, want runtime.Version()", data.GoVersion)
	}
}

// An unknown path under the prefix answers 404 not_found in the envelope
// for any method - the catch-all never inspects the method - and a wrong
// method on a real endpoint answers 405 method_not_allowed with Allow: GET.
func TestStatusEndpointErrors(t *testing.T) {
	tel := newStatusTelemetry(t)

	code, body, _ := requestOnce(t, plainClient(), http.MethodGet,
		"http://"+hostPort(tel.Addr())+"/api/v1/status/nope")
	if code != http.StatusNotFound {
		t.Fatalf("unknown path = %d, want 404", code)
	}
	var notFound endpointError
	if err := json.Unmarshal([]byte(body), &notFound); err != nil {
		t.Fatalf("decode 404 answer %q: %v", body, err)
	}
	if notFound.Status != "error" || notFound.ErrorType != "not_found" {
		t.Errorf("404 answer = %+v, want error/not_found", notFound)
	}

	for _, method := range []string{http.MethodPost, http.MethodDelete} {
		code, body, _ := requestOnce(t, plainClient(), method,
			"http://"+hostPort(tel.Addr())+"/api/v1/status/nope")
		if code != http.StatusNotFound {
			t.Errorf("%s unknown path = %d, want 404 regardless of the method", method, code)
		}
		var notFound endpointError
		if err := json.Unmarshal([]byte(body), &notFound); err != nil {
			t.Fatalf("decode %s 404 answer %q: %v", method, body, err)
		}
		if notFound.Status != "error" || notFound.ErrorType != "not_found" {
			t.Errorf("%s 404 answer = %+v, want error/not_found", method, notFound)
		}
	}

	code, body, header := requestOnce(t, plainClient(), http.MethodPost,
		"http://"+hostPort(tel.Addr())+"/api/v1/status/targets")
	if code != http.StatusMethodNotAllowed {
		t.Fatalf("POST targets = %d, want 405", code)
	}
	var method envelope405
	if err := json.Unmarshal([]byte(body), &method); err != nil {
		t.Fatalf("decode 405 answer %q: %v", body, err)
	}
	if method.ErrorType != "method_not_allowed" || method.Error != "method not allowed" {
		t.Errorf("405 answer = %+v, want method_not_allowed", method)
	}
	if allow := header.Get("Allow"); allow != http.MethodGet {
		t.Errorf("Allow = %q, want GET", allow)
	}
}

// HEAD answers like GET in the Prometheus API style: the same status code
// and headers with an empty body, so a probe can check the endpoints
// without downloading the payload.
func TestStatusEndpointsAnswerHeadLikeGet(t *testing.T) {
	tel := newStatusTelemetry(t)
	base := "http://" + hostPort(tel.Addr())

	for _, path := range []string{
		"/api/v1/status/config",
		"/api/v1/status/targets",
		"/api/v1/status/runtimeinfo",
		"/api/v1/status/buildinfo",
	} {
		_, _, getHeader := requestOnce(t, plainClient(), http.MethodGet, base+path)
		code, body, header := requestOnce(t, plainClient(), http.MethodHead, base+path)
		if code != http.StatusOK {
			t.Errorf("HEAD %s = %d, want 200 like GET", path, code)
		}
		if body != "" {
			t.Errorf("HEAD %s carried a body of %d bytes, want none", path, len(body))
		}
		if got := header.Get("Content-Type"); got != getHeader.Get("Content-Type") {
			t.Errorf("HEAD %s content type = %q, want the GET value %q", path, got, getHeader.Get("Content-Type"))
		}
		if got, want := header.Get("Content-Length"), getHeader.Get("Content-Length"); got != want {
			t.Errorf("HEAD %s content length = %q, want the GET value %q", path, got, want)
		}
	}
}

// envelope405 is the subset of the 405 answer the test pins.
type envelope405 struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
}

// Without a collector the endpoints answer dependency-free: empty targets,
// an empty runtime with keep unknown, and unknown build fields except the
// Go version.
func TestStatusEndpointsWithoutCollector(t *testing.T) {
	tel := newTelemetry(t, TelemetryOptions{Listen: "127.0.0.1:0", Ready: func() bool { return true }})
	tel.Start()
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	_, envelope := getStatus(t, tel, "/api/v1/status/targets")
	if string(envelope.Data) != `{"targets":[]}` {
		t.Errorf("targets data = %s, want an empty list", envelope.Data)
	}

	_, envelope = getStatus(t, tel, "/api/v1/status/runtimeinfo")
	if !bytes.Contains(envelope.Data, []byte(`"mode":""`)) ||
		!bytes.Contains(envelope.Data, []byte(`"state":"unknown"`)) {
		t.Errorf("runtimeinfo data = %s, want empty mode and unknown keep", envelope.Data)
	}

	_, envelope = getStatus(t, tel, "/api/v1/status/buildinfo")
	for _, want := range []string{
		`"version":"unknown"`, `"commit":"unknown"`, `"buildDate":"unknown"`,
		`"goVersion":"` + runtime.Version() + `"`,
	} {
		if !bytes.Contains(envelope.Data, []byte(want)) {
			t.Errorf("buildinfo data = %s, want %s", envelope.Data, want)
		}
	}
}

// newStatusTelemetry builds a telemetry server with an attached collector
// and a rendered configuration string.
func newStatusTelemetry(t *testing.T) *Telemetry {
	t.Helper()
	c := status.New(time.Date(2026, 5, 1, 8, 0, 0, 0, time.UTC), status.Build{
		Version: "1.2.3", Commit: "abc1234", BuildDate: "2026-04-01T00:00:00Z",
		GoVersion: runtime.Version(),
	})
	c.Attach(status.Sources{
		Targets: []string{"billing"},
		Poller: fakeStatusPoller{statuses: []poller.Status{
			{Target: "billing", Owned: true},
		}},
		Mode: "fork",
		Coordination: func() (coordination.Info, bool) {
			return coordination.Info{Type: "k8s", Identity: "pod-1", Namespace: "amrelay"}, true
		},
	})
	tel := newTelemetry(t, TelemetryOptions{
		Listen:     "127.0.0.1:0",
		Ready:      func() bool { return true },
		Collector:  c,
		ConfigYAML: "mode: fork\nkeep:\n  api_key: <redacted>\n",
	})
	tel.Start()
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })
	return tel
}
