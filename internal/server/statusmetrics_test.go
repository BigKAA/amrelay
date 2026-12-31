// Tests for the status gauges on /metrics (FR-O1): alerts_active with the
// target and status labels (0 for an unowned target), uptime_seconds and
// build_info with the four build labels, exposed from a collector snapshot
// built in the test.
package server

import (
	"context"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/coordination"
	"github.com/BigKAA/amrelay/internal/poller"
	"github.com/BigKAA/amrelay/internal/status"
)

// fakeStatusPoller serves canned poller statuses to the status collector.
type fakeStatusPoller struct{ statuses []poller.Status }

func (f fakeStatusPoller) Statuses() []poller.Status { return f.statuses }

func TestTelemetryMetricsExposeStatusGauges(t *testing.T) {
	c := status.New(time.Now().Add(-time.Minute), status.Build{
		Version: "9.9.9", Commit: "cafe123", BuildDate: "2026-03-01T00:00:00Z",
		GoVersion: runtime.Version(),
	})
	c.Attach(status.Sources{
		Targets: []string{"billing", "ghost"},
		Poller: fakeStatusPoller{statuses: []poller.Status{
			{Target: "billing", Owned: true, Up: true, Firing: 7, Suppressed: 2},
			{Target: "ghost", Owned: false, Firing: 5, Suppressed: 5},
		}},
		Mode: "classic",
		Coordination: func() (coordination.Info, bool) {
			return coordination.Info{Type: coordination.TypeNone}, true
		},
	})

	tel := newTelemetry(t, TelemetryOptions{
		Listen:    "127.0.0.1:0",
		Ready:     func() bool { return true },
		Collector: c,
	})
	tel.Start()
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	body := scrapeMetrics(t, tel)

	// alerts_active carries both statuses per target; the unowned target is
	// pinned at 0 even though its snapshot carries counts.
	for _, sample := range []struct {
		line string
		want float64
	}{
		{`amrelay_alerts_active{status="firing",target="billing"}`, 7},
		{`amrelay_alerts_active{status="suppressed",target="billing"}`, 2},
		{`amrelay_alerts_active{status="firing",target="ghost"}`, 0},
		{`amrelay_alerts_active{status="suppressed",target="ghost"}`, 0},
	} {
		v, ok := findSample(body, sample.line)
		if !ok {
			t.Errorf("/metrics does not contain %q; body excerpt:\n%s", sample.line, amrelayMetricLines(body))
			continue
		}
		if v != sample.want {
			t.Errorf("%s = %v, want %v", sample.line, v, sample.want)
		}
	}

	// uptime_seconds: the collector was built one minute ago.
	v, ok := findSample(body, "amrelay_uptime_seconds")
	if !ok {
		t.Errorf("/metrics does not contain amrelay_uptime_seconds; body excerpt:\n%s", amrelayMetricLines(body))
	} else if v < 60 || v > 120 {
		t.Errorf("amrelay_uptime_seconds = %v, want roughly 60", v)
	}

	// build_info = 1 with the four build labels.
	buildLine := `amrelay_build_info{build_date="2026-03-01T00:00:00Z",commit="cafe123",goversion="` +
		runtime.Version() + `",version="9.9.9"}`
	v, ok = findSample(body, buildLine)
	if !ok {
		t.Errorf("/metrics does not contain %q; body excerpt:\n%s", buildLine, amrelayMetricLines(body))
	} else if v != 1 {
		t.Errorf("amrelay_build_info = %v, want 1", v)
	}

	// The help and type lines are pinned, so dashboard queries stay stable.
	for _, want := range []string{
		"# HELP amrelay_alerts_active Active alerts of the target by status: firing and suppressed (alerts under a silence), as the last successful poll reported them; 0 for a target this replica does not own.",
		"# TYPE amrelay_alerts_active gauge",
		"# HELP amrelay_uptime_seconds Seconds since the amrelay process started.",
		"# TYPE amrelay_uptime_seconds gauge",
		"# HELP amrelay_build_info Build information of the running amrelay binary; the value is always 1.",
		"# TYPE amrelay_build_info gauge",
	} {
		if !strings.Contains(body, want+"\n") {
			t.Errorf("/metrics does not contain the exact line:\n%s", want)
		}
	}
}

// scrapeMetrics fetches the /metrics body of the telemetry server.
func scrapeMetrics(t *testing.T, tel *Telemetry) string {
	t.Helper()
	code, body := get(t, plainClient(), "http://"+hostPort(tel.Addr())+"/metrics")
	if code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", code)
	}
	return body
}

// findSample returns the value of one sample line in the Prometheus text
// format.
func findSample(body, nameAndLabels string) (float64, bool) {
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

// amrelayMetricLines returns the amrelay_ lines of a metrics body for
// failure messages.
func amrelayMetricLines(body string) string {
	var out []string
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, "amrelay_") {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}
