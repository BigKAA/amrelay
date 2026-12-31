// QA test pinning the exact Prometheus text exposition of the FR-O1 metrics
// on the telemetry endpoint: metric names, help texts, types, sample label
// order and the closed set of amrelay_ families for this phase.
package main

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestServeMetricsTextFormat scrapes /metrics of a running serve and pins the
// exposition bytes of the poller and dispatcher metrics: exact HELP and TYPE
// lines, the label order of the samples (labels sorted by name in the text
// format) and the absence of any other amrelay_ family.
func TestServeMetricsTextFormat(t *testing.T) {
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
	defer cancel()
	done := make(chan int, 1)
	go func() {
		done <- dispatch(ctx, []string{"--config", path}, io.Discard, io.Discard)
	}()

	telemetryURL := "http://127.0.0.1:" + strconv.Itoa(telemetryPort)
	waitHealthy(t, telemetryURL+"/healthz")
	waitMetricSample(t, telemetryURL+"/metrics", `amrelay_up{target="billing"}`, func(v float64) bool { return v == 1 })
	waitMetricSample(t, telemetryURL+"/metrics", `amrelay_events_sent_total{target="billing"}`, func(v float64) bool { return v >= 1 })

	body := fetchMetricsBody(t, telemetryURL+"/metrics")

	wantHelp := map[string]string{
		"amrelay_poll_total":            "Polls of one target by outcome: success when every URL answered, partial when an HA cluster answered with failures, error when no URL answered.",
		"amrelay_poll_duration_seconds": "Wall time of one poll of a target (all URLs).",
		"amrelay_up":                    "1 when at least one URL of the target answered in the last poll, otherwise 0 (0 before the first poll).",
		"amrelay_events_sent_total":     "Events delivered to Keep per target.",
		"amrelay_queue_depth":           "Events currently queued per target.",
	}
	wantType := map[string]string{
		"amrelay_poll_total":            "counter",
		"amrelay_poll_duration_seconds": "histogram",
		"amrelay_up":                    "gauge",
		"amrelay_events_sent_total":     "counter",
		"amrelay_queue_depth":           "gauge",
	}

	for name, help := range wantHelp {
		want := fmt.Sprintf("# HELP %s %s", name, help)
		if !strings.Contains(body, want+"\n") {
			t.Errorf("/metrics does not contain the exact help line:\n%s\nbody excerpt:\n%s", want, amrelayLines(body))
		}
		wantTyped := fmt.Sprintf("# TYPE %s %s", name, wantType[name])
		if !strings.Contains(body, wantTyped+"\n") {
			t.Errorf("/metrics does not contain the exact type line %q", wantTyped)
		}
	}

	// Sample label order in the text format is sorted by label name.
	for _, sample := range []string{
		`amrelay_poll_total{result="success",target="billing"}`,
		`amrelay_poll_duration_seconds_count{target="billing"}`,
		`amrelay_up{target="billing"} 1`,
		`amrelay_events_sent_total{target="billing"}`,
		`amrelay_queue_depth{target="billing"}`,
	} {
		found := false
		for _, line := range strings.Split(body, "\n") {
			if strings.HasPrefix(line, sample+" ") || line == sample {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("/metrics does not contain the sample line %q; body excerpt:\n%s", sample, amrelayLines(body))
		}
	}

	// The closed set of amrelay_ families: histogram auxiliary series are
	// part of amrelay_poll_duration_seconds; anything else is a phase leak.
	// The failed and dropped counters appear only after the first loss.
	// amrelay_lease_active belongs to the replica coordination.
	allowed := map[string]bool{
		"amrelay_poll_total":                   true,
		"amrelay_poll_duration_seconds":        true,
		"amrelay_poll_duration_seconds_bucket": true,
		"amrelay_poll_duration_seconds_sum":    true,
		"amrelay_poll_duration_seconds_count":  true,
		"amrelay_up":                           true,
		"amrelay_events_sent_total":            true,
		"amrelay_events_failed_total":          true,
		"amrelay_events_dropped_total":         true,
		"amrelay_queue_depth":                  true,
		"amrelay_lease_active":                 true,
		// The status gauges of the observability phase (FR-O1): build,
		// uptime and the per-target active alerts.
		"amrelay_alerts_active":  true,
		"amrelay_uptime_seconds": true,
		"amrelay_build_info":     true,
	}
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, "amrelay_") {
			continue
		}
		name := line
		if i := strings.IndexAny(line, " {"); i >= 0 {
			name = line[:i]
		}
		if !allowed[name] {
			t.Errorf("unexpected amrelay metric family %q in /metrics; this phase exposes exactly the poller and dispatcher metrics", name)
		}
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

// amrelayLines returns the amrelay_ lines of a metrics body for failure
// messages.
func amrelayLines(body string) string {
	var out []string
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, "amrelay_") || strings.HasPrefix(line, "# HELP amrelay_") ||
			strings.HasPrefix(line, "# TYPE amrelay_") {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}
