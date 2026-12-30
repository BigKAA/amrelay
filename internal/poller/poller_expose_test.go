// Tests for the handler-facing read surface of the poller: Alerts(target)
// publishes the present alerts of the last successful poll (sorted, with the
// source fields the label merger recorded) and keeps the previous snapshot
// across failed polls; Client(target) hands out the per-target Alertmanager
// client. Unknown targets are reported, not guessed.
package poller

import (
	"io"
	"log/slog"
	"net/http"
	"sort"
	"testing"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/state"
)

// testLogger keeps the poller's lifecycle logs out of the test output.
func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestAlertsSnapshotLifecycle(t *testing.T) {
	stub := newStubAM(t)
	cfg := testConfig(state.ModeFork, 2, testTarget("billing", 50*time.Millisecond, stub.url()))
	// The target carries configured labels, so the published alerts must
	// hold final labels and pristine source fields.
	cfg.Labels = map[string]string{"env": "prod"}

	p, err := New(Options{Config: cfg, Logger: testLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Before the first successful poll: empty slice, known target.
	alerts, ok := p.Alerts("billing")
	if !ok {
		t.Fatal("Alerts(billing) = false before the first poll, want true with an empty slice")
	}
	if alerts == nil || len(alerts) != 0 {
		t.Errorf("pre-poll Alerts = %+v, want an empty non-nil slice", alerts)
	}
	if _, ok := p.Alerts("unknown"); ok {
		t.Error("Alerts(unknown) = true, want false")
	}

	stub.setAlerts(mkAlert("fp-b"), mkAlert("fp-a"))
	stop := runPoller(t, p)
	defer stop()

	waitStatus(t, p, "billing", func(s Status) bool { return s.Up && s.Firing == 2 })

	alerts, ok = p.Alerts("billing")
	if !ok || len(alerts) != 2 {
		t.Fatalf("Alerts(billing) = (%d alerts, %v), want 2 alerts", len(alerts), ok)
	}
	for _, a := range alerts {
		if a.Labels["env"] != "prod" {
			t.Errorf("alert %s labels = %+v, want the configured env=prod merged in", a.Fingerprint, a.Labels)
		}
		if a.SourceFingerprint != "fp-a" && a.SourceFingerprint != "fp-b" {
			t.Errorf("alert %s SourceFingerprint = %q, want the pristine alertmanager fingerprint", a.Fingerprint, a.SourceFingerprint)
		}
		if a.Fingerprint == a.SourceFingerprint {
			t.Errorf("alert %s kept the raw fingerprint after decoration", a.Fingerprint)
		}
		if a.SourceLabels == nil || a.SourceLabels["env"] == "prod" {
			t.Errorf("alert %s SourceLabels = %+v, want the pristine alertmanager labels", a.Fingerprint, a.SourceLabels)
		}
	}
	if !sort.SliceIsSorted(alerts, func(i, j int) bool { return alerts[i].Fingerprint < alerts[j].Fingerprint }) {
		t.Errorf("snapshot is not sorted by relayed fingerprint: %v", fingerprints(alerts))
	}

	// Suppressed alerts stay published: the snapshot mirrors the tracker's
	// present set.
	stub.setAlerts(mkAlert("fp-a", "sil-1"))
	waitStatus(t, p, "billing", func(s Status) bool { return s.Suppressed == 1 })
	alerts, _ = p.Alerts("billing")
	// fp-b left the poll result and sits in the missing countdown, so the
	// present set is the silenced fp-a only.
	if len(alerts) != 1 || len(alerts[0].Status.SilencedBy) != 1 {
		t.Errorf("snapshot after suppression = %v, want the silenced alert present", fingerprints(alerts))
	}

	// A failed poll keeps the previous snapshot (FR-T3).
	stub.setCode(http.StatusServiceUnavailable)
	waitStatus(t, p, "billing", func(s Status) bool { return !s.Up })
	kept, _ := p.Alerts("billing")
	if len(kept) != 1 || len(kept[0].Status.SilencedBy) != 1 {
		t.Errorf("snapshot after a failed poll = %v, want the last successful one", fingerprints(kept))
	}

	// The empty poll publishes an empty, non-nil slice.
	stub.setCode(0)
	stub.setAlerts()
	waitStatus(t, p, "billing", func(s Status) bool { return s.Up && s.Firing == 0 })
	alerts, _ = p.Alerts("billing")
	if alerts == nil || len(alerts) != 0 {
		t.Errorf("snapshot after an empty poll = %+v, want an empty non-nil slice", alerts)
	}
}

func TestAlertsSnapshotIsSortedWithoutLabels(t *testing.T) {
	stub := newStubAM(t)
	cfg := testConfig(state.ModeClassic, 2, testTarget("billing", 50*time.Millisecond, stub.url()))
	p, err := New(Options{Config: cfg, Logger: testLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Without configured labels the relayed fingerprint is the Alertmanager
	// one, so the expected order is plain: fp-a before fp-b.
	stub.setAlerts(mkAlert("fp-b"), mkAlert("fp-a"))
	stop := runPoller(t, p)
	defer stop()
	waitStatus(t, p, "billing", func(s Status) bool { return s.Up && s.Firing == 2 })

	alerts, _ := p.Alerts("billing")
	if len(alerts) != 2 || alerts[0].Fingerprint != "fp-a" || alerts[1].Fingerprint != "fp-b" {
		t.Errorf("snapshot order = %v, want [fp-a fp-b]", fingerprints(alerts))
	}
	if alerts[0].SourceFingerprint != "" || alerts[0].SourceLabels != nil {
		t.Errorf("raw alert carries source fields: %+v", alerts[0])
	}
}

func TestClientLookup(t *testing.T) {
	stub := newStubAM(t)
	cfg := testConfig(state.ModeClassic, 2, testTarget("billing", time.Hour, stub.url()))
	p, err := New(Options{Config: cfg, Logger: testLogger()})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	client, ok := p.Client("billing")
	if !ok || client == nil {
		t.Fatalf("Client(billing) = (%v, %v), want the target's client", client, ok)
	}
	if _, ok := p.Client("unknown"); ok {
		t.Error("Client(unknown) = true, want false")
	}
}

// fingerprints renders the fingerprints of a snapshot for failure messages.
func fingerprints(alerts []alertmanager.Alert) []string {
	out := make([]string, 0, len(alerts))
	for _, a := range alerts {
		out = append(out, a.Fingerprint)
	}
	return out
}
