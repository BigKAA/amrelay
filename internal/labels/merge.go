// Package labels merges the configured labels of a target into the alert
// flow and recomputes the alert fingerprint over the final label set.
//
// One Merger serves one target. Apply decorates a copy of each alert with
// the configured labels, records the original labels and fingerprint as the
// source fields of the alert, and replaces the fingerprint with the relayed
// one (Fingerprint over the target and the final label set) whenever the
// final set differs from the original. The poller applies the merger to the
// poll result BEFORE the state machine, so the tracker compares content on
// the final label set, and every event of the target - firing, suppressed
// and resolved alike - carries the final labels, the relayed fingerprint and
// the source fields. The Merger itself accepts any label map; the config
// package validates the configured label names and values.
//
// Conflict logging: a conflict is a label name the alert already carries
// with a different value. A persistent conflict must not flood the log with
// one warning per alert per poll (5000 alerts every 30 s), but the operator
// still gets the warning: ApplyBatch aggregates the conflicts of one poll
// per label name and logs the first conflict of a name at WARN, every later
// one at DEBUG. Label values of the Alertmanager alert are never logged.
package labels

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"sort"

	"github.com/BigKAA/amrelay/internal/alertmanager"
)

// Conflict policies for a label name the alert already carries with a
// different value.
const (
	ConflictOverride = "override" // the configured value replaces the Alertmanager value (default)
	ConflictKeep     = "keep"     // the Alertmanager value is preserved
)

// Config is the effective label set of one target.
type Config struct {
	// Labels are the application labels merged with the target labels; on a
	// name collision the target value wins (the poller builds this map).
	Labels map[string]string
	// Conflict is ConflictOverride or ConflictKeep; empty means override.
	Conflict string
}

// Merger applies the configured labels of one target to every alert of its
// polls. One target goroutine owns one merger and calls it from that
// goroutine only; the conflict bookkeeping is not synchronized.
type Merger struct {
	labels   map[string]string // copy of the configured labels, never mutated
	names    []string          // sorted configured names, the iteration order of decorate
	conflict string
	logger   *slog.Logger
	warned   map[string]bool // label names that already logged a WARN
}

// NewMerger builds the merger of one target. An empty Conflict defaults to
// override; an unknown policy is an error. A nil logger means slog.Default().
func NewMerger(cfg Config, logger *slog.Logger) (*Merger, error) {
	switch cfg.Conflict {
	case "":
		cfg.Conflict = ConflictOverride
	case ConflictOverride, ConflictKeep:
	default:
		return nil, fmt.Errorf("labels: unknown conflict policy %q, want %q or %q", cfg.Conflict, ConflictOverride, ConflictKeep)
	}
	if logger == nil {
		logger = slog.Default()
	}
	labels := make(map[string]string, len(cfg.Labels))
	names := make([]string, 0, len(cfg.Labels))
	for name, value := range cfg.Labels {
		labels[name] = value
		names = append(names, name)
	}
	sort.Strings(names)
	return &Merger{
		labels:   labels,
		names:    names,
		conflict: cfg.Conflict,
		logger:   logger,
		warned:   make(map[string]bool),
	}, nil
}

// Configured reports whether any label is configured for the target. The
// poller skips the merger entirely when it is not, so a target without
// configured labels pays nothing on the hot path.
func (m *Merger) Configured() bool { return len(m.names) > 0 }

// Apply returns the alert with the configured labels merged into it.
//
// The configured names are applied in sorted order. A name the alert does
// not carry is added; a name with the same value changes nothing; a name
// with a different value is a conflict and the policy decides: override
// replaces the Alertmanager value, keep preserves it. Apply logs nothing: it
// is the per-alert step, and conflicts are reported only by ApplyBatch,
// which aggregates them per label name.
//
// The input maps are never mutated; the returned alert is a value copy with
// a fresh Labels map. SourceLabels carries the untouched original label map
// and SourceFingerprint the original fingerprint; both are set whenever
// labels are configured for the target, even when nothing changed, so the
// later DTO builder always finds them. A nil original Labels map is treated
// as empty and SourceLabels becomes an explicit empty map (never nil), so
// the DTO builders cannot fall back to the final labels and leak the
// configured values. When the final label set differs
// from the original, Fingerprint becomes Fingerprint(target, finalLabels);
// otherwise the Alertmanager fingerprint is passed unchanged.
//
// A merger without configured labels returns the alert unchanged.
func (m *Merger) Apply(target string, a alertmanager.Alert) alertmanager.Alert {
	if !m.Configured() {
		return a
	}
	out, _ := m.decorate(target, a)
	return out
}

// ApplyBatch applies Apply to every alert of one poll and logs the conflicts
// of the cycle: one aggregated line per conflicting label name, with the
// target, the label name, the policy and the number of alerts that
// conflicted on that name. A merger without configured labels returns the
// input slice as is.
func (m *Merger) ApplyBatch(target string, alerts []alertmanager.Alert) []alertmanager.Alert {
	if !m.Configured() {
		return alerts
	}
	out := make([]alertmanager.Alert, len(alerts))
	var counts map[string]int
	for i, a := range alerts {
		decorated, conflicts := m.decorate(target, a)
		out[i] = decorated
		for _, name := range conflicts {
			if counts == nil {
				counts = make(map[string]int)
			}
			counts[name]++
		}
	}
	for _, name := range sortedNames(counts) {
		level := slog.LevelDebug
		if !m.warned[name] {
			level = slog.LevelWarn
			m.warned[name] = true
		}
		m.logger.Log(context.Background(), level, "configured label conflicts with the alertmanager label",
			"target", target, "label", name, "policy", m.conflict, "alerts", counts[name])
	}
	return out
}

// decorate merges the configured labels into a value copy of the alert and
// returns the copy plus the conflicting label names in sorted order (the
// iteration order of the configured names). See Apply for the full rules.
func (m *Merger) decorate(target string, a alertmanager.Alert) (alertmanager.Alert, []string) {
	out := a
	original := a.Labels
	final := make(map[string]string, len(original)+len(m.names))
	maps.Copy(final, original)

	var conflicts []string
	for _, name := range m.names {
		configured := m.labels[name]
		value, present := final[name]
		switch {
		case !present:
			final[name] = configured
		case value == configured:
			// The alert already carries the configured value: no change, no
			// conflict.
		default:
			conflicts = append(conflicts, name)
			if m.conflict == ConflictOverride {
				final[name] = configured
			}
		}
	}

	out.Labels = final
	out.SourceLabels = original
	if out.SourceLabels == nil {
		// A nil original must surface as an explicit empty map: the fork DTO
		// builder falls back to the final labels on nil and would leak the
		// configured values into sourceLabels (FR-F3).
		out.SourceLabels = map[string]string{}
	}
	out.SourceFingerprint = a.Fingerprint
	if !maps.Equal(final, original) {
		out.Fingerprint = Fingerprint(target, final)
	}
	return out, conflicts
}

// sortedNames returns the map keys in ascending order; nil in, nil out.
func sortedNames(counts map[string]int) []string {
	if len(counts) == 0 {
		return nil
	}
	names := make([]string, 0, len(counts))
	for name := range counts {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
