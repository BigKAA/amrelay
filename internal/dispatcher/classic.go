// Package dispatcher delivers the alert event batches of the poller to the
// centralized Keep.
//
// Delivery model: one worker goroutine per configured target drains a FIFO
// queue of batches (FR-P7). Each batch of one poll cycle is rendered once
// into a Keep payload and sent as one request; a batch is never split. The
// queue is bounded by queue_size events: when it is full the incoming batch
// is dropped whole and counted (FR-C4). The queue is per target, and one
// queued event costs roughly 1 KiB, so the worst-case queue memory is about
// targets x queue_size x 1 KiB. A batch that Keep rejects with a
// non-retryable status is dropped and counted; retryable failures repeat the
// same batch with exponential backoff, so the order inside a target is
// preserved.
//
// Payloads: BuildClassic renders the Alertmanager webhook message for the
// classic mode (FR-C2, FR-C3); BuildFork renders the Keep-native DTO list
// for the fork mode (FR-F2, FR-F3, FR-F4). New binds one builder and one
// sender method per relay mode; Options.Build overrides the builder only.
package dispatcher

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/BigKAA/amrelay/internal/state"
)

// webhookVersion is the Alertmanager webhook format version.
const webhookVersion = "4"

// BuildClassic renders the events of one poll cycle as an Alertmanager
// webhook message: one request body carrying every alert of the batch (FR-C2).
//
// The top-level status is firing when at least one alert is firing, else
// resolved. An event status of suppressed never occurs in classic mode but
// maps to firing defensively (Keep maps every unknown status to firing too).
// Zero startsAt/endsAt values are omitted; labels and annotations always
// render as objects, never null (Keep pops both fields). The alert order
// follows the event order, and the output is deterministic: struct field
// order and sorted map keys (FR-P7).
func BuildClassic(events []state.Event) ([]byte, error) {
	if len(events) == 0 {
		return nil, fmt.Errorf("dispatcher: cannot build a payload for an empty event batch")
	}
	message := webhookMessage{
		Version: webhookVersion,
		Status:  state.StatusResolved,
		Alerts:  make([]webhookAlert, 0, len(events)),
	}
	for _, e := range events {
		status := classicStatus(e.Status)
		if status == state.StatusFiring {
			message.Status = state.StatusFiring
		}
		message.Alerts = append(message.Alerts, webhookAlert{
			Status:       status,
			Labels:       nonNilMap(e.Alert.Labels),
			Annotations:  nonNilMap(e.Alert.Annotations),
			StartsAt:     formatTime(e.Alert.StartsAt),
			EndsAt:       formatTime(e.Alert.EndsAt),
			GeneratorURL: e.Alert.GeneratorURL,
			Fingerprint:  e.Alert.Fingerprint,
		})
	}
	body, err := json.Marshal(message)
	if err != nil {
		return nil, fmt.Errorf("dispatcher: render webhook payload: %w", err)
	}
	return body, nil
}

// classicStatus maps an event status to its webhook status: resolved stays
// resolved, everything else (firing, the defensive suppressed, anything
// unknown) becomes firing, mirroring Keep's own mapping.
func classicStatus(status string) string {
	if status == state.StatusResolved {
		return state.StatusResolved
	}
	return state.StatusFiring
}

// formatTime renders a time in RFC3339, omitting the zero value through a
// nil pointer so the JSON key disappears.
func formatTime(t time.Time) *string {
	if t.IsZero() {
		return nil
	}
	s := t.Format(time.RFC3339)
	return &s
}

// nonNilMap guarantees an object ({}), never null, in the rendered JSON.
func nonNilMap(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

// webhookMessage is the top-level Alertmanager webhook format. The field
// order fixes the rendered JSON key order.
type webhookMessage struct {
	Version string         `json:"version"`
	Status  string         `json:"status"`
	Alerts  []webhookAlert `json:"alerts"`
}

// webhookAlert is one alert entry of the webhook message. The field order
// fixes the rendered JSON key order.
type webhookAlert struct {
	Status       string            `json:"status"`
	Labels       map[string]string `json:"labels"`
	Annotations  map[string]string `json:"annotations"`
	StartsAt     *string           `json:"startsAt,omitempty"`
	EndsAt       *string           `json:"endsAt,omitempty"`
	GeneratorURL string            `json:"generatorURL"`
	Fingerprint  string            `json:"fingerprint"`
}
