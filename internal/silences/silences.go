// Package silences serves the silence management API of fork mode on the
// main API server (FR-S1..FR-S5, FR-S7): the target list, the current
// alerts of a target, and the create/list/delete of Alertmanager silences
// through the target's own client. The endpoints answer in the Prometheus
// API style envelope ({"status":"success","data":...} or
// {"status":"error","errorType":...,"error":...}), because the callers are
// operators and automation that already know that shape.
//
// Every handler reads what the poller publishes (Statuses, Alerts) or uses
// the target's client it hands out (Client); none of them touches the
// tracker. A failed poll never changes what the read endpoints answer: they
// show the last known state, the same rule the telemetry follows.
//
// Replica coordination: the ownership decides where the alert views come
// from (FR-H2). The replica that owns the target answers from its published
// snapshot without I/O. A replica that does not own it fetches fresh from
// Alertmanager through Poller.LookupAlerts with the request context - the
// fetch is an upstream call and shares the limiter with the silence writes
// and the facade - so every replica of a deployment can silence by
// fingerprint and serve the alerts view while exactly one of them polls.
// Operations that need no poll state (create by matchers, delete, list and
// get silences) are served by any replica unchanged.
//
// The routes are registered only in fork mode: in classic mode the
// endpoints do not exist and the mux answers 404 (FR-S8).
//
// Concurrency: the poller publications are lock-free reads; the Alertmanager
// client is safe for concurrent use. The handlers never mutate anything the
// poller owns.
package silences

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/limit"
	"github.com/BigKAA/amrelay/internal/poller"
)

// Envelope error types and their HTTP status codes.
const (
	errTypeBadData          = "bad_data"
	errTypeNotFound         = "not_found"
	errTypeUpstream         = "upstream"
	errTypeMethodNotAllowed = "method_not_allowed"
	errTypePayloadTooLarge  = "payload_too_large"
	errTypeUnavailable      = "unavailable"
)

// errorTooManyConcurrent is the error text answered when the shared
// upstream concurrency limiter has no free slot: the request would otherwise
// buffer another upstream answer, so it is refused at once (503) instead of
// queueing.
const errorTooManyConcurrent = "too many concurrent requests"

// Target states as the targets endpoint renders them.
const (
	targetStateActive  = "active"
	targetStateDown    = "down"
	targetStateUnknown = "unknown"
	targetStateUnowned = "unowned"
)

// defaultBodyReadTimeout bounds the time the create request body may take
// to arrive when Options.BodyReadTimeout is left zero. The API server sets
// no ReadTimeout by design, so without this bound a client that sends the
// headers and then stalls would hold the handler goroutine forever on the
// body read.
const defaultBodyReadTimeout = 30 * time.Second

// Options configures the silence API handler.
type Options struct {
	// Poller is the source of the target states, the alert snapshots and
	// the per-target Alertmanager clients. Required.
	Poller *poller.Poller
	// Registry receives the operation metrics; nil disables metrics.
	Registry prometheus.Registerer
	// Logger receives the audit records; nil uses slog.Default().
	Logger *slog.Logger
	// Limiter bounds the concurrent upstream calls of this handler. nil
	// means unlimited, which keeps small tests unbounded; the wiring passes
	// one instance shared with the Alertmanager facade (limit.New(32)).
	Limiter *limit.Limiter
	// BodyReadTimeout bounds the time the create request body may take to
	// arrive. Zero means the 30 s default; a negative value is rejected
	// by New.
	BodyReadTimeout time.Duration
	// Now is the clock used for silence startsAt and duration endsAt; nil
	// means time.Now. For tests.
	Now func() time.Time
}

// Handler serves the silence management API. Register the routes before the
// API server starts.
type Handler struct {
	poller          *poller.Poller
	logger          *slog.Logger
	limiter         *limit.Limiter // nil means unlimited
	bodyReadTimeout time.Duration
	now             func() time.Time
	metrics         *opMetrics // nil when the registry is nil
}

// Registrar is the route registration surface the handler needs. The Handle
// method is shared verbatim by *server.API and *http.ServeMux, so tests can
// mount the routes on a plain mux while the wiring uses the API server.
type Registrar interface {
	Handle(pattern string, handler http.Handler)
}

// New builds the handler and registers its metrics. The four operation
// series of every target are pre-created at 0, so dashboards see a target
// that never failed. An error names the registration problem (for example
// two handlers built on one registry, or a negative body read timeout).
func New(opts Options) (*Handler, error) {
	if opts.BodyReadTimeout < 0 {
		return nil, fmt.Errorf("silences: body read timeout must not be negative, got %s", opts.BodyReadTimeout)
	}
	if opts.Poller == nil {
		return nil, errors.New("silences: poller is required")
	}
	bodyReadTimeout := opts.BodyReadTimeout
	if bodyReadTimeout == 0 {
		bodyReadTimeout = defaultBodyReadTimeout
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}

	var names []string
	for _, s := range opts.Poller.Statuses() {
		names = append(names, s.Target)
	}
	metrics, err := newOpMetrics(opts.Registry, names)
	if err != nil {
		return nil, err
	}

	return &Handler{
		poller:          opts.Poller,
		logger:          logger,
		limiter:         opts.Limiter,
		bodyReadTimeout: bodyReadTimeout,
		now:             now,
		metrics:         metrics,
	}, nil
}

// writeTooManyConcurrent answers 503 with the unavailable envelope when the
// shared upstream limiter has no free slot. Nothing reached Alertmanager, so
// no audit record is written; the caller decides whether the operation
// metric counts the refusal.
func writeTooManyConcurrent(w http.ResponseWriter) {
	writeError(w, http.StatusServiceUnavailable, errTypeUnavailable, errorTooManyConcurrent)
}

// lookupFailure explains why lookupAlerts returned no alerts.
type lookupFailure struct {
	unknown bool  // the target is not in the configuration
	refused bool  // the upstream limiter had no free slot
	err     error // the upstream fetch failed
}

// lookupAlerts resolves the alerts of one target for the handler (FR-H2):
// the owner's published snapshot without I/O, or a fresh fetch from
// Alertmanager on a replica that does not own the target. The fetch is an
// upstream call and shares the limiter with the other upstream calls of the
// handler; without a free slot it is refused at once. A loss landing in the
// window between the ownership check and the poller call lets that one
// fetch through without a slot; the next lookup takes the guarded path
// again.
func (h *Handler) lookupAlerts(ctx context.Context, target string) ([]alertmanager.Alert, *lookupFailure) {
	if !h.poller.Owns(target) {
		if !h.limiter.TryAcquire() {
			return nil, &lookupFailure{refused: true}
		}
		defer h.limiter.Release()
	}
	alerts, known, err := h.poller.LookupAlerts(ctx, target)
	switch {
	case err != nil:
		return nil, &lookupFailure{err: err}
	case !known:
		return nil, &lookupFailure{unknown: true}
	}
	return alerts, nil
}

// Register mounts the silence API routes on the registrar. The method
// checks happen inside the handlers, so a wrong method answers the JSON
// envelope with a 405 and an Allow header instead of the mux's plain text.
func (h *Handler) Register(r Registrar) {
	r.Handle("/api/v1/targets", http.HandlerFunc(h.handleTargets))
	r.Handle("/api/v1/targets/{target}/alerts", http.HandlerFunc(h.handleTargetAlerts))
	r.Handle("/api/v1/silences", http.HandlerFunc(h.handleSilences))
	r.Handle("/api/v1/silences/{target}/{id}", http.HandlerFunc(h.handleSilenceByID))
}

// successEnvelope is the answer of every successful call.
type successEnvelope struct {
	Status string `json:"status"`
	Data   any    `json:"data"`
}

// errorEnvelope is the answer of every failed call.
type errorEnvelope struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
}

// writeSuccess answers 200 with the success envelope.
func writeSuccess(w http.ResponseWriter, data any) {
	writeJSON(w, http.StatusOK, successEnvelope{Status: "success", Data: data})
}

// writeError answers with the error envelope and the given status.
func writeError(w http.ResponseWriter, code int, errorType, text string) {
	writeJSON(w, code, errorEnvelope{Status: "error", ErrorType: errorType, Error: text})
}

// writeJSON renders one envelope answer.
func writeJSON(w http.ResponseWriter, code int, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		// The envelopes carry only values the handlers built; this cannot
		// happen in practice, but the answer must stay well-formed.
		body = []byte(`{"status":"error","errorType":"internal","error":"cannot render the answer"}`)
		code = http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(body)
}

// methodNotAllowed answers 405 with the methods the route accepts.
func methodNotAllowed(w http.ResponseWriter, allow string) {
	w.Header().Set("Allow", allow)
	writeError(w, http.StatusMethodNotAllowed, errTypeMethodNotAllowed, "method not allowed")
}

// timePtr converts a time for JSON rendering: zero times are omitted, the
// Alertmanager zero sentinel never leaks into an answer.
func timePtr(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}
