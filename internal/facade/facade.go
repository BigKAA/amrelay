// Package facade proxies a subset of the Alertmanager API v2 for the fork's
// Keep provider (FR-S6). The provider is pointed at
// https://<amrelay>/am/{target} and speaks plain Alertmanager: it fetches
// alerts and silences, creates and deletes silences, and reads the status.
// The facade forwards those requests to the target's Alertmanager with
// amrelay's configured credentials for that target - the caller's own
// credentials never reach Alertmanager, which is what lets Keep
// authenticate to amrelay while amrelay holds the Alertmanager secrets.
//
// Exactly four paths are forwardable (alerts, silences, silence/{id},
// status); everything else under /am/ answers 404 with Alertmanager's plain
// {"error": "..."} shape, because the caller is Keep's Prometheus provider,
// which expects Alertmanager's error format and carries at most 500
// characters of the body into its own error texts.
//
// The routes are registered only in fork mode: in classic mode /am/* does
// not exist and the mux answers 404 (FR-S8).
//
// An unauthenticated request answers the authentication middleware's
// Prometheus-style envelope, not the facade's Alertmanager shape: the
// middleware wraps the whole API mux and runs before the routes.
//
// Concurrency: the same lock-free shape as the silence API - the poller
// hands out clients that are safe for concurrent use, and the handler owns
// nothing mutable. The number of concurrent upstream calls is bounded by
// the shared limiter from Options (limit.MaxConcurrentForwards in the
// wiring, one instance shared with the silence API): every answer is
// buffered whole, so an unbounded upstream width could multiply that memory
// without a ceiling; an over-limit request answers 503 immediately and is
// not audited.
//
// Replica coordination: the facade is stateless and forwards on EVERY
// replica, writes included (FR-H2). A silence write goes straight to
// Alertmanager, and whichever replica owns the target picks the change up
// on its next poll - there is no owner-only path to route through and no
// state to move.
package facade

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/limit"
	"github.com/BigKAA/amrelay/internal/poller"
)

// The upstream paths of the forwardable routes, appended to the target's
// base URL.
const (
	alertsUpstreamPath   = "/api/v2/alerts"
	silencesUpstreamPath = "/api/v2/silences"
	silenceUpstreamPath  = "/api/v2/silence"
	statusUpstreamPath   = "/api/v2/status"
)

// Metric route label values (the facade request log uses the same words).
const (
	routeAlerts   = "alerts"
	routeSilences = "silences"
	routeSilence  = "silence"
	routeStatus   = "status"
	routeOther    = "other"
)

// Error texts of the facade's own answers, in Alertmanager's plain shape.
const (
	errorUnknownTarget     = "unknown target"
	errorNotFound          = "not found"
	errorInvalidID         = "invalid silence id"
	errorTooLarge          = "request body too large"
	errorUnreachable       = "alertmanager unreachable"
	errorMethod            = "method not allowed"
	errorTooManyConcurrent = "too many concurrent requests"
)

// targetNamePattern mirrors the config validation of target names. A
// requested name outside the pattern cannot be a configured target, and it
// is also not a safe metric label: those requests are recorded under
// "unknown" instead.
var targetNamePattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9_-]{0,62}[a-z0-9])?$`)

// defaultBodyReadTimeout bounds the time the body of a forwarded POST may
// take to arrive when Options.BodyReadTimeout is left zero. The API server
// sets no ReadTimeout by design, so without this bound a client that sends
// the headers and then stalls would hold the handler goroutine forever on
// the body read.
const defaultBodyReadTimeout = 30 * time.Second

// Options configures the facade handler.
type Options struct {
	// Poller hands out the per-target Alertmanager clients. Required.
	Poller *poller.Poller
	// Registry receives the facade request metrics; nil disables metrics.
	Registry prometheus.Registerer
	// Logger receives the access log and forward failures; nil uses
	// slog.Default().
	Logger *slog.Logger
	// Limiter bounds the concurrent upstream calls of this handler. nil
	// means unlimited, which keeps small tests unbounded; the wiring passes
	// one instance shared with the silence API (limit.New(32)).
	Limiter *limit.Limiter
	// BodyReadTimeout bounds the time the body of a forwarded POST may take
	// to arrive. Zero means the 30 s default; a negative value is rejected
	// by New.
	BodyReadTimeout time.Duration
}

// Handler serves the Alertmanager facade. Mount the routes before the API
// server starts.
type Handler struct {
	poller          *poller.Poller
	logger          *slog.Logger
	metrics         *facadeMetrics // nil when the registry is nil
	limiter         *limit.Limiter // nil means unlimited
	bodyReadTimeout time.Duration
}

// Registrar is the route registration surface the handler needs; *server.API
// satisfies it.
type Registrar interface {
	Handle(pattern string, handler http.Handler)
}

// New builds the handler and registers its metrics. An error names the
// registration problem (for example two handlers built on one registry, or
// a negative body read timeout).
func New(opts Options) (*Handler, error) {
	if opts.BodyReadTimeout < 0 {
		return nil, fmt.Errorf("facade: body read timeout must not be negative, got %s", opts.BodyReadTimeout)
	}
	if opts.Poller == nil {
		return nil, errors.New("facade: poller is required")
	}
	bodyReadTimeout := opts.BodyReadTimeout
	if bodyReadTimeout == 0 {
		bodyReadTimeout = defaultBodyReadTimeout
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	metrics, err := newFacadeMetrics(opts.Registry)
	if err != nil {
		return nil, err
	}
	return &Handler{
		poller:          opts.Poller,
		logger:          logger,
		metrics:         metrics,
		limiter:         opts.Limiter,
		bodyReadTimeout: bodyReadTimeout,
	}, nil
}

// Mount registers the facade routes: the four forwardable paths plus the
// /am/ catch-all, so every other path under /am/ answers the JSON 404
// instead of the mux's plain text. A wrong method on a known path answers
// 405 with the Allow header, also in JSON.
func (h *Handler) Mount(r Registrar) {
	h.mountRoute(r, "/am/{target}/api/v2/alerts", routeAlerts, []string{http.MethodGet}, h.alerts)
	h.mountRoute(r, "/am/{target}/api/v2/silences", routeSilences, []string{http.MethodGet, http.MethodPost}, h.silences)
	h.mountRoute(r, "/am/{target}/api/v2/silence/{id}", routeSilence, []string{http.MethodGet, http.MethodDelete}, h.silence)
	h.mountRoute(r, "/am/{target}/api/v2/status", routeStatus, []string{http.MethodGet}, h.status)
	h.mountCatchAll(r)
}

// routeFunc serves one request of a known route with the target resolved
// from the path.
type routeFunc func(w http.ResponseWriter, r *http.Request, target string)

// mountRoute wraps one route with the method check, the concurrency bound,
// the answer recorder and the access log/metrics bookkeeping.
func (h *Handler) mountRoute(r Registrar, pattern, route string, methods []string, fn routeFunc) {
	r.Handle(pattern, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &responseRecorder{ResponseWriter: w}
		defer func() { h.finish(r, route, rec.code, start) }()

		if !slices.Contains(methods, r.Method) {
			h.writeError(rec, http.StatusMethodNotAllowed, errorMethod, strings.Join(methods, ", "))
			return
		}
		// Bounded concurrency: the process forwards at most as many
		// requests at once as the shared limiter has slots. An over-limit
		// request is answered immediately, counted in the request metric,
		// and audited by no one - nothing reached Alertmanager.
		if !h.limiter.TryAcquire() {
			h.writeError(rec, http.StatusServiceUnavailable, errorTooManyConcurrent, "")
			return
		}
		defer h.limiter.Release()
		fn(rec, r, r.PathValue("target"))
	}))
}

// mountCatchAll answers everything under /am/ that no route claimed. It is
// access-logged like a route but carries no route label, so it is not
// counted in the facade metric (the metric counts the four routes only).
func (h *Handler) mountCatchAll(r Registrar) {
	r.Handle("/am/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &responseRecorder{ResponseWriter: w}
		defer func() { h.finish(r, routeOther, rec.code, start) }()
		h.writeError(rec, http.StatusNotFound, errorNotFound, "")
	}))
}

// finish records the metric of one answered route and the Debug access log
// line. It runs for every facade request; headers are never logged. The
// metric carries the bounded method label, the access log the raw method.
func (h *Handler) finish(r *http.Request, route string, code int, start time.Time) {
	duration := time.Since(start)
	target := metricTarget(r.PathValue("target"))
	if route != routeOther {
		h.metrics.record(target, metricMethod(r.Method), route, strconv.Itoa(code))
	}
	h.logger.Debug("facade request",
		"target", target,
		"method", r.Method,
		"route", route,
		"code", code,
		"duration", duration,
	)
}

// methodOther is the method label for requests whose method is outside the
// constant set below.
const methodOther = "other"

// metricMethod bounds the method label of the facade metric to the method
// names the facade routes deal with: the routes are method-less patterns, so
// a wrong method is answered by the route wrapper itself (a JSON 405) and
// would otherwise still create a series per arbitrary method token any
// caller can send. Values outside the known methods collapse into "other".
func metricMethod(method string) string {
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodDelete:
		return method
	default:
		return methodOther
	}
}

// metricTarget maps the requested target name to its metric label: names
// outside the target name pattern are recorded as "unknown" so a hostile
// caller cannot blow up the label cardinality.
func metricTarget(name string) string {
	if targetNamePattern.MatchString(name) {
		return name
	}
	return "unknown"
}

// facadeError is the answer body shape of the facade's own errors, the
// plain object Alertmanager itself uses.
type facadeError struct {
	Error string `json:"error"`
}

// writeError answers with the facade's JSON error shape; allow adds the
// Allow header of a 405.
func (h *Handler) writeError(w http.ResponseWriter, code int, text, allow string) {
	if allow != "" {
		w.Header().Set("Allow", allow)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	body, err := json.Marshal(facadeError{Error: text})
	if err != nil {
		// A fixed shape cannot fail to marshal; the fallback keeps the
		// answer well-formed anyway.
		body = []byte(`{"error":"internal error"}`)
	}
	_, _ = w.Write(body)
}

// responseRecorder captures the status code the handler answered, for the
// access log and the metric.
type responseRecorder struct {
	http.ResponseWriter
	code int
}

func (r *responseRecorder) WriteHeader(code int) {
	r.code = code
	r.ResponseWriter.WriteHeader(code)
}

// Unwrap exposes the underlying writer to http.ResponseController, so the
// read deadline set on the body read in readBody reaches the real
// connection despite the recorder in between.
func (r *responseRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
