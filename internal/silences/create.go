// The silence create endpoint (FR-S4, FR-S7): POST /api/v1/silences builds
// exact-equality matchers from an alert's ORIGINAL Alertmanager labels (by
// fingerprint) or takes the caller's matchers, and creates the silence in
// the target's Alertmanager through its own client. The write goes to
// exactly one URL (the client's failover policy), so one request can never
// hold two silences.
package silences

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/audit"
	"github.com/BigKAA/amrelay/internal/auth"
)

// maxCreateBodyBytes caps the create request body. A legitimate create
// request is a handful of matchers and two texts; 64 KiB leaves orders of
// magnitude of headroom while refusing oversized junk before it is decoded.
const maxCreateBodyBytes = 64 << 10

// bodyReadTimeout bounds the time the create request body may take to
// arrive. The API server sets no ReadTimeout by design, so without this
// bound a client that sends the headers and then stalls would hold the
// handler goroutine forever on the body read.
const bodyReadTimeout = 30 * time.Second

// bodyReadDeadline returns the absolute deadline of the body read. It is a
// test knob: tests that need a short deadline replace the variable while no
// parallel test runs and restore it afterwards.
var bodyReadDeadline = func() time.Time { return time.Now().Add(bodyReadTimeout) }

// requestMatcher is the strict shape of a caller-supplied matcher in a
// create request: name, value, isRegex - and deliberately NO isEqual. The
// silence API builds equality or regex matchers only; isEqual belongs to
// Alertmanager's own silence objects (its answers), not to requests, so a
// body carrying it is rejected as an unknown field by the strict decode.
type requestMatcher struct {
	Name    string `json:"name"`
	Value   string `json:"value"`
	IsRegex bool   `json:"isRegex"`
}

// createRequest is the body of POST /api/v1/silences. Exactly one term
// (duration or endsAt) and exactly one selector (fingerprint or matchers).
type createRequest struct {
	Target      string           `json:"target"`
	Comment     string           `json:"comment"`
	CreatedBy   string           `json:"createdBy"`
	Duration    string           `json:"duration"`
	EndsAt      time.Time        `json:"endsAt"`
	Fingerprint string           `json:"fingerprint"`
	Matchers    []requestMatcher `json:"matchers"`
}

// alertMatchers converts the strict request shape into the shared matcher
// shape with IsEqual nil, which keeps isEqual out of the POST body amrelay
// builds for Alertmanager.
func alertMatchers(request []requestMatcher) []alertmanager.Matcher {
	out := make([]alertmanager.Matcher, 0, len(request))
	for _, m := range request {
		out = append(out, alertmanager.Matcher{Name: m.Name, Value: m.Value, IsRegex: m.IsRegex})
	}
	return out
}

// createResult is the data block of a successful create.
type createResult struct {
	ID     string    `json:"id"`
	Target string    `json:"target"`
	EndsAt time.Time `json:"endsAt"`
}

// createSilence handles the POST branch of /api/v1/silences. Validation
// failures answer bad_data (not_found for an unknown target or
// fingerprint); an attempted but failed Alertmanager write is audited and
// counted before the upstream error is rendered.
func (h *Handler) createSilence(w http.ResponseWriter, r *http.Request) {
	body, ok := h.readBody(w, r, maxCreateBodyBytes)
	if !ok {
		return // the read already answered
	}
	req, err := decodeStrict[createRequest](body)
	if err != nil {
		writeError(w, http.StatusBadRequest, errTypeBadData, "invalid request body: "+err.Error())
		return
	}
	if strings.TrimSpace(req.Target) == "" {
		writeError(w, http.StatusBadRequest, errTypeBadData, "target is required")
		return
	}
	client, ok := h.poller.Client(req.Target)
	if !ok {
		writeError(w, http.StatusNotFound, errTypeNotFound, "unknown target")
		return
	}
	if strings.TrimSpace(req.CreatedBy) == "" {
		writeError(w, http.StatusBadRequest, errTypeBadData, "createdBy must not be empty")
		return
	}
	if strings.TrimSpace(req.Comment) == "" {
		writeError(w, http.StatusBadRequest, errTypeBadData, "comment must not be empty")
		return
	}
	// One clock reading serves the term validation and the silence start:
	// a second reading a moment later could not change endsAt (the client
	// computed it against the first) but could silently shorten the silence
	// by the time the two readings drifted apart.
	now := h.now()
	endsAt, err := resolveTerm(req, now)
	if err != nil {
		writeError(w, http.StatusBadRequest, errTypeBadData, err.Error())
		return
	}
	matchers, err := h.resolveSelector(req.Target, req, h.pollerAlerts(req.Target))
	if err != nil {
		writeSelectorError(w, err)
		return
	}

	subject, _ := auth.Subject(r.Context())
	entry := audit.Entry{
		Source:    audit.SourceAPI,
		Event:     audit.EventCreated,
		Target:    req.Target,
		Matchers:  matchers,
		CreatedBy: req.CreatedBy,
		Comment:   req.Comment,
		Subject:   subject,
		Remote:    r.RemoteAddr,
	}

	post := alertmanager.PostSilence{
		Matchers:  matchers,
		StartsAt:  now,
		EndsAt:    endsAt,
		CreatedBy: req.CreatedBy,
		Comment:   req.Comment,
	}
	// Shared upstream bound: without a free slot the write is refused before
	// it reaches Alertmanager, counted as a failed operation, and audited by
	// no one - there is nothing to audit.
	if !h.limiter.TryAcquire() {
		h.metrics.record(req.Target, opCreate, resultError)
		writeTooManyConcurrent(w)
		return
	}
	defer h.limiter.Release()
	silenceID, err := client.CreateSilence(r.Context(), post)
	if err != nil {
		h.metrics.record(req.Target, opCreate, resultError)
		entry.Result = alertmanager.TransportErrorText(err)
		audit.Log(h.logger, entry)
		h.writeUpstreamError(w, err)
		return
	}

	h.metrics.record(req.Target, opCreate, resultSuccess)
	entry.SilenceID = silenceID
	entry.Result = audit.ResultCreated
	audit.Log(h.logger, entry)
	writeSuccess(w, createResult{ID: silenceID, Target: req.Target, EndsAt: endsAt})
}

// resolveTerm validates the term fields and renders the silence end: a
// duration is added to now, an endsAt is taken as it comes (it must lie
// strictly in the future). Exactly one of the two must be set.
func resolveTerm(req createRequest, now time.Time) (time.Time, error) {
	durationSet := req.Duration != ""
	endsAtSet := !req.EndsAt.IsZero()
	if durationSet == endsAtSet {
		return time.Time{}, errors.New("set exactly one of duration or endsAt")
	}
	if durationSet {
		duration, err := time.ParseDuration(req.Duration)
		if err != nil {
			return time.Time{}, fmt.Errorf("invalid duration %q: %w", req.Duration, err)
		}
		if duration <= 0 {
			return time.Time{}, fmt.Errorf("duration must be positive, got %s", duration)
		}
		return now.Add(duration), nil
	}
	if !req.EndsAt.After(now) {
		return time.Time{}, errors.New("endsAt must be in the future")
	}
	return req.EndsAt, nil
}

// selectorError marks the validation failures of the fingerprint or
// matchers selector; the error text is rendered as-is, the lookup miss
// carries the not_found type.
type selectorError struct {
	text     string
	notFound bool
}

func (e *selectorError) Error() string { return e.text }

// resolveSelector validates the selector fields and renders the matchers of
// the silence: the caller's matchers as they came (isRegex defaults to
// false through the JSON decode), or the matchers built from an alert's
// original labels when a fingerprint is given.
func (h *Handler) resolveSelector(target string, req createRequest, alerts []alertmanager.Alert) ([]alertmanager.Matcher, error) {
	fingerprintSet := req.Fingerprint != ""
	matchersSet := len(req.Matchers) > 0
	// Both set, or neither: a matchers array that is present but empty is
	// "neither" as far as the selector goes.
	if fingerprintSet == matchersSet {
		return nil, &selectorError{text: "set exactly one of fingerprint or matchers"}
	}
	if matchersSet {
		for _, m := range req.Matchers {
			if strings.TrimSpace(m.Name) == "" {
				return nil, &selectorError{text: "every matcher needs a non-empty name"}
			}
		}
		return alertMatchers(req.Matchers), nil
	}
	return h.matchersForFingerprint(target, req.Fingerprint, alerts)
}

// matchersForFingerprint resolves a fingerprint against the target's
// published snapshot (FR-S4). The source fingerprint wins: it is the
// identity Alertmanager itself assigned. The relayed fingerprint is matched
// second; when it is shared by several alerts (the override policy of the
// configured labels can collapse twins) the request must name the source
// fingerprint, because the collapsed set has no single original.
func (h *Handler) matchersForFingerprint(target, fingerprint string, alerts []alertmanager.Alert) ([]alertmanager.Matcher, error) {
	var shared []alertmanager.Alert
	for _, a := range alerts {
		if a.SourceFingerprint == fingerprint {
			// Exact match on the pristine identity: build and stop.
			return matchersFromLabels(originalLabels(a)), nil
		}
		if a.Fingerprint == fingerprint {
			shared = append(shared, a)
		}
	}
	switch len(shared) {
	case 0:
		return nil, &selectorError{
			text:     fmt.Sprintf("target %q: unknown fingerprint", target),
			notFound: true,
		}
	case 1:
		return matchersFromLabels(originalLabels(shared[0])), nil
	default:
		return nil, &selectorError{
			text: fmt.Sprintf("fingerprint is shared by %d alerts, use sourceFingerprint", len(shared)),
		}
	}
}

// writeSelectorError renders a selector validation failure: the lookup miss
// is a not_found, everything else bad_data.
func writeSelectorError(w http.ResponseWriter, err error) {
	var se *selectorError
	if errors.As(err, &se) && se.notFound {
		writeError(w, http.StatusNotFound, errTypeNotFound, se.text)
		return
	}
	writeError(w, http.StatusBadRequest, errTypeBadData, err.Error())
}

// pollerAlerts returns the published alert snapshot of a target the handler
// already knows exists.
func (h *Handler) pollerAlerts(target string) []alertmanager.Alert {
	alerts, _ := h.poller.Alerts(target)
	return alerts
}

// originalLabels returns the labels the matchers must be built from: the
// pristine Alertmanager labels of a decorated alert, the final labels of a
// raw alert (which is its own original).
func originalLabels(a alertmanager.Alert) map[string]string {
	if a.SourceLabels != nil {
		return a.SourceLabels
	}
	return a.Labels
}

// matchersFromLabels builds exact-equality matchers from a label set,
// sorted by name so the silence Alertmanager holds is deterministic.
func matchersFromLabels(labels map[string]string) []alertmanager.Matcher {
	names := make([]string, 0, len(labels))
	for name := range labels {
		names = append(names, name)
	}
	sort.Strings(names)
	matchers := make([]alertmanager.Matcher, 0, len(names))
	for _, name := range names {
		matchers = append(matchers, alertmanager.Matcher{Name: name, Value: labels[name]})
	}
	return matchers
}

// readBody reads the request body under the given cap and answers
// payload_too_large when it is larger. The read runs under a read deadline
// (see bodyReadTimeout) so a slow client cannot hold the goroutine forever.
// On success the deadline is cleared, so the upstream wait after the read is
// not cut; on a failure path it stays in place - expired it forces the
// connection closed right after the answer, so a stalled client cannot hold
// the serving goroutine on the drain either.
func (h *Handler) readBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, bool) {
	rc := http.NewResponseController(w)
	deadlineErr := rc.SetReadDeadline(bodyReadDeadline())
	data, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		writeError(w, http.StatusBadRequest, errTypeBadData, "cannot read the request body")
		return nil, false
	}
	if int64(len(data)) > limit {
		writeError(w, http.StatusRequestEntityTooLarge, errTypePayloadTooLarge,
			fmt.Sprintf("the request body exceeds the %d byte limit", limit))
		return nil, false
	}
	if deadlineErr == nil {
		_ = rc.SetReadDeadline(time.Time{})
	}
	return data, true
}

// decodeStrict decodes exactly one JSON object: unknown fields are rejected
// (a typo like createdBy must not silently no-op) and trailing data is
// rejected (two concatenated bodies must not decode as one).
func decodeStrict[T any](data []byte) (T, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var out T
	if err := dec.Decode(&out); err != nil {
		var zero T
		return zero, err
	}
	if err := dec.Decode(&struct{}{}); err == nil || !errors.Is(err, io.EOF) {
		var zero T
		return zero, errors.New("trailing data after the JSON object")
	}
	return out, nil
}
