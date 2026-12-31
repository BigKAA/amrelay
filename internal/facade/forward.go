// The route handlers and the forwarding core of the facade: every request
// is shaped into one upstream call (method, raw query, body, content type)
// and the upstream answer is copied back byte-for-byte.
package facade

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/audit"
)

// maxForwardBodyBytes caps the body of a forwarded POST. The provider's
// silence request is a handful of matchers and two texts; 1 MiB leaves
// orders of magnitude of headroom while refusing oversized junk before it
// is buffered and forwarded.
const maxForwardBodyBytes = 1 << 20

// bodyReadTimeout bounds the time the body of a forwarded POST may take to
// arrive. The API server sets no ReadTimeout by design, so without this
// bound a client that sends the headers and then stalls would hold the
// handler goroutine forever on the body read.
const bodyReadTimeout = 30 * time.Second

// bodyReadDeadline returns the absolute deadline of the body read. It is a
// test knob: tests that need a short deadline replace the variable while no
// parallel test runs and restore it afterwards.
var bodyReadDeadline = func() time.Time { return time.Now().Add(bodyReadTimeout) }

// alerts forwards GET /am/{target}/api/v2/alerts.
func (h *Handler) alerts(w http.ResponseWriter, r *http.Request, target string) {
	client, ok := h.poller.Client(target)
	if !ok {
		h.writeError(w, http.StatusNotFound, errorUnknownTarget, "")
		return
	}
	_, _, _ = h.forwardAndCopy(w, r, client, http.MethodGet, joinQuery(alertsUpstreamPath, r), nil, "")
}

// silences forwards GET /am/{target}/api/v2/silences (the list) and
// POST /am/{target}/api/v2/silences (the create).
func (h *Handler) silences(w http.ResponseWriter, r *http.Request, target string) {
	client, ok := h.poller.Client(target)
	if !ok {
		h.writeError(w, http.StatusNotFound, errorUnknownTarget, "")
		return
	}
	switch r.Method {
	case http.MethodGet:
		_, _, _ = h.forwardAndCopy(w, r, client, http.MethodGet, joinQuery(silencesUpstreamPath, r), nil, "")
	case http.MethodPost:
		body, ok := h.readBody(w, r)
		if !ok {
			return // answered 413
		}
		contentType := r.Header.Get("Content-Type")
		if contentType == "" {
			contentType = "application/json"
		}
		h.forwardCreate(w, r, target, client, body, contentType)
	}
}

// silence forwards GET and DELETE of /am/{target}/api/v2/silence/{id}. The
// id is validated here and again inside Forward: it must never change the
// shape of the upstream URL.
func (h *Handler) silence(w http.ResponseWriter, r *http.Request, target string) {
	client, ok := h.poller.Client(target)
	if !ok {
		h.writeError(w, http.StatusNotFound, errorUnknownTarget, "")
		return
	}
	id := r.PathValue("id")
	if !alertmanager.ValidSilenceID(id) {
		h.writeError(w, http.StatusBadRequest, errorInvalidID, "")
		return
	}
	path := silenceUpstreamPath + "/" + id
	if r.Method == http.MethodDelete {
		h.forwardDelete(w, r, target, client, id, path)
		return
	}
	_, _, _ = h.forwardAndCopy(w, r, client, http.MethodGet, joinQuery(path, r), nil, "")
}

// status forwards GET /am/{target}/api/v2/status.
func (h *Handler) status(w http.ResponseWriter, r *http.Request, target string) {
	client, ok := h.poller.Client(target)
	if !ok {
		h.writeError(w, http.StatusNotFound, errorUnknownTarget, "")
		return
	}
	_, _, _ = h.forwardAndCopy(w, r, client, http.MethodGet, joinQuery(statusUpstreamPath, r), nil, "")
}

// forwardCreate forwards one silence create and audits the operation: the
// request is already in memory (matchers, author, comment parsed best
// effort) and the silence id comes from Alertmanager's answer.
func (h *Handler) forwardCreate(w http.ResponseWriter, r *http.Request, target string, client *alertmanager.Client, body []byte, contentType string) {
	info := parseCreateBody(body)
	status, upstream, failure := h.forwardAndCopy(w, r, client, http.MethodPost, silencesUpstreamPath, body, contentType)

	entry := audit.Entry{
		Source:    audit.SourceFacade,
		Event:     audit.EventCreated,
		Target:    target,
		Matchers:  info.Matchers,
		CreatedBy: info.CreatedBy,
		Comment:   info.Comment,
		Subject:   requestSubject(r),
		Remote:    r.RemoteAddr,
	}
	switch {
	case failure != "":
		entry.Result = "error: " + failure
	case status >= 200 && status < 300:
		entry.SilenceID = parseSilenceID(upstream)
		entry.Result = audit.ResultCreated
	default:
		entry.Result = fmt.Sprintf("error: %d", status)
	}
	audit.Log(h.logger, entry)
}

// forwardDelete forwards one silence delete and audits the operation: the
// silence is fetched first, best effort, so the record carries what was
// deleted, and the prefetch tells the success outcomes apart. Alertmanager
// (verified against v0.35.1) never removes a silence on DELETE - it moves
// the silence to the expired state and answers 200 again for a second
// DELETE of the same id, not 404 - so a 404 on the prefetch means the id
// never existed (already_absent), while a prefetched silence already in the
// expired state was deleted once before (already_expired).
func (h *Handler) forwardDelete(w http.ResponseWriter, r *http.Request, target string, client *alertmanager.Client, id, path string) {
	silence, prefetchErr := client.GetSilence(r.Context(), id)
	alreadyAbsent := errors.Is(prefetchErr, alertmanager.ErrNotFound)
	alreadyExpired := silence != nil && silence.Status.State == "expired"
	status, _, failure := h.forwardAndCopy(w, r, client, http.MethodDelete, path, nil, "")

	entry := audit.Entry{
		Source:    audit.SourceFacade,
		Event:     audit.EventDeleted,
		Target:    target,
		Subject:   requestSubject(r),
		Remote:    r.RemoteAddr,
		SilenceID: id,
	}
	if silence != nil {
		entry.Matchers = silence.Matchers
		entry.CreatedBy = silence.CreatedBy
		entry.Comment = silence.Comment
	}
	switch {
	case failure != "":
		entry.Result = "error: " + failure
	case alreadyExpired:
		// The prefetch saw the silence in the expired state: this delete
		// repeated an earlier one.
		entry.Result = audit.ResultAlreadyExpired
	case status == http.StatusNotFound:
		// Alertmanager's 404 counts as success for the caller; in the audit
		// it is its own outcome.
		entry.Result = audit.ResultAlreadyAbsent
	case status >= 200 && status < 300:
		entry.Result = audit.ResultDeleted
		if alreadyAbsent {
			// Gone between the prefetch and the delete: same end state.
			entry.Result = audit.ResultAlreadyAbsent
		}
	default:
		entry.Result = fmt.Sprintf("error: %d", status)
	}
	audit.Log(h.logger, entry)
}

// forwardAndCopy performs the upstream request and copies the answer to the
// caller: status, content type and body pass through byte-for-byte,
// including Alertmanager's 4xx/5xx error bodies (Keep's provider carries
// them into its own error texts). A transport failure or a redirect is not
// an API answer: it answers 502 with the fixed unreachable text, logs the
// sanitized transport error at Warn (the raw url.Error text would carry the
// full upstream URL with its query), and reports failure to the caller so
// an audit record can still be written. It returns the upstream status and
// body of a passed-through answer, or failure = the sanitized error text.
func (h *Handler) forwardAndCopy(w http.ResponseWriter, r *http.Request, client *alertmanager.Client, method, pathAndQuery string, body []byte, contentType string) (int, []byte, string) {
	result, err := client.Forward(r.Context(), method, pathAndQuery, body, contentType)
	var ue *alertmanager.UpstreamError
	if err != nil && (!errors.As(err, &ue) || ue.StatusCode < http.StatusBadRequest || result == nil) {
		failure := alertmanager.TransportErrorText(err)
		h.logger.Warn("facade forward failed",
			"target", metricTarget(r.PathValue("target")),
			"method", method,
			"path", pathOnly(pathAndQuery),
			"error", failure,
		)
		h.writeError(w, http.StatusBadGateway, errorUnreachable, "")
		return 0, nil, failure
	}
	if result.ContentType != "" {
		w.Header().Set("Content-Type", result.ContentType)
	}
	w.WriteHeader(result.StatusCode)
	_, _ = w.Write(result.Body)
	return result.StatusCode, result.Body, ""
}

// readBody reads the body of a forwarded POST under the cap and answers 413
// when it is larger; the oversized body never reaches Alertmanager. The read
// runs under a read deadline (see bodyReadTimeout) so a slow client cannot
// hold the goroutine forever. On success the deadline is cleared, so the
// upstream wait after the read is not cut; on a failure path it stays in
// place - expired it forces the connection closed right after the answer, so
// a stalled client cannot hold the serving goroutine on the drain either.
func (h *Handler) readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	rc := http.NewResponseController(w)
	deadlineErr := rc.SetReadDeadline(bodyReadDeadline())
	data, err := io.ReadAll(io.LimitReader(r.Body, maxForwardBodyBytes+1))
	if err != nil {
		h.writeError(w, http.StatusBadRequest, "cannot read the request body", "")
		return nil, false
	}
	if int64(len(data)) > maxForwardBodyBytes {
		h.writeError(w, http.StatusRequestEntityTooLarge, errorTooLarge, "")
		return nil, false
	}
	if deadlineErr == nil {
		_ = rc.SetReadDeadline(time.Time{})
	}
	return data, true
}

// joinQuery appends the request's RAW query string unchanged: the upstream
// query is what the caller sent, not a re-encoding of it.
func joinQuery(path string, r *http.Request) string {
	if r.URL.RawQuery == "" {
		return path
	}
	return path + "?" + r.URL.RawQuery
}

// pathOnly strips the query of a forwarded path, for the Warn log line.
func pathOnly(pathAndQuery string) string {
	for i := 0; i < len(pathAndQuery); i++ {
		if pathAndQuery[i] == '?' {
			return pathAndQuery[:i]
		}
	}
	return pathAndQuery
}
