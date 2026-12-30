// The route handlers and the forwarding core of the facade: every request
// is shaped into one upstream call (method, raw query, body, content type)
// and the upstream answer is copied back byte-for-byte.
package facade

import (
	"errors"
	"io"
	"net/http"

	"github.com/BigKAA/amrelay/internal/alertmanager"
)

// maxForwardBodyBytes caps the body of a forwarded POST. The provider's
// silence request is a handful of matchers and two texts; 1 MiB leaves
// orders of magnitude of headroom while refusing oversized junk before it
// is buffered and forwarded.
const maxForwardBodyBytes = 1 << 20

// alerts forwards GET /am/{target}/api/v2/alerts.
func (h *Handler) alerts(w http.ResponseWriter, r *http.Request, target string) {
	client, ok := h.poller.Client(target)
	if !ok {
		h.writeError(w, http.StatusNotFound, errorUnknownTarget, "")
		return
	}
	h.copyForward(w, r, client, http.MethodGet, joinQuery(alertsUpstreamPath, r), nil, "")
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
		h.copyForward(w, r, client, http.MethodGet, joinQuery(silencesUpstreamPath, r), nil, "")
	case http.MethodPost:
		body, ok := h.readBody(w, r)
		if !ok {
			return // answered 413
		}
		contentType := r.Header.Get("Content-Type")
		if contentType == "" {
			contentType = "application/json"
		}
		h.forwardCreate(w, r, client, body, contentType)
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
		h.forwardDelete(w, r, client, path)
		return
	}
	h.copyForward(w, r, client, http.MethodGet, joinQuery(path, r), nil, "")
}

// status forwards GET /am/{target}/api/v2/status.
func (h *Handler) status(w http.ResponseWriter, r *http.Request, target string) {
	client, ok := h.poller.Client(target)
	if !ok {
		h.writeError(w, http.StatusNotFound, errorUnknownTarget, "")
		return
	}
	h.copyForward(w, r, client, http.MethodGet, joinQuery(statusUpstreamPath, r), nil, "")
}

// forwardCreate forwards one silence create; the audit record is added by
// the facade's audit step.
func (h *Handler) forwardCreate(w http.ResponseWriter, r *http.Request, client *alertmanager.Client, body []byte, contentType string) {
	h.copyForward(w, r, client, http.MethodPost, silencesUpstreamPath, body, contentType)
}

// forwardDelete forwards one silence delete; the audit record is added by
// the facade's audit step.
func (h *Handler) forwardDelete(w http.ResponseWriter, r *http.Request, client *alertmanager.Client, path string) {
	h.copyForward(w, r, client, http.MethodDelete, path, nil, "")
}

// copyForward performs the upstream request and copies the answer to the
// caller: status, content type and body pass through byte-for-byte,
// including Alertmanager's 4xx/5xx error bodies (Keep's provider carries
// them into its own error texts). A transport failure or a redirect is not
// an API answer: it answers 502 with the fixed unreachable text, and the
// sanitized transport error is logged at Warn - never a header, never a
// credential.
func (h *Handler) copyForward(w http.ResponseWriter, r *http.Request, client *alertmanager.Client, method, pathAndQuery string, body []byte, contentType string) {
	result, err := client.Forward(r.Context(), method, pathAndQuery, body, contentType)
	var ue *alertmanager.UpstreamError
	if err != nil && (!errors.As(err, &ue) || ue.StatusCode < http.StatusBadRequest || result == nil) {
		h.logger.Warn("facade forward failed",
			"target", metricTarget(r.PathValue("target")),
			"method", method,
			"path", pathOnly(pathAndQuery),
			"error", err.Error(),
		)
		h.writeError(w, http.StatusBadGateway, errorUnreachable, "")
		return
	}
	if result.ContentType != "" {
		w.Header().Set("Content-Type", result.ContentType)
	}
	w.WriteHeader(result.StatusCode)
	_, _ = w.Write(result.Body)
}

// readBody reads the body of a forwarded POST under the cap and answers 413
// when it is larger; the oversized body never reaches Alertmanager.
func (h *Handler) readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	data, err := io.ReadAll(io.LimitReader(r.Body, maxForwardBodyBytes+1))
	if err != nil {
		h.writeError(w, http.StatusBadRequest, "cannot read the request body", "")
		return nil, false
	}
	if int64(len(data)) > maxForwardBodyBytes {
		h.writeError(w, http.StatusRequestEntityTooLarge, errorTooLarge, "")
		return nil, false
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
