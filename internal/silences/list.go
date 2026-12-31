// The silence list endpoint (FR-S3): the silences of one target as
// Alertmanager itself reports them. The list is a read, so it forwards
// through the target's client with the single-request read policy, and the
// answer body passes through as raw JSON so Alertmanager's fields survive
// untouched.
package silences

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/BigKAA/amrelay/internal/alertmanager"
)

// apiV2SilencesPath is the silence list path on the target's Alertmanager.
const apiV2SilencesPath = "/api/v2/silences"

// passthroughParams are the Alertmanager filter parameters the list
// endpoint forwards when present. Anything else is dropped: the endpoint
// exposes a read view of one target, not the whole Alertmanager query
// surface.
var passthroughParams = []string{"active", "silenced", "expired", "sort", "filter"}

// handleSilences dispatches /api/v1/silences by method, so a wrong method
// answers the JSON envelope instead of the mux's plain text.
func (h *Handler) handleSilences(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		h.listSilences(w, r)
	case http.MethodPost:
		h.createSilence(w, r)
	default:
		methodNotAllowed(w, http.MethodGet+", "+http.MethodPost)
	}
}

// listSilences answers GET /api/v1/silences?target={target} with
// Alertmanager's own silence objects. The answer body is forwarded as
// json.RawMessage: re-encoding through the typed Silence shape would drop
// fields amrelay does not model, and the caller asked for Alertmanager's
// view, not amrelay's.
func (h *Handler) listSilences(w http.ResponseWriter, r *http.Request) {
	target := strings.TrimSpace(r.URL.Query().Get("target"))
	if target == "" {
		writeError(w, http.StatusBadRequest, errTypeBadData, "the target query parameter is required")
		return
	}
	client, ok := h.poller.Client(target)
	if !ok {
		writeError(w, http.StatusNotFound, errTypeNotFound, "unknown target")
		return
	}

	query := url.Values{}
	requestQuery := r.URL.Query()
	for _, key := range passthroughParams {
		if values, present := requestQuery[key]; present {
			query[key] = values
		}
	}
	pathAndQuery := apiV2SilencesPath
	if encoded := query.Encode(); encoded != "" {
		pathAndQuery += "?" + encoded
	}

	// Shared upstream bound: the answer is buffered whole, so without a free
	// slot the list is refused at once instead of queueing (the list has no
	// operation metric and no audit record of its own).
	if !h.limiter.TryAcquire() {
		writeTooManyConcurrent(w)
		return
	}
	defer h.limiter.Release()

	result, err := client.Forward(r.Context(), http.MethodGet, pathAndQuery, nil, "")
	if err != nil {
		h.writeUpstreamError(w, err)
		return
	}
	var list json.RawMessage
	if err := json.Unmarshal(result.Body, &list); err != nil {
		// Alertmanager answered 2xx with a body that is not JSON: an answer
		// this broken cannot be passed on.
		writeError(w, http.StatusBadGateway, errTypeUpstream, "alertmanager returned a malformed silence list")
		return
	}
	writeSuccess(w, list)
}

// writeUpstreamError maps an Alertmanager failure to the envelope: a 4xx
// answer carries Alertmanager's own error text as bad_data (the caller can
// fix the request), while a 5xx or a redirect answers upstream 502 with the
// status only - server-side trouble is not the caller's business and the
// old discipline keeps bodies out of those errors. A transport failure
// answers upstream 502 with the sanitized transport error (a raw url.Error
// text would carry the full upstream URL with its query). The write
// endpoints share this mapping.
func (h *Handler) writeUpstreamError(w http.ResponseWriter, err error) {
	var ue *alertmanager.UpstreamError
	if errors.As(err, &ue) && ue.StatusCode >= 400 && ue.StatusCode < 500 {
		text := "alertmanager: " + ue.Message
		if ue.Message == "" {
			text = ue.Error()
		}
		writeError(w, http.StatusBadRequest, errTypeBadData, text)
		return
	}
	if errors.As(err, &ue) {
		writeError(w, http.StatusBadGateway, errTypeUpstream,
			fmt.Sprintf("alertmanager: unexpected status %d", ue.StatusCode))
		return
	}
	writeError(w, http.StatusBadGateway, errTypeUpstream, alertmanager.TransportErrorText(err))
}
