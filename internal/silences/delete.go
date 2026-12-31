// The silence delete endpoint (FR-S5, FR-S7): DELETE
// /api/v1/silences/{target}/{id} removes one silence in the target's
// Alertmanager. A 404 from Alertmanager counts as success (the requested
// end state is already reached), and the silence is fetched first, best
// effort, so the audit record can carry what was actually deleted.
package silences

import (
	"errors"
	"net/http"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/audit"
	"github.com/BigKAA/amrelay/internal/auth"
)

// handleSilenceByID dispatches /api/v1/silences/{target}/{id} by method.
func (h *Handler) handleSilenceByID(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		methodNotAllowed(w, http.MethodDelete)
		return
	}
	h.deleteSilence(w, r)
}

// deleteSilence deletes one silence. The prefetch is best effort: when the
// fetch fails, the audit record still carries the id and the result of the
// delete itself. The prefetch also tells the success outcomes apart:
// Alertmanager (verified against v0.35.1) never removes a silence on
// DELETE - it moves the silence to the expired state and answers 200 again
// for a second DELETE of the same id, not 404 - so a 404 on the prefetch
// means the id never existed (already_absent), while a prefetched silence
// already in the expired state was deleted once before (already_expired).
func (h *Handler) deleteSilence(w http.ResponseWriter, r *http.Request) {
	target := r.PathValue("target")
	id := r.PathValue("id")
	client, ok := h.poller.Client(target)
	if !ok {
		writeError(w, http.StatusNotFound, errTypeNotFound, "unknown target")
		return
	}
	if !alertmanager.ValidSilenceID(id) {
		writeError(w, http.StatusBadRequest, errTypeBadData, "invalid silence id")
		return
	}

	// Shared upstream bound: the prefetch and the delete both call the
	// upstream, so without a free slot the delete is refused before either,
	// counted as a failed operation, and audited by no one - nothing reached
	// Alertmanager.
	if !h.limiter.TryAcquire() {
		h.metrics.record(target, opDelete, resultError)
		writeTooManyConcurrent(w)
		return
	}
	defer h.limiter.Release()

	silence, prefetchErr := client.GetSilence(r.Context(), id)
	alreadyAbsent := errors.Is(prefetchErr, alertmanager.ErrNotFound)
	alreadyExpired := silence != nil && silence.Status.State == "expired"

	subject, _ := auth.Subject(r.Context())
	entry := audit.Entry{
		Source:  audit.SourceAPI,
		Event:   audit.EventDeleted,
		Target:  target,
		Subject: subject,
		Remote:  r.RemoteAddr,
	}
	if silence != nil {
		entry.SilenceID = silence.ID
		entry.Matchers = silence.Matchers
		// Same bound as the create path, so both records keep one shape.
		entry.CreatedBy = audit.CallerText(silence.CreatedBy)
		entry.Comment = audit.CallerText(silence.Comment)
	} else {
		// The prefetch failed or found nothing: the id is all the record has.
		entry.SilenceID = id
	}

	if err := client.DeleteSilence(r.Context(), id); err != nil {
		h.metrics.record(target, opDelete, resultError)
		entry.Result = alertmanager.TransportErrorText(err)
		audit.Log(h.logger, entry)
		h.writeUpstreamError(w, err)
		return
	}

	h.metrics.record(target, opDelete, resultSuccess)
	entry.Result = audit.ResultDeleted
	if alreadyExpired {
		// The prefetch saw the silence in the expired state: this delete
		// repeated an earlier one.
		entry.Result = audit.ResultAlreadyExpired
	} else if alreadyAbsent {
		entry.Result = audit.ResultAlreadyAbsent
	}
	audit.Log(h.logger, entry)
	writeSuccess(w, nil)
}
