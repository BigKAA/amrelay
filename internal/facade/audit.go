// Request parsing for the facade audit records (FR-S7): the forwarded
// create body is already in memory, so the matchers, the author and the
// comment are taken from it best effort - a malformed body audits with
// empty fields and still records the result. The subject comes from the
// auth middleware context, empty when authentication is off.
package facade

import (
	"encoding/json"
	"net/http"

	"github.com/BigKAA/amrelay/internal/alertmanager"
	"github.com/BigKAA/amrelay/internal/auth"
)

// silenceRequestInfo is what the audit record needs from a forwarded create
// body.
type silenceRequestInfo struct {
	Matchers  []alertmanager.Matcher
	CreatedBy string
	Comment   string
}

// parseCreateBody extracts the audit fields of a create request, best
// effort: anything that does not decode is audited as empty, never as an
// error - the upstream answer decides the result.
func parseCreateBody(body []byte) silenceRequestInfo {
	var req struct {
		Matchers  []alertmanager.Matcher `json:"matchers"`
		CreatedBy string                 `json:"createdBy"`
		Comment   string                 `json:"comment"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return silenceRequestInfo{}
	}
	return silenceRequestInfo{Matchers: req.Matchers, CreatedBy: req.CreatedBy, Comment: req.Comment}
}

// parseSilenceID extracts the id Alertmanager assigned to a created
// silence; an answer without one audits with an empty id.
func parseSilenceID(body []byte) string {
	var accepted struct {
		SilenceID string `json:"silenceID"`
	}
	if err := json.Unmarshal(body, &accepted); err != nil {
		return ""
	}
	return accepted.SilenceID
}

// requestSubject returns the authenticated subject of the request, empty
// when authentication is off.
func requestSubject(r *http.Request) string {
	subject, _ := auth.Subject(r.Context())
	return subject
}
