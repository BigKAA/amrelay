// Package promapi renders HTTP answers in the Prometheus API envelope:
// {"status":"success","data":...} on success or
// {"status":"error","errorType":"...","error":"..."} on failure, always with
// an application/json content type. The silence management API and the
// telemetry status endpoints share this package, so both surfaces emit
// exactly the same bytes for the same envelope call and operators can reuse
// the same clients against both.
package promapi

import (
	"encoding/json"
	"net/http"
)

// Error types of the error envelope, following the Prometheus API convention.
const (
	ErrTypeBadData          = "bad_data"
	ErrTypeNotFound         = "not_found"
	ErrTypeUpstream         = "upstream"
	ErrTypeMethodNotAllowed = "method_not_allowed"
	ErrTypePayloadTooLarge  = "payload_too_large"
	ErrTypeUnavailable      = "unavailable"
)

// ContentType is the content type of every envelope answer.
const ContentType = "application/json"

// SuccessEnvelope is the answer of every successful call.
type SuccessEnvelope struct {
	Status string `json:"status"`
	Data   any    `json:"data"`
}

// ErrorEnvelope is the answer of every failed call.
type ErrorEnvelope struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
}

// WriteSuccess answers 200 with the success envelope.
func WriteSuccess(w http.ResponseWriter, data any) {
	WriteJSON(w, http.StatusOK, SuccessEnvelope{Status: "success", Data: data})
}

// WriteError answers with the error envelope and the given status.
func WriteError(w http.ResponseWriter, code int, errorType, text string) {
	WriteJSON(w, code, ErrorEnvelope{Status: "error", ErrorType: errorType, Error: text})
}

// WriteJSON renders one envelope answer.
func WriteJSON(w http.ResponseWriter, code int, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		// The envelopes carry only values the handlers built; this cannot
		// happen in practice, but the answer must stay well-formed.
		body = []byte(`{"status":"error","errorType":"internal","error":"cannot render the answer"}`)
		code = http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", ContentType)
	w.WriteHeader(code)
	_, _ = w.Write(body)
}

// MethodNotAllowed answers 405 with the methods the route accepts.
func MethodNotAllowed(w http.ResponseWriter, allow string) {
	w.Header().Set("Allow", allow)
	WriteError(w, http.StatusMethodNotAllowed, ErrTypeMethodNotAllowed, "method not allowed")
}
