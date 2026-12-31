// Tests pinning the exact envelope bytes of the shared Prometheus API
// helpers: content type, status codes, error types and the Allow header.
package promapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestWriteSuccessEnvelope(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteSuccess(rec, map[string]int{"a": 1})

	if rec.Code != http.StatusOK {
		t.Errorf("code = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != ContentType {
		t.Errorf("content type = %q, want %q", got, ContentType)
	}
	if want := `{"status":"success","data":{"a":1}}`; rec.Body.String() != want {
		t.Errorf("body = %q, want %q", rec.Body.String(), want)
	}
}

func TestWriteErrorEnvelope(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteError(rec, http.StatusBadGateway, ErrTypeUpstream, "alertmanager is down")

	if rec.Code != http.StatusBadGateway {
		t.Errorf("code = %d, want 502", rec.Code)
	}
	want := `{"status":"error","errorType":"upstream","error":"alertmanager is down"}`
	if rec.Body.String() != want {
		t.Errorf("body = %q, want %q", rec.Body.String(), want)
	}
}

func TestMethodNotAllowedSetsAllow(t *testing.T) {
	rec := httptest.NewRecorder()
	MethodNotAllowed(rec, http.MethodGet)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("code = %d, want 405", rec.Code)
	}
	if got := rec.Header().Get("Allow"); got != http.MethodGet {
		t.Errorf("Allow = %q, want %q", got, http.MethodGet)
	}
	if !strings.Contains(rec.Body.String(), ErrTypeMethodNotAllowed) {
		t.Errorf("body %q does not carry the method_not_allowed error type", rec.Body.String())
	}
}

// A payload the JSON encoder refuses (a channel) must still produce a
// well-formed error answer instead of an empty body.
func TestWriteJSONMarshalFailureFallsBack(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteJSON(rec, http.StatusOK, SuccessEnvelope{Status: "success", Data: make(chan int)})

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("code = %d, want 500", rec.Code)
	}
	want := `{"status":"error","errorType":"internal","error":"cannot render the answer"}`
	if rec.Body.String() != want {
		t.Errorf("body = %q, want the fallback %q", rec.Body.String(), want)
	}
}
