// Tests for the facade forwarder: method and path validation (the second
// line of defense behind the facade routes), the application of the target's
// own credentials, raw query and body forwarding, and the pass-through of
// non-2xx answers together with the UpstreamError.
package alertmanager

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestForwardValidation(t *testing.T) {
	stub := newSilenceStub(t, okAnswer(`{}`))
	client := mustClient(t, Options{URLs: []string{stub.url()}, Timeout: 5 * time.Second})

	accepted := []struct {
		name   string
		method string
		path   string
	}{
		{name: "alerts", method: http.MethodGet, path: "/api/v2/alerts"},
		{name: "alerts with query", method: http.MethodGet, path: "/api/v2/alerts?active=true"},
		{name: "silences", method: http.MethodGet, path: "/api/v2/silences"},
		{name: "silences with query", method: http.MethodGet, path: "/api/v2/silences?state=active"},
		{name: "silence create", method: http.MethodPost, path: "/api/v2/silences"},
		{name: "silence get", method: http.MethodGet, path: "/api/v2/silence/sil-abc"},
		{name: "silence delete", method: http.MethodDelete, path: "/api/v2/silence/sil-abc"},
		{name: "status", method: http.MethodGet, path: "/api/v2/status"},
	}
	for _, tt := range accepted {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := client.Forward(context.Background(), tt.method, tt.path, nil, ""); err != nil {
				t.Errorf("Forward(%s, %s) error = %v, want accepted", tt.method, tt.path, err)
			}
		})
	}

	// A rejected request must never reach Alertmanager: the negative cases
	// run against their own stub whose counters must stay at zero.
	rejected := []struct {
		name   string
		method string
		path   string
	}{
		{name: "status with suffix path", method: http.MethodGet, path: "/api/v2/status/extra"},
		{name: "alerts with suffix path", method: http.MethodGet, path: "/api/v2/alerts/all"},
		{name: "unlisted path", method: http.MethodGet, path: "/api/v2/silence"},
		{name: "root path", method: http.MethodGet, path: "/"},
		{name: "other api path", method: http.MethodGet, path: "/api/v1/status"},
		{name: "invalid silence id", method: http.MethodGet, path: "/api/v2/silence/..%2Falerts"},
		{name: "silence id with slash", method: http.MethodDelete, path: "/api/v2/silence/a/b"},
		{name: "PUT method", method: http.MethodPut, path: "/api/v2/silences"},
		{name: "PATCH method", method: http.MethodPatch, path: "/api/v2/silences"},
	}
	guard := newSilenceStub(t, okAnswer(`{}`))
	guardClient := mustClient(t, Options{URLs: []string{guard.url()}, Timeout: 5 * time.Second})
	for _, tt := range rejected {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := guardClient.Forward(context.Background(), tt.method, tt.path, nil, ""); err == nil {
				t.Errorf("Forward(%s, %s) accepted, want rejected", tt.method, tt.path)
			}
		})
	}
	if total := guard.count(http.MethodGet) + guard.count(http.MethodPost) + guard.count(http.MethodDelete); total != 0 {
		t.Errorf("rejected forwards produced %d upstream requests, want 0", total)
	}
}

func TestForwardAppliesTargetCredentialsAndBody(t *testing.T) {
	stub := newSilenceStub(t, okAnswer(`{"matchers":[]}`))
	client := mustClient(t, Options{
		URLs:        []string{stub.url()},
		BearerToken: "target-token",
		Timeout:     5 * time.Second,
	})

	const body = `{"matchers":[{"name":"alertname","value":"DiskFull","isRegex":false}],"createdBy":"ops"}`
	result, err := client.Forward(context.Background(), http.MethodPost, "/api/v2/silences", []byte(body), "application/json")
	if err != nil {
		t.Fatalf("Forward: %v", err)
	}
	if result.StatusCode != http.StatusOK {
		t.Errorf("status = %d, want 200", result.StatusCode)
	}
	if got := strings.TrimSpace(string(result.Body)); got != `{"matchers":[]}` {
		t.Errorf("body = %q, want the upstream body", got)
	}

	header := stub.lastHeader()
	if got := header.Get("Authorization"); got != "Bearer target-token" {
		t.Errorf("Authorization = %q, want the target's bearer token", got)
	}
	if got := header.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	if got := stub.lastPath(); got != "/api/v2/silences" {
		t.Errorf("path = %q, want /api/v2/silences", got)
	}
	if got := stub.lastBody(); got != body {
		t.Errorf("body sent = %q, want %q", got, body)
	}
}

func TestForwardCarriesRawQueryUnchanged(t *testing.T) {
	stub := newSilenceStub(t, okAnswer(`[]`))
	client := mustClient(t, Options{URLs: []string{stub.url()}, Timeout: 5 * time.Second})

	// The query arrives pre-encoded and must be forwarded byte-for-byte,
	// not re-encoded through a url.Values round trip.
	const raw = "/api/v2/silences?sort=name&filter=team%3D%22ops%22&state=active"
	if _, err := client.Forward(context.Background(), http.MethodGet, raw, nil, ""); err != nil {
		t.Fatalf("Forward: %v", err)
	}
	if got := stub.lastQuery().Encode(); got != "filter=team%3D%22ops%22&sort=name&state=active" {
		t.Errorf("upstream query = %q, want the decoded original parameters", got)
	}
}

func TestForwardPassesNon2xxThroughWithError(t *testing.T) {
	stub := newSilenceStub(t, statusAnswer(http.StatusBadRequest, `{"error":"bad matchers"}`))
	client := mustClient(t, Options{URLs: []string{stub.url()}, Timeout: 5 * time.Second})

	result, err := client.Forward(context.Background(), http.MethodPost, "/api/v2/silences", []byte(`{}`), "application/json")
	var ue *UpstreamError
	if !errors.As(err, &ue) {
		t.Fatalf("Forward error = %v, want *UpstreamError", err)
	}
	if ue.StatusCode != http.StatusBadRequest {
		t.Errorf("UpstreamError status = %d, want 400", ue.StatusCode)
	}
	if result == nil || result.StatusCode != http.StatusBadRequest || string(result.Body) != `{"error":"bad matchers"}` {
		t.Errorf("result = %+v, want the upstream status and body", result)
	}
}

func TestForwardRedirectGivesNoPassThrough(t *testing.T) {
	stub := newSilenceStub(t, statusAnswer(http.StatusFound, `<html>redirect</html>`))
	client := mustClient(t, Options{URLs: []string{stub.url()}, Timeout: 5 * time.Second})

	result, err := client.Forward(context.Background(), http.MethodGet, "/api/v2/status", nil, "")
	var ue *UpstreamError
	if !errors.As(err, &ue) || ue.StatusCode != http.StatusFound {
		t.Fatalf("Forward error = %v, want UpstreamError 302", err)
	}
	if result == nil || result.StatusCode != http.StatusFound {
		t.Errorf("result = %+v, want the 302 envelope carried for the caller to reject", result)
	}
}

func TestForwardAllDownReturnsNoResult(t *testing.T) {
	client := mustClient(t, Options{URLs: []string{deadURL(t)}, Timeout: 2 * time.Second})
	result, err := client.Forward(context.Background(), http.MethodGet, "/api/v2/alerts", nil, "")
	if !errors.Is(err, ErrAllDown) {
		t.Errorf("Forward error = %v, want ErrAllDown", err)
	}
	if result != nil {
		t.Errorf("result = %+v, want nil when no server answered", result)
	}
}

func TestForwardReadsLargeBodiesUnderCap(t *testing.T) {
	// A body of a few MiB must survive the read intact; the cap is a safety
	// net, not a size limit for legitimate answers.
	big := strings.Repeat("x", 3<<20)
	stub := newSilenceStub(t, okAnswer(`{"big":"`+big+`"}`))
	client := mustClient(t, Options{URLs: []string{stub.url()}, Timeout: 10 * time.Second})

	result, err := client.Forward(context.Background(), http.MethodGet, "/api/v2/silences", nil, "")
	if err != nil {
		t.Fatalf("Forward: %v", err)
	}
	if len(result.Body) < len(big) {
		t.Errorf("body length = %d, want at least %d", len(result.Body), len(big))
	}
}
