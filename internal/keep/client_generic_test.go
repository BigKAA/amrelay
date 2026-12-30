// Tests for the generic event endpoint of the Keep client (fork mode):
// request shape, path prefix, provider query parameters and the status code
// handling. The endpoint shares the request and error code with the classic
// one, so only the differences are pinned here.
package keep

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

// genericOptions returns options pointing at the given test server URL.
func genericOptions(srvURL string) Options {
	return Options{URL: srvURL, APIKey: testAPIKey, Timeout: 5 * time.Second}
}

// sendGeneric performs one SendGenericEvent with a short deadline.
func sendGeneric(t *testing.T, c *Client, provider Provider, body string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.SendGenericEvent(ctx, provider, []byte(body))
}

// TestSendGenericEventRequestShape pins the request the generic endpoint
// produces: POST to {base}/alerts/event with the same fixed headers and the
// DTO array body passed through unchanged.
func TestSendGenericEventRequestShape(t *testing.T) {
	t.Parallel()
	cap := &capturedRequest{}
	srv := httptest.NewServer(captureHandler(cap, http.StatusAccepted, "{}"))
	t.Cleanup(srv.Close)

	c := mustClient(t, genericOptions(srv.URL))
	payload := `[{"id":"TestAlert","status":"firing"}]`
	if err := sendGeneric(t, c, Provider{ID: "prov-fork"}, payload); err != nil {
		t.Fatalf("SendGenericEvent: %v", err)
	}

	if cap.requests != 1 {
		t.Fatalf("requests = %d, want 1", cap.requests)
	}
	if cap.path != "/alerts/event" {
		t.Errorf("path = %q, want /alerts/event", cap.path)
	}
	if got := cap.query.Get("provider_id"); got != "prov-fork" {
		t.Errorf("provider_id = %q, want prov-fork", got)
	}
	if got := cap.header.Get("X-API-KEY"); got != testAPIKey {
		t.Errorf("X-API-KEY = %q, want the api key", got)
	}
	if got := cap.header.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	if got := cap.header.Get("Accept"); got != "application/json" {
		t.Errorf("Accept = %q, want application/json", got)
	}
	if cap.body != payload {
		t.Errorf("body = %q, want the DTO array unchanged", cap.body)
	}
}

// TestSendGenericEventPathPrefixKept checks that a path prefix of the base
// URL is kept on the generic endpoint.
func TestSendGenericEventPathPrefixKept(t *testing.T) {
	t.Parallel()
	cap := &capturedRequest{}
	srv := httptest.NewServer(captureHandler(cap, http.StatusAccepted, "{}"))
	t.Cleanup(srv.Close)

	c := mustClient(t, Options{
		URL:     srv.URL + "/keep-prefix",
		APIKey:  testAPIKey,
		Timeout: 5 * time.Second,
	})
	if err := sendGeneric(t, c, Provider{}, "{}"); err != nil {
		t.Fatalf("SendGenericEvent: %v", err)
	}
	if cap.path != "/keep-prefix/alerts/event" {
		t.Errorf("path = %q, want the prefix kept", cap.path)
	}
}

// TestSendGenericEventProviderQuery covers the provider query parameters of
// the generic endpoint in all shapes.
func TestSendGenericEventProviderQuery(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		provider Provider
		wantID   string
		wantName string
		wantKeys int
	}{
		{"none", Provider{}, "", "", 0},
		{"id only", Provider{ID: "prov-1"}, "prov-1", "", 1},
		{"name only", Provider{Name: "Prometheus"}, "", "Prometheus", 1},
		{"both", Provider{ID: "prov-1", Name: "Prometheus"}, "prov-1", "Prometheus", 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cap := &capturedRequest{}
			srv := httptest.NewServer(captureHandler(cap, http.StatusAccepted, "{}"))
			t.Cleanup(srv.Close)

			c := mustClient(t, genericOptions(srv.URL))
			if err := sendGeneric(t, c, tc.provider, "{}"); err != nil {
				t.Fatalf("SendGenericEvent: %v", err)
			}
			if got := cap.query.Get("provider_id"); got != tc.wantID {
				t.Errorf("provider_id = %q, want %q", got, tc.wantID)
			}
			if got := cap.query.Get("provider_name"); got != tc.wantName {
				t.Errorf("provider_name = %q, want %q", got, tc.wantName)
			}
			if len(cap.query) != tc.wantKeys {
				t.Errorf("query has %d parameters (%v), want %d", len(cap.query), url.Values(cap.query), tc.wantKeys)
			}
		})
	}
}

// TestSendGenericEventStatusCodes walks the status code handling of the
// generic endpoint: 2xx succeeds, every other code fails with an *HTTPError
// carrying only the status, and the retryable classification matches the
// shared contract.
func TestSendGenericEventStatusCodes(t *testing.T) {
	t.Parallel()
	cases := []struct {
		status    int
		wantOK    bool
		retryable bool
	}{
		{http.StatusOK, true, false},
		{http.StatusAccepted, true, false},
		{http.StatusNoContent, true, false},
		{http.StatusBadRequest, false, false},
		{http.StatusUnauthorized, false, false},
		{http.StatusNotFound, false, false},
		{http.StatusRequestTimeout, false, true},
		{http.StatusTooManyRequests, false, true},
		{http.StatusInternalServerError, false, true},
		{http.StatusServiceUnavailable, false, true},
		{http.StatusFound, false, false},
	}
	for _, tc := range cases {
		t.Run(strconv.Itoa(tc.status), func(t *testing.T) {
			t.Parallel()
			srv := httptest.NewServer(captureHandler(&capturedRequest{}, tc.status, "answer body"))
			t.Cleanup(srv.Close)

			c := mustClient(t, genericOptions(srv.URL))
			err := sendGeneric(t, c, Provider{ID: "prov-1"}, "{}")
			if tc.wantOK {
				if err != nil {
					t.Fatalf("SendGenericEvent with status %d: %v", tc.status, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("SendGenericEvent with status %d succeeded, want an error", tc.status)
			}
			var httpErr *HTTPError
			if !errors.As(err, &httpErr) {
				t.Fatalf("err = %v, want an *HTTPError", err)
			}
			if httpErr.StatusCode != tc.status {
				t.Errorf("StatusCode = %d, want %d", httpErr.StatusCode, tc.status)
			}
			if Retryable(err) != tc.retryable {
				t.Errorf("Retryable(%v) = %v, want %v", err, Retryable(err), tc.retryable)
			}
			// The body of the answer must never appear in the error text.
			if strings.Contains(err.Error(), "answer body") {
				t.Errorf("err text %q leaks the response body", err.Error())
			}
		})
	}
}
