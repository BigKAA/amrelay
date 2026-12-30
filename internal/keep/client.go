// Package keep implements the client for the centralized Keep instance:
// one POST per alert batch to one of the two alert ingestion endpoints, and
// the alert query endpoint the reconciliation reads (query.go).
//
// Classic mode posts the Alertmanager webhook message to
// {base}/alerts/event/prometheus; Keep formats every entry of its alerts
// array, so one request carries one poll cycle (FR-P7, FR-C1). Fork mode
// posts the Keep-native DTO list to {base}/alerts/event (FR-F1). Both
// endpoints take an optional provider_id query parameter (in fork mode the
// configuration requires it) and the API key in the X-API-KEY header.
// provider_name is meaningful on the classic endpoint only: the generic
// endpoint has no provider_name parameter, and the fork ignores one if it
// is sent.
//
// Error discipline mirrors the alertmanager client: a non-2xx answer becomes
// an *HTTPError carrying only the status code, response bodies are never read
// beyond a small drain for connection reuse, and error texts never carry the
// API key or a body. Retryable reports whether a failed request is worth
// repeating: network errors (including timeouts and context cancellation),
// 5xx answers and the retryable 429/408 codes retry; other 4xx and any 3xx
// are permanent (FR-C4).
package keep

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/BigKAA/amrelay/internal/httpx"
)

// The two event ingestion paths, appended to the configured base URL.
const (
	// classicEventsPath is the classic webhook ingestion endpoint.
	classicEventsPath = "/alerts/event/prometheus"
	// genericEventsPath is the generic DTO ingestion endpoint (fork mode).
	genericEventsPath = "/alerts/event"
)

// drainBytes bounds how much of a response body is read so the connection
// can return to the idle pool; the content itself is never inspected.
const drainBytes = 4096

// Provider identifies the Keep provider an event belongs to. Both fields are
// optional in classic mode; every non-empty field is sent as a query
// parameter (provider_id, provider_name).
type Provider struct {
	ID   string
	Name string
}

// Options configures one client for the Keep base URL.
type Options struct {
	// URL is the base URL of Keep; a path prefix is kept.
	URL string
	// APIKey goes into the X-API-KEY header of every request.
	APIKey string
	// CAFile is a PEM file with root certificates for https.
	CAFile string
	// InsecureSkipVerify skips TLS certificate verification (opt-in).
	InsecureSkipVerify bool
	// ServerName overrides the TLS server name.
	ServerName string
	// Timeout is the per request budget; must be positive.
	Timeout time.Duration
	// UserAgent is an optional User-Agent header value.
	UserAgent string
}

// HTTPError is a non-2xx answer from Keep. Only the status code is public:
// the body is deliberately not part of the error, because error texts end up
// in logs and on the unauthenticated status endpoint.
type HTTPError struct {
	StatusCode int
}

// Error renders the status code without any body content.
func (e *HTTPError) Error() string {
	return fmt.Sprintf("keep: unexpected status %d", e.StatusCode)
}

// Retryable reports whether a failed send should be repeated: network errors
// (including timeouts and context cancellation), 5xx answers and the
// retryable 408/429 codes are retryable; other 4xx codes and 3xx answers are
// permanent. A nil error is not retryable.
func Retryable(err error) bool {
	if err == nil {
		return false
	}
	var httpErr *HTTPError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode >= 500 ||
			httpErr.StatusCode == http.StatusRequestTimeout ||
			httpErr.StatusCode == http.StatusTooManyRequests
	}
	// url.Error wrapping connection failures, timeouts or context
	// cancellation; every non-HTTP error is treated as transient.
	return true
}

// Client sends alert events to one Keep instance.
type Client struct {
	baseURL    string
	apiKey     string
	userAgent  string
	httpClient *http.Client
}

// New validates the options and builds a client.
func New(opts Options) (*Client, error) {
	if opts.URL == "" {
		return nil, errors.New("keep: url is required")
	}
	u, err := url.Parse(opts.URL)
	if err != nil {
		// The raw string is not echoed: it may carry credentials that
		// configuration masked, and parsing failed, so there is no URL object
		// to sanitize.
		return nil, fmt.Errorf("keep: cannot parse url: %w", err)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("keep: url %q must contain a host", sanitizeURL(u))
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("keep: url %q must be http or https", sanitizeURL(u))
	}
	if u.User != nil {
		return nil, fmt.Errorf("keep: url %q: credentials in URL are not allowed, use api_key", sanitizeURL(u))
	}
	if opts.APIKey == "" {
		return nil, errors.New("keep: api_key is required")
	}
	// The key goes into the X-API-KEY header, so it must be a valid header
	// value: the transport error for a bad one would quote the value in
	// full. The key itself is never echoed here.
	if !httpx.ValidHeaderValue(opts.APIKey) {
		return nil, errors.New("keep: api_key contains characters that are not allowed in an HTTP header value")
	}
	if opts.Timeout <= 0 {
		return nil, fmt.Errorf("keep: timeout must be positive, got %s", opts.Timeout)
	}

	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS12,
		// Opt-in by configuration: insecure_skip_verify on the keep section.
		InsecureSkipVerify: opts.InsecureSkipVerify, //nolint:gosec // the operator explicitly asked for insecure_skip_verify
		ServerName:         opts.ServerName,
	}
	if opts.CAFile != "" {
		pool, err := httpx.LoadCAPool(opts.CAFile)
		if err != nil {
			return nil, fmt.Errorf("keep: %w", err)
		}
		tlsConfig.RootCAs = pool
	}

	return &Client{
		baseURL:    opts.URL,
		apiKey:     opts.APIKey,
		userAgent:  opts.UserAgent,
		httpClient: httpx.NewClient(httpx.NewTransport(tlsConfig), opts.Timeout),
	}, nil
}

// SendPrometheusEvent posts one webhook payload to
// POST {base}/alerts/event/prometheus[?provider_id=..][&provider_name=..].
// A 2xx answer (Keep answers 202) counts as delivered; anything else returns
// an error that classifies through Retryable.
func (c *Client) SendPrometheusEvent(ctx context.Context, provider Provider, body []byte) error {
	return c.postEvent(ctx, provider, body, classicEventsPath)
}

// SendGenericEvent posts one Keep-native DTO payload to
// POST {base}/alerts/event[?provider_id=..] (FR-F1). The generic endpoint
// has no provider_name parameter: provider_name is sent when configured but
// ignored by the fork, and it is meaningful on the classic endpoint only.
// Fork mode requires provider_id, enforced by the configuration validation;
// here the query parameters are simply sent when set. The answer, error and
// retry contracts are the same as for SendPrometheusEvent.
func (c *Client) SendGenericEvent(ctx context.Context, provider Provider, body []byte) error {
	return c.postEvent(ctx, provider, body, genericEventsPath)
}

// postEvent renders the request for one ingestion path and performs it with
// the shared status handling.
func (c *Client) postEvent(ctx context.Context, provider Provider, body []byte, path string) error {
	req, err := c.newEventRequest(ctx, provider, body, path)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		// url.Error already names the URL and wraps the cause (timeout,
		// canceled context, connection refused); it carries no secrets.
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, drainBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		// Deliberately without the body: error texts end up on the
		// unauthenticated status endpoint.
		return &HTTPError{StatusCode: resp.StatusCode}
	}
	return nil
}

// newEventRequest builds the POST request with the fixed headers.
func (c *Client) newEventRequest(ctx context.Context, provider Provider, body []byte, path string) (*http.Request, error) {
	target, err := buildEventURL(c.baseURL, provider, path)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-API-KEY", c.apiKey)
	if c.userAgent != "" {
		req.Header.Set("User-Agent", c.userAgent)
	}
	return req, nil
}

// buildEventURL renders <base><path>, keeping a path prefix of the base URL,
// plus the provider query parameters. The fingerprint query parameter of the
// classic endpoint is deliberately not used: Keep deduplicates on the
// fingerprint carried inside the payload.
func buildEventURL(base string, provider Provider, path string) (string, error) {
	u, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("keep: cannot parse url: %w", err)
	}
	u.Path = strings.TrimSuffix(u.Path, "/") + path
	q := u.Query()
	if provider.ID != "" {
		q.Set("provider_id", provider.ID)
	}
	if provider.Name != "" {
		q.Set("provider_name", provider.Name)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// sanitizeURL renders a URL without its userinfo, for error messages.
func sanitizeURL(u *url.URL) string {
	clean := *u
	clean.User = nil
	return clean.String()
}
