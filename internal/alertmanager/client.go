// Package alertmanager implements a client for the Alertmanager HTTP API v2
// with union semantics for HA clusters.
//
// One target may list several URLs that together form a single Alertmanager
// HA cluster. Alerts queries every URL in parallel and returns the union of
// all successful responses: an alert counts as present when at least one URL
// reported it, and it counts as absent only when no successful response
// contains it and at least one URL answered. That hides replication lag and
// single-member failures without producing false resolved alerts. When every
// URL fails, Alerts returns ErrAllDown (with per-URL results still filled),
// so the caller can keep the previous alert state unchanged.
//
// The same alert (same Alert.Key) returned by several URLs counts once: an
// alert with a non-empty Status.SilencedBy wins over one without (a silence
// is an operator action and should show at once), otherwise the first
// response in configured URL order wins.
//
// The silence calls (Silences, GetSilence, CreateSilence, DeleteSilence) and
// the facade forwarder (Forward) are single-request operations: they try the
// URLs in configured order instead of racing them. A GET may be replayed on
// the next URL after any failure (reads have no side effects, and one HA
// member can lag or be down while another answers). A write is replayed on
// the next URL only when the transport never handed a connection to that
// attempt: the connection, not the error type, decides. The transport hands
// a connection to the request only after the TLS handshake, strictly before
// the first byte of the request is written, so no handed-over connection
// means not a single byte of the request was written anywhere and replaying
// it on the next member is safe. Afterwards it is never replayed, because
// Alertmanager may have applied it and a replay could hold two silences for
// one request. (Under TLS 1.3 a server alert demanding a client certificate
// completes the handshake on the client first and surfaces only when the
// answer is read, so such a write was already sent on the connection and is
// not replayed either.) When every URL failed, these operations return an
// error wrapping ErrAllDown with the last failure as the cause.
//
// The optional Filter is passed to Alertmanager as the filter query parameter
// (a matchers string such as team="ops"). Very old Alertmanager versions
// ignore unknown query parameters, so on those the filter silently does
// nothing.
package alertmanager

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/BigKAA/amrelay/internal/httpx"
)

// ErrAllDown reports that no URL of the target answered successfully. It is
// returned wrapped as the error of Alerts; use errors.Is to detect it.
var ErrAllDown = errors.New("alertmanager: all urls are down")

const (
	// maxBodyBytes caps one response body. It is a safety net against a
	// runaway or malicious Alertmanager, not a feature: the heaviest
	// legitimate body is about 15 MiB (5000 alerts with rich annotations),
	// so 32 MiB leaves more than twice that, and a body at the cap
	// transiently costs about three times its size (the raw read buffer,
	// the decoder growth and the decoded alert list). With 50 targets
	// polling at once, 64 MiB caps could blow the 256 MiB process memory
	// budget; 32 MiB keeps it.
	maxBodyBytes int64 = 32 << 20 // 32 MiB

	alertsPath = "/api/v2/alerts"
)

// Options configures one client, that is one target: one or more base URLs
// of an Alertmanager HA cluster plus connection settings.
type Options struct {
	URLs               []string          // one or more base URLs of one target (HA cluster members)
	Username           string            // basic auth user
	Password           string            // basic auth password
	BearerToken        string            // bearer token for the Authorization header
	Headers            map[string]string // extra request headers; values are secret
	CAFile             string            // PEM file with root certificates for https
	InsecureSkipVerify bool              // skip TLS certificate verification
	ServerName         string            // override the TLS server name
	Timeout            time.Duration     // per request, must be positive
	Filter             string            // matchers string passed as the filter query parameter
	UserAgent          string            // optional User-Agent header
}

// EndpointResult is the outcome of polling one URL of the target.
type EndpointResult struct {
	URL      string
	Err      error // nil when this URL answered with 2xx and a valid body
	Duration time.Duration
}

// Result is the union of all successful responses of one poll.
type Result struct {
	// Alerts holds the deduplicated alerts, ordered by first appearance in
	// configured URL order. Never nil.
	Alerts []Alert
	// Endpoints holds one entry per configured URL, in configured order.
	// Always filled, even when every URL failed.
	Endpoints []EndpointResult
}

// Client polls one target: all its URLs share one http.Client and transport.
type Client struct {
	urls        []string
	filter      string
	userAgent   string
	basicUser   string
	basicPass   string
	bearerToken string
	headers     map[string]string
	headerNames []string // sorted, applied after the built-in auth header
	httpClient  *http.Client
}

// New validates the options and builds a client.
func New(opts Options) (*Client, error) {
	if len(opts.URLs) == 0 {
		return nil, errors.New("alertmanager: at least one url is required")
	}
	urls := make([]string, 0, len(opts.URLs))
	for _, raw := range opts.URLs {
		u, err := url.Parse(raw)
		if err != nil {
			// The raw string is not echoed: it may carry credentials that
			// config validation masked, and parsing failed, so there is no
			// URL object to sanitize.
			return nil, fmt.Errorf("alertmanager: cannot parse url: %w", err)
		}
		if u.Host == "" {
			return nil, fmt.Errorf("alertmanager: url %q must contain a host", sanitizeURL(u))
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			return nil, fmt.Errorf("alertmanager: url %q must be http or https", sanitizeURL(u))
		}
		if u.User != nil {
			return nil, fmt.Errorf("alertmanager: url %q: credentials in URL are not allowed, use username/password or bearer_token", sanitizeURL(u))
		}
		urls = append(urls, raw)
	}

	hasBasic := opts.Username != ""
	hasBearer := opts.BearerToken != ""
	if hasBasic && hasBearer {
		return nil, errors.New("alertmanager: set either basic auth (username, password) or bearer_token, not both")
	}
	if hasBasic && opts.Password == "" {
		return nil, errors.New("alertmanager: username requires a password")
	}
	if hasBearer && !httpx.ValidHeaderValue(opts.BearerToken) {
		// The token goes into the Authorization header, so it must be a
		// valid header value: the transport error for a bad one would quote
		// the value in full. The token is not echoed here either.
		return nil, errors.New("alertmanager: bearer_token contains characters that are not allowed in an HTTP header value")
	}
	if opts.Timeout <= 0 {
		return nil, fmt.Errorf("alertmanager: timeout must be positive, got %s", opts.Timeout)
	}

	headerNames := make([]string, 0, len(opts.Headers))
	headers := make(map[string]string, len(opts.Headers))
	for name, value := range opts.Headers {
		if !validHeaderName(name) {
			return nil, fmt.Errorf("alertmanager: invalid header name %q", name)
		}
		// The value is not echoed: header values are treated as secrets.
		if !httpx.ValidHeaderValue(value) {
			return nil, fmt.Errorf("alertmanager: header %q has an invalid value", name)
		}
		headerNames = append(headerNames, name)
		headers[name] = value
	}
	sort.Strings(headerNames)

	tlsConfig := &tls.Config{
		MinVersion: tls.VersionTLS12,
		// Opt-in by configuration: insecure_skip_verify on the target.
		InsecureSkipVerify: opts.InsecureSkipVerify, //nolint:gosec // the operator explicitly asked for insecure_skip_verify
		ServerName:         opts.ServerName,
	}
	if opts.CAFile != "" {
		pool, err := httpx.LoadCAPool(opts.CAFile)
		if err != nil {
			return nil, fmt.Errorf("alertmanager: %w", err)
		}
		tlsConfig.RootCAs = pool
	}

	// One client for all URLs of the target; Timeout is the per request
	// budget, Alertmanagers are polled in parallel with a shared context.
	httpClient := httpx.NewClient(httpx.NewTransport(tlsConfig), opts.Timeout)

	return &Client{
		urls:        urls,
		filter:      opts.Filter,
		userAgent:   opts.UserAgent,
		basicUser:   opts.Username,
		basicPass:   opts.Password,
		bearerToken: opts.BearerToken,
		headers:     headers,
		headerNames: headerNames,
		httpClient:  httpClient,
	}, nil
}

// Alerts polls every URL of the target in parallel and returns the union of
// all successful responses.
//
// It returns (result, nil) when at least one URL succeeded, even when other
// URLs failed (their errors are reported per endpoint in result.Endpoints).
// It returns (result, err) with errors.Is(err, ErrAllDown) when no URL
// succeeded; result.Endpoints is still filled, so the caller can record the
// per-URL states and keep the previous alert state unchanged (FR-T3).
func (c *Client) Alerts(ctx context.Context) (*Result, error) {
	perURL := make([][]Alert, len(c.urls))
	endpoints := make([]EndpointResult, len(c.urls))

	var wg sync.WaitGroup
	for i, base := range c.urls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			alerts, duration, err := c.fetchAlerts(ctx, base)
			endpoints[i] = EndpointResult{URL: base, Err: err, Duration: duration}
			perURL[i] = alerts // nil on error
		}()
	}
	wg.Wait()

	result := &Result{Alerts: unionAlerts(perURL), Endpoints: endpoints}
	for _, e := range endpoints {
		if e.Err == nil {
			return result, nil
		}
	}
	// Wrap the first endpoint error so the operator sees why the target is
	// unreachable and errors.Is(err, ErrAllDown) still matches; the second
	// %w keeps the cause in the chain, so TransportErrorText finds the
	// *url.Error of the transport failure and drops its query (with the
	// configured filter in it) instead of rendering the raw text - the same
	// shape singleRequest returns for the single-request operations.
	return result, fmt.Errorf("%w: %w", ErrAllDown, endpoints[0].Err)
}

// fetchAlerts performs one GET /api/v2/alerts against one base URL.
func (c *Client) fetchAlerts(ctx context.Context, base string) ([]Alert, time.Duration, error) {
	start := time.Now()
	req, err := c.newRequest(ctx, base)
	if err != nil {
		return nil, time.Since(start), err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		// url.Error already names the URL and wraps the cause (timeout,
		// canceled context, connection refused); it carries no secrets.
		return nil, time.Since(start), err
	}
	defer func() {
		// Drain a little so the connection can go back to the idle pool.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		// Deliberately without the body: error texts end up on the
		// unauthenticated status endpoint.
		return nil, time.Since(start), fmt.Errorf("unexpected status %d", resp.StatusCode)
	}

	// When the size is already known from the headers, fail before reading
	// (and before allocating) instead of stopping mid-body.
	if resp.ContentLength > maxBodyBytes {
		return nil, time.Since(start), fmt.Errorf("response exceeds the %d byte limit", maxBodyBytes)
	}

	data, err := readLimited(resp.Body, maxBodyBytes)
	if err != nil {
		return nil, time.Since(start), err
	}
	var alerts []Alert
	if err := json.Unmarshal(data, &alerts); err != nil {
		return nil, time.Since(start), fmt.Errorf("decode response body: %w", err)
	}
	return alerts, time.Since(start), nil
}

// newRequest builds the GET alerts request for one base URL: the alerts URL
// with its query parameters, plus the headers every request of this client
// shares.
func (c *Client) newRequest(ctx context.Context, base string) (*http.Request, error) {
	target, err := buildAlertsURL(base, c.filter)
	if err != nil {
		return nil, err
	}
	return c.newHTTPRequest(ctx, http.MethodGet, target, nil, "")
}

// newHTTPRequest builds one request against the given absolute target URL
// with the headers every call of this client shares: Accept, the optional
// Content-Type for a body, User-Agent, the configured basic or bearer
// credentials and the custom headers. Custom headers go last in sorted key
// order, so a custom Authorization header deliberately overrides the
// built-in auth header - the same rule the poll request has always applied.
func (c *Client) newHTTPRequest(ctx context.Context, method, targetURL string, body []byte, contentType string) (*http.Request, error) {
	var payload io.Reader
	if len(body) > 0 {
		payload = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, targetURL, payload)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if len(body) > 0 && contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if c.userAgent != "" {
		req.Header.Set("User-Agent", c.userAgent)
	}
	if c.basicUser != "" {
		req.SetBasicAuth(c.basicUser, c.basicPass)
	} else if c.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.bearerToken)
	}
	for _, name := range c.headerNames {
		req.Header.Set(name, c.headers[name])
	}
	return req, nil
}

// rawResponse is the envelope of one answered request: status code, content
// type and body, read under the shared response cap.
type rawResponse struct {
	statusCode  int
	contentType string
	body        []byte
}

// callOne performs one request against one base URL of the target. A
// non-2xx answer becomes an *UpstreamError, and the envelope is still
// returned carrying the status, content type and body, so the facade can
// pass a rejected answer through byte-for-byte. Transport errors are
// returned as they came: url.Error names the URL and wraps the cause
// (timeout, canceled context, connection refused) and carries no secrets.
//
// The second return value reports whether the transport handed a connection
// to this attempt (the httptrace GotConn hook fired). The transport hands a
// connection over only once it is established, that is after the TLS
// handshake, and it does so strictly before the first byte of the request is
// written; a dial, DNS or handshake failure never calls the hook. So
// !gotConn means not a single byte of this request was written anywhere,
// which is the fact the write replay policy needs. WithClientTrace layers
// the hook over any trace already in the context, so a caller's own hooks
// keep working.
func (c *Client) callOne(ctx context.Context, method, base, pathAndQuery string, body []byte, contentType string) (*rawResponse, bool, error) {
	target, err := joinURL(base, pathAndQuery)
	if err != nil {
		return nil, false, err
	}
	// The hook fires on the transport goroutine and the flag is read after
	// Do returned, so the store goes through an atomic.
	var gotConn atomic.Bool
	traceCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { gotConn.Store(true) },
	})
	req, err := c.newHTTPRequest(traceCtx, method, target, body, contentType)
	if err != nil {
		return nil, false, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, gotConn.Load(), err
	}
	data, readErr := readLimited(resp.Body, maxBodyBytes)
	_ = resp.Body.Close()
	if readErr != nil {
		return nil, gotConn.Load(), fmt.Errorf("read response body: %w", readErr)
	}
	env := &rawResponse{
		statusCode:  resp.StatusCode,
		contentType: resp.Header.Get("Content-Type"),
		body:        data,
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		// Redirects carry no error message: they come from a proxy or a
		// wrong path, not from Alertmanager's API.
		message := ""
		if resp.StatusCode >= http.StatusBadRequest {
			message = upstreamMessage(data)
		}
		return env, gotConn.Load(), &UpstreamError{StatusCode: resp.StatusCode, Message: message}
	}
	return env, gotConn.Load(), nil
}

// singleRequest performs one request against the target's URLs in configured
// order, with the failover policy of single-request operations described in
// the package comment. It returns the envelope of the last attempt that
// produced a response (nil when no server ever answered) and the error: nil
// on the first 2xx, an *UpstreamError when a server answered with a non-2xx
// status and the policy stopped there, or an error wrapping ErrAllDown with
// the last failure as its cause when no URL produced a usable answer.
func (c *Client) singleRequest(ctx context.Context, method, pathAndQuery string, body []byte, contentType string) (*rawResponse, error) {
	var lastResp *rawResponse
	var lastErr error
	for _, base := range c.urls {
		if err := ctx.Err(); err != nil {
			// Cancellation is shutdown, not an outage: report it as such and
			// keep ErrAllDown out of the picture.
			return lastResp, err
		}
		resp, gotConn, err := c.callOne(ctx, method, base, pathAndQuery, body, contentType)
		if err == nil {
			return resp, nil
		}
		lastResp, lastErr = resp, err
		if !failOver(method, gotConn) {
			// A write whose connection was handed over reached a server and
			// failed there: replaying it on another member could duplicate
			// the effect.
			return lastResp, err
		}
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return lastResp, ctxErr
	}
	// Wrap the last error so the operator sees why the target is unreachable
	// and errors.Is(err, ErrAllDown) matches; the second %w keeps an
	// UpstreamError detectable through errors.As for the callers that must
	// surface Alertmanager's own answer.
	return lastResp, fmt.Errorf("%w: %w", ErrAllDown, lastErr)
}

// failOver reports whether the next URL should be tried after a failed
// attempt: always for a GET (reads have no side effects, and one HA member
// can lag or be down while another answers), and for a write only when the
// transport never handed a connection to it. The connection, not the error
// type, decides: the transport hands a connection to the request only after
// the TLS handshake, strictly before the first byte of the request is
// written, so no handed-over connection means not a single byte of the
// request was written anywhere and replaying it on the next member is safe.
// Once a connection was handed over the write is never replayed, whatever
// the error, because Alertmanager may have applied it and a replay could
// hold two silences for one request. This includes the TLS 1.3 shape where
// a server alert demanding a client certificate completes the handshake on
// the client first and surfaces when the answer is read: the request was
// already written on that connection.
func failOver(method string, gotConn bool) bool {
	if method == http.MethodGet {
		return true
	}
	return !gotConn
}

// joinURL appends a path with an optional raw query to a base URL, keeping a
// path prefix of the base. The query string is carried over byte-for-byte:
// Forward must forward the caller's query unchanged.
func joinURL(base, pathAndQuery string) (string, error) {
	u, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("alertmanager: cannot parse url: %w", err)
	}
	ref, err := url.Parse(pathAndQuery)
	if err != nil {
		// The raw string is not echoed: it is caller input and may carry
		// junk crafted for log injection.
		return "", errors.New("alertmanager: cannot parse request path")
	}
	u.Path = strings.TrimSuffix(u.Path, "/") + ref.Path
	u.RawQuery = ref.RawQuery
	return u.String(), nil
}

// buildAlertsURL renders <base>/api/v2/alerts, keeping a path prefix of the
// base URL, plus the explicit query parameters. active, silenced and
// inhibited are sent explicitly (the Alertmanager defaults) so the response
// set never depends on server defaults.
func buildAlertsURL(base, filter string) (string, error) {
	u, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("alertmanager: cannot parse url: %w", err)
	}
	u.Path = strings.TrimSuffix(u.Path, "/") + alertsPath
	q := u.Query()
	if filter != "" {
		q.Set("filter", filter)
	}
	q.Set("active", "true")
	q.Set("silenced", "true")
	q.Set("inhibited", "true")
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// readLimited reads at most limit bytes and refuses larger bodies.
func readLimited(r io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read response body: %w", err)
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("response exceeds the %d byte limit", limit)
	}
	return data, nil
}

// unionAlerts merges the per-URL alert lists into one deduplicated slice,
// ordered by first appearance in configured URL order (the perURL slice is
// ordered that way regardless of which fetch finished first). For duplicate
// keys an alert with a non-empty SilencedBy wins over one without; otherwise
// the first occurrence stays.
func unionAlerts(perURL [][]Alert) []Alert {
	position := make(map[string]int)
	merged := make([]Alert, 0)
	for _, alerts := range perURL {
		for _, a := range alerts {
			key := a.Key()
			pos, seen := position[key]
			if !seen {
				position[key] = len(merged)
				merged = append(merged, a)
				continue
			}
			if len(merged[pos].Status.SilencedBy) == 0 && len(a.Status.SilencedBy) > 0 {
				merged[pos] = a
			}
		}
	}
	return merged
}

// sanitizeURL renders a URL without its userinfo, for error messages.
func sanitizeURL(u *url.URL) string {
	clean := *u
	clean.User = nil
	return clean.String()
}

// validHeaderName reports whether name is a valid HTTP header field name
// (an RFC 7230 token: letters, digits and "!#$%&'*+-.^_`|~").
func validHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		default:
			if !strings.ContainsRune("!#$%&'*+-.^_`|~", rune(c)) {
				return false
			}
		}
	}
	return true
}
