// Forwarding for the Alertmanager facade (FR-S6): the facade hands the
// caller's request through to the target's Alertmanager with amrelay's
// configured credentials for that target. Only the four paths the fork's
// Keep provider needs are forwardable; the path check here is the second
// line of defense behind the facade's route table.
package alertmanager

import (
	"context"
	"errors"
	"net/http"
	"strings"
)

// ForwardResult is what Forward hands back: the upstream answer ready to be
// copied to the facade caller. On a non-2xx answer the result still carries
// the upstream status, content type and body together with the returned
// UpstreamError, so the facade can pass Alertmanager's own answer through
// byte-for-byte.
type ForwardResult struct {
	StatusCode  int
	ContentType string
	Body        []byte
}

// forwardablePrefixes are the path prefixes Forward accepts. Everything else
// is rejected before a request is built.
var forwardablePrefixes = []string{
	"/api/v2/alerts",
	"/api/v2/silences",
	"/api/v2/silence/",
	"/api/v2/status",
}

// Forward performs one request of the given method against the target's
// Alertmanager, appending pathAndQuery (the caller's path with its RAW query
// string) to each configured base URL under the failover policy of
// single-request operations: a GET is replayed on the next URL after any
// failure, a write only when the transport never handed a connection to it,
// which means not a single byte of the request was written anywhere. The
// caller's headers are irrelevant here - only the target's configured
// credentials reach Alertmanager.
//
// On success it returns (result, nil). On a non-2xx answer it returns the
// result carrying the upstream answer together with an *UpstreamError: for
// a 3xx the result is present but must not be passed through (a redirect is
// an error, never a forward), for a 4xx/5xx it is Alertmanager's own answer.
// On a transport failure it returns (nil, err), with ErrAllDown wrapped when
// every URL failed.
func (c *Client) Forward(ctx context.Context, method, pathAndQuery string, body []byte, contentType string) (*ForwardResult, error) {
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodDelete:
	default:
		return nil, errors.New("alertmanager: forward method must be GET, POST or DELETE")
	}
	if err := validateForwardPath(pathAndQuery); err != nil {
		return nil, err
	}

	env, err := c.singleRequest(ctx, method, pathAndQuery, body, contentType)
	if err != nil && env == nil {
		// No server ever answered: there is nothing to pass through.
		return nil, err
	}
	result := &ForwardResult{}
	if env != nil {
		result = &ForwardResult{
			StatusCode:  env.statusCode,
			ContentType: env.contentType,
			Body:        env.body,
		}
	}
	return result, err
}

// validateForwardPath checks that pathAndQuery targets one of the
// forwardable paths: the path part (before an optional query) must equal one
// of the fixed prefixes, and for /api/v2/silence/{id} the id must pass
// ValidSilenceID. This is the second line of defense behind the facade's
// route table; the error never echoes the input.
func validateForwardPath(pathAndQuery string) error {
	path := pathAndQuery
	if i := strings.IndexByte(path, '?'); i >= 0 {
		path = path[:i]
	}
	for _, prefix := range forwardablePrefixes {
		if !strings.HasPrefix(path, prefix) {
			continue
		}
		rest := strings.TrimPrefix(path, prefix)
		if prefix == "/api/v2/silence/" {
			if ValidSilenceID(rest) {
				return nil
			}
			return errInvalidSilenceID
		}
		if rest == "" {
			return nil
		}
	}
	return errors.New("alertmanager: path is not forwardable")
}
