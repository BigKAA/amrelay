// Silence API types shared by the typed client calls (Silences,
// GetSilence, CreateSilence, DeleteSilence) and by the silence handlers
// (the /api/v1 silence management API and the /am facade). The shapes follow
// the Alertmanager API v2 silence objects: camelCase JSON names and the
// isRegex / isEqual matcher booleans the fork's Keep provider sends.
package alertmanager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"time"
)

// silenceIDPattern constrains silence ids before they enter a URL path.
// Alertmanager ids are 40 hex characters, but the pattern is deliberately
// wider: rejecting a legitimate future format is worse than accepting a few
// extra id shapes, while the bound on length and character set still keeps
// ids safe as path segments (no slash, no encoding tricks).
var silenceIDPattern = regexp.MustCompile(`^[A-Za-z0-9-]{1,64}$`)

// maxUpstreamMessageChars caps the error message extracted from an
// Alertmanager error body. The fork's Keep provider carries at most 500
// characters of the body in its own error texts; amrelay matches that bound
// so its answers stay equally small in logs, audit records and API errors.
const maxUpstreamMessageChars = 500

// ErrNotFound reports that Alertmanager answered 404 for a resource lookup
// (GET /api/v2/silence/{id}). It is returned wrapped; use errors.Is to
// detect it.
var ErrNotFound = errors.New("alertmanager: silence not found")

// Matcher is one silence matcher: label name, value and whether the value is
// a regular expression. Alertmanager ANDs the matchers of a silence. IsEqual
// mirrors Alertmanager's isEqual boolean (false for a name!=value matcher);
// nil when it was absent, so matchers built on the amrelay side carry it
// nowhere and a request body cannot smuggle it in (the strict request decode
// uses a dedicated shape without this field).
type Matcher struct {
	Name    string `json:"name"`
	Value   string `json:"value"`
	IsRegex bool   `json:"isRegex"`
	// IsEqual is decoded from Alertmanager's answers only; omitempty on the
	// nil pointer keeps it out of request bodies amrelay builds.
	IsEqual *bool `json:"isEqual,omitempty"`
}

// PostSilence is the payload of POST /api/v2/silences.
type PostSilence struct {
	Matchers  []Matcher `json:"matchers"`
	StartsAt  time.Time `json:"startsAt"`
	EndsAt    time.Time `json:"endsAt"`
	CreatedBy string    `json:"createdBy"`
	Comment   string    `json:"comment"`
}

// SilenceStatus is the status block of a silence; State is one of the
// Alertmanager silence states ("pending", "active", "expired").
type SilenceStatus struct {
	State string `json:"state"`
}

// Silence is one entry of GET /api/v2/silences or the answer of
// GET /api/v2/silence/{id}. Fields amrelay does not need (id-independent
// metadata such as updatedAt) are ignored by the JSON decoder.
type Silence struct {
	ID        string        `json:"id"`
	Matchers  []Matcher     `json:"matchers"`
	StartsAt  time.Time     `json:"startsAt"`
	EndsAt    time.Time     `json:"endsAt"`
	CreatedBy string        `json:"createdBy"`
	Comment   string        `json:"comment"`
	Status    SilenceStatus `json:"status"`
}

// The two silence paths of the Alertmanager API v2, appended to a base URL.
const (
	silencesAPIPath = "/api/v2/silences"
	silenceAPIPath  = "/api/v2/silence"
)

// errInvalidSilenceID is returned when an id fails ValidSilenceID and never
// enters a URL. The id itself is not echoed: it is caller input.
var errInvalidSilenceID = errors.New("alertmanager: invalid silence id")

// silenceResourcePath renders /api/v2/silence/{id}. The caller validated the
// id, so it is a safe path segment.
func silenceResourcePath(id string) string {
	return silenceAPIPath + "/" + id
}

// ValidSilenceID reports whether id may be used as a URL path segment
// against Alertmanager. Every path that carries an id (the typed client
// methods and the facade forwarder) validates it first, so a hostile id can
// never change the shape of the request URL.
func ValidSilenceID(id string) bool {
	return silenceIDPattern.MatchString(id)
}

// UpstreamError is a non-2xx answer of Alertmanager. Message carries the
// error text Alertmanager itself sent (the "error" field of its JSON body),
// capped at 500 characters and stripped of control characters; it is empty
// when the body was not a JSON error object or the status is a redirect.
// The message is Alertmanager's own error text and never contains request
// headers or credentials, so it is safe to surface to API callers.
type UpstreamError struct {
	StatusCode int
	Message    string
}

// Error renders the status and, when present, the upstream message.
func (e *UpstreamError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("alertmanager: unexpected status %d", e.StatusCode)
	}
	return fmt.Sprintf("alertmanager: unexpected status %d: %s", e.StatusCode, e.Message)
}

// upstreamMessage extracts the error message of a non-2xx body: the "error"
// field of Alertmanager's JSON error object, capped and cleaned. Anything
// that is not such an object (HTML error pages, plain text, empty bodies)
// yields an empty message rather than leaking raw body content into error
// texts.
func upstreamMessage(body []byte) string {
	if len(body) == 0 {
		return ""
	}
	var payload struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(body, &payload); err != nil || payload.Error == "" {
		return ""
	}
	return cleanText(payload.Error, maxUpstreamMessageChars)
}

// Silences lists the silences of the target (GET /api/v2/silences). On an
// HA cluster the first URL that answers wins: silences are cluster state
// and this is a read, so the failover policy of single-request reads
// applies (see the package comment).
func (c *Client) Silences(ctx context.Context) ([]Silence, error) {
	env, err := c.singleRequest(ctx, http.MethodGet, silencesAPIPath, nil, "")
	if err != nil {
		return nil, err
	}
	var silences []Silence
	if err := json.Unmarshal(env.body, &silences); err != nil {
		return nil, fmt.Errorf("decode response body: %w", err)
	}
	return silences, nil
}

// GetSilence fetches one silence (GET /api/v2/silence/{id}). The read
// follows the failover policy of single-request GETs: after ANY error it
// tries the next URL, so a 404 from one member is not a terminal answer -
// a later member may still answer 200. ErrNotFound is returned only when
// no URL answered successfully and the last failure was a 404; on an HA
// cluster all members share the silence state, so all-404 means the
// silence is absent. Any other all-down outcome returns the policy's
// ErrAllDown wrapping.
func (c *Client) GetSilence(ctx context.Context, id string) (*Silence, error) {
	if !ValidSilenceID(id) {
		return nil, errInvalidSilenceID
	}
	env, err := c.singleRequest(ctx, http.MethodGet, silenceResourcePath(id), nil, "")
	if err != nil {
		if isNotFound(err) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	var silence Silence
	if err := json.Unmarshal(env.body, &silence); err != nil {
		return nil, fmt.Errorf("decode response body: %w", err)
	}
	return &silence, nil
}

// CreateSilence posts one silence (POST /api/v2/silences) and returns the
// silenceID Alertmanager assigned. The write goes to exactly one URL: the
// failover policy stops after a server received the request, so one
// CreateSilence call can never hold two silences.
func (c *Client) CreateSilence(ctx context.Context, post PostSilence) (string, error) {
	body, err := json.Marshal(post)
	if err != nil {
		return "", fmt.Errorf("encode request body: %w", err)
	}
	env, err := c.singleRequest(ctx, http.MethodPost, silencesAPIPath, body, "application/json")
	if err != nil {
		return "", err
	}
	var accepted struct {
		SilenceID string `json:"silenceID"`
	}
	if err := json.Unmarshal(env.body, &accepted); err != nil {
		return "", fmt.Errorf("decode response body: %w", err)
	}
	if accepted.SilenceID == "" {
		return "", errors.New("alertmanager: response carries no silenceID")
	}
	return accepted.SilenceID, nil
}

// DeleteSilence deletes one silence (DELETE /api/v2/silence/{id}). A 404
// counts as success: the requested end state - no silence with this id - is
// already reached, and a concurrent second deleter must not fail.
func (c *Client) DeleteSilence(ctx context.Context, id string) error {
	if !ValidSilenceID(id) {
		return errInvalidSilenceID
	}
	_, err := c.singleRequest(ctx, http.MethodDelete, silenceResourcePath(id), nil, "")
	if err != nil && isNotFound(err) {
		return nil
	}
	return err
}

// isNotFound reports whether err is (or wraps) Alertmanager's 404 for the
// requested resource.
func isNotFound(err error) bool {
	var ue *UpstreamError
	return errors.As(err, &ue) && ue.StatusCode == http.StatusNotFound
}
