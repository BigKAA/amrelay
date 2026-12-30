package keep

// query.go reads the alerts Keep currently holds for one provider:
// POST {base}/alerts/query with a CEL filter (the query endpoint behind
// FR-R1). The reconciliation of a later phase uses it to find the alerts
// that Keep still shows as active while Alertmanager no longer reports
// them.
//
// The endpoint answers 200 even when its database lookup fails internally
// (an empty result instead of an error). That is safe for reconciliation:
// orphans are computed as Keep minus Alertmanager, so an empty Keep set
// simply produces no events.
//
// Error discipline is the same as for the event endpoints: a non-2xx answer
// becomes an *HTTPError carrying only the status code, decode errors name
// only the JSON problem, and no error text ever carries the API key or a
// body excerpt.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// queryPath is the alert query endpoint, appended to the configured base URL.
const queryPath = "/alerts/query"

// queryBodyLimit caps the size of one query answer. A page of 1000 alerts is
// a few MiB at worst; 64 MiB leaves generous headroom while keeping a broken
// or hostile endpoint from exhausting memory.
const queryBodyLimit = 64 << 20 // 64 MiB

// activeAlertsBudget bounds the WHOLE paged ActiveAlerts query, not a single
// page: the step runs inline in the poll loop, so an unbounded paging loop
// (100 pages at the per-request timeout) could stall one target's polling
// for many minutes. Exceeding the budget surfaces as the returned error,
// which the reconciler books as a failed attempt.
const activeAlertsBudget = 60 * time.Second

// ActiveAlertsCEL builds the CEL filter for the active alerts of one
// provider: the statuses Keep treats as active. The status membership is
// deliberately expressed with `in [...]`, which validates on both classic
// Keep and the fork (a comparison against the status enum alone does not).
// There is no deleted/dismissed filter on purpose: resolving a dismissed or
// deleted orphan is correct and harmless.
//
// The provider id is escaped as a CEL string literal (strconv.Quote output is
// valid CEL), so ids with quotes, backslashes or control characters cannot
// change the meaning of the expression.
func ActiveAlertsCEL(providerID string) string {
	const statuses = `["firing", "suppressed", "acknowledged"]`
	return "providerId == " + strconv.Quote(providerID) + " && status in " + statuses
}

// Alert is the subset of Keep's AlertDto the reconciliation needs. Times stay
// as RFC 3339 strings: the reconstructed alert parses them lazily and a
// malformed timestamp must not fail the whole page.
type Alert struct {
	// Fingerprint is the relayed fingerprint (the identity Keep deduplicates
	// on). Empty fingerprints are dropped by ActiveAlerts.
	Fingerprint string `json:"fingerprint"`
	// Status is the Keep status: firing, suppressed or acknowledged here.
	Status string `json:"status"`
	// Labels is the final label set as Keep stores it: BOTH modes run the
	// Prometheus formatter, which lowercases the label keys on ingestion
	// (a TEAM label arrives here as team) and pops environment into the
	// Environment field, so the stored keys are lowercase and the key set is
	// the final set without environment.
	Labels map[string]string `json:"labels"`
	// Annotations as stored (lowercased keys, like the labels).
	Annotations map[string]string `json:"annotations"`
	// Environment is the DTO field Keep's Prometheus formatter fills by
	// popping the environment label out of the labels object (the default
	// "unknown" when the alert carried none), so the stored labels never
	// carry the key. The reconstruction puts the value back.
	Environment string `json:"environment"`
	// StartsAt and EndsAt are RFC 3339 strings or null. EndsAt stays null
	// until the alert resolved (firing alerts carry no end).
	StartsAt *string `json:"startsAt"`
	EndsAt   *string `json:"endsAt"`
	// GeneratorURL is a top-level extra in classic mode (null in fork mode;
	// the fork keeps it inside payload).
	GeneratorURL string `json:"generatorURL"`
	// Payload is the payload object Keep stored. In fork mode it is the
	// small fork payload (startsAt, endsAt, generatorURL, silencedBy). In
	// classic mode it is NOT the raw webhook alert amrelay sent: the
	// formatter popped labels, annotations, status/state, description and
	// fingerprint out of it, so what remains is in practice generatorURL
	// and startsAt (plus endsAt, once the alert resolved - until then the
	// key is absent). generatorURL is also a top-level extra in classic
	// mode. Only startsAt and generatorURL are read from it, as the
	// fallbacks of the reconstruction.
	Payload json.RawMessage `json:"payload"`
	// SourceLabels and SourceFingerprint are set in fork mode (the originals
	// behind the configured labels); both are absent in classic mode.
	SourceLabels      map[string]string `json:"sourceLabels"`
	SourceFingerprint string            `json:"sourceFingerprint"`
}

// QueryPage is one page of the query answer.
type QueryPage struct {
	Limit   int     `json:"limit"`
	Offset  int     `json:"offset"`
	Count   int     `json:"count"` // total across all pages
	Results []Alert `json:"results"`
}

// QueryAlerts runs one query page: POST {base}/alerts/query with the CEL
// filter, the paging window and the fingerprint-ascending page order (see
// fingerprintSort). A 2xx answer decodes into QueryPage; every other status
// returns an *HTTPError that classifies through Retryable.
func (c *Client) QueryAlerts(ctx context.Context, cel string, limit, offset int) (*QueryPage, error) {
	body, err := json.Marshal(queryRequest{CEL: cel, Limit: limit, Offset: offset, SortOptions: fingerprintSort})
	if err != nil {
		return nil, fmt.Errorf("keep: render query request: %w", err)
	}
	req, err := c.newQueryRequest(ctx, body)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		// url.Error already names the URL and wraps the cause (timeout,
		// canceled context, connection refused); it carries no secrets.
		return nil, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, drainBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		// Deliberately without the body: error texts end up on the
		// unauthenticated status endpoint.
		return nil, &HTTPError{StatusCode: resp.StatusCode}
	}
	// Read with a limit first: an oversized answer is refused before any
	// decode attempt, so a broken endpoint cannot exhaust memory through the
	// reconciliation loop.
	raw, err := io.ReadAll(io.LimitReader(resp.Body, queryBodyLimit+1))
	if err != nil {
		return nil, fmt.Errorf("keep: read query answer: %w", err)
	}
	if int64(len(raw)) > queryBodyLimit {
		return nil, errors.New("keep: query answer exceeds the response size limit")
	}
	page := &QueryPage{}
	if err := json.Unmarshal(raw, page); err != nil {
		// Only the JSON problem is named; the body itself never lands in an
		// error text.
		return nil, fmt.Errorf("keep: decode query answer: %w", err)
	}
	return page, nil
}

// sortOption is one sort instruction of the query request body.
type sortOption struct {
	SortBy  string `json:"sort_by"`
	SortDir string `json:"sort_dir"`
}

// fingerprintSort is the stable page order of the paged query: rows sorted
// by fingerprint ascending. Without it Keep answers pages in its server
// default order (timestamp desc), so a row can shift between pages while the
// pager walks the offsets and be served twice or never. A real Keep honors
// the sort_options element of the request body (verified with 1200 alerts:
// the first page returned the smallest fingerprints in order); the
// de-duplication in activeAlerts stays as a defense anyway.
var fingerprintSort = []sortOption{{SortBy: "fingerprint", SortDir: "asc"}}

// queryRequest is the request body of the query endpoint.
type queryRequest struct {
	CEL         string       `json:"cel"`
	Limit       int          `json:"limit"`
	Offset      int          `json:"offset"`
	SortOptions []sortOption `json:"sort_options,omitempty"`
}

// newQueryRequest builds the POST request with the same fixed headers as the
// event requests.
func (c *Client) newQueryRequest(ctx context.Context, body []byte) (*http.Request, error) {
	target, err := buildQueryURL(c.baseURL)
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

// buildQueryURL renders <base><queryPath>, keeping a path prefix of the base
// URL. The query endpoint takes no query parameters.
func buildQueryURL(base string) (string, error) {
	u, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("keep: cannot parse url: %w", err)
	}
	u.Path = strings.TrimSuffix(u.Path, "/") + queryPath
	return u.String(), nil
}

// ActiveAlerts fetches every active alert of one provider: it pages through
// the query endpoint in the stable fingerprint-ascending order the request
// asks for (fingerprintSort), so a row cannot shift between pages;
// de-duplication by fingerprint stays as a defense (the first occurrence
// wins) and entries with an empty fingerprint are dropped. Cancellation of
// the context surfaces as the returned error, and the whole paged query
// shares the activeAlertsBudget on top of it.
func (c *Client) ActiveAlerts(ctx context.Context, providerID string) ([]Alert, error) {
	return c.activeAlerts(ctx, providerID, activeAlertsBudget)
}

// activeAlerts is ActiveAlerts with an explicit budget, so tests can shrink
// it without a package-level knob (the tests run in parallel). The budget
// wraps the caller's context: whichever deadline ends first stops the paging,
// and the error wraps context.DeadlineExceeded when the budget ran out.
func (c *Client) activeAlerts(ctx context.Context, providerID string, budget time.Duration) ([]Alert, error) {
	const (
		pageSize = 1000 // the server default; one row per alert
		maxPages = 100  // defensive cap: 100k alerts is far beyond any real provider
	)
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	cel := ActiveAlertsCEL(providerID)
	seen := make(map[string]struct{})
	var out []Alert
	for page := 0; page < maxPages; page++ {
		offset := page * pageSize
		pg, err := c.QueryAlerts(ctx, cel, pageSize, offset)
		if err != nil {
			return nil, err
		}
		for _, a := range pg.Results {
			if a.Fingerprint == "" {
				continue
			}
			if _, dup := seen[a.Fingerprint]; dup {
				continue
			}
			seen[a.Fingerprint] = struct{}{}
			out = append(out, a)
		}
		// Stop on an empty or short page, or when the window reached the
		// total count.
		if len(pg.Results) < pageSize || offset+len(pg.Results) >= pg.Count {
			return out, nil
		}
	}
	return nil, fmt.Errorf("keep: the active alert query of provider %q needs more than %d pages; aborting", providerID, maxPages)
}
