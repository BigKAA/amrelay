// Tests for the Keep query endpoint: CEL building (including a hostile
// provider id), request shape, paging with de-duplication, error handling
// and the response size cap. Everything runs against httptest servers, no
// real network is touched.
package keep

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// queryServer is a fake /alerts/query endpoint: it records the requests and
// answers pages produced by a handler function.
type queryServer struct {
	srv *httptest.Server

	mu       sync.Mutex
	requests int
	bodies   []queryRequest
	path     string
	header   http.Header
}

// newQueryServer serves query answers produced by answer for request n
// (1-based). answer returns the status code and the raw body; n grows with
// every request and answers beyond the returned length repeat the last one
// (pass one status/body pair for a constant server).
func newQueryServer(t *testing.T, answer func(n int) (int, string)) *queryServer {
	t.Helper()
	q := &queryServer{}
	q.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := q.record(r)
		status, body := answer(n)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(q.srv.Close)
	return q
}

// record stores one request and returns its 1-based number.
func (q *queryServer) record(r *http.Request) int {
	var body queryRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
		q.mu.Lock()
		q.bodies = append(q.bodies, body)
		q.mu.Unlock()
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.requests++
	q.path = r.URL.Path
	q.header = r.Header.Clone()
	return q.requests
}

func (q *queryServer) count() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.requests
}

func (q *queryServer) lastBody() queryRequest {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bodies[len(q.bodies)-1]
}

func (q *queryServer) lastPath() string {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.path
}

func (q *queryServer) lastHeader() http.Header {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.header.Clone()
}

// mustQueryClient builds a query-capable client for the server URL.
func mustQueryClient(t *testing.T, url string, userAgent string) *Client {
	t.Helper()
	c, err := New(Options{URL: url, APIKey: testAPIKey, Timeout: 10 * time.Second, UserAgent: userAgent})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// pageJSON renders one query answer. fingerprints are rendered as-is; an
// empty string renders as "" (dropped by ActiveAlerts).
func pageJSON(count, offset int, fingerprints ...string) string {
	var b strings.Builder
	b.WriteString(`{"limit":1000,"offset":`)
	b.WriteString(fmt.Sprint(offset))
	b.WriteString(`,"count":`)
	b.WriteString(fmt.Sprint(count))
	b.WriteString(`,"results":[`)
	for i, fp := range fingerprints {
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString(`{"fingerprint":"`)
		b.WriteString(fp)
		b.WriteString(`","status":"firing","labels":{"alertname":"A"},"annotations":{},"startsAt":"2026-01-01T12:00:00Z","endsAt":null}`)
	}
	b.WriteString(`]}`)
	return b.String()
}

// queryOne runs one QueryAlerts call with a short deadline and returns its
// error.
func queryOne(t *testing.T, c *Client, cel string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := c.QueryAlerts(ctx, cel, 1000, 0)
	return err
}

// TestActiveAlertsCEL pins the expression and the escaping of the provider
// id: ids with quotes, backslashes, control characters or non-ASCII must not
// change the meaning of the CEL filter.
func TestActiveAlertsCEL(t *testing.T) {
	t.Parallel()
	cases := []string{
		"plain-provider",
		`with"quote`,
		`back\slash`,
		"control\x01char",
		"tab\tid",
		"non-ascii-é中",
		"",
	}
	for _, id := range cases {
		cel := ActiveAlertsCEL(id)
		if !strings.HasPrefix(cel, "providerId == ") {
			t.Errorf("CEL %q does not start with the providerId comparison", cel)
		}
		if !strings.HasSuffix(cel, ` && status in ["firing", "suppressed", "acknowledged"]`) {
			t.Errorf("CEL %q does not end with the status membership", cel)
		}
		want := `providerId == ` + strconv.Quote(id) + ` && status in ["firing", "suppressed", "acknowledged"]`
		if cel != want {
			t.Errorf("CEL = %q, want %q", cel, want)
		}
	}
	// The quoted id must survive a JSON round-trip, because the CEL travels
	// inside the request body: escaping that breaks JSON would break every
	// request.
	for _, id := range cases {
		body, err := json.Marshal(queryRequest{CEL: ActiveAlertsCEL(id), Limit: 1, Offset: 0})
		if err != nil {
			t.Fatalf("marshal CEL for %q: %v", id, err)
		}
		var back queryRequest
		if err := json.Unmarshal(body, &back); err != nil {
			t.Fatalf("round-trip of the CEL for %q failed: %v (body %s)", id, err, body)
		}
		if back.CEL != ActiveAlertsCEL(id) {
			t.Errorf("CEL for %q changed across the JSON round-trip: %q -> %q", id, ActiveAlertsCEL(id), back.CEL)
		}
	}
}

// TestQueryRequestShape pins the request the client produces: POST to
// {base}/alerts/query with the fixed headers and the JSON body carrying the
// CEL, the paging window and the fingerprint-ascending page order the
// paged fetch needs (a real Keep honors the sort_options element; without
// it pages come in the server default order and rows shift between pages).
func TestQueryRequestShape(t *testing.T) {
	t.Parallel()
	q := newQueryServer(t, func(int) (int, string) { return http.StatusOK, pageJSON(0, 0) })
	c := mustQueryClient(t, q.srv.URL, "amrelay/test")

	if err := queryOne(t, c, ActiveAlertsCEL("prov-1")); err != nil {
		t.Fatalf("QueryAlerts: %v", err)
	}

	if q.lastPath() != "/alerts/query" {
		t.Errorf("path = %q, want /alerts/query", q.lastPath())
	}
	h := q.lastHeader()
	if got := h.Get("X-API-KEY"); got != testAPIKey {
		t.Errorf("X-API-KEY = %q, want the api key", got)
	}
	if got := h.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	if got := h.Get("Accept"); got != "application/json" {
		t.Errorf("Accept = %q, want application/json", got)
	}
	if got := h.Get("User-Agent"); got != "amrelay/test" {
		t.Errorf("User-Agent = %q, want amrelay/test", got)
	}
	body := q.lastBody()
	if body.CEL != ActiveAlertsCEL("prov-1") {
		t.Errorf("cel = %q, want the ActiveAlertsCEL expression", body.CEL)
	}
	if body.Limit != 1000 || body.Offset != 0 {
		t.Errorf("paging = %d/%d, want 1000/0", body.Limit, body.Offset)
	}
	if len(body.SortOptions) != 1 ||
		body.SortOptions[0].SortBy != "fingerprint" || body.SortOptions[0].SortDir != "asc" {
		t.Errorf("sort_options = %+v, want exactly [{fingerprint asc}]", body.SortOptions)
	}
}

// TestQueryPathPrefixKept checks that a path prefix of the base URL is kept.
func TestQueryPathPrefixKept(t *testing.T) {
	t.Parallel()
	q := newQueryServer(t, func(int) (int, string) { return http.StatusOK, pageJSON(0, 0) })
	c := mustQueryClient(t, q.srv.URL+"/keep-prefix", "")

	if err := queryOne(t, c, ActiveAlertsCEL("p")); err != nil {
		t.Fatalf("QueryAlerts: %v", err)
	}
	if q.lastPath() != "/keep-prefix/alerts/query" {
		t.Errorf("path = %q, want the prefix kept", q.lastPath())
	}
}

// TestQueryPagingDeduplicates walks a three-page fetch: the second page
// repeats two fingerprints of the first (rows can shift between pages), one
// entry has an empty fingerprint, and the third page is short and ends the
// paging. The first occurrence of a fingerprint wins.
func TestQueryPagingDeduplicates(t *testing.T) {
	t.Parallel()
	const fullSize = 1000

	// Page 0: 1000 alerts fp-p0-000..fp-p0-999 plus two trailing duplicates
	// of earlier entries and one empty fingerprint.
	page0 := make([]string, 0, fullSize)
	for i := 0; i < fullSize; i++ {
		page0 = append(page0, fmt.Sprintf("fp-p0-%03d", i))
	}
	page0 = append(page0, "fp-p0-000", "fp-p0-001", "")

	// Page 1: 1000 alerts that repeat the first two fingerprints of page 0.
	page1 := []string{"fp-p0-000", "fp-p0-001"}
	for i := 2; i < fullSize; i++ {
		page1 = append(page1, fmt.Sprintf("fp-p1-%03d", i))
	}

	// Page 2: a short page that ends the paging.
	page2 := []string{"fp-p2-000", "fp-p2-001"}

	pages := []string{
		pageJSON(1000+1000+2, 0, page0...),
		pageJSON(1000+1000+2, 1000, page1...),
		pageJSON(1000+1000+2, 2000, page2...),
	}
	q := newQueryServer(t, func(n int) (int, string) {
		if n > len(pages) {
			n = len(pages)
		}
		return http.StatusOK, pages[n-1]
	})
	c := mustQueryClient(t, q.srv.URL, "")

	alerts, err := c.ActiveAlerts(context.Background(), "prov-1")
	if err != nil {
		t.Fatalf("ActiveAlerts: %v", err)
	}

	if q.count() != 3 {
		t.Errorf("requests = %d, want 3 (the short page must end the paging)", q.count())
	}
	// The offsets of the second and third requests must follow the page size.
	if q.lastBody().Offset != 2000 {
		t.Errorf("last offset = %d, want 2000", q.lastBody().Offset)
	}

	// Expected set: all page-0 fingerprints, fp-p1-002..fp-p1-999, and the
	// two page-2 entries; duplicates and the empty fingerprint are dropped.
	want := make(map[string]struct{})
	for _, fp := range page0[:fullSize] {
		want[fp] = struct{}{}
	}
	for _, fp := range page1[2:] {
		want[fp] = struct{}{}
	}
	for _, fp := range page2 {
		want[fp] = struct{}{}
	}
	if len(alerts) != len(want) {
		t.Fatalf("got %d alerts, want %d unique fingerprints", len(alerts), len(want))
	}
	got := make(map[string]struct{}, len(alerts))
	for _, a := range alerts {
		if _, dup := got[a.Fingerprint]; dup {
			t.Errorf("fingerprint %q appears twice in the result", a.Fingerprint)
		}
		got[a.Fingerprint] = struct{}{}
	}
	for fp := range want {
		if _, ok := got[fp]; !ok {
			t.Errorf("fingerprint %q missing from the result", fp)
		}
	}
	for fp := range got {
		if _, ok := want[fp]; !ok {
			t.Errorf("unexpected fingerprint %q in the result", fp)
		}
	}
	// The first occurrence wins: the entry for a duplicated fingerprint keeps
	// the values of page 0 (the alertname label of the page builder is the
	// same, so compare via a marker field: here the fingerprint set is the
	// contract; the values are asserted in the reconstruction tests).
}

// TestQueryStopsAtCount checks that paging stops when the window reaches the
// total count even though the last page was full.
func TestQueryStopsAtCount(t *testing.T) {
	t.Parallel()
	fps := make([]string, 1000)
	for i := range fps {
		fps[i] = fmt.Sprintf("fp-%03d", i)
	}
	q := newQueryServer(t, func(int) (int, string) { return http.StatusOK, pageJSON(1000, 0, fps...) })
	c := mustQueryClient(t, q.srv.URL, "")

	alerts, err := c.ActiveAlerts(context.Background(), "prov-1")
	if err != nil {
		t.Fatalf("ActiveAlerts: %v", err)
	}
	if q.count() != 1 {
		t.Errorf("requests = %d, want 1 (offset+limit reached count)", q.count())
	}
	if len(alerts) != 1000 {
		t.Errorf("alerts = %d, want 1000", len(alerts))
	}
}

// TestQueryEmptyPage checks the empty-answer case: one request, no alerts.
func TestQueryEmptyPage(t *testing.T) {
	t.Parallel()
	q := newQueryServer(t, func(int) (int, string) { return http.StatusOK, pageJSON(0, 0) })
	c := mustQueryClient(t, q.srv.URL, "")

	alerts, err := c.ActiveAlerts(context.Background(), "prov-1")
	if err != nil {
		t.Fatalf("ActiveAlerts: %v", err)
	}
	if q.count() != 1 {
		t.Errorf("requests = %d, want 1", q.count())
	}
	if len(alerts) != 0 {
		t.Errorf("alerts = %d, want 0", len(alerts))
	}
}

// TestQueryBadRequestIsHTTPError pins that a bad CEL (Keep answers 400)
// surfaces as an *HTTPError carrying only the status code.
func TestQueryBadRequestIsHTTPError(t *testing.T) {
	t.Parallel()
	q := newQueryServer(t, func(int) (int, string) {
		return http.StatusBadRequest, `{"detail":"invalid CEL expression: free text"}`
	})
	c := mustQueryClient(t, q.srv.URL, "")

	err := queryOne(t, c, "this is not cel")
	if err == nil {
		t.Fatal("QueryAlerts succeeded, want an error")
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) {
		t.Fatalf("err = %v, want an *HTTPError", err)
	}
	if httpErr.StatusCode != http.StatusBadRequest {
		t.Errorf("StatusCode = %d, want 400", httpErr.StatusCode)
	}
	if strings.Contains(err.Error(), "invalid CEL") || strings.Contains(err.Error(), "free text") {
		t.Errorf("err text %q leaks the response body", err.Error())
	}
	if strings.Contains(err.Error(), testAPIKey) {
		t.Errorf("err text %q leaks the api key", err.Error())
	}
	if Retryable(err) {
		t.Errorf("a 400 must be permanent, Retryable(%v) = true", err)
	}
}

// TestQueryBodyOverCap refuses an answer larger than the response cap: the
// body is read only up to the limit and the error names no body content.
func TestQueryBodyOverCap(t *testing.T) {
	t.Parallel()
	q := newQueryServer(t, func(int) (int, string) {
		return http.StatusOK, `{"limit":1000,"offset":0,"count":1,"results":[` + strings.Repeat("x", queryBodyLimit) + `]}`
	})
	c := mustQueryClient(t, q.srv.URL, "")

	err := queryOne(t, c, ActiveAlertsCEL("p"))
	if err == nil {
		t.Fatal("QueryAlerts succeeded on an oversized body, want an error")
	}
	if !strings.Contains(err.Error(), "size limit") {
		t.Errorf("err = %v, want the size limit error", err)
	}
	if strings.Contains(err.Error(), testAPIKey) {
		t.Errorf("err text %q leaks the api key", err.Error())
	}
}

// TestQueryTruncatedJSON turns a truncated answer into a decode error that
// names only the JSON problem.
func TestQueryTruncatedJSON(t *testing.T) {
	t.Parallel()
	q := newQueryServer(t, func(int) (int, string) {
		return http.StatusOK, `{"limit":1000,"offset":0,"count":1,"results":[{"fingerprint":"fp-1"`
	})
	c := mustQueryClient(t, q.srv.URL, "")

	err := queryOne(t, c, ActiveAlertsCEL("p"))
	if err == nil {
		t.Fatal("QueryAlerts succeeded on truncated JSON, want an error")
	}
	if !strings.Contains(err.Error(), "decode query answer") {
		t.Errorf("err = %v, want a decode error", err)
	}
	if strings.Contains(err.Error(), "fp-1") {
		t.Errorf("err text %q leaks the response body", err.Error())
	}
}

// TestQueryPageCap pins the defensive page cap: a server that always returns
// full pages is stopped after 100 pages with an error instead of looping
// forever.
func TestQueryPageCap(t *testing.T) {
	t.Parallel()
	fps := make([]string, 1000)
	for i := range fps {
		fps[i] = fmt.Sprintf("fp-%03d", i)
	}
	q := newQueryServer(t, func(int) (int, string) { return http.StatusOK, pageJSON(1<<30, 0, fps...) })
	c := mustQueryClient(t, q.srv.URL, "")

	_, err := c.ActiveAlerts(context.Background(), "prov-1")
	if err == nil {
		t.Fatal("ActiveAlerts succeeded past the page cap, want an error")
	}
	if !strings.Contains(err.Error(), "100 pages") {
		t.Errorf("err = %v, want the page cap error", err)
	}
	if q.count() != 100 {
		t.Errorf("requests = %d, want exactly the 100 capped pages", q.count())
	}
}

// TestActiveAlertsBudgetBoundsTheWholeQuery pins the overall budget of the
// paged query: the budget wraps the whole paging loop, not one page. A full
// first page followed by a second page that never arrives inside the
// remaining budget fails the whole fetch with an error wrapping
// context.DeadlineExceeded, even though the per-request client timeout is
// far larger - without the budget, 100 pages would carry the per-request
// timeout into the poll loop.
func TestActiveAlertsBudgetBoundsTheWholeQuery(t *testing.T) {
	t.Parallel()
	var calls atomic.Int64
	fps := make([]string, 1000)
	for i := range fps {
		fps[i] = fmt.Sprintf("fp-%03d", i)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if calls.Add(1) == 1 {
			// A full page: the paging loop must come back for a second one.
			_, _ = w.Write([]byte(pageJSON(2000, 0, fps...)))
			return
		}
		// The second page outlasts the remaining budget; honor cancellation
		// so the abandoned handler does not linger.
		select {
		case <-time.After(5 * time.Second):
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	c := mustQueryClient(t, srv.URL, "") // client timeout 10s, far above the budget

	// The budget is generous enough that the first page and the round trip
	// to the second request always fit inside it (a page decodes in
	// milliseconds), so the deadline is guaranteed to hit during the second
	// page: a too tiny budget could expire between the pages and skip the
	// second request entirely under heavy -race load.
	_, err := c.activeAlerts(context.Background(), "prov-1", time.Second)
	if err == nil {
		t.Fatal("activeAlerts succeeded past the budget, want an error")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want errors.Is(err, context.DeadlineExceeded)", err)
	}
	if n := calls.Load(); n != 2 {
		t.Errorf("requests = %d, want 2 (the full first page plus the failed second)", n)
	}
}

// TestQueryContextCancellation checks that a canceled context surfaces as the
// error of ActiveAlerts and promptly.
func TestQueryContextCancellation(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(10 * time.Second):
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	c := mustQueryClient(t, srv.URL, "")

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := c.ActiveAlerts(ctx, "prov-1")
	if err == nil {
		t.Fatal("ActiveAlerts succeeded with a canceled context, want an error")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want errors.Is(err, context.DeadlineExceeded)", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("ActiveAlerts returned after %s, want a prompt return on cancellation", elapsed)
	}

	// An already canceled context fails before any request.
	ctx2, cancel2 := context.WithCancel(context.Background())
	cancel2()
	if _, err := c.ActiveAlerts(ctx2, "prov-1"); err == nil {
		t.Fatal("ActiveAlerts succeeded with an already canceled context, want an error")
	}
}

// TestQueryErrorsNeverCarrySecrets sweeps the failure shapes of the query
// path for the API key.
func TestQueryErrorsNeverCarrySecrets(t *testing.T) {
	t.Parallel()
	const secretBody = "top-secret-query-body"

	cases := []struct {
		name   string
		status int
		body   string
	}{
		{"unauthorized", http.StatusUnauthorized, secretBody},
		{"server error", http.StatusInternalServerError, secretBody},
		{"bad request", http.StatusBadRequest, secretBody},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			q := newQueryServer(t, func(int) (int, string) { return tc.status, tc.body })
			c := mustQueryClient(t, q.srv.URL, "")
			err := queryOne(t, c, ActiveAlertsCEL("p"))
			if err == nil {
				t.Fatal("QueryAlerts succeeded, want an error")
			}
			if strings.Contains(err.Error(), secretBody) {
				t.Errorf("err text %q leaks the response body", err.Error())
			}
			if strings.Contains(err.Error(), testAPIKey) {
				t.Errorf("err text %q leaks the api key", err.Error())
			}
		})
	}
}
