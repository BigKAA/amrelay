// Tests for the built-in WEB UI (FR-W): the route set Mount registers, the
// answers of the enabled pages and static files with their security
// headers, the escaping of the injected version text, the disabled UI that
// registers nothing, and the static asset rules themselves: no external
// URLs, no markup-writing APIs, no inline code.
package ui

import (
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"
)

// recordingRegistrar records the patterns Mount registers.
type recordingRegistrar struct {
	patterns []string
}

func (r *recordingRegistrar) Handle(pattern string, _ http.Handler) {
	r.patterns = append(r.patterns, pattern)
}

// newUIMux builds a mux with the UI mounted and an httptest server in
// front of it.
func newUIMux(t *testing.T, opts Options) *httptest.Server {
	t.Helper()
	u, err := New(opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	mux := http.NewServeMux()
	u.Mount(mux)
	return httptest.NewServer(mux)
}

// uiClient returns an HTTP client for the test server.
func uiClient() *http.Client {
	return &http.Client{Timeout: 5 * time.Second}
}

// getUI performs GET and returns status code, headers and body.
func getUI(t *testing.T, url string) (int, http.Header, string) {
	t.Helper()
	resp, err := uiClient().Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body of %s: %v", url, err)
	}
	return resp.StatusCode, resp.Header, string(body)
}

// TestMountRegistersExactlyTheUIRoutes pins the route set: two pages and
// two static files, GET only. Disabled Mount registers nothing, so every
// UI path answers the mux's own 404 (FR-W8) while the server's other
// routes are unaffected.
func TestMountRegistersExactlyTheUIRoutes(t *testing.T) {
	u, err := New(Options{Enabled: true, RefreshInterval: 5 * time.Second, Version: "test"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	rec := &recordingRegistrar{}
	u.Mount(rec)
	got := append([]string(nil), rec.patterns...)
	want := []string{"GET /{$}", "GET /config", "GET /static/app.js", "GET /static/style.css"}
	if len(got) != len(want) {
		t.Fatalf("mounted patterns = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("mounted pattern %d = %q, want %q", i, got[i], want[i])
		}
	}

	disabled, err := New(Options{Enabled: false, RefreshInterval: 5 * time.Second, Version: "test"})
	if err != nil {
		t.Fatalf("New disabled: %v", err)
	}
	recDisabled := &recordingRegistrar{}
	disabled.Mount(recDisabled)
	if len(recDisabled.patterns) != 0 {
		t.Errorf("disabled Mount registered %v, want nothing", recDisabled.patterns)
	}
}

// TestDisabledUIAnswers404 pins FR-W8 at the handler level: with the UI
// disabled, /, /config and the static files answer 404.
func TestDisabledUIAnswers404(t *testing.T) {
	srv := newUIMux(t, Options{Enabled: false, RefreshInterval: 5 * time.Second, Version: "test"})
	defer srv.Close()

	for _, path := range []string{"/", "/config", "/static/app.js", "/static/style.css"} {
		code, _, _ := getUI(t, srv.URL+path)
		if code != http.StatusNotFound {
			t.Errorf("disabled UI %s = %d, want 404", path, code)
		}
	}
}

// requireSecurityHeaders asserts the three security headers of every UI
// response.
func requireSecurityHeaders(t *testing.T, path string, h http.Header) {
	t.Helper()
	if got := h.Get("Content-Security-Policy"); !strings.Contains(got, "default-src 'none'") ||
		!strings.Contains(got, "script-src 'self'") || !strings.Contains(got, "style-src 'self'") ||
		!strings.Contains(got, "connect-src 'self'") || !strings.Contains(got, "form-action 'none'") {
		t.Errorf("%s Content-Security-Policy = %q, want the strict same-origin policy", path, got)
	}
	if got := h.Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("%s X-Content-Type-Options = %q, want nosniff", path, got)
	}
	if got := h.Get("Referrer-Policy"); got != "no-referrer" {
		t.Errorf("%s Referrer-Policy = %q, want no-referrer", path, got)
	}
}

// TestEnabledUIServesPagesAndStaticFiles walks every mounted route: status,
// content type, cache policy and security headers; unknown static paths and
// non-GET methods answer like the rest of the mux.
func TestEnabledUIServesPagesAndStaticFiles(t *testing.T) {
	srv := newUIMux(t, Options{Enabled: true, RefreshInterval: 5 * time.Second, Version: "test"})
	defer srv.Close()

	cases := []struct {
		path        string
		contentType string
		cache       string
	}{
		{path: "/", contentType: "text/html; charset=utf-8", cache: "no-store"},
		{path: "/config", contentType: "text/html; charset=utf-8", cache: "no-store"},
		{path: "/static/app.js", contentType: "text/javascript", cache: "no-cache"},
		{path: "/static/style.css", contentType: "text/css", cache: "no-cache"},
	}
	for _, c := range cases {
		code, header, body := getUI(t, srv.URL+c.path)
		if code != http.StatusOK {
			t.Fatalf("%s = %d, want 200", c.path, code)
		}
		if ct := header.Get("Content-Type"); !strings.HasPrefix(ct, c.contentType) {
			t.Errorf("%s Content-Type = %q, want prefix %q", c.path, ct, c.contentType)
		}
		if cc := header.Get("Cache-Control"); cc != c.cache {
			t.Errorf("%s Cache-Control = %q, want %q", c.path, cc, c.cache)
		}
		requireSecurityHeaders(t, c.path, header)
		if len(body) == 0 {
			t.Errorf("%s body is empty", c.path)
		}
	}

	// The exact static routes only: everything else under /static/ answers
	// the mux's 404.
	if code, _, _ := getUI(t, srv.URL+"/static/nope.js"); code != http.StatusNotFound {
		t.Errorf("/static/nope.js = %d, want 404", code)
	}
	// The pages are GET only (FR-W7): the mux answers 405 for a write.
	resp, err := uiClient().Post(srv.URL+"/", "text/plain", strings.NewReader("x"))
	if err != nil {
		t.Fatalf("POST /: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST / = %d, want 405", resp.StatusCode)
	}
}

// TestPagesCarryVersionRefreshAndStructure checks what the pages must carry
// besides the tables: the refresh meta tag from the option, the version in
// the header, the navigation and the page marker the script reads.
func TestPagesCarryVersionRefreshAndStructure(t *testing.T) {
	srv := newUIMux(t, Options{Enabled: true, RefreshInterval: 7 * time.Second, Version: "9.9.9-test"})
	defer srv.Close()

	_, _, body := getUI(t, srv.URL+"/")
	if !strings.Contains(body, `content="7s"`) {
		t.Errorf("/ lost the refresh meta tag:\n%s", body)
	}
	if !strings.Contains(body, ">9.9.9-test<") {
		t.Errorf("/ lost the version text:\n%s", body)
	}
	if !strings.Contains(body, `data-page="targets"`) {
		t.Errorf("/ lost the page marker:\n%s", body)
	}
	if !strings.Contains(body, `href="/config"`) || !strings.Contains(body, `href="/"`) {
		t.Errorf("/ lost the navigation links:\n%s", body)
	}

	_, _, cfgBody := getUI(t, srv.URL+"/config")
	if !strings.Contains(cfgBody, `data-page="config"`) {
		t.Errorf("/config lost the page marker:\n%s", cfgBody)
	}
	if !strings.Contains(cfgBody, "Secrets are redacted by the server") {
		t.Errorf("/config lost the redaction hint:\n%s", cfgBody)
	}
	if !strings.Contains(cfgBody, `id="config-yaml"`) {
		t.Errorf("/config lost the YAML element:\n%s", cfgBody)
	}
}

// TestPagesEscapeTheVersionText pins the injection rule: the version is
// rendered as text, so a hostile version string cannot inject markup.
func TestPagesEscapeTheVersionText(t *testing.T) {
	srv := newUIMux(t, Options{
		Enabled:         true,
		RefreshInterval: 5 * time.Second,
		Version:         `<script>alert("v")</script>`,
	})
	defer srv.Close()

	for _, path := range []string{"/", "/config"} {
		_, _, body := getUI(t, srv.URL+path)
		if strings.Contains(body, "<script>alert") {
			t.Errorf("%s rendered the version as markup:\n%s", path, body)
		}
		if !strings.Contains(body, "&lt;script&gt;") {
			t.Errorf("%s does not carry the escaped version text:\n%s", path, body)
		}
	}
}

// htmlCommentRe matches an HTML comment.
var htmlCommentRe = regexp.MustCompile(`(?s)<!--.*?-->`)

// blockCommentRe matches a CSS or JavaScript block comment.
var blockCommentRe = regexp.MustCompile(`(?s)/\*.*?\*/`)

// jsLineCommentRe matches a whole-line JavaScript comment; the files carry
// no trailing comments and no comment-like sequences inside strings, so a
// whole-line rule is enough to strip comments before the URL check.
var jsLineCommentRe = regexp.MustCompile(`(?m)^[ \t]*//.*$`)

// inlineHandlerRe matches an inline event handler attribute like onclick=.
var inlineHandlerRe = regexp.MustCompile(`(?i)\son[a-z]+\s*=`)

// scriptTagRe matches an opening script tag.
var scriptTagRe = regexp.MustCompile(`<script[^>]*>`)

// TestStaticAssetsAreSelfContainedAndInert pins the FR-W6 and CSP rules on
// the embedded sources themselves: no external URLs anywhere (no http, no
// https, no protocol-relative references outside comments), no
// markup-writing or eval APIs in the script, and no inline code in the
// pages - external stylesheet and script only, no inline handlers, no
// inline style or script bodies.
func TestStaticAssetsAreSelfContainedAndInert(t *testing.T) {
	sources := map[string]string{}
	for _, name := range []string{"index.html", "config.html", appJSName, styleCSSName} {
		b, err := staticFS.ReadFile("static/" + name)
		if err != nil {
			t.Fatalf("read embedded %s: %v", name, err)
		}
		sources[name] = string(b)
	}

	strip := map[string]*regexp.Regexp{
		"index.html":  htmlCommentRe,
		"config.html": htmlCommentRe,
		appJSName:     blockCommentRe,
		styleCSSName:  blockCommentRe,
	}
	strippedJS := ""
	for name, src := range sources {
		stripped := strip[name].ReplaceAllString(src, "")
		if name == appJSName {
			stripped = jsLineCommentRe.ReplaceAllString(stripped, "")
			strippedJS = stripped
		}
		for _, ref := range []string{"http://", "https://", "//"} {
			if strings.Contains(stripped, ref) {
				t.Errorf("%s carries an external reference %q after comment stripping", name, ref)
			}
		}
	}

	// The dangerous-API check runs on the comment-stripped script: a
	// comment that only names an API must not fail the rule.
	for _, forbidden := range []string{"innerHTML", "insertAdjacentHTML", "eval(", "document.write"} {
		if strings.Contains(strippedJS, forbidden) {
			t.Errorf("%s uses %s; dynamic values must go through textContent", appJSName, forbidden)
		}
	}

	for _, name := range []string{"index.html", "config.html"} {
		page := sources[name]
		if inlineHandlerRe.MatchString(page) {
			t.Errorf("%s carries an inline event handler", name)
		}
		if strings.Contains(strings.ToLower(page), "<style") || strings.Contains(page, `style="`) {
			t.Errorf("%s carries inline styles; the stylesheet is external", name)
		}
		tags := scriptTagRe.FindAllString(page, -1)
		if len(tags) != 1 || !strings.Contains(tags[0], `src="/static/app.js"`) {
			t.Errorf("%s script tags = %v, want exactly the external app.js include", name, tags)
		}
		// Both pages embed the same stylesheet and carry the favicon stub
		// that keeps the browser from requesting a favicon file.
		if !strings.Contains(page, `href="/static/style.css"`) {
			t.Errorf("%s does not link the stylesheet", name)
		}
		if !strings.Contains(page, `rel="icon" href="data:,"`) {
			t.Errorf("%s misses the favicon stub", name)
		}
	}
}
