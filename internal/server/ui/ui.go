// Package ui serves the built-in read-only WEB UI of the telemetry server
// (FR-W): a targets page in the style of the Prometheus and VictoriaMetrics
// /targets pages and a config page like their /config page. The pages are
// static HTML with the version and the refresh interval rendered in as
// text; one vanilla JavaScript file fetches the status endpoints of the
// same server and renders the tables client-side.
//
// Everything is embedded into the binary (FR-W6), so the UI works in an
// isolated network with no CDN and no frontend build step. Every page
// response carries strict security headers: the CSP allows only
// same-origin scripts and styles and the pages contain no inline code, so
// the error texts the status endpoints carry (Alertmanager and Keep error
// messages among them) can never run as markup - the browser script renders
// every dynamic value through textContent for the same reason.
//
// The UI is strictly read-only (FR-W7): it renders exactly what the four
// status endpoints answer, and every write operation lives on the main API
// server behind its authentication. telemetry.ui_enabled switches the pages
// off (FR-W8): Mount then registers nothing and every UI path answers the
// mux's own 404, while the status endpoints and /metrics stay.
package ui

import (
	"bytes"
	"embed"
	"fmt"
	"html/template"
	"net/http"
	"time"
)

//go:embed static/index.html static/config.html static/app.js static/style.css
var staticFS embed.FS

// Names of the embedded files served under /static/. Exact routes instead
// of a /static/ prefix: no path traversal surface and no directory listing
// on the telemetry server.
const (
	appJSName    = "app.js"
	styleCSSName = "style.css"
)

// staticNames lists the static files Mount registers routes for.
var staticNames = []string{appJSName, styleCSSName}

// Options configures the WEB UI.
type Options struct {
	// Enabled mounts the pages and the static files when true. false
	// registers nothing: /, /config and /static/* answer 404 (FR-W8).
	Enabled bool
	// RefreshInterval is rendered into a meta tag the page script reads for
	// its auto-refresh loop (FR-W5); it is the telemetry.refresh_interval
	// of the configuration.
	RefreshInterval time.Duration
	// Version is rendered into the page header as text (FR-W4).
	Version string
}

// Registrar is the route registration surface Mount needs. Both servers
// satisfy it with their before-Start Handle methods.
type Registrar interface {
	Handle(pattern string, h http.Handler)
}

// pageData is rendered into both pages: the version text of the header and
// the auto-refresh interval of the meta tag. html/template escapes both,
// so even a hostile version string stays inert text.
type pageData struct {
	Version string
	Refresh string
}

// UI is the built-in WEB UI. Build it with New and mount it with Mount
// before the server starts.
type UI struct {
	enabled bool
	data    pageData
	targets *template.Template
	config  *template.Template
	static  map[string][]byte
}

// New parses the embedded pages and reads the embedded static files. It
// fails only when an embedded asset is broken, which the build catches
// first; the error return keeps the constructor honest.
func New(opts Options) (*UI, error) {
	data := pageData{Version: opts.Version, Refresh: opts.RefreshInterval.String()}
	targets, err := template.ParseFS(staticFS, "static/index.html")
	if err != nil {
		return nil, fmt.Errorf("parse targets page: %w", err)
	}
	configTmpl, err := template.ParseFS(staticFS, "static/config.html")
	if err != nil {
		return nil, fmt.Errorf("parse config page: %w", err)
	}
	static := make(map[string][]byte, len(staticNames))
	for _, name := range staticNames {
		b, err := staticFS.ReadFile("static/" + name)
		if err != nil {
			return nil, fmt.Errorf("read embedded %s: %w", name, err)
		}
		static[name] = b
	}
	return &UI{
		enabled: opts.Enabled,
		data:    data,
		targets: targets,
		config:  configTmpl,
		static:  static,
	}, nil
}

// Mount registers the UI routes on the registrar. Call it before the server
// starts: the registrar's Handle follows the before-Start rule and panics
// afterwards. The routes are GET only - the UI reads (FR-W7), and the mux
// answers 405 with Allow for everything else. The targets page is anchored
// to the exact root (/{$}); a plain "/" pattern would be a prefix and
// render the page for every unknown path. With Options.Enabled false Mount
// registers nothing (FR-W8).
func (u *UI) Mount(r Registrar) {
	if !u.enabled {
		return
	}
	r.Handle("GET /{$}", u.page(u.targets))
	r.Handle("GET /config", u.page(u.config))
	for _, name := range staticNames {
		r.Handle("GET /static/"+name, u.staticHandler(name))
	}
}

// contentSecurityPolicy allows only same-origin scripts and styles: the
// pages have no inline code, so even a text that slipped through the
// renderer cannot execute, and nothing can be framed or redirect forms.
const contentSecurityPolicy = "default-src 'none'; script-src 'self'; style-src 'self'; " +
	"connect-src 'self'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'; form-action 'none'"

// setSecurityHeaders applies the common headers of every UI response, on
// success and error paths alike.
func setSecurityHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Security-Policy", contentSecurityPolicy)
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
}

// page renders one embedded HTML page. The version and the refresh interval
// are the only dynamic values, and both are data, not markup: html/template
// escapes them. The render runs into a buffer first, so a broken render
// answers a plain 500 instead of a half-written page.
func (u *UI) page(tmpl *template.Template) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		setSecurityHeaders(w)
		var buf bytes.Buffer
		if err := tmpl.Execute(&buf, u.data); err != nil {
			// The pages carry nothing but the two injected strings; a broken
			// render is a build bug, not a runtime condition.
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		// The page content changes with the binary: no-store keeps an
		// operator from staring at an old page after an upgrade.
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(buf.Bytes())
	})
}

// staticHandler serves one embedded static file. http.ServeContent sets the
// content type from the file name extension and answers conditional
// requests. The files are immutable build artifacts, but they are served
// from memory with no real modification time, so no-cache (revalidate) is
// the honest caching instruction.
func (u *UI) staticHandler(name string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		setSecurityHeaders(w)
		w.Header().Set("Cache-Control", "no-cache")
		http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(u.static[name]))
	})
}
