// Status endpoints of the telemetry server (FR-O4, FR-O5): four GET routes
// in the Prometheus API style, answering through the shared promapi
// envelope. They read the status collector's snapshot (FR-O3) and the
// redacted configuration rendered once at startup; none of them touches a
// worker goroutine.
//
// FR-W8: these endpoints are part of the telemetry surface, not of the WEB
// UI - telemetry.ui_enabled switches the UI pages off only, the status
// endpoints and /metrics stay. The handlers below therefore depend only on
// the collector and the rendered YAML, never on the UI.
//
// The telemetry server is unauthenticated by design (FR-O3): every secret
// in the config answer is already replaced by <redacted>, and the endpoints
// must not be published through an Ingress.
package server

import (
	"net/http"
	"runtime"

	"github.com/BigKAA/amrelay/internal/promapi"
	"github.com/BigKAA/amrelay/internal/status"
)

// registerStatusRoutes mounts the status endpoints and the catch-all 404 of
// the prefix. The routes are registered WITHOUT the method prefix, so a
// wrong method reaches the handler and answers 405 in the envelope with an
// Allow header instead of the mux's plain text.
func registerStatusRoutes(mux *http.ServeMux, opts TelemetryOptions) {
	mux.HandleFunc("/api/v1/status/config", handleStatusConfig(opts.ConfigYAML))
	mux.HandleFunc("/api/v1/status/targets", handleStatusTargets(opts.Collector))
	mux.HandleFunc("/api/v1/status/runtimeinfo", handleStatusRuntimeInfo(opts.Collector))
	mux.HandleFunc("/api/v1/status/buildinfo", handleStatusBuildInfo(opts.Collector))
	mux.HandleFunc("/api/v1/status/", handleStatusUnknown)
}

// requireGet allows GET and HEAD and answers 405 in the envelope for every
// other method. HEAD follows the Prometheus API style: the handler runs as
// for GET and net/http drops the answer body, so a HEAD probe gets the same
// status code and headers (content type, content length) without the
// payload. The Allow header of the 405 stays GET, matching what the mux
// itself answers for its GET-only patterns, which accept HEAD the same way.
func requireGet(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return true
	}
	promapi.MethodNotAllowed(w, http.MethodGet)
	return false
}

// handleStatusConfig serves the effective configuration rendered once at
// startup: data: {"yaml": "<...>"} with every secret replaced by <redacted>
// and every *_file path visible (section 7).
func handleStatusConfig(configYAML string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !requireGet(w, r) {
			return
		}
		promapi.WriteSuccess(w, map[string]string{"yaml": configYAML})
	}
}

// targetsPayload is the data object of /api/v1/status/targets.
type targetsPayload struct {
	Targets []status.Target `json:"targets"`
}

// handleStatusTargets serves the merged per-target view (FR-O5).
func handleStatusTargets(c *status.Collector) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !requireGet(w, r) {
			return
		}
		if c == nil {
			promapi.WriteSuccess(w, targetsPayload{Targets: []status.Target{}})
			return
		}
		promapi.WriteSuccess(w, targetsPayload{Targets: c.Snapshot().Targets})
	}
}

// handleStatusRuntimeInfo serves start time, relay mode, coordination and
// the Keep connection state (FR-O4).
func handleStatusRuntimeInfo(c *status.Collector) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !requireGet(w, r) {
			return
		}
		if c == nil {
			promapi.WriteSuccess(w, status.Runtime{Keep: status.Keep{State: status.KeepStateUnknown}})
			return
		}
		promapi.WriteSuccess(w, c.Snapshot().Runtime)
	}
}

// handleStatusBuildInfo serves version, commit, build date and Go version
// (FR-O4). Without a collector the build fields answer "unknown" - the
// never-empty rule of the version output.
func handleStatusBuildInfo(c *status.Collector) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !requireGet(w, r) {
			return
		}
		if c == nil {
			promapi.WriteSuccess(w, status.Build{
				Version: "unknown", Commit: "unknown", BuildDate: "unknown",
				GoVersion: runtime.Version(),
			})
			return
		}
		promapi.WriteSuccess(w, c.Snapshot().Build)
	}
}

// handleStatusUnknown answers 404 not_found in the envelope for any
// unknown path under the status prefix.
func handleStatusUnknown(w http.ResponseWriter, _ *http.Request) {
	promapi.WriteError(w, http.StatusNotFound, promapi.ErrTypeNotFound, "unknown status endpoint")
}
