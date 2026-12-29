// Package server hosts the two independent HTTP servers of amrelay.
//
// The telemetry server (default :8081) serves Prometheus metrics, liveness
// and readiness probes; later phases add status endpoints and the WEB UI.
// The API server (default :8080) starts with an empty mux that later phases
// populate with silence management and the Alertmanager facade. The servers
// share nothing but the readiness callback and the metrics registry, so a
// blocked or stopped API server never affects probes and metrics (FR-O3).
package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	// readHeaderTimeout bounds the time to read request headers; it protects
	// both servers from slowloris-style connections.
	readHeaderTimeout = 5 * time.Second
	// idleTimeout closes keep-alive connections that go idle.
	idleTimeout = 120 * time.Second
)

// TelemetryOptions configures the telemetry server.
type TelemetryOptions struct {
	Listen   string       // listen address, e.g. ":8081"
	Ready    func() bool  // readiness callback for /readyz; nil means always ready
	CertFile string       // optional TLS certificate
	KeyFile  string       // optional TLS key
	Logger   *slog.Logger // receives server errors; nil uses slog.Default()
}

// Telemetry is the independent telemetry HTTP server: /healthz, /readyz and
// /metrics on its own listener, mux and http.Server.
type Telemetry struct {
	server   *http.Server
	listener net.Listener
	registry *prometheus.Registry
}

// NewTelemetry creates the telemetry server and binds its listener. Start
// begins serving; Shutdown stops it.
func NewTelemetry(opts TelemetryOptions) (*Telemetry, error) {
	tlsCfg, err := buildTLSConfig(opts.CertFile, opts.KeyFile, "")
	if err != nil {
		return nil, fmt.Errorf("telemetry tls: %w", err)
	}
	ln, err := net.Listen("tcp", opts.Listen)
	if err != nil {
		return nil, fmt.Errorf("telemetry listen %s: %w", opts.Listen, err)
	}
	if tlsCfg != nil {
		ln = tls.NewListener(ln, tlsCfg)
	}

	mux := http.NewServeMux()
	registry := newMetricsRegistry()
	mux.HandleFunc("GET /healthz", handleHealthz)
	mux.HandleFunc("GET /readyz", handleReadyz(opts.Ready))
	mux.Handle("GET /metrics", registryMetricsHandler(registry))

	return &Telemetry{
		server:   newHTTPServer(mux, opts.Logger),
		listener: ln,
		registry: registry,
	}, nil
}

// Start serves requests in a background goroutine. It never returns an
// error: the listener is already bound by NewTelemetry.
func (t *Telemetry) Start() {
	go func() { _ = t.server.Serve(t.listener) }() //nolint:gosec // ReadHeaderTimeout is set on the server
}

// Addr returns the bound listener address.
func (t *Telemetry) Addr() net.Addr { return t.listener.Addr() }

// Registry returns the Prometheus registry; later phases register their
// collectors on it.
func (t *Telemetry) Registry() *prometheus.Registry { return t.registry }

// Shutdown gracefully stops the telemetry server.
func (t *Telemetry) Shutdown(ctx context.Context) error { return t.server.Shutdown(ctx) }

// APIOptions configures the main API server.
type APIOptions struct {
	Listen       string       // listen address, e.g. ":8080"
	CertFile     string       // optional TLS certificate
	KeyFile      string       // optional TLS key
	ClientCAFile string       // optional client CA enabling mTLS
	Logger       *slog.Logger // receives server errors; nil uses slog.Default()
}

// API is the main HTTP server. Its mux starts empty and is exposed through
// Handler for later phases (silence management, Alertmanager facade).
type API struct {
	server   *http.Server
	listener net.Listener
	mux      *http.ServeMux
}

// NewAPI creates the API server and binds its listener. Start begins
// serving; Shutdown stops it.
func NewAPI(opts APIOptions) (*API, error) {
	tlsCfg, err := buildTLSConfig(opts.CertFile, opts.KeyFile, opts.ClientCAFile)
	if err != nil {
		return nil, fmt.Errorf("api tls: %w", err)
	}
	ln, err := net.Listen("tcp", opts.Listen)
	if err != nil {
		return nil, fmt.Errorf("api listen %s: %w", opts.Listen, err)
	}
	if tlsCfg != nil {
		ln = tls.NewListener(ln, tlsCfg)
	}

	mux := http.NewServeMux()
	return &API{
		server:   newHTTPServer(mux, opts.Logger),
		listener: ln,
		mux:      mux,
	}, nil
}

// Start serves requests in a background goroutine.
func (a *API) Start() {
	go func() { _ = a.server.Serve(a.listener) }() //nolint:gosec // ReadHeaderTimeout is set on the server
}

// Addr returns the bound listener address.
func (a *API) Addr() net.Addr { return a.listener.Addr() }

// Handler exposes the API mux for later phases.
func (a *API) Handler() http.Handler { return a.mux }

// Shutdown gracefully stops the API server.
func (a *API) Shutdown(ctx context.Context) error { return a.server.Shutdown(ctx) }

// newHTTPServer builds the common http.Server for both listeners: bounded
// header reads and idle timeouts, and server errors routed through the
// application slog logger so they leave as structured, redacted records
// instead of raw stderr lines.
//
// ReadTimeout and WriteTimeout are deliberately left for the phase that adds
// real routes: long-poll style handlers need explicit per-route budgets.
func newHTTPServer(handler http.Handler, logger *slog.Logger) *http.Server {
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       idleTimeout,
		ErrorLog:          log.New(errorLogAdapter{logger: effectiveLogger(logger)}, "", 0),
	}
}

// effectiveLogger falls back to slog.Default when no logger is given.
func effectiveLogger(logger *slog.Logger) *slog.Logger {
	if logger != nil {
		return logger
	}
	return slog.Default()
}

// errorLogAdapter adapts *log.Logger writes (http.Server's ErrorLog) to slog.
type errorLogAdapter struct {
	logger *slog.Logger
}

func (a errorLogAdapter) Write(p []byte) (int, error) {
	a.logger.Error("http server error", "error", strings.TrimSpace(string(p)))
	return len(p), nil
}

// handleHealthz answers 200 for as long as the process is alive.
func handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// handleReadyz answers 200 while the readiness callback returns true and 503
// otherwise (startup not finished, or shutdown in progress).
func handleReadyz(ready func() bool) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if ready != nil && !ready() {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}
}

// buildTLSConfig assembles the server TLS configuration. Without cert and
// key files it returns nil (plain HTTP). A client CA switches the server to
// require and verify client certificates (mTLS).
func buildTLSConfig(certFile, keyFile, clientCAFile string) (*tls.Config, error) {
	if certFile == "" && keyFile == "" {
		if clientCAFile != "" {
			return nil, fmt.Errorf("client_ca_file %q is set but cert_file and key_file are not", clientCAFile)
		}
		return nil, nil
	}
	if certFile == "" || keyFile == "" {
		return nil, fmt.Errorf("cert_file and key_file must be set together")
	}

	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("cannot load certificate %q and key %q: %w", certFile, keyFile, err)
	}

	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}

	if clientCAFile != "" {
		data, err := os.ReadFile(clientCAFile) // #nosec G304 -- path comes from operator configuration
		if err != nil {
			return nil, fmt.Errorf("cannot read client CA %q: %w", clientCAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(data) {
			return nil, fmt.Errorf("client CA %q contains no PEM certificates", clientCAFile)
		}
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return cfg, nil
}
