// Prometheus metrics plumbing for the telemetry server: a private registry
// with the Go and process collectors. Later phases register the amrelay
// business collectors on the same registry.
package server

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// newMetricsRegistry creates a private registry carrying the Go runtime and
// process collectors. A private registry keeps amrelay metrics isolated from
// any default registry state.
func newMetricsRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return reg
}

// registryMetricsHandler renders the registry in the Prometheus text format.
func registryMetricsHandler(reg *prometheus.Registry) http.Handler {
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{})
}
