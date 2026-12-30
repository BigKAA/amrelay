// Package httpx holds the HTTP plumbing shared by the outbound API clients
// (Alertmanager and Keep): TLS setup, transport and client defaults, and
// header value validation. It exists so the two clients keep identical
// connection behavior without copying code between them.
package httpx

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
	"time"
)

// LoadCAPool reads a PEM file with root certificates.
func LoadCAPool(path string) (*x509.CertPool, error) {
	data, err := os.ReadFile(path) // #nosec G304 -- path comes from operator configuration
	if err != nil {
		return nil, fmt.Errorf("ca_file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("ca_file %s contains no PEM certificate", path)
	}
	return pool, nil
}

// ValidHeaderValue reports whether value is a valid HTTP header field value:
// visible US-ASCII, space, tab and the opaque 0x80-0xFF range, no other
// control characters (same rule as golang.org/x/net/httpguts, kept local to
// avoid the extra dependency). Secret values are checked before they are sent
// so a bad one never surfaces quoted inside a transport error.
func ValidHeaderValue(value string) bool {
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c == ' ' || c == '\t' || (c >= 0x21 && c <= 0x7e) || c >= 0x80 {
			continue
		}
		return false
	}
	return true
}

// NewTransport builds the shared outbound transport: HTTP/2 when the server
// offers it, environment proxy support and bounded handshake and idle
// timeouts. tlsConfig may be nil for plain HTTP.
func NewTransport(tlsConfig *tls.Config) *http.Transport {
	return &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		ForceAttemptHTTP2:   true,
		TLSHandshakeTimeout: 10 * time.Second,
		IdleConnTimeout:     90 * time.Second,
		MaxIdleConnsPerHost: 2,
		TLSClientConfig:     tlsConfig,
	}
}

// NewClient wraps a transport into an http.Client with the per request
// timeout and a redirect policy that never follows redirects: a redirect to
// a login page or a reverse proxy default must surface as an error, and the
// response body must not leak into it.
func NewClient(transport *http.Transport, timeout time.Duration) *http.Client {
	return &http.Client{
		Transport: transport,
		Timeout:   timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
