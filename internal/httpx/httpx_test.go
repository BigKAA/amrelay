// Tests for the shared HTTP plumbing: CA pool loading, header value
// validation and the transport and client defaults both outbound clients
// rely on.
package httpx

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// writePEM writes the self-signed certificate of an httptest TLS server to a
// file usable as a CA bundle and returns its path.
func writePEM(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	block := &pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(block), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestLoadCAPool covers the accepted and rejected CA bundle shapes.
func TestLoadCAPool(t *testing.T) {
	t.Parallel()
	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(tlsSrv.Close)

	pool, err := LoadCAPool(writePEM(t, tlsSrv))
	if err != nil {
		t.Fatalf("LoadCAPool with a valid PEM file: %v", err)
	}
	if pool == nil {
		t.Fatal("LoadCAPool returned a nil pool for a valid PEM file")
	}
	// The pool must verify the certificate it was built from.
	leaf := tlsSrv.Certificate()
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: pool}); err != nil {
		t.Errorf("the loaded pool does not verify its own certificate: %v", err)
	}

	if _, err := LoadCAPool("/nonexistent/ca.pem"); err == nil {
		t.Error("LoadCAPool accepted an unreadable file")
	} else if !strings.Contains(err.Error(), "ca_file") {
		t.Errorf("err = %v, want it to name the ca_file field", err)
	}

	junk := filepath.Join(t.TempDir(), "not-pem.txt")
	if err := os.WriteFile(junk, []byte("hello, not a certificate\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadCAPool(junk); err == nil {
		t.Error("LoadCAPool accepted a file without PEM certificates")
	} else if !strings.Contains(err.Error(), "PEM") {
		t.Errorf("err = %v, want it to mention PEM", err)
	}
}

// TestValidHeaderValue walks the header value rule.
func TestValidHeaderValue(t *testing.T) {
	t.Parallel()
	cases := []struct {
		value string
		want  bool
	}{
		{"", true},
		{"simple-token", true},
		{"Bearer abc123", true},
		{"tab\tvalue", true},
		{"high\x80byte", true},
		{"newline\nvalue", false},
		{"carriage\rvalue", false},
		{"nul\x00value", false},
		{"del\x7fvalue", false},
		{"control\x01value", false},
	}
	for _, tc := range cases {
		if got := ValidHeaderValue(tc.value); got != tc.want {
			t.Errorf("ValidHeaderValue(%q) = %v, want %v", tc.value, got, tc.want)
		}
	}
}

// TestNewTransport pins the shared transport defaults.
func TestNewTransport(t *testing.T) {
	t.Parallel()
	transport := NewTransport(nil)
	if transport == nil {
		t.Fatal("NewTransport returned nil")
	}
	if !transport.ForceAttemptHTTP2 {
		t.Error("transport does not attempt HTTP/2")
	}
	if transport.Proxy == nil {
		t.Error("transport has no proxy function")
	}
	if transport.TLSHandshakeTimeout <= 0 {
		t.Error("transport has no TLS handshake timeout")
	}
	if transport.IdleConnTimeout <= 0 {
		t.Error("transport has no idle connection timeout")
	}

	custom := &tls.Config{MinVersion: tls.VersionTLS13}
	if got := NewTransport(custom).TLSClientConfig; got != custom {
		t.Error("transport dropped the custom TLS configuration")
	}
}

// TestNewClient pins the client defaults: the per request timeout and the
// no-follow redirect policy.
func TestNewClient(t *testing.T) {
	t.Parallel()
	transport := NewTransport(nil)
	client := NewClient(transport, 7*time.Second)
	if client.Timeout != 7*time.Second {
		t.Errorf("client timeout = %s, want 7s", client.Timeout)
	}
	if client.CheckRedirect == nil {
		t.Fatal("client has no redirect policy")
	}
	if err := client.CheckRedirect(nil, nil); !errors.Is(err, http.ErrUseLastResponse) {
		t.Errorf("redirect policy returned %v, want http.ErrUseLastResponse", err)
	}
}
