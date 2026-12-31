// Test helpers: server constructors and in-memory PKI for TLS tests.
package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// newTelemetry constructs a telemetry server, failing the test on error.
func newTelemetry(t *testing.T, opts TelemetryOptions) *Telemetry {
	t.Helper()
	s, err := NewTelemetry(opts)
	if err != nil {
		t.Fatalf("NewTelemetry: %v", err)
	}
	return s
}

// newAPI constructs an API server, failing the test on error.
func newAPI(t *testing.T, opts APIOptions) *API {
	t.Helper()
	s, err := NewAPI(opts)
	if err != nil {
		t.Fatalf("NewAPI: %v", err)
	}
	return s
}

// hostPort renders a listener address as host:port usable in URLs.
func hostPort(addr net.Addr) string {
	return fmt.Sprintf("127.0.0.1:%d", addr.(*net.TCPAddr).Port)
}

// plainClient returns an HTTP client for non-TLS servers.
func plainClient() *http.Client {
	return &http.Client{Timeout: 5 * time.Second}
}

// tlsClient returns a client for TLS servers. Server verification is skipped
// because the servers use a locally generated CA. clientCert may be nil.
func tlsClient(clientCert *tls.Certificate) *http.Client {
	cfg := &tls.Config{InsecureSkipVerify: true} // #nosec G402 -- tests use a local CA
	if clientCert != nil {
		cfg.Certificates = []tls.Certificate{*clientCert}
	}
	return &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{TLSClientConfig: cfg},
	}
}

// tlsClientTrustingCA returns a client that fully verifies the server
// certificate against the given CA PEM file (no InsecureSkipVerify).
// clientCert may be nil.
func tlsClientTrustingCA(t *testing.T, caFile string, clientCert *tls.Certificate) *http.Client {
	t.Helper()
	data, err := os.ReadFile(caFile) // #nosec G304 -- test-generated CA path
	if err != nil {
		t.Fatalf("read ca file %s: %v", caFile, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		t.Fatalf("ca file %s contains no PEM certificates", caFile)
	}
	cfg := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	if clientCert != nil {
		cfg.Certificates = []tls.Certificate{*clientCert}
	}
	return &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{TLSClientConfig: cfg},
	}
}

// testCertBundle holds file paths of a freshly generated PKI plus the client
// certificate ready for use in a TLS client.
type testCertBundle struct {
	ServerCert string
	ServerKey  string
	CACert     string
	Client     *tls.Certificate
}

// makeTestCerts generates a self-signed CA, a server certificate for
// localhost/127.0.0.1 and a client certificate, writes the PEM files into dir
// and returns the bundle.
func makeTestCerts(t *testing.T, dir string) testCertBundle {
	t.Helper()

	notBefore := time.Now().Add(-time.Hour)
	notAfter := time.Now().Add(time.Hour)

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ca key: %v", err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "amrelay-test-ca"},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create ca cert: %v", err)
	}
	caParsed, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse ca cert: %v", err)
	}

	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate server key: %v", err)
	}
	serverTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "localhost"},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTemplate, caParsed, &serverKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create server cert: %v", err)
	}

	clientKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate client key: %v", err)
	}
	clientTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		Subject:      pkix.Name{CommonName: "amrelay-test-client"},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	clientDER, err := x509.CreateCertificate(rand.Reader, clientTemplate, caParsed, &clientKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create client cert: %v", err)
	}

	writePEM(t, dir, "ca.pem", "CERTIFICATE", caDER)
	serverCertPath := writePEM(t, dir, "server-cert.pem", "CERTIFICATE", serverDER)
	serverKeyPath := writePEM(t, dir, "server-key.pem", "EC PRIVATE KEY", pemBlockForECKey(t, serverKey))
	clientCertPath := writePEM(t, dir, "client-cert.pem", "CERTIFICATE", clientDER)
	clientKeyPath := writePEM(t, dir, "client-key.pem", "EC PRIVATE KEY", pemBlockForECKey(t, clientKey))

	clientTLSCert, err := tls.LoadX509KeyPair(clientCertPath, clientKeyPath)
	if err != nil {
		t.Fatalf("load client key pair: %v", err)
	}

	return testCertBundle{
		ServerCert: serverCertPath,
		ServerKey:  serverKeyPath,
		CACert:     filepath.Join(dir, "ca.pem"),
		Client:     &clientTLSCert,
	}
}

func pemBlockForECKey(t *testing.T, key *ecdsa.PrivateKey) []byte {
	t.Helper()
	der, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal ec key: %v", err)
	}
	return der
}

func writePEM(t *testing.T, dir, name, blockType string, der []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	data := pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}
