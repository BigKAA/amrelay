// QA test for the check-config surface (section 7): every configured secret
// value is <redacted>, every *_file path stays visible, and no raw secret
// appears anywhere in the output. The /api/v1/status/config surface is
// pinned by TestServeStatusConfigRedactsSecretsAndKeepsFilePaths, which also
// proves the two surfaces render byte-identical YAML.
package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestCheckConfigRedactsEverySecretShape sweeps the redacted YAML of
// check-config against every secret shape the configuration can carry.
func TestCheckConfigRedactsEverySecretShape(t *testing.T) {
	const (
		apiKeyValue      = "check-config-api-key-value-1144"  //nolint:gosec // fake test value
		passwordVal      = "check-config-password-value-2255" //nolint:gosec // fake test value
		bearerVal        = "check-config-bearer-value-3366"   //nolint:gosec // fake test value
		headerVal        = "check-config-header-value-4477"   //nolint:gosec // fake test value
		tokenVal         = "check-config-token-value-5588"    //nolint:gosec // fake test value
		userPassVal      = "check-config-user-password-6699"  //nolint:gosec // fake test value
		apiKeyFileValue  = "check-config-file-api-key-7710"   //nolint:gosec // fake test value
		passwordFileVale = "check-config-file-password-8820"  //nolint:gosec // fake test value
	)

	dir := t.TempDir()
	apiKeyFile := filepath.Join(dir, "keep-api-key")
	if err := os.WriteFile(apiKeyFile, []byte(apiKeyFileValue), 0o600); err != nil {
		t.Fatalf("write api key file: %v", err)
	}
	// The password file must exist: loading resolves every *_file secret and
	// fails on a missing file.
	targetPasswordFile := filepath.Join(dir, "target-password")
	if err := os.WriteFile(targetPasswordFile, []byte(passwordFileVale), 0o600); err != nil {
		t.Fatalf("write target password file: %v", err)
	}

	path := writeTempConfig(t, `
mode: classic
keep:
  url: https://keep.example.com
  api_key: `+apiKeyValue+`
  api_key_file: `+apiKeyFile+`
targets:
  - name: billing
    urls: ["https://am-billing.example:9093"]
    username: ops
    password: `+passwordVal+`
    password_file: `+targetPasswordFile+`
    headers:
      X-Drain-Key: `+headerVal+`
  - name: network
    urls: ["https://am-network.example:9093"]
    bearer_token: `+bearerVal+`
api:
  listen: "127.0.0.1:18080"
  auth:
    type: bearer
    tokens:
      - `+tokenVal+`
    users:
      - username: ops
        password: `+userPassVal+`
telemetry:
  listen: "127.0.0.1:18081"
`)

	out, err := checkConfig([]string{"--config", path})
	if err != nil {
		t.Fatalf("checkConfig: %v", err)
	}

	// Every secret value is gone from the output, including the values that
	// came from *_file resolution (the file value wins over the inline one).
	for _, secret := range []string{apiKeyValue, passwordVal, bearerVal, headerVal, tokenVal, userPassVal, apiKeyFileValue, passwordFileVale} {
		if strings.Contains(out, secret) {
			t.Errorf("check-config output leaks the secret value:\n%s", out)
			break
		}
	}
	// The inline secrets are all replaced by the marker.
	if markerCount := strings.Count(out, "<redacted>"); markerCount < 6 {
		t.Errorf("check-config output carries %d <redacted> markers, want at least 6:\n%s", markerCount, out)
	}
	// The *_file paths stay visible.
	if !strings.Contains(out, "api_key_file: "+apiKeyFile) {
		t.Errorf("check-config output lost the api_key_file path:\n%s", out)
	}
	if !strings.Contains(out, "password_file: "+targetPasswordFile) {
		t.Errorf("check-config output lost the target password_file path:\n%s", out)
	}
}
