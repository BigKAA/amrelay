// QA tests complementing validate_test.go: a keep.provider_id shared across
// the main targets list and an extra targets_file is the same duplicate the
// reconciliation must reject (while it is enabled).
package config

import (
	"strconv"
	"strings"
	"testing"
)

// TestQASharedProviderAcrossTargetsFile pins that the duplicate-provider
// check sees the targets merged from targets_file: a main target and a
// targets_file target on one keep.provider_id are rejected while
// reconciliation is enabled and accepted when it is disabled.
func TestQASharedProviderAcrossTargetsFile(t *testing.T) {
	dir := t.TempDir()
	extra := writeFile(t, dir, "extra-targets.yaml", `
targets:
  - name: ops
    urls: ["https://am-ops.example:9093"]
    keep:
      provider_id: prov-shared
`)

	build := func(enabled bool) *Config {
		doc := `
mode: classic
keep:
  url: https://keep.example.com
  api_key: keep-key
  reconcile_enabled: ` + strconv.FormatBool(enabled) + `
targets:
  - name: billing
    urls: ["https://am-billing.example:9093"]
    keep:
      provider_id: prov-shared
targets_file: ` + extra
		cfg := loadConfig(t, "--config", writeConfig(t, doc))
		applyDefaults(cfg)
		return cfg
	}

	err := build(true).Validate()
	if err == nil {
		t.Fatal("shared provider across the targets list and targets_file must be rejected")
	}
	if !strings.Contains(err.Error(), `targets "billing" and "ops" share keep.provider_id`) {
		t.Fatalf("error %q does not name the duplicate pair", err.Error())
	}
	if n := strings.Count(err.Error(), "share keep.provider_id"); n != 1 {
		t.Errorf("error reports the pair %d times, want exactly 1:\n%v", n, err)
	}

	if err := build(false).Validate(); err != nil {
		t.Fatalf("reconciliation off must accept the shared provider: %v", err)
	}
}
