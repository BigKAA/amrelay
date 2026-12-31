// Tests for the configuration model and the loading chain
// (defaults <- YAML file <- environment variables <- command-line flags).
package config

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"gopkg.in/yaml.v3"
)

// writeFile creates a file with the given content in dir and returns its path.
func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

// writeConfig writes a config.yaml into a fresh temp directory and returns its path.
func writeConfig(t *testing.T, content string) string {
	t.Helper()
	return writeFile(t, t.TempDir(), "config.yaml", content)
}

// loadConfig loads a configuration from args and fails the test on error.
func loadConfig(t *testing.T, args ...string) *Config {
	t.Helper()
	cfg, err := Load(args)
	if err != nil {
		t.Fatalf("Load(%v) returned error: %v", args, err)
	}
	return cfg
}

// loadConfigErr loads a configuration and requires an error; returns its message.
func loadConfigErr(t *testing.T, args ...string) string {
	t.Helper()
	cfg, err := Load(args)
	if err == nil {
		t.Fatalf("Load(%v) expected an error, got config %+v", args, cfg)
	}
	return err.Error()
}

func TestDurationUnmarshalAndMarshal(t *testing.T) {
	var doc struct {
		D Duration `yaml:"d"`
	}
	if err := yaml.Unmarshal([]byte("d: 1m30s\n"), &doc); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if doc.D.Duration != 90*time.Second {
		t.Fatalf("got %v, want 1m30s", doc.D.Duration)
	}
	out, err := yaml.Marshal(&doc)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(out), "d: 1m30s") {
		t.Fatalf("marshal round-trip lost the duration string, got:\n%s", out)
	}
}

func TestDurationUnmarshalInvalid(t *testing.T) {
	var doc struct {
		D Duration `yaml:"d"`
	}
	err := yaml.Unmarshal([]byte("d: soon\n"), &doc)
	if err == nil {
		t.Fatal("expected an error for an invalid duration string")
	}
}

func TestDurationAsFlagValue(t *testing.T) {
	var d Duration
	if err := d.Set("45s"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if d.Duration != 45*time.Second {
		t.Fatalf("got %v, want 45s", d.Duration)
	}
	if d.String() != "45s" {
		t.Fatalf("String() = %q, want 45s", d.String())
	}
	if err := d.Set("tomorrow"); err == nil {
		t.Fatal("expected an error for an invalid duration string")
	}
}

func TestLoadDefaults(t *testing.T) {
	path := writeConfig(t, "")
	cfg := loadConfig(t, "--config", path)

	if cfg.PollInterval.Duration != 30*time.Second {
		t.Errorf("poll_interval = %v, want 30s", cfg.PollInterval.Duration)
	}
	if cfg.ResolveAfter != 2 {
		t.Errorf("resolve_after = %d, want 2", cfg.ResolveAfter)
	}
	if cfg.RefreshInterval.Duration != 0 {
		t.Errorf("refresh_interval = %v, want 0 (off)", cfg.RefreshInterval.Duration)
	}
	if cfg.QueueSize != 10000 {
		t.Errorf("queue_size = %d, want 10000", cfg.QueueSize)
	}
	if cfg.ShutdownTimeout.Duration != 15*time.Second {
		t.Errorf("shutdown_timeout = %v, want 15s", cfg.ShutdownTimeout.Duration)
	}
	if cfg.Log.Level != "info" {
		t.Errorf("log.level = %q, want info", cfg.Log.Level)
	}
	if cfg.Log.Format != "json" {
		t.Errorf("log.format = %q, want json", cfg.Log.Format)
	}
	if cfg.Keep.ReconcileEnabled == nil || !*cfg.Keep.ReconcileEnabled {
		t.Errorf("keep.reconcile_enabled = %v, want true", cfg.Keep.ReconcileEnabled)
	}
	if cfg.Keep.ReconcileInterval.Duration != 10*time.Minute {
		t.Errorf("keep.reconcile_interval = %v, want 10m", cfg.Keep.ReconcileInterval.Duration)
	}
	if cfg.Coordination.Type != "none" {
		t.Errorf("coordination.type = %q, want none", cfg.Coordination.Type)
	}
	if cfg.Coordination.LeaseDuration.Duration != 30*time.Second {
		t.Errorf("coordination.lease_duration = %v, want 30s", cfg.Coordination.LeaseDuration.Duration)
	}
	host, _ := os.Hostname()
	if cfg.Coordination.Identity != host {
		t.Errorf("coordination.identity = %q, want the OS hostname %q", cfg.Coordination.Identity, host)
	}
	if cfg.Coordination.Identity == "" {
		t.Error("coordination.identity is empty, want the hostname default")
	}
	if cfg.API.Listen != ":8080" {
		t.Errorf("api.listen = %q, want :8080", cfg.API.Listen)
	}
	if cfg.API.Auth.Type != "none" {
		t.Errorf("api.auth.type = %q, want none", cfg.API.Auth.Type)
	}
	if cfg.Telemetry.Listen != ":8081" {
		t.Errorf("telemetry.listen = %q, want :8081", cfg.Telemetry.Listen)
	}
	if cfg.Telemetry.UIEnabled == nil || !*cfg.Telemetry.UIEnabled {
		t.Errorf("telemetry.ui_enabled = %v, want true", cfg.Telemetry.UIEnabled)
	}
	if cfg.Telemetry.RefreshInterval.Duration != 5*time.Second {
		t.Errorf("telemetry.refresh_interval = %v, want 5s", cfg.Telemetry.RefreshInterval.Duration)
	}
	if len(cfg.Targets) != 0 {
		t.Errorf("targets = %v, want empty", cfg.Targets)
	}
}

// richYAMLDoc builds a representative YAML document covering nested sections
// and lists. Secret *_file paths point at real files created in dir.
func richYAMLDoc(t *testing.T, dir string) (string, string, string, string, string) {
	t.Helper()
	keepKey := writeFile(t, dir, "keep-key", "file-keep-key\n")
	bobPassword := writeFile(t, dir, "bob-password", "file-bob-password\n")
	targetPassword := writeFile(t, dir, "target-password", "file-target-password\n")
	targetToken := writeFile(t, dir, "target-token", "file-target-token\n")

	doc := `
mode: fork
keep:
  url: https://keep.example.com
  api_key: inline-key
  api_key_file: ` + keepKey + `
  ca_file: /etc/amrelay/ca-keep.pem
  insecure_skip_verify: true
  server_name: keep.internal
  reconcile_enabled: false
  reconcile_interval: 3m
log:
  level: debug
  format: text
poll_interval: 45s
resolve_after: 4
refresh_interval: 2m
queue_size: 512
shutdown_timeout: 9s
labels:
  environment: production
coordination:
  type: static
  identity: relay-1
  lease_duration: 20s
  namespace: amrelay
  shard_index: 1
  shard_count: 4
api:
  listen: ":9080"
  tls:
    cert_file: /etc/amrelay/api.crt
    key_file: /etc/amrelay/api.key
    client_ca_file: /etc/amrelay/client-ca.pem
  auth:
    type: basic
    users:
      - username: alice
        password: wonderland
      - username: bob
        password_file: ` + bobPassword + `
telemetry:
  listen: ":9081"
  ui_enabled: false
  refresh_interval: 2s
  tls:
    cert_file: /etc/amrelay/tel.crt
    key_file: /etc/amrelay/tel.key
targets:
  - name: billing
    url: https://am-billing-1.example:9093
    urls:
      - https://am-billing-2.example:9093
    username: amrelay
    password: pw
    password_file: ` + targetPassword + `
    bearer_token: bt
    bearer_token_file: ` + targetToken + `
    headers:
      X-Tenant: billing
    ca_file: /etc/amrelay/ca-am.pem
    insecure_skip_verify: true
    server_name: am.internal
    timeout: 3s
    poll_interval: 15s
    filter: team="billing"
    labels:
      system: billing
    label_conflict: keep
    keep:
      provider_id: provider-1
      provider_name: Billing
targets_file: TARGETS_PATH
`
	return doc, keepKey, bobPassword, targetPassword, targetToken
}

func TestLoadYAMLFile(t *testing.T) {
	dir := t.TempDir()
	targetsPath := writeFile(t, dir, "targets.yaml", `
targets:
  - name: extra
    urls: ["https://am-extra.example:9093"]
`)
	doc, keepKey, bobPassword, targetPassword, targetToken := richYAMLDoc(t, dir)
	doc = strings.Replace(doc, "TARGETS_PATH", targetsPath, 1)
	path := writeFile(t, dir, "config.yaml", doc)

	cfg := loadConfig(t, "--config", path)

	if cfg.Mode != "fork" {
		t.Errorf("mode = %q, want fork", cfg.Mode)
	}
	if cfg.Keep.URL != "https://keep.example.com" {
		t.Errorf("keep.url = %q", cfg.Keep.URL)
	}
	if cfg.Keep.APIKey != "file-keep-key" {
		t.Errorf("keep.api_key = %q, want file-keep-key (file wins over inline)", cfg.Keep.APIKey)
	}
	if cfg.Keep.APIKeyFile != keepKey {
		t.Errorf("keep.api_key_file = %q, want %q", cfg.Keep.APIKeyFile, keepKey)
	}
	if cfg.Keep.CAFile != "/etc/amrelay/ca-keep.pem" {
		t.Errorf("keep.ca_file = %q", cfg.Keep.CAFile)
	}
	if !cfg.Keep.InsecureSkipVerify {
		t.Error("keep.insecure_skip_verify = false, want true")
	}
	if cfg.Keep.ServerName != "keep.internal" {
		t.Errorf("keep.server_name = %q", cfg.Keep.ServerName)
	}
	if cfg.Keep.ReconcileEnabled == nil || *cfg.Keep.ReconcileEnabled {
		t.Errorf("keep.reconcile_enabled = %v, want false", cfg.Keep.ReconcileEnabled)
	}
	if cfg.Keep.ReconcileInterval.Duration != 3*time.Minute {
		t.Errorf("keep.reconcile_interval = %v, want 3m", cfg.Keep.ReconcileInterval.Duration)
	}
	if cfg.Log.Level != "debug" || cfg.Log.Format != "text" {
		t.Errorf("log = %+v, want level debug format text", cfg.Log)
	}
	if cfg.PollInterval.Duration != 45*time.Second {
		t.Errorf("poll_interval = %v, want 45s", cfg.PollInterval.Duration)
	}
	if cfg.ResolveAfter != 4 {
		t.Errorf("resolve_after = %d, want 4", cfg.ResolveAfter)
	}
	if cfg.RefreshInterval.Duration != 2*time.Minute {
		t.Errorf("refresh_interval = %v, want 2m", cfg.RefreshInterval.Duration)
	}
	if cfg.QueueSize != 512 {
		t.Errorf("queue_size = %d, want 512", cfg.QueueSize)
	}
	if cfg.ShutdownTimeout.Duration != 9*time.Second {
		t.Errorf("shutdown_timeout = %v, want 9s", cfg.ShutdownTimeout.Duration)
	}
	if cfg.Labels["environment"] != "production" {
		t.Errorf("labels = %v, want environment=production", cfg.Labels)
	}
	if cfg.Coordination.Type != "static" || cfg.Coordination.Namespace != "amrelay" ||
		cfg.Coordination.ShardIndex != 1 || cfg.Coordination.ShardCount != 4 {
		t.Errorf("coordination = %+v", cfg.Coordination)
	}
	if cfg.Coordination.Identity != "relay-1" {
		t.Errorf("coordination.identity = %q, want relay-1", cfg.Coordination.Identity)
	}
	if cfg.Coordination.LeaseDuration.Duration != 20*time.Second {
		t.Errorf("coordination.lease_duration = %v, want 20s", cfg.Coordination.LeaseDuration.Duration)
	}
	if cfg.API.Listen != ":9080" {
		t.Errorf("api.listen = %q, want :9080", cfg.API.Listen)
	}
	if cfg.API.TLS.CertFile != "/etc/amrelay/api.crt" || cfg.API.TLS.KeyFile != "/etc/amrelay/api.key" ||
		cfg.API.TLS.ClientCAFile != "/etc/amrelay/client-ca.pem" {
		t.Errorf("api.tls = %+v", cfg.API.TLS)
	}
	if cfg.API.Auth.Type != "basic" {
		t.Errorf("api.auth.type = %q, want basic", cfg.API.Auth.Type)
	}
	if len(cfg.API.Auth.Users) != 2 {
		t.Fatalf("api.auth.users = %d entries, want 2", len(cfg.API.Auth.Users))
	}
	if cfg.API.Auth.Users[0].Username != "alice" || cfg.API.Auth.Users[0].Password != "wonderland" {
		t.Errorf("user[0] = %+v", cfg.API.Auth.Users[0])
	}
	if cfg.API.Auth.Users[1].Username != "bob" || cfg.API.Auth.Users[1].PasswordFile != bobPassword {
		t.Errorf("user[1] = %+v, want bob with password_file %q", cfg.API.Auth.Users[1], bobPassword)
	}
	if cfg.API.Auth.Users[1].Password != "file-bob-password" {
		t.Errorf("user[1].password = %q, want file-bob-password", cfg.API.Auth.Users[1].Password)
	}
	if cfg.Telemetry.Listen != ":9081" {
		t.Errorf("telemetry.listen = %q, want :9081", cfg.Telemetry.Listen)
	}
	if cfg.Telemetry.UIEnabled == nil || *cfg.Telemetry.UIEnabled {
		t.Errorf("telemetry.ui_enabled = %v, want false", cfg.Telemetry.UIEnabled)
	}
	if cfg.Telemetry.RefreshInterval.Duration != 2*time.Second {
		t.Errorf("telemetry.refresh_interval = %v, want 2s", cfg.Telemetry.RefreshInterval.Duration)
	}
	if cfg.Telemetry.TLS.CertFile != "/etc/amrelay/tel.crt" || cfg.Telemetry.TLS.KeyFile != "/etc/amrelay/tel.key" {
		t.Errorf("telemetry.tls = %+v", cfg.Telemetry.TLS)
	}
	if cfg.TargetsFile != targetsPath {
		t.Errorf("targets_file = %q, want %q", cfg.TargetsFile, targetsPath)
	}
	if len(cfg.Targets) != 2 {
		t.Fatalf("targets = %d entries, want 2 (inline billing + extra from targets_file)", len(cfg.Targets))
	}
	billing := cfg.Targets[0]
	if billing.Name != "billing" {
		t.Fatalf("target[0].name = %q, want billing", billing.Name)
	}
	// url is prepended into urls and cleared.
	wantURLs := []string{"https://am-billing-1.example:9093", "https://am-billing-2.example:9093"}
	if strings.Join(billing.URLs, ",") != strings.Join(wantURLs, ",") {
		t.Errorf("billing.urls = %v, want %v", billing.URLs, wantURLs)
	}
	if billing.URL != "" {
		t.Errorf("billing.url = %q, want cleared after normalization", billing.URL)
	}
	if billing.Username != "amrelay" || billing.Password != "file-target-password" {
		t.Errorf("billing credentials = %q / %q, want amrelay / file-target-password (file wins)", billing.Username, billing.Password)
	}
	if billing.PasswordFile != targetPassword {
		t.Errorf("billing.password_file = %q, want %q", billing.PasswordFile, targetPassword)
	}
	if billing.BearerToken != "file-target-token" || billing.BearerTokenFile != targetToken {
		t.Errorf("billing bearer = %q / %q, want file-target-token from %q", billing.BearerToken, billing.BearerTokenFile, targetToken)
	}
	if billing.Headers["X-Tenant"] != "billing" {
		t.Errorf("billing.headers = %v", billing.Headers)
	}
	if billing.CAFile != "/etc/amrelay/ca-am.pem" || !billing.InsecureSkipVerify || billing.ServerName != "am.internal" {
		t.Errorf("billing tls = %+v", billing)
	}
	if billing.Timeout.Duration != 3*time.Second {
		t.Errorf("billing.timeout = %v, want 3s", billing.Timeout.Duration)
	}
	if billing.PollInterval.Duration != 15*time.Second {
		t.Errorf("billing.poll_interval = %v, want 15s", billing.PollInterval.Duration)
	}
	if billing.Filter != `team="billing"` {
		t.Errorf("billing.filter = %q", billing.Filter)
	}
	if billing.Labels["system"] != "billing" {
		t.Errorf("billing.labels = %v", billing.Labels)
	}
	if billing.LabelConflict != "keep" {
		t.Errorf("billing.label_conflict = %q, want keep", billing.LabelConflict)
	}
	if billing.Keep.ProviderID != "provider-1" || billing.Keep.ProviderName != "Billing" {
		t.Errorf("billing.keep = %+v", billing.Keep)
	}
	if cfg.Targets[1].Name != "extra" {
		t.Errorf("target[1].name = %q, want extra (from targets_file)", cfg.Targets[1].Name)
	}
}

func TestLoadYAMLRejectsUnknownKeys(t *testing.T) {
	path := writeConfig(t, "bogus_key: 1\n")
	msg := loadConfigErr(t, "--config", path)
	if !strings.Contains(msg, "bogus_key") {
		t.Fatalf("error %q does not mention the unknown key", msg)
	}
}

func TestLoadMissingConfigFile(t *testing.T) {
	msg := loadConfigErr(t, "--config", "/nonexistent/amrelay/config.yaml")
	if !strings.Contains(msg, "config") {
		t.Fatalf("error %q does not mention the config file", msg)
	}
}

func TestConfigPathPrecedence(t *testing.T) {
	dir := t.TempDir()
	flagPath := writeFile(t, dir, "flag.yaml", "mode: fork\n")
	envPath := writeFile(t, dir, "env.yaml", "mode: classic\n")
	writeFile(t, dir, "config.yaml", "mode: classic\nresolve_after: 7\n")

	t.Run("flag wins over env", func(t *testing.T) {
		t.Setenv("AMRELAY_CONFIG", envPath)
		cfg := loadConfig(t, "--config", flagPath)
		if cfg.Mode != "fork" {
			t.Fatalf("mode = %q, want fork (from --config)", cfg.Mode)
		}
	})

	t.Run("env wins over default", func(t *testing.T) {
		t.Setenv("AMRELAY_CONFIG", envPath)
		cfg := loadConfig(t)
		if cfg.Mode != "classic" {
			t.Fatalf("mode = %q, want classic (from AMRELAY_CONFIG)", cfg.Mode)
		}
	})

	t.Run("default is config.yaml in the working directory", func(t *testing.T) {
		t.Chdir(dir)
		cfg := loadConfig(t)
		if cfg.ResolveAfter != 7 {
			t.Fatalf("resolve_after = %d, want 7 (from ./config.yaml)", cfg.ResolveAfter)
		}
	})
}

func TestEnvVars(t *testing.T) {
	empty := writeConfig(t, "")
	base := []string{"--config", empty}

	dir := t.TempDir()
	keyFile := writeFile(t, dir, "keep-key", "file-keep-key\n")
	targetsList := writeFile(t, dir, "targets.yaml", "targets:\n  - name: from-env\n    urls: [\"https://env.example:9093\"]\n")

	cases := []struct {
		name  string
		env   string
		set   string
		check func(t *testing.T, c *Config)
	}{
		{"mode", "AMRELAY_MODE", "fork", func(t *testing.T, c *Config) {
			if c.Mode != "fork" {
				t.Errorf("mode = %q, want fork", c.Mode)
			}
		}},
		{"keep_url", "AMRELAY_KEEP_URL", "https://keep.example.com", func(t *testing.T, c *Config) {
			if c.Keep.URL != "https://keep.example.com" {
				t.Errorf("keep.url = %q", c.Keep.URL)
			}
		}},
		{"keep_api_key", "AMRELAY_KEEP_API_KEY", "key-from-env", func(t *testing.T, c *Config) {
			if c.Keep.APIKey != "key-from-env" {
				t.Errorf("keep.api_key = %q", c.Keep.APIKey)
			}
		}},
		{"keep_api_key_file", "AMRELAY_KEEP_API_KEY_FILE", keyFile, func(t *testing.T, c *Config) {
			if c.Keep.APIKeyFile != keyFile {
				t.Errorf("keep.api_key_file = %q, want %q", c.Keep.APIKeyFile, keyFile)
			}
			if c.Keep.APIKey != "file-keep-key" {
				t.Errorf("keep.api_key = %q, want file-keep-key", c.Keep.APIKey)
			}
		}},
		{"keep_ca_file", "AMRELAY_KEEP_CA_FILE", "/etc/amrelay/ca.pem", func(t *testing.T, c *Config) {
			if c.Keep.CAFile != "/etc/amrelay/ca.pem" {
				t.Errorf("keep.ca_file = %q", c.Keep.CAFile)
			}
		}},
		{"keep_insecure_skip_verify", "AMRELAY_KEEP_INSECURE_SKIP_VERIFY", "true", func(t *testing.T, c *Config) {
			if !c.Keep.InsecureSkipVerify {
				t.Error("keep.insecure_skip_verify = false, want true")
			}
		}},
		{"keep_server_name", "AMRELAY_KEEP_SERVER_NAME", "keep.internal", func(t *testing.T, c *Config) {
			if c.Keep.ServerName != "keep.internal" {
				t.Errorf("keep.server_name = %q", c.Keep.ServerName)
			}
		}},
		{"keep_reconcile_enabled", "AMRELAY_KEEP_RECONCILE_ENABLED", "false", func(t *testing.T, c *Config) {
			if c.Keep.ReconcileEnabled == nil || *c.Keep.ReconcileEnabled {
				t.Errorf("keep.reconcile_enabled = %v, want false", c.Keep.ReconcileEnabled)
			}
		}},
		{"keep_reconcile_interval", "AMRELAY_KEEP_RECONCILE_INTERVAL", "5m", func(t *testing.T, c *Config) {
			if c.Keep.ReconcileInterval.Duration != 5*time.Minute {
				t.Errorf("keep.reconcile_interval = %v, want 5m", c.Keep.ReconcileInterval.Duration)
			}
		}},
		{"log_level", "AMRELAY_LOG_LEVEL", "debug", func(t *testing.T, c *Config) {
			if c.Log.Level != "debug" {
				t.Errorf("log.level = %q, want debug", c.Log.Level)
			}
		}},
		{"log_format", "AMRELAY_LOG_FORMAT", "text", func(t *testing.T, c *Config) {
			if c.Log.Format != "text" {
				t.Errorf("log.format = %q, want text", c.Log.Format)
			}
		}},
		{"poll_interval", "AMRELAY_POLL_INTERVAL", "10s", func(t *testing.T, c *Config) {
			if c.PollInterval.Duration != 10*time.Second {
				t.Errorf("poll_interval = %v, want 10s", c.PollInterval.Duration)
			}
		}},
		{"resolve_after", "AMRELAY_RESOLVE_AFTER", "5", func(t *testing.T, c *Config) {
			if c.ResolveAfter != 5 {
				t.Errorf("resolve_after = %d, want 5", c.ResolveAfter)
			}
		}},
		{"refresh_interval", "AMRELAY_REFRESH_INTERVAL", "1m", func(t *testing.T, c *Config) {
			if c.RefreshInterval.Duration != time.Minute {
				t.Errorf("refresh_interval = %v, want 1m", c.RefreshInterval.Duration)
			}
		}},
		{"queue_size", "AMRELAY_QUEUE_SIZE", "42", func(t *testing.T, c *Config) {
			if c.QueueSize != 42 {
				t.Errorf("queue_size = %d, want 42", c.QueueSize)
			}
		}},
		{"shutdown_timeout", "AMRELAY_SHUTDOWN_TIMEOUT", "7s", func(t *testing.T, c *Config) {
			if c.ShutdownTimeout.Duration != 7*time.Second {
				t.Errorf("shutdown_timeout = %v, want 7s", c.ShutdownTimeout.Duration)
			}
		}},
		{"coordination_type", "AMRELAY_COORDINATION_TYPE", "static", func(t *testing.T, c *Config) {
			if c.Coordination.Type != "static" {
				t.Errorf("coordination.type = %q, want static", c.Coordination.Type)
			}
		}},
		{"coordination_identity", "AMRELAY_COORDINATION_IDENTITY", "replica-b", func(t *testing.T, c *Config) {
			if c.Coordination.Identity != "replica-b" {
				t.Errorf("coordination.identity = %q, want replica-b", c.Coordination.Identity)
			}
		}},
		{"coordination_lease_duration", "AMRELAY_COORDINATION_LEASE_DURATION", "45s", func(t *testing.T, c *Config) {
			if c.Coordination.LeaseDuration.Duration != 45*time.Second {
				t.Errorf("coordination.lease_duration = %v, want 45s", c.Coordination.LeaseDuration.Duration)
			}
		}},
		{"coordination_namespace", "AMRELAY_COORDINATION_NAMESPACE", "ns1", func(t *testing.T, c *Config) {
			if c.Coordination.Namespace != "ns1" {
				t.Errorf("coordination.namespace = %q", c.Coordination.Namespace)
			}
		}},
		{"coordination_shard_index", "AMRELAY_COORDINATION_SHARD_INDEX", "2", func(t *testing.T, c *Config) {
			if c.Coordination.ShardIndex != 2 {
				t.Errorf("coordination.shard_index = %d, want 2", c.Coordination.ShardIndex)
			}
		}},
		{"coordination_shard_count", "AMRELAY_COORDINATION_SHARD_COUNT", "4", func(t *testing.T, c *Config) {
			if c.Coordination.ShardCount != 4 {
				t.Errorf("coordination.shard_count = %d, want 4", c.Coordination.ShardCount)
			}
		}},
		{"api_listen", "AMRELAY_API_LISTEN", ":9000", func(t *testing.T, c *Config) {
			if c.API.Listen != ":9000" {
				t.Errorf("api.listen = %q, want :9000", c.API.Listen)
			}
		}},
		{"api_auth_type", "AMRELAY_API_AUTH_TYPE", "bearer", func(t *testing.T, c *Config) {
			if c.API.Auth.Type != "bearer" {
				t.Errorf("api.auth.type = %q, want bearer", c.API.Auth.Type)
			}
		}},
		{"telemetry_listen", "AMRELAY_TELEMETRY_LISTEN", ":9001", func(t *testing.T, c *Config) {
			if c.Telemetry.Listen != ":9001" {
				t.Errorf("telemetry.listen = %q, want :9001", c.Telemetry.Listen)
			}
		}},
		{"telemetry_ui_enabled", "AMRELAY_TELEMETRY_UI_ENABLED", "false", func(t *testing.T, c *Config) {
			if c.Telemetry.UIEnabled == nil || *c.Telemetry.UIEnabled {
				t.Errorf("telemetry.ui_enabled = %v, want false", c.Telemetry.UIEnabled)
			}
		}},
		{"telemetry_refresh_interval", "AMRELAY_TELEMETRY_REFRESH_INTERVAL", "2s", func(t *testing.T, c *Config) {
			if c.Telemetry.RefreshInterval.Duration != 2*time.Second {
				t.Errorf("telemetry.refresh_interval = %v, want 2s", c.Telemetry.RefreshInterval.Duration)
			}
		}},
		{"targets_file", "AMRELAY_TARGETS_FILE", targetsList, func(t *testing.T, c *Config) {
			if c.TargetsFile != targetsList {
				t.Errorf("targets_file = %q, want %q", c.TargetsFile, targetsList)
			}
			if len(c.Targets) != 1 || c.Targets[0].Name != "from-env" {
				t.Errorf("targets = %+v, want one target named from-env", c.Targets)
			}
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.env, tc.set)
			cfg := loadConfig(t, base...)
			tc.check(t, cfg)
		})
	}
}

func TestEnvInvalidValues(t *testing.T) {
	empty := writeConfig(t, "")

	cases := []struct {
		name string
		env  string
		set  string
	}{
		{"bad duration", "AMRELAY_POLL_INTERVAL", "soon"},
		{"bad int", "AMRELAY_RESOLVE_AFTER", "many"},
		{"bad bool", "AMRELAY_KEEP_INSECURE_SKIP_VERIFY", "maybe"},
		{"bad queue size", "AMRELAY_QUEUE_SIZE", "lots"},
		{"bad shard index", "AMRELAY_COORDINATION_SHARD_INDEX", "one"},
		{"bad ui enabled", "AMRELAY_TELEMETRY_UI_ENABLED", "perhaps"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.env, tc.set)
			msg := loadConfigErr(t, "--config", empty)
			if !strings.Contains(msg, tc.env) {
				t.Fatalf("error %q does not mention %s", msg, tc.env)
			}
		})
	}
}

func TestFlags(t *testing.T) {
	empty := writeConfig(t, "")
	base := []string{"--config", empty}

	dir := t.TempDir()
	keyFile := writeFile(t, dir, "keep-key", "file-keep-key\n")
	targetsList := writeFile(t, dir, "targets.yaml", "targets:\n  - name: from-flag\n    urls: [\"https://flag.example:9093\"]\n")

	cases := []struct {
		name  string
		args  []string
		check func(t *testing.T, c *Config)
	}{
		{"mode", []string{"--mode", "fork"}, func(t *testing.T, c *Config) {
			if c.Mode != "fork" {
				t.Errorf("mode = %q, want fork", c.Mode)
			}
		}},
		{"keep-url", []string{"--keep-url", "https://keep.example.com"}, func(t *testing.T, c *Config) {
			if c.Keep.URL != "https://keep.example.com" {
				t.Errorf("keep.url = %q", c.Keep.URL)
			}
		}},
		{"keep-api-key", []string{"--keep-api-key", "key-from-flag"}, func(t *testing.T, c *Config) {
			if c.Keep.APIKey != "key-from-flag" {
				t.Errorf("keep.api_key = %q", c.Keep.APIKey)
			}
		}},
		{"keep-api-key-file", []string{"--keep-api-key-file", keyFile}, func(t *testing.T, c *Config) {
			if c.Keep.APIKeyFile != keyFile {
				t.Errorf("keep.api_key_file = %q, want %q", c.Keep.APIKeyFile, keyFile)
			}
			if c.Keep.APIKey != "file-keep-key" {
				t.Errorf("keep.api_key = %q, want file-keep-key", c.Keep.APIKey)
			}
		}},
		{"keep-ca-file", []string{"--keep-ca-file", "/etc/amrelay/ca.pem"}, func(t *testing.T, c *Config) {
			if c.Keep.CAFile != "/etc/amrelay/ca.pem" {
				t.Errorf("keep.ca_file = %q", c.Keep.CAFile)
			}
		}},
		{"log-level", []string{"--log-level", "debug"}, func(t *testing.T, c *Config) {
			if c.Log.Level != "debug" {
				t.Errorf("log.level = %q, want debug", c.Log.Level)
			}
		}},
		{"log-format", []string{"--log-format", "text"}, func(t *testing.T, c *Config) {
			if c.Log.Format != "text" {
				t.Errorf("log.format = %q, want text", c.Log.Format)
			}
		}},
		{"poll-interval", []string{"--poll-interval", "12s"}, func(t *testing.T, c *Config) {
			if c.PollInterval.Duration != 12*time.Second {
				t.Errorf("poll_interval = %v, want 12s", c.PollInterval.Duration)
			}
		}},
		{"resolve-after", []string{"--resolve-after", "3"}, func(t *testing.T, c *Config) {
			if c.ResolveAfter != 3 {
				t.Errorf("resolve_after = %d, want 3", c.ResolveAfter)
			}
		}},
		{"refresh-interval", []string{"--refresh-interval", "2m"}, func(t *testing.T, c *Config) {
			if c.RefreshInterval.Duration != 2*time.Minute {
				t.Errorf("refresh_interval = %v, want 2m", c.RefreshInterval.Duration)
			}
		}},
		{"queue-size", []string{"--queue-size", "11"}, func(t *testing.T, c *Config) {
			if c.QueueSize != 11 {
				t.Errorf("queue_size = %d, want 11", c.QueueSize)
			}
		}},
		{"shutdown-timeout", []string{"--shutdown-timeout", "9s"}, func(t *testing.T, c *Config) {
			if c.ShutdownTimeout.Duration != 9*time.Second {
				t.Errorf("shutdown_timeout = %v, want 9s", c.ShutdownTimeout.Duration)
			}
		}},
		{"coordination-type", []string{"--coordination-type", "static"}, func(t *testing.T, c *Config) {
			if c.Coordination.Type != "static" {
				t.Errorf("coordination.type = %q, want static", c.Coordination.Type)
			}
		}},
		{"api-listen", []string{"--api-listen", ":9080"}, func(t *testing.T, c *Config) {
			if c.API.Listen != ":9080" {
				t.Errorf("api.listen = %q, want :9080", c.API.Listen)
			}
		}},
		{"telemetry-listen", []string{"--telemetry-listen", ":9081"}, func(t *testing.T, c *Config) {
			if c.Telemetry.Listen != ":9081" {
				t.Errorf("telemetry.listen = %q, want :9081", c.Telemetry.Listen)
			}
		}},
		{"telemetry-ui-enabled", []string{"--telemetry-ui-enabled"}, func(t *testing.T, c *Config) {
			if c.Telemetry.UIEnabled == nil || !*c.Telemetry.UIEnabled {
				t.Errorf("telemetry.ui_enabled = %v, want true", c.Telemetry.UIEnabled)
			}
		}},
		{"targets-file", []string{"--targets-file", targetsList}, func(t *testing.T, c *Config) {
			if c.TargetsFile != targetsList {
				t.Errorf("targets_file = %q, want %q", c.TargetsFile, targetsList)
			}
			if len(c.Targets) != 1 || c.Targets[0].Name != "from-flag" {
				t.Errorf("targets = %+v, want one target named from-flag", c.Targets)
			}
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := loadConfig(t, append(base, tc.args...)...)
			tc.check(t, cfg)
		})
	}
}

func TestFlagPrecedence(t *testing.T) {
	dir := t.TempDir()
	path := writeFile(t, dir, "config.yaml", `
poll_interval: 40s
queue_size: 8
log:
  level: debug
telemetry:
  ui_enabled: false
`)

	t.Run("flag beats env and yaml", func(t *testing.T) {
		t.Setenv("AMRELAY_POLL_INTERVAL", "50s")
		cfg := loadConfig(t, "--config", path, "--poll-interval", "60s")
		if cfg.PollInterval.Duration != 60*time.Second {
			t.Fatalf("poll_interval = %v, want 60s (flag wins)", cfg.PollInterval.Duration)
		}
	})

	t.Run("env beats yaml", func(t *testing.T) {
		t.Setenv("AMRELAY_POLL_INTERVAL", "50s")
		cfg := loadConfig(t, "--config", path)
		if cfg.PollInterval.Duration != 50*time.Second {
			t.Fatalf("poll_interval = %v, want 50s (env wins)", cfg.PollInterval.Duration)
		}
	})

	t.Run("yaml beats default", func(t *testing.T) {
		cfg := loadConfig(t, "--config", path)
		if cfg.PollInterval.Duration != 40*time.Second {
			t.Fatalf("poll_interval = %v, want 40s (yaml wins)", cfg.PollInterval.Duration)
		}
	})

	t.Run("flag over yaml scalar", func(t *testing.T) {
		cfg := loadConfig(t, "--config", path, "--queue-size", "7")
		if cfg.QueueSize != 7 {
			t.Fatalf("queue_size = %d, want 7 (flag wins)", cfg.QueueSize)
		}
	})

	t.Run("bool flag over yaml false", func(t *testing.T) {
		cfg := loadConfig(t, "--config", path, "--telemetry-ui-enabled")
		if cfg.Telemetry.UIEnabled == nil || !*cfg.Telemetry.UIEnabled {
			t.Fatalf("ui_enabled = %v, want true (flag wins)", cfg.Telemetry.UIEnabled)
		}
	})

	t.Run("unset flags do not clobber yaml", func(t *testing.T) {
		cfg := loadConfig(t, "--config", path)
		if cfg.Log.Level != "debug" {
			t.Fatalf("log.level = %q, want debug kept from yaml", cfg.Log.Level)
		}
		if cfg.Telemetry.UIEnabled == nil || *cfg.Telemetry.UIEnabled {
			t.Fatalf("ui_enabled = %v, want false kept from yaml", cfg.Telemetry.UIEnabled)
		}
	})
}

func TestUnknownFlagIsRejected(t *testing.T) {
	empty := writeConfig(t, "")
	msg := loadConfigErr(t, "--config", empty, "--bogus", "1")
	if !strings.Contains(msg, "bogus") {
		t.Fatalf("error %q does not mention the unknown flag", msg)
	}
}

func TestTargetsFileMerge(t *testing.T) {
	dir := t.TempDir()
	mainPath := writeFile(t, dir, "config.yaml", `
targets:
  - name: inline-a
    urls: ["https://a.example:9093"]
`)
	t.Run("document with targets key", func(t *testing.T) {
		listPath := writeFile(t, dir, "targets-key.yaml", `
targets:
  - name: file-b
    urls: ["https://b.example:9093"]
`)
		cfg := loadConfig(t, "--config", mainPath, "--targets-file", listPath)
		if len(cfg.Targets) != 2 {
			t.Fatalf("targets = %d entries, want 2", len(cfg.Targets))
		}
		if cfg.Targets[0].Name != "inline-a" || cfg.Targets[1].Name != "file-b" {
			t.Fatalf("targets order = [%s, %s], want [inline-a, file-b]", cfg.Targets[0].Name, cfg.Targets[1].Name)
		}
	})

	t.Run("plain list", func(t *testing.T) {
		listPath := writeFile(t, dir, "targets-plain.yaml", `
- name: plain-c
  urls: ["https://c.example:9093"]
`)
		cfg := loadConfig(t, "--config", mainPath, "--targets-file", listPath)
		if len(cfg.Targets) != 2 {
			t.Fatalf("targets = %d entries, want 2", len(cfg.Targets))
		}
		if cfg.Targets[1].Name != "plain-c" {
			t.Fatalf("target[1].name = %q, want plain-c", cfg.Targets[1].Name)
		}
	})

	t.Run("missing targets file is an error", func(t *testing.T) {
		msg := loadConfigErr(t, "--config", mainPath, "--targets-file", "/nonexistent/targets.yaml")
		if !strings.Contains(msg, "targets") {
			t.Fatalf("error %q does not mention the targets file", msg)
		}
	})

	t.Run("invalid targets file is an error", func(t *testing.T) {
		listPath := writeFile(t, dir, "targets-bad.yaml", "bogus: true\n")
		msg := loadConfigErr(t, "--config", mainPath, "--targets-file", listPath)
		if msg == "" {
			t.Fatal("expected an error for an invalid targets file")
		}
	})
}

func TestSecretFileResolution(t *testing.T) {
	dir := t.TempDir()
	keyPath := writeFile(t, dir, "keep-key", "  file-keep-key  \n") // whitespace is trimmed
	tokenPath := writeFile(t, dir, "tokens", "token-one\n\ntoken-two\n")
	passwordPath := writeFile(t, dir, "bob-password", "file-bob-password")
	targetPasswordPath := writeFile(t, dir, "target-password", "file-target-password")
	targetTokenPath := writeFile(t, dir, "target-token", "file-target-token")

	path := writeFile(t, dir, "config.yaml", `
keep:
  url: https://keep.example.com
  api_key: inline-keep-key
  api_key_file: `+keyPath+`
api:
  auth:
    type: bearer
    tokens: ["inline-token"]
    tokens_file: `+tokenPath+`
    users:
      - username: bob
        password: inline-bob-password
        password_file: `+passwordPath+`
targets:
  - name: billing
    urls: ["https://am.example:9093"]
    password: inline-target-password
    password_file: `+targetPasswordPath+`
    bearer_token: inline-target-token
    bearer_token_file: `+targetTokenPath+`
`)

	cfg := loadConfig(t, "--config", path)

	if cfg.Keep.APIKey != "file-keep-key" {
		t.Errorf("keep.api_key = %q, want file-keep-key (file wins over inline)", cfg.Keep.APIKey)
	}
	if cfg.Keep.APIKeyFile != keyPath {
		t.Errorf("keep.api_key_file = %q, want %q", cfg.Keep.APIKeyFile, keyPath)
	}
	wantTokens := []string{"token-one", "token-two"}
	if strings.Join(cfg.API.Auth.Tokens, ",") != strings.Join(wantTokens, ",") {
		t.Errorf("auth.tokens = %v, want %v (file wins over inline, blank lines skipped)", cfg.API.Auth.Tokens, wantTokens)
	}
	if cfg.API.Auth.Users[0].Password != "file-bob-password" {
		t.Errorf("user bob password = %q, want file-bob-password", cfg.API.Auth.Users[0].Password)
	}
	if cfg.Targets[0].Password != "file-target-password" {
		t.Errorf("target password = %q, want file-target-password", cfg.Targets[0].Password)
	}
	if cfg.Targets[0].BearerToken != "file-target-token" {
		t.Errorf("target bearer_token = %q, want file-target-token", cfg.Targets[0].BearerToken)
	}
}

func TestSecretFileMissing(t *testing.T) {
	cases := []struct {
		name  string
		field string
		yaml  string
	}{
		{"keep api_key_file", "keep.api_key_file", `
keep:
  api_key_file: /nonexistent/keep-key
`},
		{"target password_file", "password_file", `
targets:
  - name: billing
    urls: ["https://am.example:9093"]
    password_file: /nonexistent/password
`},
		{"target bearer_token_file", "bearer_token_file", `
targets:
  - name: billing
    urls: ["https://am.example:9093"]
    bearer_token_file: /nonexistent/token
`},
		{"auth tokens_file", "api.auth.tokens_file", `
api:
  auth:
    tokens_file: /nonexistent/tokens
`},
		{"user password_file", "users[].password_file", `
api:
  auth:
    users:
      - username: bob
        password_file: /nonexistent/bob-password
`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeConfig(t, tc.yaml)
			msg := loadConfigErr(t, "--config", path)
			if !strings.Contains(msg, "/nonexistent") {
				t.Fatalf("error %q does not mention the missing file path", msg)
			}
		})
	}
}

func TestTargetURLIsPrependedIntoURLs(t *testing.T) {
	dir := t.TempDir()
	path := writeFile(t, dir, "config.yaml", `
targets:
  - name: only-url
    url: https://one.example:9093
  - name: url-and-urls
    url: https://first.example:9093
    urls: ["https://second.example:9093"]
`)
	cfg := loadConfig(t, "--config", path)

	if got := cfg.Targets[0].URLs; len(got) != 1 || got[0] != "https://one.example:9093" {
		t.Errorf("only-url.urls = %v, want [https://one.example:9093]", got)
	}
	if cfg.Targets[0].URL != "" {
		t.Errorf("only-url.url = %q, want cleared", cfg.Targets[0].URL)
	}
	if got := cfg.Targets[1].URLs; len(got) != 2 || got[0] != "https://first.example:9093" || got[1] != "https://second.example:9093" {
		t.Errorf("url-and-urls.urls = %v, want [first second]", got)
	}
}

func TestTargetDefaults(t *testing.T) {
	dir := t.TempDir()
	path := writeFile(t, dir, "config.yaml", `
poll_interval: 40s
targets:
  - name: bare
    urls: ["https://am.example:9093"]
`)
	cfg := loadConfig(t, "--config", path)
	target := cfg.Targets[0]
	if target.Timeout.Duration != 10*time.Second {
		t.Errorf("timeout = %v, want 10s", target.Timeout.Duration)
	}
	if target.PollInterval.Duration != 40*time.Second {
		t.Errorf("poll_interval = %v, want global 40s", target.PollInterval.Duration)
	}
	if target.LabelConflict != "override" {
		t.Errorf("label_conflict = %q, want override", target.LabelConflict)
	}
}

func TestFlagUsageShowsRealDefaults(t *testing.T) {
	fs, _ := newFlagSet()
	cases := map[string]string{
		"poll-interval":        "default 30s",
		"resolve-after":        "default 2",
		"queue-size":           "default 10000",
		"shutdown-timeout":     "default 15s",
		"refresh-interval":     "default 0",
		"log-level":            "default info",
		"log-format":           "default json",
		"coordination-type":    "default none",
		"api-listen":           "default :8080",
		"telemetry-listen":     "default :8081",
		"telemetry-ui-enabled": "default true",
		"keep-api-key-file":    "prefer api_key_file",
	}
	for name, want := range cases {
		f := fs.Lookup(name)
		if f == nil {
			t.Errorf("flag --%s is not registered", name)
			continue
		}
		if !strings.Contains(f.Usage, want) {
			t.Errorf("usage of --%s = %q, does not mention %q", name, f.Usage, want)
		}
	}
}

// TestTelemetryUIOn pins the accessor the serve wiring uses: unset keeps the
// default true, false switches the pages off.
func TestTelemetryUIOn(t *testing.T) {
	enabled := true
	disabled := false
	cases := []struct {
		name string
		tel  Telemetry
		want bool
	}{
		{"unset keeps the default true", Telemetry{}, true},
		{"true is kept", Telemetry{UIEnabled: &enabled}, true},
		{"false switches the pages off", Telemetry{UIEnabled: &disabled}, false},
	}
	for _, c := range cases {
		if got := c.tel.UIOn(); got != c.want {
			t.Errorf("%s: UIOn() = %v, want %v", c.name, got, c.want)
		}
	}
}

// The decode error sanitizer keeps document values out of the load error:
// the message reaches stderr before the redacting logger exists, and
// yaml.v3 quotes the offending scalar after its type tag, so a scalar
// where a list or mapping is expected would otherwise echo a misplaced
// secret.
func TestDecodeYAMLSanitizesError(t *testing.T) {
	t.Run("scalar where a list is expected", func(t *testing.T) {
		var dst struct {
			Tokens []string `yaml:"tokens"`
		}
		err := decodeYAML([]byte("tokens: tok3nAbC9\n"), &dst)
		if err == nil {
			t.Fatal("a scalar decoded into a list without an error")
		}
		msg := err.Error()
		if strings.Contains(msg, "tok3nAbC9") {
			t.Fatalf("decode error leaks the scalar value:\n%s", msg)
		}
		if !strings.Contains(msg, "!!str `<redacted>`") {
			t.Errorf("decode error carries no redacted marker:\n%s", msg)
		}
		if !strings.Contains(msg, "line 1") {
			t.Errorf("decode error lost the line information:\n%s", msg)
		}
	})

	t.Run("problem lines are capped and control-free", func(t *testing.T) {
		te := &yaml.TypeError{Errors: []string{
			"line 1: field " + strings.Repeat("a", 300) + " not found in type config.Config",
			"line 2: field bad\x07key not found in type config.Config",
		}}
		if got := sanitizeDecodeError(te); got != error(te) {
			t.Fatalf("sanitizeDecodeError returned another error: %v", got)
		}
		if runes := utf8.RuneCountInString(te.Errors[0]); runes > maxDecodeErrorRunes {
			t.Errorf("long problem line still %d runes, want at most %d", runes, maxDecodeErrorRunes)
		}
		if strings.ContainsFunc(te.Errors[1], isControlRune) {
			t.Errorf("problem line still carries a control character: %q", te.Errors[1])
		}
	})

	t.Run("parse errors pass through unchanged", func(t *testing.T) {
		plain := errors.New("yaml: line 1: did not find expected key")
		if got := sanitizeDecodeError(plain); got != plain {
			t.Errorf("sanitizeDecodeError rewrote a parse error: %v", got)
		}
	})
}
