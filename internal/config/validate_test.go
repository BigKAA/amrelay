// Tests for configuration validation (Validate) and secret redaction (Redacted).
package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

// validConfig returns a minimal configuration that passes validation,
// with defaults applied as Load would do.
func validConfig(t *testing.T) *Config {
	t.Helper()
	cfg := &Config{
		Mode: "classic",
		Keep: Keep{
			URL:    "https://keep.example.com",
			APIKey: "keep-key",
		},
		Targets: []Target{
			{
				Name: "billing",
				URLs: []string{"https://am-billing.example:9093"},
			},
		},
	}
	applyDefaults(cfg)
	return cfg
}

func TestValidateValidConfig(t *testing.T) {
	if err := validConfig(t).Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
}

func TestValidateProblems(t *testing.T) {
	dir := t.TempDir()
	certFile := writeFile(t, dir, "cert.pem", "cert\n")
	keyFile := writeFile(t, dir, "key.pem", "key\n")

	// mutate receives a valid config and breaks exactly one aspect of it.
	cases := []struct {
		name   string
		mutate func(c *Config)
		want   string // a fragment the reported problem must contain
	}{
		{"empty mode", func(c *Config) { c.Mode = "" }, "mode"},
		{"unknown mode", func(c *Config) { c.Mode = "mirror" }, "mode"},
		{"empty keep url", func(c *Config) { c.Keep.URL = "" }, "keep.url"},
		{"non http keep url", func(c *Config) { c.Keep.URL = "ftp://keep.example.com" }, "keep.url"},
		{"hostless keep url", func(c *Config) { c.Keep.URL = "https://" }, "keep.url"},
		{"keep url with embedded credentials", func(c *Config) {
			c.Keep.URL = "https://user:pass@keep.example.com"
		}, "keep.url: credentials in URL are not allowed, use the username/password or api_key fields"},
		{"target url with embedded credentials", func(c *Config) {
			c.Targets[0].URLs = []string{"https://user:pass@am.example:9093"}
		}, "credentials in URL are not allowed"},
		{"empty keep api key", func(c *Config) { c.Keep.APIKey = "" }, "keep.api_key"},
		{"bad log level", func(c *Config) { c.Log.Level = "loud" }, "log.level"},
		{"bad log format", func(c *Config) { c.Log.Format = "csv" }, "log.format"},
		{"zero poll interval", func(c *Config) { c.PollInterval = Duration{} }, "poll_interval"},
		{"negative poll interval", func(c *Config) { c.PollInterval = Duration{Duration: -time.Second} }, "poll_interval"},
		{"zero queue size", func(c *Config) { c.QueueSize = 0 }, "queue_size"},
		{"zero shutdown timeout", func(c *Config) { c.ShutdownTimeout = Duration{} }, "shutdown_timeout"},
		{"zero reconcile interval", func(c *Config) { c.Keep.ReconcileInterval = Duration{} }, "reconcile_interval"},
		{"negative reconcile interval", func(c *Config) { c.Keep.ReconcileInterval = Duration{Duration: -time.Minute} }, "reconcile_interval"},
		{"zero resolve after", func(c *Config) { c.ResolveAfter = 0 }, "resolve_after"},
		{"negative resolve after", func(c *Config) { c.ResolveAfter = -1 }, "resolve_after"},
		{"negative refresh interval", func(c *Config) { c.RefreshInterval = Duration{Duration: -time.Hour} }, "refresh_interval"},
		{"no targets", func(c *Config) { c.Targets = nil }, "targets"},
		{"empty target name", func(c *Config) { c.Targets[0].Name = "" }, "name"},
		{"uppercase target name", func(c *Config) { c.Targets[0].Name = "Billing" }, "name"},
		{"target name with dots", func(c *Config) { c.Targets[0].Name = "billing.io" }, "name"},
		{"target name too long", func(c *Config) { c.Targets[0].Name = strings.Repeat("a", 65) }, "name"},
		{"target without urls", func(c *Config) { c.Targets[0].URLs = nil }, "at least one url"},
		{"target with non http url", func(c *Config) { c.Targets[0].URLs = []string{"ftp://am.example:9093"} }, "ftp://am.example:9093"},
		{"target with basic auth and bearer token", func(c *Config) {
			c.Targets[0].Username = "amrelay"
			c.Targets[0].Password = "pw"
			c.Targets[0].BearerToken = "tok"
		}, "set either basic auth (username, password) or bearer_token, not both"},
		{"target with hostless url", func(c *Config) { c.Targets[0].URLs = []string{"https://"} }, "https://"},
		{"duplicate urls in target", func(c *Config) {
			c.Targets[0].URLs = []string{"https://am.example:9093", "https://am.example:9093"}
		}, "duplicate"},
		{"negative target timeout", func(c *Config) { c.Targets[0].Timeout = Duration{Duration: -3 * time.Second} }, "timeout"},
		{"negative target poll interval", func(c *Config) { c.Targets[0].PollInterval = Duration{Duration: -time.Second} }, "poll_interval"},
		{"bad global label name", func(c *Config) { c.Labels = map[string]string{"bad-name": "v"} }, "bad-name"},
		{"empty global label value", func(c *Config) { c.Labels = map[string]string{"env": ""} }, "env"},
		{"bad target label name", func(c *Config) { c.Targets[0].Labels = map[string]string{"1bad": "v"} }, "1bad"},
		{"empty target label value", func(c *Config) { c.Targets[0].Labels = map[string]string{"team": ""} }, "team"},
		{"bad label conflict", func(c *Config) { c.Targets[0].LabelConflict = "merge" }, "label_conflict"},
		{"fork target without provider id", func(c *Config) {
			c.Mode = "fork"
			c.Targets[0].Keep.ProviderID = ""
		}, "provider_id"},
		{"bad coordination type", func(c *Config) { c.Coordination.Type = "raft" }, "coordination"},
		{"identity too long", func(c *Config) { c.Coordination.Identity = strings.Repeat("a", 129) }, "at most 128 characters"},
		{"identity too long in multi-byte runes", func(c *Config) { c.Coordination.Identity = strings.Repeat("ж", 129) }, "at most 128 characters"},
		{"identity with control character", func(c *Config) { c.Coordination.Identity = "replica\n1" }, "control characters"},
		{"identity with DEL", func(c *Config) { c.Coordination.Identity = "repl\x7fa" }, "control characters"},
		{"identity with C1 control character", func(c *Config) { c.Coordination.Identity = "repl\u0085a" }, "control characters"},
		{"zero lease duration", func(c *Config) { c.Coordination.LeaseDuration = Duration{} }, "lease_duration"},
		{"static without shard count", func(c *Config) { c.Coordination.Type = "static" }, "shard_count"},
		{"static shard index out of range", func(c *Config) {
			c.Coordination.Type = "static"
			c.Coordination.ShardCount = 4
			c.Coordination.ShardIndex = 4
		}, "shard_index"},
		{"negative shard index", func(c *Config) {
			c.Coordination.Type = "static"
			c.Coordination.ShardCount = 4
			c.Coordination.ShardIndex = -1
		}, "shard_index"},
		{"empty api listen", func(c *Config) { c.API.Listen = "" }, "api.listen"},
		{"empty telemetry listen", func(c *Config) { c.Telemetry.Listen = "" }, "telemetry.listen"},
		{"same listen addresses", func(c *Config) { c.Telemetry.Listen = c.API.Listen }, "different"},
		{"bad auth type", func(c *Config) { c.API.Auth.Type = "kerberos" }, "auth"},
		{"basic without users", func(c *Config) { c.API.Auth.Type = "basic" }, "user"},
		{"basic user without password", func(c *Config) {
			c.API.Auth.Type = "basic"
			c.API.Auth.Users = []User{{Username: "alice"}}
		}, "password"},
		{"basic user without username", func(c *Config) {
			c.API.Auth.Type = "basic"
			c.API.Auth.Users = []User{{Password: "pw"}}
		}, "username"},
		{"bearer without tokens", func(c *Config) { c.API.Auth.Type = "bearer" }, "token"},
		{"api tls without key file", func(c *Config) { c.API.TLS.CertFile = certFile }, "key_file"},
		{"api tls without cert file", func(c *Config) { c.API.TLS.KeyFile = keyFile }, "cert_file"},
		{"telemetry tls without key file", func(c *Config) { c.Telemetry.TLS.CertFile = certFile }, "key_file"},
		{"api tls with unreadable cert", func(c *Config) {
			c.API.TLS.CertFile = "/nonexistent/cert.pem"
			c.API.TLS.KeyFile = keyFile
		}, "/nonexistent/cert.pem"},
		{"keep ca file unreadable", func(c *Config) { c.Keep.CAFile = "/nonexistent/ca.pem" }, "/nonexistent/ca.pem"},
		{"target ca file unreadable", func(c *Config) { c.Targets[0].CAFile = "/nonexistent/ca.pem" }, "/nonexistent/ca.pem"},
		{"api client ca unreadable", func(c *Config) {
			c.API.TLS.CertFile = certFile
			c.API.TLS.KeyFile = keyFile
			c.API.TLS.ClientCAFile = "/nonexistent/client-ca.pem"
		}, "/nonexistent/client-ca.pem"},
		{"telemetry client ca unreadable", func(c *Config) {
			c.Telemetry.TLS.CertFile = certFile
			c.Telemetry.TLS.KeyFile = keyFile
			c.Telemetry.TLS.ClientCAFile = "/nonexistent/client-ca.pem"
		}, "/nonexistent/client-ca.pem"},
		{"shared provider id while reconciliation on", func(c *Config) {
			c.Targets[0].Keep.ProviderID = "prov-shared"
			c.Targets = append(c.Targets, Target{
				Name: "ops",
				URLs: []string{"https://am-ops.example:9093"},
				Keep: TargetKeep{ProviderID: "prov-shared"},
			})
		}, `targets "billing" and "ops" share keep.provider_id`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validConfig(t)
			tc.mutate(cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatalf("expected a validation problem containing %q, got nil", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.want)
			}
		})
	}
}

// The k8s coordination derives every timing from lease_duration and
// client-go writes the Lease duration truncated to whole seconds, so a
// sub-second part would be silently dropped. Whole seconds are required;
// the smallest valid whole-second duration above zero is 1s.
func TestValidateLeaseDurationWholeSeconds(t *testing.T) {
	k8sConfig := func(t *testing.T, d time.Duration) *Config {
		t.Helper()
		cfg := validConfig(t)
		cfg.Coordination.Type = "k8s"
		cfg.Coordination.LeaseDuration = Duration{Duration: d}
		return cfg
	}

	t.Run("one and a half seconds is rejected", func(t *testing.T) {
		err := k8sConfig(t, 1500*time.Millisecond).Validate()
		const want = "coordination.lease_duration must be a whole number of seconds, at least 1s, got 1.5s"
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("Validate error = %v, want it to contain %q", err, want)
		}
	})

	t.Run("sub-second is rejected", func(t *testing.T) {
		err := k8sConfig(t, 600*time.Millisecond).Validate()
		const want = "coordination.lease_duration must be a whole number of seconds, at least 1s, got 600ms"
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("Validate error = %v, want it to contain %q", err, want)
		}
	})

	t.Run("a whole second passes", func(t *testing.T) {
		if err := k8sConfig(t, time.Second).Validate(); err != nil {
			t.Fatalf("1s lease_duration rejected: %v", err)
		}
	})

	t.Run("the default 30s passes", func(t *testing.T) {
		cfg := validConfig(t)
		cfg.Coordination.Type = "k8s"
		if cfg.Coordination.LeaseDuration.Duration != 30*time.Second {
			t.Fatalf("default lease_duration = %v, want 30s", cfg.Coordination.LeaseDuration)
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("the default 30s lease_duration rejected: %v", err)
		}
	})
}

func TestValidateListsAllProblems(t *testing.T) {
	cfg := validConfig(t)
	cfg.Keep.APIKey = ""
	cfg.QueueSize = 0
	cfg.Targets[0].Name = "Bad"
	err := cfg.Validate()
	if err == nil {
		t.Fatal("expected problems, got nil")
	}
	for _, want := range []string{"keep.api_key", "queue_size", "Bad"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not mention %q (all problems must be listed)", err.Error(), want)
		}
	}
}

func TestValidateValidVariants(t *testing.T) {
	dir := t.TempDir()
	caFile := writeFile(t, dir, "ca.pem", "ca\n")
	certFile := writeFile(t, dir, "cert.pem", "cert\n")
	keyFile := writeFile(t, dir, "key.pem", "key\n")

	t.Run("fork with provider id", func(t *testing.T) {
		cfg := validConfig(t)
		cfg.Mode = "fork"
		cfg.Targets[0].Keep.ProviderID = "provider-1"
		if err := cfg.Validate(); err != nil {
			t.Fatalf("fork config rejected: %v", err)
		}
	})

	t.Run("static shards", func(t *testing.T) {
		cfg := validConfig(t)
		cfg.Coordination.Type = "static"
		cfg.Coordination.ShardIndex = 1
		cfg.Coordination.ShardCount = 4
		if err := cfg.Validate(); err != nil {
			t.Fatalf("static coordination rejected: %v", err)
		}
	})

	t.Run("identity at the length limit", func(t *testing.T) {
		cfg := validConfig(t)
		cfg.Coordination.Identity = strings.Repeat("a", 128)
		if err := cfg.Validate(); err != nil {
			t.Fatalf("128 character identity rejected: %v", err)
		}
	})

	t.Run("identity at the length limit in multi-byte runes", func(t *testing.T) {
		cfg := validConfig(t)
		// The limit is stated in characters: 128 Cyrillic characters are 256
		// bytes and must pass, while 129 of them must not.
		cfg.Coordination.Identity = strings.Repeat("ж", 128)
		if err := cfg.Validate(); err != nil {
			t.Fatalf("128 multi-byte character identity rejected: %v", err)
		}
		cfg.Coordination.Identity = strings.Repeat("ж", 129)
		err := cfg.Validate()
		if err == nil {
			t.Fatal("129 multi-byte character identity accepted")
		}
		if !strings.Contains(err.Error(), "at most 128 characters") || !strings.Contains(err.Error(), "got 129") {
			t.Fatalf("error = %v, want the character count in runes", err)
		}
	})

	t.Run("basic auth with users", func(t *testing.T) {
		cfg := validConfig(t)
		cfg.API.Auth.Type = "basic"
		cfg.API.Auth.Users = []User{{Username: "alice", Password: "pw"}}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("basic auth rejected: %v", err)
		}
	})

	t.Run("bearer auth with tokens", func(t *testing.T) {
		cfg := validConfig(t)
		cfg.API.Auth.Type = "bearer"
		cfg.API.Auth.Tokens = []string{"t1"}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("bearer auth rejected: %v", err)
		}
	})

	t.Run("target with only bearer token", func(t *testing.T) {
		cfg := validConfig(t)
		cfg.Targets[0].BearerToken = "tok"
		if err := cfg.Validate(); err != nil {
			t.Fatalf("bearer-only target rejected: %v", err)
		}
	})

	t.Run("target with only basic auth", func(t *testing.T) {
		cfg := validConfig(t)
		cfg.Targets[0].Username = "amrelay"
		cfg.Targets[0].Password = "pw"
		if err := cfg.Validate(); err != nil {
			t.Fatalf("basic-only target rejected: %v", err)
		}
	})

	t.Run("full tls with readable files", func(t *testing.T) {
		cfg := validConfig(t)
		cfg.API.TLS = TLS{CertFile: certFile, KeyFile: keyFile, ClientCAFile: caFile}
		cfg.Telemetry.TLS = TLS{CertFile: certFile, KeyFile: keyFile}
		cfg.Keep.CAFile = caFile
		cfg.Targets[0].CAFile = caFile
		if err := cfg.Validate(); err != nil {
			t.Fatalf("tls config rejected: %v", err)
		}
	})

	t.Run("server name with insecure skip verify", func(t *testing.T) {
		cfg := validConfig(t)
		cfg.Keep.InsecureSkipVerify = true
		cfg.Keep.ServerName = "keep.internal"
		if err := cfg.Validate(); err != nil {
			t.Fatalf("config rejected: %v", err)
		}
	})

	t.Run("long but legal target name", func(t *testing.T) {
		cfg := validConfig(t)
		cfg.Targets[0].Name = "a" + strings.Repeat("b", 61) + "c"
		if err := cfg.Validate(); err != nil {
			t.Fatalf("legal target name rejected: %v", err)
		}
	})
}

func TestRedactedMasksURLUserinfo(t *testing.T) {
	// Defense in depth: validation rejects credentials in URLs, but if one
	// reaches Redacted anyway, its password must not leak into the output.
	cfg := validConfig(t)
	cfg.Keep.URL = "https://user:keep-url-secret@keep.example.com/path"
	cfg.Targets[0].URL = "https://single:single-url-secret@am.example:9093"
	cfg.Targets[0].URLs = []string{
		"https://am:target-url-secret@am.example:9093",
		"https://plain.example:9093", // must stay untouched
	}

	data, err := yaml.Marshal(cfg.Redacted())
	if err != nil {
		t.Fatalf("marshal redacted config: %v", err)
	}
	yamlText := string(data)

	for _, secret := range []string{"keep-url-secret", "single-url-secret", "target-url-secret"} {
		if strings.Contains(yamlText, secret) {
			t.Errorf("redacted YAML leaks the URL password %q:\n%s", secret, yamlText)
		}
	}
	// url.String percent-encodes < and > inside userinfo, hence %3Credacted%3E.
	if !strings.Contains(yamlText, "https://user:%3Credacted%3E@keep.example.com/path") {
		t.Errorf("redacted YAML does not mask keep.url password:\n%s", yamlText)
	}
	if !strings.Contains(yamlText, "https://single:%3Credacted%3E@am.example:9093") {
		t.Errorf("redacted YAML does not mask the single target url password:\n%s", yamlText)
	}
	if !strings.Contains(yamlText, "https://am:%3Credacted%3E@am.example:9093") {
		t.Errorf("redacted YAML does not mask the target URL password:\n%s", yamlText)
	}
	if !strings.Contains(yamlText, "https://plain.example:9093") {
		t.Errorf("redacted YAML lost a clean URL:\n%s", yamlText)
	}
}

func TestRedactedReplacesSecrets(t *testing.T) {
	cfg := validConfig(t)
	// Secret values and *_file paths are deliberately different strings, so a
	// leaked value cannot hide inside a kept path.
	cfg.Keep.APIKey = "keep-key-value"
	cfg.Targets[0].Password = "target-secret"
	cfg.Targets[0].PasswordFile = "/run/secrets/target-password"
	cfg.Targets[0].BearerToken = "bearer-secret"
	cfg.Targets[0].BearerTokenFile = "/run/secrets/bearer-token"
	cfg.Targets[0].Headers = map[string]string{"X-Tenant": "tenant-secret"}
	cfg.API.Auth.Type = "bearer"
	cfg.API.Auth.Tokens = []string{"token-one-value", "token-two-value"}
	cfg.API.Auth.Users = []User{{Username: "bob", Password: "bob-secret", PasswordFile: "/run/secrets/bob-password"}}

	data, err := yaml.Marshal(cfg.Redacted())
	if err != nil {
		t.Fatalf("marshal redacted config: %v", err)
	}
	yamlText := string(data)

	for _, secret := range []string{
		"keep-key-value", "target-secret", "bearer-secret", "tenant-secret",
		"token-one-value", "token-two-value", "bob-secret",
	} {
		if strings.Contains(yamlText, secret) {
			t.Errorf("redacted YAML still contains secret %q:\n%s", secret, yamlText)
		}
	}
	for _, want := range []string{
		"api_key: <redacted>", "password: <redacted>",
		"bearer_token: <redacted>", "X-Tenant: <redacted>",
	} {
		if !strings.Contains(yamlText, want) {
			t.Errorf("redacted YAML does not contain %q:\n%s", want, yamlText)
		}
	}
	for _, path := range []string{
		"/run/secrets/target-password", "/run/secrets/bearer-token", "/run/secrets/bob-password",
	} {
		if !strings.Contains(yamlText, path) {
			t.Errorf("redacted YAML lost the *_file path %q:\n%s", path, yamlText)
		}
	}

	// The source config must stay untouched.
	if cfg.Keep.APIKey != "keep-key-value" || cfg.Targets[0].Password != "target-secret" {
		t.Fatal("Redacted modified the original config")
	}
}

func TestRedactedYAMLKeepsKeys(t *testing.T) {
	// A config without defaults: unset sections must not appear in the YAML.
	cfg := &Config{
		Mode: "fork",
		Keep: Keep{URL: "https://keep.example.com", APIKey: "k"},
		Targets: []Target{
			{Name: "billing", URLs: []string{"https://am.example:9093"}, Keep: TargetKeep{ProviderID: "p1"}},
		},
	}
	data, err := yaml.Marshal(cfg.Redacted())
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	yamlText := string(data)
	for _, key := range []string{"mode:", "keep:", "url:", "api_key:", "targets:", "name:", "urls:"} {
		if !strings.Contains(yamlText, key) {
			t.Errorf("redacted YAML lost key %q:\n%s", key, yamlText)
		}
	}
	// Sections that were never set must not appear.
	for _, key := range []string{"coordination:", "api:", "telemetry:", "labels:"} {
		if strings.Contains(yamlText, key) {
			t.Errorf("redacted YAML contains empty section %q:\n%s", key, yamlText)
		}
	}
}

func TestSpecExampleLoadsAndValidates(t *testing.T) {
	dir := t.TempDir()
	keepKey := writeFile(t, dir, "keep-api-key", "keep-key-value\n")
	tokensFile := writeFile(t, dir, "amrelay-tokens", "token-1\ntoken-2\n")
	targetPassword := writeFile(t, dir, "am-billing-password", "billing-pw\n")
	caKeep := writeFile(t, dir, "ca-keep.pem", "keep ca\n")
	caAm := writeFile(t, dir, "ca-am.pem", "am ca\n")

	doc := `
mode: fork

keep:
  url: https://keep.example.com
  api_key_file: ` + keepKey + `
  ca_file: ` + caKeep + `
  reconcile_interval: 10m

log:
  level: info
  format: json

poll_interval: 30s
resolve_after: 2
queue_size: 10000
shutdown_timeout: 15s

labels:
  environment: production

coordination:
  type: k8s
  lease_duration: 30s

api:
  listen: ":8080"
  auth:
    type: bearer
    tokens_file: ` + tokensFile + `

telemetry:
  listen: ":8081"
  ui_enabled: true
  refresh_interval: 5s

targets:
  - name: billing
    urls: ["https://am-billing-1.example:9093", "https://am-billing-2.example:9093"]
    username: amrelay
    password_file: ` + targetPassword + `
    ca_file: ` + caAm + `
    poll_interval: 15s
    labels:
      system: billing
    label_conflict: override
    keep:
      provider_id: 6a1f0c2e-0000-0000-0000-000000000000
`
	path := writeFile(t, dir, "config.yaml", doc)
	cfg := loadConfig(t, "--config", path)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("spec example rejected: %v", err)
	}
	if cfg.Mode != "fork" {
		t.Errorf("mode = %q, want fork", cfg.Mode)
	}
	if cfg.Targets[0].Password != "billing-pw" {
		t.Errorf("target password not resolved from file: %q", cfg.Targets[0].Password)
	}
	if len(cfg.API.Auth.Tokens) != 2 {
		t.Errorf("tokens = %v, want two from tokens_file", cfg.API.Auth.Tokens)
	}
}

// TestValidateFileReadableChecksUseRealFiles guards against a regression where
// readability of referenced files is only checked against literal paths.
func TestValidateFileReadableChecksUseRealFiles(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, []byte("ca"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := validConfig(t)
	cfg.Keep.CAFile = path
	if err := cfg.Validate(); err != nil {
		t.Fatalf("readable ca_file rejected: %v", err)
	}
}

func TestValidateTelemetryRefreshInterval(t *testing.T) {
	cfg := validConfig(t)
	cfg.Telemetry.RefreshInterval = Duration{}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "telemetry.refresh_interval") {
		t.Fatalf("zero telemetry.refresh_interval not rejected: %v", err)
	}
	cfg.Telemetry.RefreshInterval = Duration{Duration: -time.Second}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "telemetry.refresh_interval") {
		t.Fatalf("negative telemetry.refresh_interval not rejected: %v", err)
	}
	cfg.Telemetry.RefreshInterval = Duration{Duration: 2 * time.Second}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("positive telemetry.refresh_interval rejected: %v", err)
	}
}

func TestValidateDuplicateBasicUsers(t *testing.T) {
	cfg := validConfig(t)
	cfg.API.Auth.Type = "basic"
	cfg.API.Auth.Users = []User{
		{Username: "alice", Password: "pw1"},
		{Username: "bob", Password: "pw"},
		{Username: "alice", Password: "pw2"},
	}
	err := cfg.Validate()
	if err == nil {
		t.Fatal("duplicate usernames must be rejected")
	}
	if !strings.Contains(err.Error(), "alice") || !strings.Contains(err.Error(), "duplicated") {
		t.Fatalf("error %q does not mention the duplicated username", err.Error())
	}

	cfg.API.Auth.Users[2].Username = "carol"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("distinct usernames rejected: %v", err)
	}
}

// TestValidateSharedProviderOnlyRejectedWhileEnabled pins the provider
// uniqueness rule of the reconciliation: two targets on one keep.provider_id
// are rejected while reconciliation is enabled and accepted when it is off.
func TestValidateSharedProviderOnlyRejectedWhileEnabled(t *testing.T) {
	build := func(enabled bool) *Config {
		cfg := validConfig(t)
		cfg.Targets[0].Keep.ProviderID = "prov-shared"
		cfg.Targets = append(cfg.Targets, Target{
			Name:          "ops",
			URLs:          []string{"https://am-ops.example:9093"},
			LabelConflict: "override",
			Keep:          TargetKeep{ProviderID: "prov-shared"},
		})
		cfg.Keep.ReconcileEnabled = &enabled
		return cfg
	}

	err := build(true).Validate()
	if err == nil || !strings.Contains(err.Error(), `targets "billing" and "ops" share keep.provider_id`) {
		t.Fatalf("Validate with a shared provider and reconciliation on: error = %v, want the shared provider problem", err)
	}
	if !strings.Contains(err.Error(), "set keep.reconcile_enabled to false") {
		t.Errorf("error does not name the remedy: %v", err)
	}

	if err := build(false).Validate(); err != nil {
		t.Fatalf("Validate with a shared provider and reconciliation off: %v", err)
	}

	// Provider ids are compared exactly: distinct ids are fine.
	cfg := build(true)
	cfg.Targets[1].Keep.ProviderID = "prov-other"
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate with distinct providers: %v", err)
	}

	// Three targets on one provider: the first name is the anchor, every
	// other target is named against it.
	cfg = build(true)
	cfg.Targets = append(cfg.Targets, Target{
		Name:          "web",
		URLs:          []string{"https://am-web.example:9093"},
		LabelConflict: "override",
		Keep:          TargetKeep{ProviderID: "prov-shared"},
	})
	err = cfg.Validate()
	if err == nil {
		t.Fatal("Validate with three targets on one provider succeeded, want problems")
	}
	if n := strings.Count(err.Error(), "share keep.provider_id"); n != 2 {
		t.Errorf("error names %d shared-provider problems, want 2 (billing-ops and billing-web):\n%v", n, err)
	}
}

func TestValidateListenAddressNormalization(t *testing.T) {
	// Different spellings of the same "any host + port" must still conflict.
	conflicts := [][2]string{
		{":8080", ":8080"},
		{":8080", "0.0.0.0:8080"},
		{":8080", "[::]:8080"},
		{"0.0.0.0:8080", "[::]:8080"},
		{"127.0.0.1:8080", "127.0.0.1:8080"},
	}
	for _, pair := range conflicts {
		cfg := validConfig(t)
		cfg.API.Listen, cfg.Telemetry.Listen = pair[0], pair[1]
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "must be different") {
			t.Errorf("listen pair %v must conflict, got %v", pair, err)
		}
	}

	// Genuinely different endpoints must be accepted.
	distinct := [][2]string{
		{":8080", ":8081"},
		{"127.0.0.1:8080", "0.0.0.0:8080"}, // loopback vs any: bind order decides
		{"[::1]:8080", ":8080"},
	}
	for _, pair := range distinct {
		cfg := validConfig(t)
		cfg.API.Listen, cfg.Telemetry.Listen = pair[0], pair[1]
		if err := cfg.Validate(); err != nil {
			t.Errorf("listen pair %v must be accepted, got %v", pair, err)
		}
	}
}

// Validation messages must not carry credentials: the URL in a target
// problem report is rendered with its password masked.
func TestValidationMessagesDoNotLeakURLCredentials(t *testing.T) {
	cfg := validConfig(t)
	cfg.Targets[0].URLs = []string{"https://user:target-pass@am.example:9093"}
	err := cfg.Validate()
	if err == nil {
		t.Fatal("credentials in URL must be rejected")
	}
	if strings.Contains(err.Error(), "target-pass") {
		t.Fatalf("validation error leaks the URL password:\n%v", err)
	}
	if !strings.Contains(err.Error(), "credentials in URL are not allowed") {
		t.Fatalf("validation error lost the problem description:\n%v", err)
	}
	if !strings.Contains(err.Error(), "%3Credacted%3E") {
		t.Fatalf("validation error does not show the masked URL:\n%v", err)
	}
}

// The wrong-shape credential URL - no scheme, so the username parses as one
// - fails the http(s) check, and url.Parse reports no userinfo for it: the
// echoed value must still be masked, because the validation error is
// printed to stderr before the redacting logger exists.
func TestValidateMasksWrongShapeCredentialURLs(t *testing.T) {
	t.Run("keep url", func(t *testing.T) {
		cfg := validConfig(t)
		cfg.Keep.URL = "admin:keep-url-secret@keep.example.com"
		msg := validateProblem(t, cfg)
		if strings.Contains(msg, "keep-url-secret") {
			t.Fatalf("keep url problem leaks the password:\n%s", msg)
		}
		if !strings.Contains(msg, `got "admin:<redacted>"`) {
			t.Errorf("keep url problem carries no masked url:\n%s", msg)
		}
	})

	t.Run("target url", func(t *testing.T) {
		cfg := validConfig(t)
		cfg.Targets[0].URLs = []string{"ops:target-url-secret@am.example:9093"}
		msg := validateProblem(t, cfg)
		if strings.Contains(msg, "target-url-secret") {
			t.Fatalf("target url problem leaks the password:\n%s", msg)
		}
		if !strings.Contains(msg, `got "ops:<redacted>"`) {
			t.Errorf("target url problem carries no masked url:\n%s", msg)
		}
	})

	t.Run("clean invalid url stays visible", func(t *testing.T) {
		// The mask must not hide a plain typo the operator needs to see.
		cfg := validConfig(t)
		cfg.Targets[0].URLs = []string{"ftp://am.example:9093"}
		msg := validateProblem(t, cfg)
		if !strings.Contains(msg, `got "ftp://am.example:9093"`) {
			t.Errorf("clean invalid url was masked away:\n%s", msg)
		}
	})
}

// validateProblem validates cfg, requires an error and returns its text.
func validateProblem(t *testing.T, cfg *Config) string {
	t.Helper()
	err := cfg.Validate()
	if err == nil {
		t.Fatal("invalid config accepted")
	}
	return err.Error()
}
