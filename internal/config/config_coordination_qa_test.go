// QA tests for the coordination configuration surface: the lease duration
// fractional rule scoped to the k8s type only, the identity control-character
// boundaries at the exact edges, and the source precedence (flag, env, YAML)
// of the coordination keys.
package config

import (
	"strings"
	"testing"
	"time"
)

// TestQALeaseDurationFractionalOnlyK8sRejects pins the scope of the
// whole-seconds rule: a fractional lease duration is rejected for k8s
// coordination (client-go would silently truncate it) and accepted everywhere
// else - none and static never hand the value to the elector.
func TestQALeaseDurationFractionalOnlyK8sRejects(t *testing.T) {
	for _, coordType := range []string{"none", "static"} {
		t.Run(coordType, func(t *testing.T) {
			cfg := validConfig(t)
			cfg.Coordination.Type = coordType
			if coordType == "static" {
				cfg.Coordination.ShardIndex = 0
				cfg.Coordination.ShardCount = 2
			}
			cfg.Coordination.LeaseDuration = Duration{Duration: 1500 * time.Millisecond}
			if err := cfg.Validate(); err != nil {
				t.Fatalf("%s coordination rejected a fractional lease_duration: %v", coordType, err)
			}
		})
	}

	t.Run("k8s", func(t *testing.T) {
		cfg := validConfig(t)
		cfg.Coordination.Type = "k8s"
		cfg.Coordination.LeaseDuration = Duration{Duration: 1500 * time.Millisecond}
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "whole number of seconds") {
			t.Fatalf("k8s coordination accepted a fractional lease_duration: %v", err)
		}
	})
}

// TestQAIdentityControlBoundaries walks the control-character rule at its
// exact edges: C0 controls (including the tab), DEL and both ends of the C1
// range are rejected, while the printable character right behind DEL passes.
func TestQAIdentityControlBoundaries(t *testing.T) {
	rejected := []struct {
		name  string
		runes []rune
	}{
		{"tab", []rune{'\t'}},
		{"vertical tab", []rune{'\v'}},
		{"NUL", []rune{0x00}},
		{"unit separator", []rune{0x1f}},
		{"DEL", []rune{0x7f}},
		{"C1 start", []rune{0x80}},
		{"C1 end", []rune{0x9f}},
	}
	for _, tc := range rejected {
		t.Run("rejects "+tc.name, func(t *testing.T) {
			cfg := validConfig(t)
			cfg.Coordination.Type = "none"
			cfg.Coordination.Identity = "repl" + string(tc.runes) + "ica"
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), "control characters") {
				t.Fatalf("identity with %s accepted: %v", tc.name, err)
			}
		})
	}

	t.Run("accepts the printable edge behind DEL", func(t *testing.T) {
		cfg := validConfig(t)
		cfg.Coordination.Type = "none"
		cfg.Coordination.Identity = "repl\xa0ica" // U+00A0, behind the C1 range
		if err := cfg.Validate(); err != nil {
			t.Fatalf("identity with U+00A0 rejected: %v", err)
		}
	})
}

// TestQAIdentityRunLengthBoundary pins the character limit at the exact
// boundary with a mixed-byte identity: 128 runes pass whatever their byte
// width, the 129th rune rejects.
func TestQAIdentityRunLengthBoundary(t *testing.T) {
	cfg := validConfig(t)
	cfg.Coordination.Type = "none"
	cfg.Coordination.Identity = strings.Repeat("ж", 64) + strings.Repeat("a", 64) // 128 runes, 192 bytes
	if err := cfg.Validate(); err != nil {
		t.Fatalf("128-rune identity rejected: %v", err)
	}
	cfg.Coordination.Identity += "x" // 129 runes
	err := cfg.Validate()
	if err == nil || !strings.Contains(err.Error(), "at most 128 characters") {
		t.Fatalf("129-rune identity accepted: %v", err)
	}
}

// TestQACoordinationSourcePrecedence pins the precedence chain of the
// coordination keys: a flag beats an environment variable, an environment
// variable beats the YAML file, and unset flags never clobber the YAML.
func TestQACoordinationSourcePrecedence(t *testing.T) {
	path := writeConfig(t, `
coordination:
  type: static
  identity: identity-from-yaml
  shard_index: 1
  shard_count: 2
targets:
  - name: billing
    urls: ["https://am.example:9093"]
`)

	t.Run("flag coordination-type beats env and yaml", func(t *testing.T) {
		t.Setenv("AMRELAY_COORDINATION_TYPE", "static")
		cfg := loadConfig(t, "--config", path, "--coordination-type", "k8s")
		if cfg.Coordination.Type != "k8s" {
			t.Fatalf("coordination.type = %q, want k8s (flag wins)", cfg.Coordination.Type)
		}
	})

	t.Run("env coordination-type beats yaml", func(t *testing.T) {
		t.Setenv("AMRELAY_COORDINATION_TYPE", "none")
		cfg := loadConfig(t, "--config", path)
		if cfg.Coordination.Type != "none" {
			t.Fatalf("coordination.type = %q, want none (env wins)", cfg.Coordination.Type)
		}
	})

	t.Run("env identity beats yaml identity", func(t *testing.T) {
		t.Setenv("AMRELAY_COORDINATION_IDENTITY", "identity-from-env")
		cfg := loadConfig(t, "--config", path)
		if cfg.Coordination.Identity != "identity-from-env" {
			t.Fatalf("coordination.identity = %q, want identity-from-env (env wins)", cfg.Coordination.Identity)
		}
		if cfg.Coordination.Type != "static" {
			t.Errorf("coordination.type = %q, want static from the yaml", cfg.Coordination.Type)
		}
	})

	t.Run("yaml identity survives without env", func(t *testing.T) {
		cfg := loadConfig(t, "--config", path)
		if cfg.Coordination.Identity != "identity-from-yaml" {
			t.Fatalf("coordination.identity = %q, want identity-from-yaml (yaml wins)", cfg.Coordination.Identity)
		}
	})

	t.Run("hostname default without any source", func(t *testing.T) {
		empty := writeConfig(t, `
targets:
  - name: billing
    urls: ["https://am.example:9093"]
`)
		cfg := loadConfig(t, "--config", empty)
		if cfg.Coordination.Identity == "" {
			t.Fatal("coordination.identity is empty, want the hostname default")
		}
		if cfg.Coordination.Type != "none" {
			t.Fatalf("coordination.type = %q, want the none default", cfg.Coordination.Type)
		}
		if cfg.Coordination.LeaseDuration.Duration != 30*time.Second {
			t.Fatalf("coordination.lease_duration = %v, want the 30s default", cfg.Coordination.LeaseDuration.Duration)
		}
	})
}
