// Tests for SecretValues: the list of secret values the logger must redact.
package config

import (
	"strings"
	"testing"
)

func TestSecretValues(t *testing.T) {
	cfg := &Config{
		Keep: Keep{
			APIKey: "keep-key-value",
		},
		Targets: []Target{
			{
				Name:        "billing",
				Password:    "billing-password",
				BearerToken: "billing-token",
				Headers: map[string]string{
					"X-Tenant": "tenant-value",
					"X-Empty":  "",
				},
			},
			{
				Name: "plain",
			},
		},
		API: API{
			Auth: Auth{
				Tokens: []string{"token-one", "token-two", ""},
				Users: []User{
					{Username: "bob", Password: "bob-password"},
					{Username: "empty"},
				},
			},
		},
	}

	values := cfg.SecretValues()
	joined := "\x00" + strings.Join(values, "\x00") + "\x00"
	for _, want := range []string{
		"keep-key-value", "billing-password", "billing-token",
		"tenant-value", "token-one", "token-two", "bob-password",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("SecretValues() misses %q; got %v", want, values)
		}
	}
	// Empty secrets must not be listed: an empty pattern would redact everything.
	for _, v := range values {
		if v == "" {
			t.Error("SecretValues() contains an empty string")
		}
	}
}
