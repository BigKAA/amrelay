// Secret redaction for the configuration. Redacted() produces a copy safe for
// status endpoints, check-config output and logs: every secret value is
// replaced by a marker while *_file paths stay visible.
package config

import (
	"gopkg.in/yaml.v3"
)

// RedactedMarker replaces every secret value in Redacted output.
const RedactedMarker = "<redacted>"

// Redacted returns a deep copy of the configuration with every secret value
// replaced by RedactedMarker: keep.api_key, target passwords and bearer
// tokens, all target header values, auth tokens and user passwords. *_file
// paths are kept so operators can see where secrets come from. The original
// configuration is not modified.
func (c *Config) Redacted() *Config {
	out := c.clone()
	out.Keep.APIKey = RedactedMarker
	for i := range out.Targets {
		t := &out.Targets[i]
		t.Password = RedactedMarker
		t.BearerToken = RedactedMarker
		for key := range t.Headers {
			t.Headers[key] = RedactedMarker
		}
	}
	for i := range out.API.Auth.Tokens {
		out.API.Auth.Tokens[i] = RedactedMarker
	}
	for i := range out.API.Auth.Users {
		out.API.Auth.Users[i].Password = RedactedMarker
	}
	return out
}

// clone deep-copies the configuration through a YAML round-trip, which keeps
// durations, pointers and maps intact.
func (c *Config) clone() *Config {
	data, err := yaml.Marshal(c)
	if err != nil {
		// Marshaling of this model cannot fail on valid input; treat a broken
		// config as empty rather than panicking.
		return &Config{}
	}
	out := &Config{}
	if err := decodeYAML(data, out); err != nil {
		return &Config{}
	}
	return out
}
