// Secret redaction for the configuration. Redacted() produces a copy safe for
// status endpoints, check-config output and logs: every secret value is
// replaced by a marker while *_file paths stay visible.
package config

import (
	"net/url"

	"gopkg.in/yaml.v3"
)

// RedactedMarker replaces every secret value in Redacted output.
const RedactedMarker = "<redacted>"

// Redacted returns a deep copy of the configuration with every secret value
// replaced by RedactedMarker: keep.api_key, target passwords and bearer
// tokens, all target header values, auth tokens and user passwords, plus the
// password of any URL that somehow carries userinfo. *_file paths are kept so
// operators can see where secrets come from. The original configuration is
// not modified.
func (c *Config) Redacted() *Config {
	out := c.clone()
	out.Keep.APIKey = RedactedMarker
	out.Keep.URL = redactURLCredentials(out.Keep.URL)
	for i := range out.Targets {
		t := &out.Targets[i]
		t.Password = RedactedMarker
		t.BearerToken = RedactedMarker
		t.URL = redactURLCredentials(t.URL)
		for j := range t.URLs {
			t.URLs[j] = redactURLCredentials(t.URLs[j])
		}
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

// redactURLCredentials masks the password of a URL that carries userinfo.
// Clean URLs and usernames-only userinfo pass through unchanged.
func redactURLCredentials(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.User == nil {
		return raw
	}
	if _, hasPassword := u.User.Password(); hasPassword {
		u.User = url.UserPassword(u.User.Username(), RedactedMarker)
	}
	return u.String()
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

// SecretValues returns every secret value present in the configuration: the
// keep API key, target passwords and bearer tokens, header values, auth
// tokens and user passwords. Empty values are skipped so the logger never
// redacts on an empty pattern.
func (c *Config) SecretValues() []string {
	var out []string
	add := func(s string) {
		if s != "" {
			out = append(out, s)
		}
	}
	add(c.Keep.APIKey)
	for _, t := range c.Targets {
		add(t.Password)
		add(t.BearerToken)
		for _, v := range t.Headers {
			add(v)
		}
	}
	for _, token := range c.API.Auth.Tokens {
		add(token)
	}
	for _, u := range c.API.Auth.Users {
		add(u.Password)
	}
	return out
}
