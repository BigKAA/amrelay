// Validation of the assembled configuration. Validate reports every problem
// it finds at once, so operators see the full picture after check-config.
package config

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// targetNamePattern constrains target names (Prometheus-job-like identifiers).
var targetNamePattern = regexp.MustCompile(`^[a-z0-9]([a-z0-9_-]{0,62}[a-z0-9])?$`)

// labelNamePattern constrains Prometheus label names.
var labelNamePattern = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// allowed value sets.
var (
	logLevels           = []string{"debug", "info", "warn", "error"}
	logFormats          = []string{"json", "text"}
	modes               = []string{"classic", "fork"}
	coordinationTypes   = []string{"none", "static", "k8s"}
	authTypes           = []string{"none", "basic", "bearer"}
	labelConflictPolicy = []string{"override", "keep"}
)

// Validate returns nil when the configuration is usable, otherwise an error
// listing every problem found.
func (c *Config) Validate() error {
	problems := c.problems()
	if len(problems) == 0 {
		return nil
	}
	return fmt.Errorf("invalid configuration (%d problem%s):\n  - %s",
		len(problems), plural(len(problems)), strings.Join(problems, "\n  - "))
}

func plural(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

// problems collects all validation problems.
func (c *Config) problems() []string {
	var p []string

	if !oneOf(c.Mode, modes) {
		p = append(p, fmt.Sprintf("mode must be one of %s, got %q", joinOr(modes), c.Mode))
	}
	if !validHTTPURL(c.Keep.URL) {
		// The URL is echoed through the mask helper: a URL without a scheme
		// but with credentials (admin:secret@host) fails this check, and a
		// raw %q would print the password to stderr before the redacting
		// logger exists.
		p = append(p, fmt.Sprintf("keep.url must be a non-empty http(s) URL, got %q", maskURL(c.Keep.URL)))
	} else if urlHasCredentials(c.Keep.URL) {
		p = append(p, fmt.Sprintf("keep.url: %s", credentialsInURLProblem))
	}
	if c.Keep.APIKey == "" {
		p = append(p, "keep.api_key is empty; set api_key or api_key_file")
	}
	if c.Keep.CAFile != "" && !fileReadable(c.Keep.CAFile) {
		p = append(p, fmt.Sprintf("keep.ca_file %q is not readable", c.Keep.CAFile))
	}
	if !oneOf(c.Log.Level, logLevels) {
		p = append(p, fmt.Sprintf("log.level must be one of %s, got %q", joinOr(logLevels), c.Log.Level))
	}
	if !oneOf(c.Log.Format, logFormats) {
		p = append(p, fmt.Sprintf("log.format must be one of %s, got %q", joinOr(logFormats), c.Log.Format))
	}

	if !positive(c.PollInterval) {
		p = append(p, fmt.Sprintf("poll_interval must be positive, got %s", c.PollInterval))
	}
	if c.QueueSize <= 0 {
		p = append(p, fmt.Sprintf("queue_size must be positive, got %d", c.QueueSize))
	}
	if !positive(c.ShutdownTimeout) {
		p = append(p, fmt.Sprintf("shutdown_timeout must be positive, got %s", c.ShutdownTimeout))
	}
	if !positive(c.Keep.ReconcileInterval) {
		p = append(p, fmt.Sprintf("keep.reconcile_interval must be positive, got %s", c.Keep.ReconcileInterval))
	}
	if c.ResolveAfter < 1 {
		p = append(p, fmt.Sprintf("resolve_after must be >= 1, got %d", c.ResolveAfter))
	}
	if c.RefreshInterval.Duration < 0 {
		p = append(p, fmt.Sprintf("refresh_interval must be >= 0, got %s", c.RefreshInterval))
	}

	if len(c.Labels) > 0 {
		if problem := labelProblem("labels", c.Labels); problem != "" {
			p = append(p, problem)
		}
	}

	p = append(p, c.coordinationProblems()...)
	p = append(p, c.serverProblems()...)
	p = append(p, c.targetProblems()...)
	p = append(p, c.reconcileProblems()...)

	return p
}

// reconcileProblems validates the provider uniqueness the reconciliation
// needs (FR-R3): two targets on one keep.provider_id would make each
// target's reconciliation see the other target's alerts as orphans and
// resolve them, so a shared provider is rejected while reconciliation is
// enabled. The ids are compared exactly.
func (c *Config) reconcileProblems() []string {
	if !c.Keep.ReconcileOn() {
		return nil
	}
	byProvider := map[string][]string{}
	for _, t := range c.Targets {
		if t.Keep.ProviderID == "" {
			continue
		}
		byProvider[t.Keep.ProviderID] = append(byProvider[t.Keep.ProviderID], t.Name)
	}
	providers := make([]string, 0, len(byProvider))
	for provider := range byProvider {
		providers = append(providers, provider)
	}
	sort.Strings(providers)

	var p []string
	for _, provider := range providers {
		names := byProvider[provider]
		if len(names) < 2 {
			continue
		}
		sort.Strings(names)
		for i := 1; i < len(names); i++ {
			p = append(p, fmt.Sprintf("targets %q and %q share keep.provider_id; reconciliation would resolve the alerts of the other target - give every target its own provider or set keep.reconcile_enabled to false", names[0], names[i]))
		}
	}
	return p
}

// maxCoordinationIdentityLength bounds coordination.identity: Kubernetes
// truncates the Lease holderIdentity at this length, so a longer identity
// would be silently shortened and could collide with another replica.
const maxCoordinationIdentityLength = 128

// coordinationProblems validates the coordination section.
func (c *Config) coordinationProblems() []string {
	var p []string
	coord := c.Coordination
	if !oneOf(coord.Type, coordinationTypes) {
		p = append(p, fmt.Sprintf("coordination.type must be one of %s, got %q", joinOr(coordinationTypes), coord.Type))
	}
	if coord.Identity != "" {
		// The limit is stated in characters, not bytes: a multi-byte identity
		// must not be rejected while a shorter-looking one slips through.
		if runes := utf8.RuneCountInString(coord.Identity); runes > maxCoordinationIdentityLength {
			p = append(p, fmt.Sprintf("coordination.identity must be at most %d characters, got %d", maxCoordinationIdentityLength, runes))
		}
		if strings.ContainsFunc(coord.Identity, isControlRune) {
			// The identity is not echoed: control characters in it could
			// smuggle log or metric label injections.
			p = append(p, "coordination.identity must not contain control characters")
		}
	}
	if !positive(coord.LeaseDuration) {
		p = append(p, fmt.Sprintf("coordination.lease_duration must be positive, got %s", coord.LeaseDuration))
	} else if coord.Type == "k8s" && coord.LeaseDuration.Duration%time.Second != 0 {
		// client-go writes the Lease duration truncated to whole seconds
		// and derives the elector timings from the value, so a sub-second
		// part would be silently dropped and every timing would drift from
		// what the operator configured.
		p = append(p, fmt.Sprintf("coordination.lease_duration must be a whole number of seconds, at least 1s, got %s", coord.LeaseDuration))
	}
	if coord.Type == "static" {
		if coord.ShardCount < 1 {
			p = append(p, fmt.Sprintf("coordination.shard_count must be >= 1 for static coordination, got %d", coord.ShardCount))
		} else if coord.ShardIndex < 0 || coord.ShardIndex >= coord.ShardCount {
			p = append(p, fmt.Sprintf("coordination.shard_index must be in [0, %d) for shard_count %d, got %d",
				coord.ShardCount, coord.ShardCount, coord.ShardIndex))
		}
	}
	return p
}

// isControlRune reports whether r is a control character (C0, C1 and DEL).
// The C1 range (U+0080..U+009F) hides in multi-byte UTF-8 but controls
// terminals and log parsers just like C0.
func isControlRune(r rune) bool { return r < 0x20 || (r >= 0x7f && r <= 0x9f) }

// serverProblems validates the api and telemetry server sections.
func (c *Config) serverProblems() []string {
	var p []string

	if c.API.Listen == "" {
		p = append(p, "api.listen must not be empty")
	}
	if c.Telemetry.Listen == "" {
		p = append(p, "telemetry.listen must not be empty")
	}
	if c.API.Listen != "" && c.Telemetry.Listen != "" && listenAddressesConflict(c.API.Listen, c.Telemetry.Listen) {
		p = append(p, fmt.Sprintf("api.listen and telemetry.listen must be different, both bind %q and %q", c.API.Listen, c.Telemetry.Listen))
	}

	if !positive(c.Telemetry.RefreshInterval) {
		p = append(p, fmt.Sprintf("telemetry.refresh_interval must be positive, got %s", c.Telemetry.RefreshInterval))
	}

	if !oneOf(c.API.Auth.Type, authTypes) {
		p = append(p, fmt.Sprintf("api.auth.type must be one of %s, got %q", joinOr(authTypes), c.API.Auth.Type))
	}
	switch c.API.Auth.Type {
	case "basic":
		if len(c.API.Auth.Users) == 0 {
			p = append(p, "api.auth.type=basic requires at least one user")
		}
		seenUsers := map[string]bool{}
		for i, u := range c.API.Auth.Users {
			if u.Username == "" {
				p = append(p, fmt.Sprintf("api.auth.users[%d].username must not be empty", i))
			}
			if seenUsers[u.Username] {
				p = append(p, fmt.Sprintf("api.auth.users[%d]: username %q is duplicated", i, u.Username))
			}
			seenUsers[u.Username] = true
			if u.Password == "" {
				p = append(p, fmt.Sprintf("api.auth.users[%d] (%q): password must not be empty; set password or password_file", i, u.Username))
			}
		}
	case "bearer":
		if len(c.API.Auth.Tokens) == 0 {
			p = append(p, "api.auth.type=bearer requires at least one token; set tokens or tokens_file")
		}
	}

	p = append(p, tlsProblems("api", c.API.TLS)...)
	p = append(p, tlsProblems("telemetry", c.Telemetry.TLS)...)

	return p
}

// targetProblems validates the target list.
func (c *Config) targetProblems() []string {
	var p []string

	if len(c.Targets) == 0 {
		return append(p, "targets list is empty; at least one target is required")
	}

	seen := map[string]bool{}
	for i, t := range c.Targets {
		label := fmt.Sprintf("targets[%d] (%q)", i, t.Name)
		if t.Name == "" {
			p = append(p, fmt.Sprintf("targets[%d]: name must not be empty", i))
		} else if !targetNamePattern.MatchString(t.Name) {
			p = append(p, fmt.Sprintf("%s: name must match %s, got %q", label, targetNamePattern, t.Name))
		} else if seen[t.Name] {
			p = append(p, fmt.Sprintf("%s: target names must be unique, %q is duplicated", label, t.Name))
		}
		seen[t.Name] = true

		if len(t.URLs) == 0 {
			p = append(p, fmt.Sprintf("%s: at least one url is required (url or urls)", label))
		}
		urlSeen := map[string]bool{}
		for _, raw := range t.URLs {
			if !validHTTPURL(raw) {
				// Echo through the mask helper: a credential-bearing URL
				// without an http(s) scheme fails here, and the message goes
				// to stderr before the redacting logger exists.
				p = append(p, fmt.Sprintf("%s: url must be a valid http(s) URL, got %q", label, maskURL(raw)))
				continue
			}
			if urlHasCredentials(raw) {
				// Mask the password: the message goes to stderr and later to
				// status output, so it must not carry the credential.
				p = append(p, fmt.Sprintf("%s: url %q: %s", label, maskURL(raw), credentialsInURLProblem))
				continue
			}
			if urlSeen[raw] {
				// Masked as well, so the message stays safe on its own and
				// does not depend on the checks above.
				p = append(p, fmt.Sprintf("%s: url %q is duplicated within the target", label, maskURL(raw)))
			}
			urlSeen[raw] = true
		}

		if t.Timeout.Duration < 0 {
			p = append(p, fmt.Sprintf("%s: timeout must be positive, got %s", label, t.Timeout))
		}
		if t.Username != "" && t.BearerToken != "" {
			p = append(p, fmt.Sprintf("%s: set either basic auth (username, password) or bearer_token, not both", label))
		}
		if t.PollInterval.Duration < 0 {
			p = append(p, fmt.Sprintf("%s: poll_interval must be positive, got %s", label, t.PollInterval))
		}

		if len(t.Labels) > 0 {
			if problem := labelProblem(fmt.Sprintf("target %q labels", t.Name), t.Labels); problem != "" {
				p = append(p, problem)
			}
		}
		if !oneOf(t.LabelConflict, labelConflictPolicy) {
			p = append(p, fmt.Sprintf("%s: label_conflict must be one of %s, got %q", label, joinOr(labelConflictPolicy), t.LabelConflict))
		}

		if c.Mode == "fork" && t.Keep.ProviderID == "" {
			p = append(p, fmt.Sprintf("%s: keep.provider_id is required in fork mode", label))
		}

		if t.CAFile != "" && !fileReadable(t.CAFile) {
			p = append(p, fmt.Sprintf("%s: ca_file %q is not readable", label, t.CAFile))
		}
	}
	return p
}

// tlsProblems validates a TLS section: cert_file and key_file must come
// together, and every referenced file must be readable.
func tlsProblems(section string, tls TLS) []string {
	var p []string
	if (tls.CertFile == "") != (tls.KeyFile == "") {
		p = append(p, fmt.Sprintf("%s.tls: cert_file and key_file must be set together", section))
	}
	for _, field := range []struct {
		name string
		path string
	}{
		{"cert_file", tls.CertFile},
		{"key_file", tls.KeyFile},
		{"client_ca_file", tls.ClientCAFile},
	} {
		if field.path != "" && !fileReadable(field.path) {
			p = append(p, fmt.Sprintf("%s.tls.%s %q is not readable", section, field.name, field.path))
		}
	}
	return p
}

// labelProblem returns the first problem with a label map, or "" when the
// labels are valid: names must be Prometheus label names, values non-empty.
func labelProblem(where string, labels map[string]string) string {
	for name, value := range labels {
		if !labelNamePattern.MatchString(name) {
			return fmt.Sprintf("%s: label name %q must match %s", where, name, labelNamePattern)
		}
		if value == "" {
			return fmt.Sprintf("%s: label %q has an empty value", where, name)
		}
	}
	return ""
}

// credentialsInURLProblem explains why URLs with embedded userinfo are
// rejected: credentials in a URL leak into status output and logs.
const credentialsInURLProblem = "credentials in URL are not allowed, use the username/password or api_key fields"

// listenAddressesConflict reports whether the two listen addresses bind the
// same effective endpoint. An empty host, 0.0.0.0, :: and [::] all mean the
// "any" host, so :8080 and 0.0.0.0:8080 are a conflict even though the
// strings differ.
func listenAddressesConflict(a, b string) bool {
	ha, pa := splitListen(a)
	hb, pb := splitListen(b)
	return pa == pb && ha == hb
}

// splitListen splits a listen address into a normalized host and a port.
// Addresses without a parseable host:port shape compare as raw strings.
func splitListen(addr string) (host, port string) {
	h, p, err := net.SplitHostPort(addr)
	if err != nil {
		return addr, ""
	}
	switch h {
	case "", "0.0.0.0", "::":
		h = "*"
	}
	return h, p
}

// validHTTPURL reports whether s parses as an absolute http(s) URL with a host.
func validHTTPURL(s string) bool {
	u, err := url.Parse(s)
	if err != nil || u.Host == "" {
		return false
	}
	return u.Scheme == "http" || u.Scheme == "https"
}

// urlHasCredentials reports whether the URL carries userinfo (user:pass@host).
func urlHasCredentials(s string) bool {
	u, err := url.Parse(s)
	return err == nil && u.User != nil
}

// maskURL renders a URL safe for a validation message. A URL with parsed
// userinfo keeps its masked password (redactURLCredentials). A URL without
// the "//" authority section keeps only its scheme: url.Parse stores
// everything after the colon as opaque and never reports userinfo there, so
// an "admin:secret@host" typo - the common wrong way to write a credential
// URL - would otherwise pass through with the password in the clear, and
// any text after the colon could carry credentials.
func maskURL(raw string) string {
	if u, err := url.Parse(raw); err == nil && u.User != nil {
		return redactURLCredentials(raw)
	}
	if i := strings.Index(raw, ":"); i >= 0 && !strings.HasPrefix(raw[i+1:], "//") {
		return raw[:i+1] + RedactedMarker
	}
	return raw
}

// fileReadable reports whether the path exists and can be opened for reading.
func fileReadable(path string) bool {
	f, err := os.Open(path) // #nosec G304 -- path comes from operator configuration
	if err != nil {
		return false
	}
	_ = f.Close()
	return true
}

func oneOf(value string, allowed []string) bool {
	for _, a := range allowed {
		if value == a {
			return true
		}
	}
	return false
}

func joinOr(values []string) string {
	return strings.Join(values, "|")
}

// positive reports whether d is strictly greater than zero.
func positive(d Duration) bool { return d.Duration > 0 }
