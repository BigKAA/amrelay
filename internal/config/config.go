// Package config provides the configuration model and the loading chain for amrelay.
//
// Configuration is assembled in order of increasing precedence:
//
//  1. built-in defaults
//  2. YAML file (--config flag, AMRELAY_CONFIG env var, or config.yaml)
//  3. AMRELAY_* environment variables
//  4. explicitly passed command-line flags
//
// Secret values support the _FILE pattern (e.g. keep.api_key_file): after all
// sources are merged, every *_file field is read and the file content wins over
// an inline value. That keeps secrets mountable as Kubernetes Secret files.
package config

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// DefaultConfigPath is used when neither --config nor AMRELAY_CONFIG is set.
const DefaultConfigPath = "config.yaml"

// ConfigPathEnv is the environment variable that overrides the config file path.
const ConfigPathEnv = "AMRELAY_CONFIG"

// Duration wraps time.Duration so it can be loaded from Go duration strings
// ("30s", "10m", "1h") in YAML, environment variables and flags, and marshals
// back to the same string form. It also satisfies flag.Value.
type Duration struct {
	Duration time.Duration
}

// UnmarshalYAML parses a Go duration string from a YAML scalar.
func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	var s string
	if err := value.Decode(&s); err != nil {
		return fmt.Errorf("duration must be a string like 30s, got %s: %w", value.Tag, err)
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", s, err)
	}
	d.Duration = parsed
	return nil
}

// MarshalYAML renders the duration as a Go duration string ("1m30s").
func (d Duration) MarshalYAML() (any, error) {
	return d.Duration.String(), nil
}

// String renders the duration as a Go duration string.
func (d Duration) String() string { return d.Duration.String() }

// IsZero reports whether the duration is unset (0).
func (d Duration) IsZero() bool { return d.Duration == 0 }

// Set parses a Go duration string; satisfies flag.Value.
func (d *Duration) Set(s string) error {
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", s, err)
	}
	d.Duration = parsed
	return nil
}

// Config is the top-level amrelay configuration.
type Config struct {
	Mode            string   `yaml:"mode,omitempty"`             // "classic" | "fork"
	Keep            Keep     `yaml:"keep,omitempty"`             // centralized Keep connection
	Log             Log      `yaml:"log,omitempty"`              // logging settings
	PollInterval    Duration `yaml:"poll_interval,omitempty"`    // alertmanager poll period (default 30s)
	ResolveAfter    int      `yaml:"resolve_after,omitempty"`    // resolved polls before an alert is sent as resolved (default 2)
	RefreshInterval Duration `yaml:"refresh_interval,omitempty"` // full resync period, 0 = off
	// QueueSize is the event queue capacity per target, counted in events.
	// One queued event costs roughly 1 KiB of memory, so the worst-case
	// queue memory is about targets x queue_size x 1 KiB: with the default
	// of 10000 that is about 10 MiB per target. Lower it when many targets
	// share a small memory budget (the specification budget is 256 MiB for
	// the whole process).
	QueueSize       int               `yaml:"queue_size,omitempty"`       // event queue capacity (default 10000)
	ShutdownTimeout Duration          `yaml:"shutdown_timeout,omitempty"` // graceful stop budget (default 15s)
	Labels          map[string]string `yaml:"labels,omitempty"`           // labels added to every relayed event
	Coordination    Coordination      `yaml:"coordination,omitempty"`     // replica coordination, applies to both relay modes
	API             API               `yaml:"api,omitempty"`              // main HTTP server (silences, facade)
	Telemetry       Telemetry         `yaml:"telemetry,omitempty"`        // telemetry HTTP server (metrics, probes, UI)
	Targets         []Target          `yaml:"targets,omitempty"`          // alertmanager instances
	TargetsFile     string            `yaml:"targets_file,omitempty"`     // extra YAML file with targets
}

// Keep configures the connection to the centralized Keep instance.
type Keep struct {
	URL                string   `yaml:"url,omitempty"`
	APIKey             string   `yaml:"api_key,omitempty"` // secret
	APIKeyFile         string   `yaml:"api_key_file,omitempty"`
	CAFile             string   `yaml:"ca_file,omitempty"`
	InsecureSkipVerify bool     `yaml:"insecure_skip_verify,omitempty"`
	ServerName         string   `yaml:"server_name,omitempty"`
	ReconcileEnabled   *bool    `yaml:"reconcile_enabled,omitempty"`  // default true
	ReconcileInterval  Duration `yaml:"reconcile_interval,omitempty"` // default 10m
}

// IsZero hides the section in YAML when nothing is set.
func (k Keep) IsZero() bool {
	return k.URL == "" && k.APIKey == "" && k.APIKeyFile == "" && k.CAFile == "" &&
		!k.InsecureSkipVerify && k.ServerName == "" &&
		k.ReconcileEnabled == nil && k.ReconcileInterval.IsZero()
}

// ReconcileOn reports whether reconciliation runs: keep.reconcile_enabled is
// unset (the default is enabled) or set to true. It is the single definition
// of the default-enabled semantics of the flag, so validation, the
// reconciler and the wiring cannot drift apart.
func (k Keep) ReconcileOn() bool {
	return k.ReconcileEnabled == nil || *k.ReconcileEnabled
}

// Log configures structured logging.
type Log struct {
	Level  string `yaml:"level,omitempty"`  // debug | info | warn | error, default info
	Format string `yaml:"format,omitempty"` // json | text, default json
}

// IsZero hides the section in YAML when nothing is set.
func (l Log) IsZero() bool { return l.Level == "" && l.Format == "" }

// Coordination configures replica coordination. It applies to BOTH relay
// modes: classic and fork replicas alike poll only the targets they own.
type Coordination struct {
	Type string `yaml:"type,omitempty"` // none | static | k8s, default none
	// Identity is the holder identity of this replica; only the k8s type
	// uses it (the Lease holderIdentity). Empty means the OS hostname (the
	// pod name in Kubernetes). It MUST be unique per replica: two replicas
	// with one identity would both believe they hold the same Lease.
	Identity      string   `yaml:"identity,omitempty"`
	LeaseDuration Duration `yaml:"lease_duration,omitempty"` // default 30s
	Namespace     string   `yaml:"namespace,omitempty"`
	ShardIndex    int      `yaml:"shard_index,omitempty"`
	ShardCount    int      `yaml:"shard_count,omitempty"`
}

// IsZero hides the section in YAML when nothing is set.
func (c Coordination) IsZero() bool {
	return c.Type == "" && c.Identity == "" && c.LeaseDuration.IsZero() && c.Namespace == "" &&
		c.ShardIndex == 0 && c.ShardCount == 0
}

// TLS holds certificate settings for a server.
type TLS struct {
	CertFile     string `yaml:"cert_file,omitempty"`
	KeyFile      string `yaml:"key_file,omitempty"`
	ClientCAFile string `yaml:"client_ca_file,omitempty"` // API only, enables mTLS
}

// IsZero hides the section in YAML when nothing is set.
func (t TLS) IsZero() bool { return t == TLS{} }

// API configures the main HTTP server (silence management, facade).
type API struct {
	Listen string `yaml:"listen,omitempty"` // default ":8080"
	TLS    TLS    `yaml:"tls,omitempty"`
	Auth   Auth   `yaml:"auth,omitempty"`
}

// IsZero hides the section in YAML when nothing is set.
func (a API) IsZero() bool { return a.Listen == "" && a.TLS.IsZero() && a.Auth.IsZero() }

// Auth configures incoming authentication for the API server.
type Auth struct {
	Type       string   `yaml:"type,omitempty"`        // none | basic | bearer, default none
	Tokens     []string `yaml:"tokens,omitempty"`      // secret, bearer tokens
	TokensFile string   `yaml:"tokens_file,omitempty"` // one token per line
	Users      []User   `yaml:"users,omitempty"`       // basic auth users
}

// IsZero hides the section in YAML when nothing is set.
func (a Auth) IsZero() bool {
	return a.Type == "" && len(a.Tokens) == 0 && a.TokensFile == "" && len(a.Users) == 0
}

// User is a basic auth user for the API server.
type User struct {
	Username     string `yaml:"username,omitempty"`
	Password     string `yaml:"password,omitempty"` // secret
	PasswordFile string `yaml:"password_file,omitempty"`
}

// Telemetry configures the independent telemetry HTTP server.
type Telemetry struct {
	Listen          string   `yaml:"listen,omitempty"`           // default ":8081"
	UIEnabled       *bool    `yaml:"ui_enabled,omitempty"`       // default true
	RefreshInterval Duration `yaml:"refresh_interval,omitempty"` // UI auto-refresh, default 5s
	TLS             TLS      `yaml:"tls,omitempty"`
}

// IsZero hides the section in YAML when nothing is set.
func (t Telemetry) IsZero() bool {
	return t.Listen == "" && t.UIEnabled == nil && t.RefreshInterval.IsZero() && t.TLS.IsZero()
}

// UIOn reports whether the WEB UI pages are served: telemetry.ui_enabled is
// unset (the default is enabled) or set to true. It is the single
// definition of the default-enabled semantics of the flag, so the wiring
// cannot drift from the defaults - the same role Keep.ReconcileOn plays.
func (t Telemetry) UIOn() bool {
	return t.UIEnabled == nil || *t.UIEnabled
}

// Target describes one alertmanager instance to poll.
type Target struct {
	Name               string            `yaml:"name,omitempty"`
	URL                string            `yaml:"url,omitempty"` // single URL, prepended into urls on load
	URLs               []string          `yaml:"urls,omitempty"`
	Username           string            `yaml:"username,omitempty"`
	Password           string            `yaml:"password,omitempty"` // secret
	PasswordFile       string            `yaml:"password_file,omitempty"`
	BearerToken        string            `yaml:"bearer_token,omitempty"` // secret
	BearerTokenFile    string            `yaml:"bearer_token_file,omitempty"`
	Headers            map[string]string `yaml:"headers,omitempty"` // all values are secret
	CAFile             string            `yaml:"ca_file,omitempty"`
	InsecureSkipVerify bool              `yaml:"insecure_skip_verify,omitempty"`
	ServerName         string            `yaml:"server_name,omitempty"`
	Timeout            Duration          `yaml:"timeout,omitempty"`       // default 10s
	PollInterval       Duration          `yaml:"poll_interval,omitempty"` // default = global poll_interval
	Filter             string            `yaml:"filter,omitempty"`
	Labels             map[string]string `yaml:"labels,omitempty"`
	LabelConflict      string            `yaml:"label_conflict,omitempty"` // override (default) | keep
	Keep               TargetKeep        `yaml:"keep,omitempty"`
}

// TargetKeep carries per-target keep provider identity (fork mode).
type TargetKeep struct {
	ProviderID   string `yaml:"provider_id,omitempty"`
	ProviderName string `yaml:"provider_name,omitempty"`
}

// Load assembles the configuration from a YAML file, environment variables and
// command-line flags, in order of increasing precedence, resolves *_file
// secrets, normalizes targets and applies defaults.
//
// The YAML file path comes from the --config flag, then the AMRELAY_CONFIG
// environment variable, then DefaultConfigPath. Validation is a separate
// step: call Validate after Load.
func Load(args []string) (*Config, error) {
	// Flags are parsed first because --config selects the YAML file.
	fs, values := newFlagSet()
	if err := fs.Parse(args); err != nil {
		return nil, fmt.Errorf("parse flags: %w", err)
	}

	path := values.configFile
	if path == "" {
		path = os.Getenv(ConfigPathEnv)
	}
	if path == "" {
		path = DefaultConfigPath
	}

	cfg := &Config{}
	data, err := os.ReadFile(path) // #nosec G304 -- path comes from operator configuration
	if err != nil {
		return nil, fmt.Errorf("config file: %w", err)
	}
	if err := decodeYAML(data, cfg); err != nil {
		return nil, fmt.Errorf("config file %s: %w", path, err)
	}

	if err := applyEnv(cfg); err != nil {
		return nil, err
	}
	applyFlags(cfg, fs, values)

	if cfg.TargetsFile != "" {
		extra, err := loadTargetsFile(cfg.TargetsFile)
		if err != nil {
			return nil, err
		}
		cfg.Targets = append(cfg.Targets, extra...)
	}

	normalizeTargets(cfg)

	if err := resolveSecrets(cfg); err != nil {
		return nil, err
	}

	applyDefaults(cfg)
	return cfg, nil
}

// decodeYAML decodes a single YAML document rejecting unknown keys.
// An empty document leaves dst unchanged.
func decodeYAML(data []byte, dst any) error {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return sanitizeDecodeError(err)
	}
	return nil
}

// maxDecodeErrorRunes caps every problem line of a decode error. The line is
// printed to stderr before the redacting logger exists; a longer text has no
// diagnostic value and only gives a misplaced value room to leak.
const maxDecodeErrorRunes = 200

// decodeValuePattern matches the scalar yaml.v3 quotes after a type tag in a
// TypeError line: "cannot unmarshal !!str `v1-tok...` into []config.Target".
// The tag is captured, so the replacement keeps it.
var decodeValuePattern = regexp.MustCompile(`(!![A-Za-z0-9]+) ` + "`" + `[^` + "`" + `]*` + "`")

// sanitizeDecodeError rewrites a yaml.v3 decode error so it never carries a
// document value. The library echoes the offending scalar after its type tag
// (a scalar where a list is expected puts the first characters of a
// misplaced bearer token into the message) and unknown-field lines echo the
// raw key; the load error is printed to stderr before the redacting logger
// exists, so the value fragments are replaced by <redacted>, control
// characters are stripped and every problem line is capped. The line
// information stays for the diagnosis. Only *yaml.TypeError carries document
// content - parse errors quote structure, not values - so the other kinds
// pass through unchanged.
func sanitizeDecodeError(err error) error {
	var te *yaml.TypeError
	if !errors.As(err, &te) {
		return err
	}
	for i, line := range te.Errors {
		line = decodeValuePattern.ReplaceAllString(line, "$1 `"+RedactedMarker+"`")
		line = strings.Map(func(r rune) rune {
			if isControlRune(r) {
				return -1
			}
			return r
		}, line)
		if runes := []rune(line); len(runes) > maxDecodeErrorRunes {
			line = string(runes[:maxDecodeErrorRunes])
		}
		te.Errors[i] = line
	}
	return err
}

// applyEnv overrides scalar settings from AMRELAY_* environment variables.
// Only variables that are set in the environment take effect.
func applyEnv(cfg *Config) error {
	for _, b := range envBindings {
		raw := os.Getenv(b.name)
		if raw == "" {
			continue
		}
		if err := b.apply(cfg, raw); err != nil {
			return fmt.Errorf("%s: %w", b.name, err)
		}
	}
	return nil
}

// envBindings maps every supported AMRELAY_* variable to the field it sets.
var envBindings = []struct {
	name  string
	apply func(c *Config, v string) error
}{
	{"AMRELAY_MODE", setNested(func(c *Config) *string { return &c.Mode })},
	{"AMRELAY_KEEP_URL", setNested(func(c *Config) *string { return &c.Keep.URL })},
	{"AMRELAY_KEEP_API_KEY", setNested(func(c *Config) *string { return &c.Keep.APIKey })},
	{"AMRELAY_KEEP_API_KEY_FILE", setNested(func(c *Config) *string { return &c.Keep.APIKeyFile })},
	{"AMRELAY_KEEP_CA_FILE", setNested(func(c *Config) *string { return &c.Keep.CAFile })},
	{"AMRELAY_KEEP_INSECURE_SKIP_VERIFY", setBool(func(c *Config) *bool { return &c.Keep.InsecureSkipVerify })},
	{"AMRELAY_KEEP_SERVER_NAME", setNested(func(c *Config) *string { return &c.Keep.ServerName })},
	{"AMRELAY_KEEP_RECONCILE_ENABLED", setBoolPtr(func(c *Config) **bool { return &c.Keep.ReconcileEnabled })},
	{"AMRELAY_KEEP_RECONCILE_INTERVAL", setDuration(func(c *Config) *Duration { return &c.Keep.ReconcileInterval })},
	{"AMRELAY_LOG_LEVEL", setNested(func(c *Config) *string { return &c.Log.Level })},
	{"AMRELAY_LOG_FORMAT", setNested(func(c *Config) *string { return &c.Log.Format })},
	{"AMRELAY_POLL_INTERVAL", setDuration(func(c *Config) *Duration { return &c.PollInterval })},
	{"AMRELAY_RESOLVE_AFTER", setInt(func(c *Config) *int { return &c.ResolveAfter })},
	{"AMRELAY_REFRESH_INTERVAL", setDuration(func(c *Config) *Duration { return &c.RefreshInterval })},
	{"AMRELAY_QUEUE_SIZE", setInt(func(c *Config) *int { return &c.QueueSize })},
	{"AMRELAY_SHUTDOWN_TIMEOUT", setDuration(func(c *Config) *Duration { return &c.ShutdownTimeout })},
	{"AMRELAY_COORDINATION_TYPE", setNested(func(c *Config) *string { return &c.Coordination.Type })},
	{"AMRELAY_COORDINATION_IDENTITY", setNested(func(c *Config) *string { return &c.Coordination.Identity })},
	{"AMRELAY_COORDINATION_LEASE_DURATION", setDuration(func(c *Config) *Duration { return &c.Coordination.LeaseDuration })},
	{"AMRELAY_COORDINATION_NAMESPACE", setNested(func(c *Config) *string { return &c.Coordination.Namespace })},
	{"AMRELAY_COORDINATION_SHARD_INDEX", setInt(func(c *Config) *int { return &c.Coordination.ShardIndex })},
	{"AMRELAY_COORDINATION_SHARD_COUNT", setInt(func(c *Config) *int { return &c.Coordination.ShardCount })},
	{"AMRELAY_API_LISTEN", setNested(func(c *Config) *string { return &c.API.Listen })},
	{"AMRELAY_API_AUTH_TYPE", setNested(func(c *Config) *string { return &c.API.Auth.Type })},
	{"AMRELAY_TELEMETRY_LISTEN", setNested(func(c *Config) *string { return &c.Telemetry.Listen })},
	{"AMRELAY_TELEMETRY_UI_ENABLED", setBoolPtr(func(c *Config) **bool { return &c.Telemetry.UIEnabled })},
	{"AMRELAY_TELEMETRY_REFRESH_INTERVAL", setDuration(func(c *Config) *Duration { return &c.Telemetry.RefreshInterval })},
	{"AMRELAY_TARGETS_FILE", setNested(func(c *Config) *string { return &c.TargetsFile })},
}

// setNested builds a setter for a string field reached through the config.
func setNested(get func(*Config) *string) func(*Config, string) error {
	return func(c *Config, v string) error { *get(c) = v; return nil }
}

func setInt(get func(*Config) *int) func(*Config, string) error {
	return func(c *Config, v string) error {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("invalid integer %q: %w", v, err)
		}
		*get(c) = n
		return nil
	}
}

func setBool(get func(*Config) *bool) func(*Config, string) error {
	return func(c *Config, v string) error {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("invalid boolean %q: %w", v, err)
		}
		*get(c) = b
		return nil
	}
}

func setBoolPtr(get func(*Config) **bool) func(*Config, string) error {
	return func(c *Config, v string) error {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("invalid boolean %q: %w", v, err)
		}
		*get(c) = &b
		return nil
	}
}

func setDuration(get func(*Config) *Duration) func(*Config, string) error {
	return func(c *Config, v string) error {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("invalid duration %q: %w", v, err)
		}
		*get(c) = Duration{Duration: d}
		return nil
	}
}

// flagValues collects raw flag values; empty values mean "flag not passed".
type flagValues struct {
	configFile         string
	mode               string
	keepURL            string
	keepAPIKey         string
	keepAPIKeyFile     string
	keepCAFile         string
	logLevel           string
	logFormat          string
	pollInterval       Duration
	resolveAfter       int
	refreshInterval    Duration
	queueSize          int
	shutdownTimeout    Duration
	coordinationType   string
	apiListen          string
	telemetryListen    string
	telemetryUIEnabled bool
	targetsFile        string
}

// newFlagSet registers all command-line flags on a fresh flag set.
func newFlagSet() (*flag.FlagSet, *flagValues) {
	fs := flag.NewFlagSet("amrelay", flag.ContinueOnError)
	fs.SetOutput(io.Discard) // Load reports flag errors through the returned error
	v := &flagValues{}
	fs.StringVar(&v.configFile, "config", "", "path to the YAML configuration file (default config.yaml, env AMRELAY_CONFIG)")
	fs.StringVar(&v.mode, "mode", "", "relay mode: classic or fork (default classic)")
	fs.StringVar(&v.keepURL, "keep-url", "", "base URL of the centralized Keep")
	fs.StringVar(&v.keepAPIKey, "keep-api-key", "", "Keep API key (prefer api_key_file)")
	fs.StringVar(&v.keepAPIKeyFile, "keep-api-key-file", "", "file with the Keep API key (prefer api_key_file)")
	fs.StringVar(&v.keepCAFile, "keep-ca-file", "", "CA bundle for the Keep connection")
	fs.StringVar(&v.logLevel, "log-level", "", "log level: debug, info, warn, error (default info)")
	fs.StringVar(&v.logFormat, "log-format", "", "log format: json or text (default json)")
	fs.Var(&v.pollInterval, "poll-interval", "alertmanager poll period, e.g. 30s; default 30s; 0 uses the default")
	fs.IntVar(&v.resolveAfter, "resolve-after", 0, "resolved polls before sending a resolved alert; default 2; 0 uses the default")
	fs.Var(&v.refreshInterval, "refresh-interval", "full resync period, e.g. 1h; default 0 (off)")
	fs.IntVar(&v.queueSize, "queue-size", 0, "event queue capacity; default 10000; 0 uses the default")
	fs.Var(&v.shutdownTimeout, "shutdown-timeout", "graceful shutdown budget, e.g. 15s; default 15s; 0 uses the default")
	fs.StringVar(&v.coordinationType, "coordination-type", "", "coordination type: none, static or k8s (default none)")
	fs.StringVar(&v.apiListen, "api-listen", "", "listen address of the main API server (default :8080)")
	fs.StringVar(&v.telemetryListen, "telemetry-listen", "", "listen address of the telemetry server (default :8081)")
	fs.BoolVar(&v.telemetryUIEnabled, "telemetry-ui-enabled", false, "serve the built-in WEB UI on the telemetry server (default true)")
	fs.StringVar(&v.targetsFile, "targets-file", "", "YAML file with additional targets")
	return fs, v
}

// applyFlags applies values of explicitly passed flags only; unset flags never
// clobber values from YAML or environment variables.
func applyFlags(cfg *Config, fs *flag.FlagSet, v *flagValues) {
	set := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { set[f.Name] = true })

	if set["mode"] {
		cfg.Mode = v.mode
	}
	if set["keep-url"] {
		cfg.Keep.URL = v.keepURL
	}
	if set["keep-api-key"] {
		cfg.Keep.APIKey = v.keepAPIKey
	}
	if set["keep-api-key-file"] {
		cfg.Keep.APIKeyFile = v.keepAPIKeyFile
	}
	if set["keep-ca-file"] {
		cfg.Keep.CAFile = v.keepCAFile
	}
	if set["log-level"] {
		cfg.Log.Level = v.logLevel
	}
	if set["log-format"] {
		cfg.Log.Format = v.logFormat
	}
	if set["poll-interval"] {
		cfg.PollInterval = v.pollInterval
	}
	if set["resolve-after"] {
		cfg.ResolveAfter = v.resolveAfter
	}
	if set["refresh-interval"] {
		cfg.RefreshInterval = v.refreshInterval
	}
	if set["queue-size"] {
		cfg.QueueSize = v.queueSize
	}
	if set["shutdown-timeout"] {
		cfg.ShutdownTimeout = v.shutdownTimeout
	}
	if set["coordination-type"] {
		cfg.Coordination.Type = v.coordinationType
	}
	if set["api-listen"] {
		cfg.API.Listen = v.apiListen
	}
	if set["telemetry-listen"] {
		cfg.Telemetry.Listen = v.telemetryListen
	}
	if set["telemetry-ui-enabled"] {
		enabled := v.telemetryUIEnabled
		cfg.Telemetry.UIEnabled = &enabled
	}
	if set["targets-file"] {
		cfg.TargetsFile = v.targetsFile
	}
}

// loadTargetsFile reads a YAML file with targets. The file either carries a
// list under the "targets" key or is a plain list of targets.
func loadTargetsFile(path string) ([]Target, error) {
	data, err := os.ReadFile(path) // #nosec G304 -- path comes from operator configuration
	if err != nil {
		return nil, fmt.Errorf("targets file: %w", err)
	}

	var withKey struct {
		Targets []Target `yaml:"targets"`
	}
	withKeyErr := decodeYAML(data, &withKey)
	if withKeyErr == nil && len(withKey.Targets) > 0 {
		return withKey.Targets, nil
	}

	var plain []Target
	if err := decodeYAML(data, &plain); err == nil && len(plain) > 0 {
		return plain, nil
	}

	if withKeyErr != nil {
		return nil, fmt.Errorf("targets file %s: %w", path, withKeyErr)
	}
	return nil, fmt.Errorf("targets file %s: no targets found", path)
}

// normalizeTargets prepends the single url field into urls and clears it, so
// every consumer works with the urls slice only.
func normalizeTargets(cfg *Config) {
	for i := range cfg.Targets {
		t := &cfg.Targets[i]
		if t.URL != "" {
			t.URLs = append([]string{t.URL}, t.URLs...)
			t.URL = ""
		}
	}
}

// resolveSecrets reads every referenced *_file secret. The file value wins over
// an inline value; a missing or unreadable file is a load error.
func resolveSecrets(cfg *Config) error {
	if cfg.Keep.APIKeyFile != "" {
		v, err := readSecretFile(cfg.Keep.APIKeyFile)
		if err != nil {
			return fmt.Errorf("keep.api_key_file: %w", err)
		}
		cfg.Keep.APIKey = v
	}

	for i := range cfg.Targets {
		t := &cfg.Targets[i]
		if t.PasswordFile != "" {
			v, err := readSecretFile(t.PasswordFile)
			if err != nil {
				return fmt.Errorf("target %q password_file: %w", t.Name, err)
			}
			t.Password = v
		}
		if t.BearerTokenFile != "" {
			v, err := readSecretFile(t.BearerTokenFile)
			if err != nil {
				return fmt.Errorf("target %q bearer_token_file: %w", t.Name, err)
			}
			t.BearerToken = v
		}
	}

	if cfg.API.Auth.TokensFile != "" {
		lines, err := readSecretLines(cfg.API.Auth.TokensFile)
		if err != nil {
			return fmt.Errorf("api.auth.tokens_file: %w", err)
		}
		cfg.API.Auth.Tokens = lines
	}

	for i := range cfg.API.Auth.Users {
		u := &cfg.API.Auth.Users[i]
		if u.PasswordFile != "" {
			v, err := readSecretFile(u.PasswordFile)
			if err != nil {
				return fmt.Errorf("api.auth user %q password_file: %w", u.Username, err)
			}
			u.Password = v
		}
	}
	return nil
}

// readSecretFile reads a secret file and trims surrounding whitespace.
func readSecretFile(path string) (string, error) {
	data, err := os.ReadFile(path) // #nosec G304 -- path comes from operator configuration
	if err != nil {
		return "", fmt.Errorf("cannot read %q: %w", path, err)
	}
	return strings.TrimSpace(string(data)), nil
}

// readSecretLines reads one secret per non-empty line.
func readSecretLines(path string) ([]string, error) {
	data, err := os.ReadFile(path) // #nosec G304 -- path comes from operator configuration
	if err != nil {
		return nil, fmt.Errorf("cannot read %q: %w", path, err)
	}
	var out []string
	for _, line := range strings.Split(string(data), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			out = append(out, line)
		}
	}
	return out, nil
}

// applyDefaults fills in defaults for fields left unset by all sources.
func applyDefaults(cfg *Config) {
	if cfg.PollInterval.IsZero() {
		cfg.PollInterval = Duration{Duration: 30 * time.Second}
	}
	if cfg.ResolveAfter == 0 {
		cfg.ResolveAfter = 2
	}
	if cfg.QueueSize == 0 {
		cfg.QueueSize = 10000
	}
	if cfg.ShutdownTimeout.IsZero() {
		cfg.ShutdownTimeout = Duration{Duration: 15 * time.Second}
	}
	if cfg.Log.Level == "" {
		cfg.Log.Level = "info"
	}
	if cfg.Log.Format == "" {
		cfg.Log.Format = "json"
	}
	if cfg.Keep.ReconcileEnabled == nil {
		enabled := true
		cfg.Keep.ReconcileEnabled = &enabled
	}
	if cfg.Keep.ReconcileInterval.IsZero() {
		cfg.Keep.ReconcileInterval = Duration{Duration: 10 * time.Minute}
	}
	if cfg.Coordination.Type == "" {
		cfg.Coordination.Type = "none"
	}
	if cfg.Coordination.Identity == "" {
		// The holder identity defaults to the OS hostname, which in
		// Kubernetes is the pod name and unique per replica. A lookup
		// failure leaves it empty: practically impossible on Linux, and
		// the k8s coordinator reports the empty identity as its own
		// startup error instead of silently sharing one identity.
		if host, err := os.Hostname(); err == nil {
			cfg.Coordination.Identity = host
		}
	}
	if cfg.Coordination.LeaseDuration.IsZero() {
		cfg.Coordination.LeaseDuration = Duration{Duration: 30 * time.Second}
	}
	if cfg.API.Listen == "" {
		cfg.API.Listen = ":8080"
	}
	if cfg.API.Auth.Type == "" {
		cfg.API.Auth.Type = "none"
	}
	if cfg.Telemetry.Listen == "" {
		cfg.Telemetry.Listen = ":8081"
	}
	if cfg.Telemetry.UIEnabled == nil {
		enabled := true
		cfg.Telemetry.UIEnabled = &enabled
	}
	if cfg.Telemetry.RefreshInterval.IsZero() {
		cfg.Telemetry.RefreshInterval = Duration{Duration: 5 * time.Second}
	}
	for i := range cfg.Targets {
		t := &cfg.Targets[i]
		if t.Timeout.IsZero() {
			t.Timeout = Duration{Duration: 10 * time.Second}
		}
		if t.PollInterval.IsZero() {
			t.PollInterval = cfg.PollInterval
		}
		if t.LabelConflict == "" {
			t.LabelConflict = "override"
		}
	}
}
