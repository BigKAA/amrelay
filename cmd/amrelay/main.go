// Package main is the entry point of the amrelay binary.
//
// amrelay relays alerts between several Prometheus Alertmanager instances
// and a centralized Keep. The binary has three subcommands dispatched with
// the standard flag package: serve (the default when the first argument
// starts with "-", so plain "amrelay --config ..." serves), check-config
// and version; any other leading word is rejected as an unknown command.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/BigKAA/amrelay/internal/auth"
	"github.com/BigKAA/amrelay/internal/config"
	"github.com/BigKAA/amrelay/internal/coordination"
	"github.com/BigKAA/amrelay/internal/dispatcher"
	"github.com/BigKAA/amrelay/internal/facade"
	"github.com/BigKAA/amrelay/internal/limit"
	"github.com/BigKAA/amrelay/internal/logging"
	"github.com/BigKAA/amrelay/internal/poller"
	"github.com/BigKAA/amrelay/internal/reconcile"
	"github.com/BigKAA/amrelay/internal/server"
	"github.com/BigKAA/amrelay/internal/server/ui"
	"github.com/BigKAA/amrelay/internal/silences"
	"github.com/BigKAA/amrelay/internal/state"
	"github.com/BigKAA/amrelay/internal/status"
)

// The build stamps, overridden at build time with
// -ldflags "-X main.version=... -X main.commit=... -X main.buildDate=...".
// Unset values stay "unknown", never empty: the version output and the
// /api/v1/status/buildinfo endpoint must always carry all four fields.
var (
	version   = "dev"
	commit    = "unknown"
	buildDate = "unknown"
)

func main() {
	// The signal channel is registered exactly once, inside dispatch: two
	// concurrent registrations would deliver a single SIGINT to both sinks,
	// the first signal could occupy the single buffer slot of dispatch's
	// channel, and the second Ctrl+C would be dropped. dispatch's context
	// parameter remains the cancellation path for orchestrators and tests.
	if code := dispatch(context.Background(), os.Args[1:], os.Stdout, os.Stderr); code != 0 {
		os.Exit(code)
	}
}

// dispatch routes to a subcommand. serve is the default when the first
// argument starts with "-" (flags), so plain "amrelay --config ..." serves.
// A first argument that is neither a known subcommand nor a flag is an error:
// a typo like "chekc-config" must not silently start the relay.
func dispatch(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	run := func(args []string) int {
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
		defer signal.Stop(ch)
		return runServe(ctx, ch, args, stdout, stderr)
	}
	if len(args) > 0 {
		switch args[0] {
		case "serve":
			return run(args[1:])
		case "check-config":
			return runCheckConfig(args[1:], stdout, stderr)
		case "version":
			return runVersion(stdout)
		case "help", "-h", "--help":
			printUsage(stdout)
			return 0
		}
		if !strings.HasPrefix(args[0], "-") {
			_, _ = fmt.Fprintf(stderr, "unknown command %q\n", args[0])
			printUsage(stderr)
			return 1
		}
	}
	return run(args)
}

// printUsage writes a short usage summary.
func printUsage(w io.Writer) {
	_, _ = fmt.Fprintf(w, "amrelay version %s\n", version)
	_, _ = fmt.Fprintf(w, "\nUsage:\n  amrelay [serve] [flags]      run the relay\n")
	_, _ = fmt.Fprintf(w, "  amrelay check-config [flags] validate the configuration and print it redacted\n")
	_, _ = fmt.Fprintf(w, "  amrelay version              print the version\n")
}

// runVersion prints the build stamps: the version line first, then the
// commit, the build date and the Go version of the binary - the same four
// fields /api/v1/status/buildinfo serves.
func runVersion(w io.Writer) int {
	_, _ = fmt.Fprintf(w, "amrelay version %s\n", version)
	_, _ = fmt.Fprintf(w, "commit %s\n", commit)
	_, _ = fmt.Fprintf(w, "build date %s\n", buildDate)
	_, _ = fmt.Fprintf(w, "go version %s\n", runtime.Version())
	return 0
}

// runCheckConfig validates the configuration referenced by args. It prints
// the redacted effective configuration to stdout on success (exit 0) or the
// list of problems to stderr on failure (exit 1).
func runCheckConfig(args []string, stdout, stderr io.Writer) int {
	out, err := checkConfig(args)
	if err != nil {
		if isHelpRequest(err) {
			printUsage(stdout)
			return 0
		}
		_, _ = fmt.Fprintf(stderr, "amrelay check-config: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprint(stdout, out)
	return 0
}

// isHelpRequest reports whether err comes from -h/--help flag parsing.
func isHelpRequest(err error) bool {
	return errors.Is(err, flag.ErrHelp)
}

// checkConfig loads and validates the configuration referenced by args.
// On success it returns the redacted effective configuration as YAML; on
// failure it returns an error listing every problem found.
func checkConfig(args []string) (string, error) {
	cfg, err := loadValidatedConfig(args)
	if err != nil {
		return "", err
	}
	return renderRedactedConfig(cfg)
}

// renderRedactedConfig renders the effective configuration as YAML with
// every secret replaced by <redacted> and every *_file path visible. Both
// check-config and the /api/v1/status/config endpoint serve this exact
// text, so the two surfaces cannot drift apart (section 7).
func renderRedactedConfig(cfg *config.Config) (string, error) {
	data, err := yaml.Marshal(cfg.Redacted())
	if err != nil {
		return "", fmt.Errorf("render redacted configuration: %w", err)
	}
	return string(data), nil
}

// loadValidatedConfig assembles the configuration from all sources and
// validates it.
func loadValidatedConfig(args []string) (*config.Config, error) {
	cfg, err := config.Load(args)
	if err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// runServe loads and validates the configuration, builds the logger with the
// configured secret values, then starts the servers: telemetry first with
// readiness turning true once it is up and the coordination channel is
// established, then the API server, then the event dispatcher, then the
// replica coordinator and the per-target poller whose Events callback feeds
// the dispatcher (the coordinator hands every owned target to the poller
// through the Acquired hook). The status collector is built before
// telemetry and bound to the working components once they all exist, so the
// status endpoints answer from the first second (FR-O3). On an interruption
// signal readiness turns false at once, the poller stops first (its
// requests are cancelled through the poller context; its work is what the
// coordinator's ownership guards), the coordinator context is cancelled in
// parallel with the dispatcher drain (in k8s mode that cancellation
// releases the Leases, FR-H5), the dispatcher drains its queues within
// shutdown_timeout, the API server shuts down within the same budget, and
// telemetry stops last.
func runServe(ctx context.Context, signals <-chan os.Signal, args []string, stdout, stderr io.Writer) int {
	cfg, err := loadValidatedConfig(args)
	if err != nil {
		if isHelpRequest(err) {
			printUsage(stdout)
			return 0
		}
		_, _ = fmt.Fprintf(stderr, "amrelay serve: %v\n", err)
		return 1
	}

	logger := logging.New(cfg.Log.Level, cfg.Log.Format, cfg.SecretValues())
	slog.SetDefault(logger)

	// The status collector feeds the status endpoints and the status
	// gauges on /metrics (FR-O1, FR-O4). It is built before the telemetry
	// server and receives the working components later through Attach:
	// until then the endpoints answer zero targets and a Keep connection
	// in state unknown, which is what a scrape during startup must see.
	collector := status.New(time.Now(), status.Build{
		Version:   version,
		Commit:    commit,
		BuildDate: buildDate,
		GoVersion: runtime.Version(),
	})
	// The effective configuration is rendered once, with every secret
	// replaced by <redacted> and every *_file path visible (section 7);
	// /api/v1/status/config serves this exact text.
	configYAML, err := renderRedactedConfig(cfg)
	if err != nil {
		logger.Error("cannot render the redacted configuration", "error", err)
		return 1
	}

	// The authenticator guards every route of the main API server; the
	// telemetry server stays unauthenticated by design. Construction cannot
	// fail for a validated configuration - the error path exists for
	// hand-built or hand-edited configurations and follows the usual
	// cannot-start exit.
	authenticator, err := auth.New(cfg.API.Auth)
	if err != nil {
		logger.Error("cannot start api server", "error", err)
		return 1
	}

	// Fork-mode incompatibility warnings, once each at startup: the facade
	// callers are keep's Prometheus provider, which authenticates with basic
	// auth only and presents no client certificate. A bearer-only facade or
	// an mTLS API rejects that provider before the relay can do its job, and
	// the operator must see it at start, not as a mysterious 401 later.
	if cfg.Mode == state.ModeFork {
		if cfg.API.Auth.Type == auth.TypeBearer {
			logger.Warn("the fork's Prometheus provider can only authenticate with basic auth; the facade will reject it with 401")
		}
		if cfg.API.TLS.ClientCAFile != "" {
			logger.Warn("the fork's Prometheus provider presents no client certificate; client_ca_file will reject it during the TLS handshake",
				"client_ca_file", cfg.API.TLS.ClientCAFile)
		}
	}

	// Readiness (FR-O2): the configuration is loaded here, so the two
	// conditions that remain are telemetry being up and the coordination
	// channel being established. Both are plain atomics: the coordinator's
	// Connected hook sets coordinationReady from its goroutine (for none
	// and static at the start of Run; in k8s mode only after the
	// Kubernetes API answered), and the telemetry goroutine reads both.
	started := &atomic.Bool{}
	coordinationReady := &atomic.Bool{}
	ready := func() bool { return started.Load() && coordinationReady.Load() }

	// The built-in WEB UI reads the status endpoints of the same telemetry
	// server (FR-W). It is built and mounted BEFORE the server starts: the
	// routes belong before Start (mutating a serving mux is unsafe), and a
	// build failure must stop the process before anything serves.
	// telemetry.ui_enabled false registers nothing (FR-W8), so /, /config
	// and /static/* answer 404 while the status endpoints and /metrics stay.
	uiPages, err := ui.New(ui.Options{
		Enabled:         cfg.Telemetry.UIOn(),
		RefreshInterval: cfg.Telemetry.RefreshInterval.Duration,
		Version:         version,
	})
	if err != nil {
		logger.Error("cannot build web ui", "error", err)
		return 1
	}

	// Telemetry first: constructed and started before anything else, it is
	// the dependency-free server (FR-O3). The status collector binds late
	// through Attach, so the endpoints answer from the very first second.
	telemetry, err := server.NewTelemetry(server.TelemetryOptions{
		Listen:     cfg.Telemetry.Listen,
		Ready:      ready,
		CertFile:   cfg.Telemetry.TLS.CertFile,
		KeyFile:    cfg.Telemetry.TLS.KeyFile,
		Logger:     logger,
		Collector:  collector,
		ConfigYAML: configYAML,
	})
	if err != nil {
		logger.Error("cannot start telemetry server", "error", err)
		return 1
	}
	uiPages.Mount(telemetry)
	telemetry.Start()
	started.Store(true) // telemetry is up; readiness waits for the coordinator's Connected
	logger.Info("telemetry server started", "addr", telemetry.Addr().String())

	// Everything below is constructed before it is started: the API routes
	// must all be registered before api.Start (mutating a serving mux is
	// unsafe), and the route handlers need the poller and the dispatcher,
	// so the working components are built while both servers are still
	// dark. failStart is the one failure path of that phase: it stops what
	// is already serving and exits. The dispatcher is deliberately NOT shut
	// down there - on every path below it is constructed but never started,
	// so it has no queues to drain and its Shutdown would only re-drain
	// events that were never enqueued (the poller that produces them starts
	// later). The same holds for the coordinator and the poller: both are
	// constructed here and their Run loops start only after api.Start, so
	// nothing of theirs can be left running behind a failStart.
	var api *server.API
	failStart := func(message string, err error) int {
		logger.Error(message, "error", err)
		started.Store(false)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout.Duration)
		defer cancel()
		if api != nil {
			// A constructed API server is shut down whether it was started
			// or not: Shutdown closes the bound listener either way.
			_ = api.Shutdown(shutdownCtx)
		}
		_ = telemetry.Shutdown(shutdownCtx)
		return 1
	}

	api, err = server.NewAPI(server.APIOptions{
		Listen:       cfg.API.Listen,
		CertFile:     cfg.API.TLS.CertFile,
		KeyFile:      cfg.API.TLS.KeyFile,
		ClientCAFile: cfg.API.TLS.ClientCAFile,
		Authenticate: authenticator.Wrap,
		Logger:       logger,
	})
	if err != nil {
		return failStart("cannot start api server", err)
	}

	// One Keep client serves the event delivery and the reconciliation
	// queries: all targets talk to the same Keep, so one connection pool and
	// one request budget serve both. It is built before the dispatcher and
	// the poller, so a broken TLS setup or URL fails here, before any worker
	// starts - the same point where dispatcher.New used to surface it
	// through the default sender factory.
	client, err := dispatcher.NewKeepClient(cfg, "amrelay/"+version)
	if err != nil {
		return failStart("cannot start keep client", err)
	}

	// The dispatcher delivers the alert events to Keep: one worker per
	// target with a bounded queue. It is started only after the API server,
	// so the first batch never finds it unprepared while the routes are
	// already live. The delivery route follows the relay mode: classic posts
	// webhook messages, fork posts Keep-native DTO lists (dispatcher.New
	// derives both from cfg.Mode). Every target shares the client above.
	d, err := dispatcher.New(dispatcher.Options{
		Config:    cfg,
		Registry:  telemetry.Registry(),
		Logger:    logger,
		NewSender: dispatcher.SharedSender(client),
	})
	if err != nil {
		return failStart("cannot start dispatcher", err)
	}

	// The reconciler closes the alerts Keep still shows as active while
	// Alertmanager no longer reports them (FR-R1). It is built once and its
	// AfterPoll is handed to the poller: the step runs inline in each target
	// goroutine right after a successful poll, so there is nothing to stop
	// or drain at shutdown - it uses the poller context. It queries Keep
	// through the same client the dispatcher delivers with. Targets without
	// keep.provider_id have the step disabled (FR-R3): the reconciler marks
	// them in its status, and one warning per such target is logged here at
	// startup. With keep.reconcile_enabled false the whole step is off and
	// the poller gets no hook at all.
	var reconcileHook func(ctx context.Context, target string, tracked func() map[string]struct{}, emit func([]state.Event))
	var acquireHook func(target string)
	// reconcilerSource stays nil when the step is switched off: the status
	// collector then reports every target as disabled with the reason.
	var reconcilerSource status.ReconcileSource
	if cfg.Keep.ReconcileOn() {
		rec, err := reconcile.New(reconcile.Options{
			Config:   cfg,
			Client:   client,
			Registry: telemetry.Registry(),
			Logger:   logger,
		})
		if err != nil {
			return failStart("cannot start reconciler", err)
		}
		reconcileHook = rec.AfterPoll
		reconcilerSource = rec
		// The reconciliation runs at start (FR-R1) also under coordination:
		// the OnAcquired hook forces the step on the first successful poll
		// of every new ownership session, so a target that moved here from
		// another replica is reconciled at once.
		acquireHook = rec.Trigger
		for _, t := range cfg.Targets {
			if t.Keep.ProviderID == "" {
				logger.Warn("reconciliation disabled for target; keep.provider_id is not set", "target", t.Name)
			}
		}
	} else {
		logger.Info("reconciliation is disabled; keep.reconcile_enabled is false")
	}

	// The poller produces the alert events: one goroutine per target, with
	// the metrics on the telemetry registry. Its batches go into the
	// dispatcher queue; drops are counted and logged by the dispatcher. A
	// coordinator always exists (a coordination type is always configured),
	// so the poller always runs coordinated: it starts every target unowned
	// and waits for the coordinator's grant.
	p, err := poller.New(poller.Options{
		Config:      cfg,
		Registry:    telemetry.Registry(),
		Logger:      logger,
		UserAgent:   "amrelay/" + version,
		Coordinated: true,
		OnAcquired:  acquireHook,
		Events: func(target string, batch []state.Event) {
			logger.Debug("events batch enqueued", "target", target, "events", len(batch), "accepted", d.Enqueue(target, batch))
		},
		Reconcile: reconcileHook,
	})
	if err != nil {
		return failStart("cannot start poller", err)
	}

	// The coordinator decides which targets this replica owns (FR-H). Its
	// hooks hand every grant and every loss straight to the poller, whose
	// callbacks return at once and never block (the poller contract). The
	// Connected hook completes the readiness gate; in k8s mode the factory
	// resolves the namespace and the in-cluster client, and a failure to do
	// so (for example outside a cluster) exits through failStart.
	coordinator, err := coordination.New(coordination.Options{
		Config: cfg,
		Hooks: coordination.Hooks{
			Acquired:  p.Acquired,
			Lost:      p.Lost,
			Connected: func() { coordinationReady.Store(true) },
		},
		Registry: telemetry.Registry(),
		Logger:   logger,
		Identity: cfg.Coordination.Identity,
	})
	if err != nil {
		return failStart("cannot start coordinator", err)
	}

	// Everything the status endpoints report exists now: bind the sources.
	// The call happens BEFORE api.Start, so the first scrape after the
	// servers come up already sees the real target list (FR-O3).
	collector.Attach(status.Sources{
		Targets:    targetNames(cfg),
		Poller:     p,
		Dispatcher: d,
		Reconciler: reconcilerSource,
		KeepURL:    cfg.Keep.URL,
		Mode:       cfg.Mode,
		Coordination: func() (coordination.Info, bool) {
			return coordinator.Describe(), coordinator.Ready()
		},
	})

	// Fork mode adds the silence management API and the Alertmanager facade
	// to the API server (FR-S6, FR-S8): classic mode registers none of
	// these routes, so /api/v1/* and /am/* answer the mux's own 404 there.
	// Both surfaces call the same Alertmanager upstreams and buffer whole
	// answers, so they share ONE process-wide upstream limiter: the combined
	// width of facade forwards and silence API calls stays bounded by a
	// single number.
	if cfg.Mode == state.ModeFork {
		upstreamLimiter := limit.New(limit.MaxConcurrentForwards)
		silenceAPI, err := silences.New(silences.Options{
			Poller:   p,
			Registry: telemetry.Registry(),
			Logger:   logger,
			Limiter:  upstreamLimiter,
		})
		if err != nil {
			return failStart("cannot start silence api", err)
		}
		facadeHandler, err := facade.New(facade.Options{
			Poller:   p,
			Registry: telemetry.Registry(),
			Logger:   logger,
			Limiter:  upstreamLimiter,
		})
		if err != nil {
			return failStart("cannot start facade", err)
		}
		silenceAPI.Register(api)
		facadeHandler.Mount(api)
	}

	// Registration is complete: bring the components up in order - API
	// first (its listener is already bound, requests queued during startup
	// simply wait), then the dispatcher, then the coordinator (its grants
	// reach the poller through the Acquired hooks even before the poller
	// goroutines start: a grant received while a target waits is observed
	// at once), then the poller.
	api.Start()
	logger.Info("api server started", "addr", api.Addr().String())
	d.Start()

	coordCtx, cancelCoord := context.WithCancel(ctx)
	defer cancelCoord()
	coordDone := make(chan struct{})
	go func() {
		defer close(coordDone)
		coordinator.Run(coordCtx)
	}()

	owned := 0
	for _, t := range cfg.Targets {
		if coordinator.Owns(t.Name) {
			owned++
		}
	}
	// The wiring log stays at the type and the target counts: the k8s
	// coordinator logs the resolved namespace, identity and lease duration
	// itself at the start of Run, and for none/static the identity and the
	// lease duration play no role.
	logger.Info("coordination started",
		"type", cfg.Coordination.Type,
		"owned", owned,
		"targets", len(cfg.Targets))

	pollCtx, cancelPoll := context.WithCancel(ctx)
	defer cancelPoll()
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		p.Run(pollCtx)
	}()

	logger.Info("amrelay running", "mode", cfg.Mode, "targets", len(cfg.Targets))

	// Wait for the first stop request: context cancellation (orchestrators,
	// tests) or SIGINT/SIGTERM (operators) delivered through the channel
	// registered by dispatch.
	signalled := false
	select {
	case <-ctx.Done():
		// A caller may cancel the context and deliver a signal at the same
		// moment (orchestrator stop while an operator presses Ctrl+C): both
		// select cases become ready and the select may wake on either side.
		// Re-check the buffered channel without blocking so the second-signal
		// fast exit still arms. A pure context cancellation (orchestrator,
		// tests) finds nothing in the channel and keeps the drain-to-completion
		// contract.
		select {
		case <-signals:
			signalled = true
		default:
		}
	case <-signals:
		signalled = true
	}

	started.Store(false) // readiness flips at once; liveness stays up
	logger.Info("shutdown signal received")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout.Duration)
	defer cancel()
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		// The poller stops first: it is the producer of alert events, and
		// its work is exactly what the ownership guards - everything it does
		// for a target must be finished before the coordinator releases
		// anything (in k8s mode the Lease, FR-H5), or the target's new owner
		// would start while this replica is still acting on it. client-go
		// documents the same rule for ReleaseOnCancel: all code guarded by
		// the Lease must have completed before the context is cancelled.
		// The poller's requests are bound to pollCtx, so a hanging
		// Alertmanager cannot delay the stop; the wait is bounded by the
		// shutdown budget anyway.
		cancelPoll()
		select {
		case <-pollDone:
		case <-shutdownCtx.Done():
			// Only a real budget exhaustion is worth a warning: the
			// second-signal fast exit cancels this context on the way out
			// while the poller is still finishing its normal stop.
			if errors.Is(shutdownCtx.Err(), context.DeadlineExceeded) {
				logger.Warn("poller did not stop within the shutdown budget")
			}
		}
		// The coordinator is cancelled next, and its Run returns in parallel
		// with the dispatcher drain: in k8s mode this cancellation releases
		// the Leases (FR-H5), and such a release can take up to the renew
		// deadline when the Kubernetes API hangs, so it must not eat the
		// drain budget. The bounded wait below only confirms the stop.
		cancelCoord()
		// The dispatcher drains: it is the consumer of the events the
		// poller just stopped producing. It keeps delivering within the
		// remaining budget; when the budget ends, the leftovers are counted
		// as failed with reason shutdown and logged per target by the
		// dispatcher itself.
		if err := d.Shutdown(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
			logger.Warn("dispatcher did not drain within the shutdown budget")
		}
		select {
		case <-coordDone:
		case <-shutdownCtx.Done():
			if errors.Is(shutdownCtx.Err(), context.DeadlineExceeded) {
				logger.Warn("coordinator did not stop within the shutdown budget")
			}
		}
		if err := api.Shutdown(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
			// context.Canceled is not a failure: the second-signal fast exit
			// cancels this context through the deferred cancel on its way to
			// exit 130, and that must stay quiet.
			logger.Warn("api server shutdown", "error", err)
		}
		if err := telemetry.Shutdown(shutdownCtx); err != nil && !errors.Is(err, context.Canceled) {
			logger.Warn("telemetry server shutdown", "error", err)
		}
	}()

	// A second SIGINT/SIGTERM while the graceful shutdown is still waiting
	// exits at once with the conventional 130 instead of draining the whole
	// shutdown budget.
	if signalled {
		select {
		case <-shutdownDone:
		case sig := <-signals:
			logger.Warn("second signal received; exiting immediately", "signal", sig.String())
			return 130
		}
	}
	<-shutdownDone

	logger.Info("amrelay stopped")
	return 0
}

// targetNames lists the configured target names in configuration order;
// the status collector keeps this order in every snapshot.
func targetNames(cfg *config.Config) []string {
	names := make([]string, len(cfg.Targets))
	for i, t := range cfg.Targets {
		names[i] = t.Name
	}
	return names
}
