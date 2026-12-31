// Package coordination decides which targets of the configuration this
// replica polls and reports the ownership transitions to the poller (FR-H).
//
// Types (coordination.type): "none" - the replica runs alone and owns every
// configured target (FR-H4). "static" - the targets are partitioned across a
// fixed number of replicas by shard: a replica owns the target exactly when
// uint64(sha256(name)[0:8], big-endian) % shard_count == shard_index
// (FR-H3), so every target has exactly one owner while every replica is up.
// "k8s" - one Kubernetes Lease per target through client-go leader election
// (FR-H2): the Lease lives in the configured namespace and is named
// amrelay-<sha256(target)[0:16 hex]>, a replica owns the target while it
// renews the Lease, and the other replicas keep serving the API and stand
// ready to take the target over within lease_duration.
//
// The static rule above is deterministic and needs no communication: every
// replica computes the same partition from the target names alone. Target
// names are unique by configuration validation, so every target lands in
// exactly one shard. An unknown target (not in the configuration) is never
// owned. Zero configured targets is valid: the replica owns nothing.
//
// none and static ownership never changes at runtime, so these types never
// call Hooks.Lost and Ready is true from construction. Run reports Connected
// once, hands every owned target to Hooks.Acquired in configuration order,
// then blocks until the context is done. The k8s coordinator establishes the
// channel first (Ready stays false until the Kubernetes API answered) and
// reports ownership through the elector callbacks afterwards.
package coordination

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"

	"k8s.io/client-go/kubernetes"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BigKAA/amrelay/internal/config"
)

// Coordination types, the values of coordination.type.
const (
	TypeNone   = "none"
	TypeStatic = "static"
	TypeK8s    = "k8s"
)

// Hooks receives the ownership transitions of this replica. The callbacks run
// on the coordinator's goroutines; they must return at once, never block, and
// must be idempotent (a later k8s coordinator may report one loss twice).
type Hooks struct {
	// Acquired is called when this replica becomes the owner of the target.
	Acquired func(target string)
	// Lost is called when this replica loses the target; the poller must
	// stop polling it and clear its state. Never called by none and static.
	Lost func(target string)
	// Connected is called once when the coordination channel is
	// established; the readiness gate of the wiring hangs off it.
	Connected func()
}

// Info is the static description of a coordinator, served by the status
// endpoints (FR-O4). The readiness is deliberately not part of it: it
// changes at runtime and is read separately through Ready.
type Info struct {
	// Type is the coordination type: none, static or k8s.
	Type string
	// Identity is the resolved holder identity of this replica. It comes
	// from the configuration or, in k8s mode, from the OS hostname.
	Identity string
	// Namespace is the Lease namespace of the k8s type; empty for none and
	// static, which have no namespace.
	Namespace string
}

// Coordinator decides target ownership for one replica and reports the
// transitions through the hooks.
type Coordinator interface {
	// Owns reports whether this replica owns the target. An unknown target
	// (not in the configuration) is never owned.
	Owns(target string) bool
	// Ready reports whether the coordination channel is established. For
	// none and static that is always true; the k8s coordinator reports
	// false until the Kubernetes API answered (FR-O2).
	Ready() bool
	// Describe returns the static description of this coordinator for the
	// status endpoints: the type, the resolved identity and, for k8s, the
	// Lease namespace. It is safe to call from any goroutine.
	Describe() Info
	// Run blocks until ctx is done. It fires the Connected and Acquired
	// hooks first; a context that is already cancelled skips them, because
	// the process is stopping and the poller must not start sessions it
	// would drop at once.
	Run(ctx context.Context)
}

// Options configures the coordinator.
type Options struct {
	// Config is the validated configuration; the coordination section and
	// the target list are used. Required.
	Config *config.Config
	// Hooks receive the ownership transitions; nil callbacks are skipped.
	Hooks Hooks
	// Logger receives lifecycle logs; nil uses slog.Default().
	Logger *slog.Logger
	// Registry receives amrelay_lease_active; nil disables metrics.
	Registry prometheus.Registerer
	// Identity overrides the holder identity of the configuration; for
	// tests. Only the k8s type uses it.
	Identity string
	// Client overrides the Kubernetes client the k8s coordinator talks to
	// (tests use k8s.io/client-go/kubernetes/fake). Nil means: build the
	// in-cluster client with rest.InClusterConfig() and
	// kubernetes.NewForConfig; outside a cluster that fails with an error
	// naming the problem. Only the k8s type uses it.
	Client kubernetes.Interface
	// Namespace overrides the Lease namespace of the k8s coordinator.
	// Empty means: coordination.namespace from the configuration, else the
	// namespace projected into the pod's service account; an error when
	// neither is available. Only the k8s type uses it.
	Namespace string
}

// New builds the coordinator for the configured coordination type. Errors
// name the problem and cover the cases configuration validation normally
// catches, so a hand-built configuration cannot panic here: a nil config,
// an unknown type, a static shard outside [0, shard_count), a k8s client or
// namespace that cannot be resolved outside a cluster, and a duplicate
// metric registration.
func New(opts Options) (Coordinator, error) {
	if opts.Config == nil {
		return nil, errors.New("coordination: config is required")
	}
	cfg := opts.Config

	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	identity := opts.Identity
	if identity == "" {
		identity = cfg.Coordination.Identity
	}

	switch cfg.Coordination.Type {
	case TypeNone:
	case TypeStatic:
		if cfg.Coordination.ShardCount < 1 {
			return nil, fmt.Errorf("coordination: shard_count must be >= 1 for static coordination, got %d", cfg.Coordination.ShardCount)
		}
		if cfg.Coordination.ShardIndex < 0 || cfg.Coordination.ShardIndex >= cfg.Coordination.ShardCount {
			return nil, fmt.Errorf("coordination: shard_index must be in [0, %d) for shard_count %d, got %d",
				cfg.Coordination.ShardCount, cfg.Coordination.ShardCount, cfg.Coordination.ShardIndex)
		}
	case TypeK8s:
		return newK8sCoordinator(opts, logger, identity)
	default:
		return nil, fmt.Errorf("coordination: unknown type %q, want %q, %q or %q",
			cfg.Coordination.Type, TypeNone, TypeStatic, TypeK8s)
	}

	// The partition is computed once from the target names: with none every
	// target is owned, with static the shard rule decides. The order slice
	// keeps the configuration order of the Acquired handover.
	names := make([]string, len(cfg.Targets))
	owned := make(map[string]bool, len(cfg.Targets))
	for i := range cfg.Targets {
		name := cfg.Targets[i].Name
		names[i] = name
		if cfg.Coordination.Type == TypeNone || shardMatches(name, cfg.Coordination.ShardIndex, cfg.Coordination.ShardCount) {
			owned[name] = true
		}
	}

	metrics, err := newLeaseMetrics(opts.Registry, names)
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		metrics.set(name, owned[name])
	}

	return &fixedCoordinator{
		coordType: cfg.Coordination.Type,
		identity:  identity,
		logger:    logger,
		hooks:     opts.Hooks,
		owned:     owned,
		order:     names,
	}, nil
}

// shardOf maps a target name onto the first 64 bits of its SHA-256 digest,
// big-endian; the shard is that value modulo the replica count. See the
// package comment for the full rule.
func shardOf(name string) uint64 {
	sum := sha256.Sum256([]byte(name))
	return binary.BigEndian.Uint64(sum[:8])
}

// shardMatches reports whether the target belongs to this replica's shard.
// The factory validated the static settings before calling; the explicit
// bounds keep the conversions overflow-free for any future hand-built path.
func shardMatches(name string, shardIndex, shardCount int) bool {
	if shardCount <= 0 || shardIndex < 0 {
		return false
	}
	return shardOf(name)%uint64(shardCount) == uint64(shardIndex)
}

// fixedCoordinator serves the none and static types: the ownership is fully
// decided at construction and never changes, so Run only reports the hooks
// and waits.
type fixedCoordinator struct {
	coordType string
	identity  string // the resolved holder identity; none and static never use it
	logger    *slog.Logger
	hooks     Hooks
	owned     map[string]bool
	order     []string // target names in configuration order
}

// Owns reports the membership computed at construction; an unknown target is
// never owned.
func (c *fixedCoordinator) Owns(target string) bool { return c.owned[target] }

// Ready is true from construction: none and static have no channel to
// establish.
func (c *fixedCoordinator) Ready() bool { return true }

// Describe reports the type and the identity resolved at construction; none
// and static have no namespace.
func (c *fixedCoordinator) Describe() Info {
	return Info{Type: c.coordType, Identity: c.identity}
}

// Run reports the channel as established, hands every owned target to
// Acquired in configuration order and blocks until ctx is done. Lost is
// never called: none and static ownership cannot change at runtime.
func (c *fixedCoordinator) Run(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	if c.hooks.Connected != nil {
		c.hooks.Connected()
	}
	for _, name := range c.order {
		if c.owned[name] && c.hooks.Acquired != nil {
			c.hooks.Acquired(name)
		}
	}
	<-ctx.Done()
}
