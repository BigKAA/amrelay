# amrelay

[![Go Version](https://img.shields.io/badge/go-1.25-00ADD8.svg)](https://golang.org/)
[![License](https://img.shields.io/badge/license-Apache%202.0-green.svg)](./LICENSE)

**Alert relay between Prometheus Alertmanager instances and a centralized Keep**

[Русская версия (README.ru.md)](./README.ru.md)

## Overview

**amrelay** is a Go service that relays alerts between several Prometheus Alertmanager instances and a centralized Keep (keephq). It polls the Alertmanager API (`GET /api/v2/alerts`) of every configured Alertmanager, delivers alert events to Keep, and in `fork` mode also manages Alertmanager silences through a single controlled entry point.

The service runs two independent HTTP listeners: the main API on `:8080` (silence management and the Alertmanager facade) and a telemetry server on `:8081` (metrics, probes, status endpoints, and a built-in WEB UI).

## Replica coordination

Several amrelay replicas can share one set of Alertmanagers: every target is polled by exactly one of them. The behavior is selected with the `coordination` section and applies to both relay modes:

- `coordination.type: none` (default) - the replica runs alone and owns every target.
- `coordination.type: static` - the targets are partitioned across a fixed number of replicas by shard: a replica owns the target exactly when `uint64(sha256(name)[0:8], big-endian) % shard_count == shard_index`. The rule needs no communication: every replica computes the same partition from the target names alone. Set `shard_index` (0-based) and `shard_count` per replica.

A replica that does not own a target does not poll it: the target status carries `owned: false` and the state `unowned`. It still serves the whole silence API and the Alertmanager facade - alert views and fingerprint-based silences are answered from a fresh Alertmanager fetch on such a replica, so any replica of a deployment can serve any request while exactly one of them polls.

Metric `amrelay_lease_active{target}` is 1 on the owning replica and 0 everywhere else. Two alerting rules cover a multi-replica deployment:

- `amrelay_lease_active{target} == 1 and amrelay_up{target} == 0` - the owner sees the target down;
- `sum by (target) (amrelay_lease_active) == 0` - no replica owns the target.

The `k8s` coordination type (one Lease per target, moving a target to the surviving replica within `coordination.lease_duration`) is not implemented yet.

## Status

In development, no release yet.

## Documentation

ARCHITECTURE.md and usage documentation will appear in version 0.1.0.

## License

Apache License 2.0 - see [LICENSE](./LICENSE) for details.
