# amrelay

[![Go Version](https://img.shields.io/badge/go-1.25-00ADD8.svg)](https://golang.org/)
[![License](https://img.shields.io/badge/license-Apache%202.0-green.svg)](./LICENSE)

**Alert relay between Prometheus Alertmanager instances and a centralized Keep**

[Русская версия (README.ru.md)](./README.ru.md)

## Overview

**amrelay** is a Go service that relays alerts between several Prometheus Alertmanager instances and a centralized Keep (keephq). It polls the Alertmanager API (`GET /api/v2/alerts`) of every configured Alertmanager, delivers alert events to Keep, and in `fork` mode also manages Alertmanager silences through a single controlled entry point.

The service runs two independent HTTP listeners: the main API on `:8080` (silence management and the Alertmanager facade) and a telemetry server on `:8081` (metrics, probes, status endpoints, and a built-in WEB UI).

## Replica coordination

Several amrelay replicas can share one set of Alertmanagers: while every replica is up, every target is polled by exactly one of them. When a replica is down, nobody polls the targets it owned - the second alerting rule below catches exactly that. The behavior is selected with the `coordination` section and applies to both relay modes:

- `coordination.type: none` (default) - the replica runs alone and owns every target.
- `coordination.type: static` - the targets are partitioned across a fixed number of replicas by shard: a replica owns the target exactly when `uint64(sha256(name)[0:8], big-endian) % shard_count == shard_index`. The rule needs no communication: every replica computes the same partition from the target names alone. Set `shard_index` (0-based) and `shard_count` per replica.

A replica that does not own a target does not poll it: the target status carries `owned: false` and the state `unowned`. It still serves the whole silence API and the Alertmanager facade - alert views and fingerprint-based silences are answered from a fresh Alertmanager fetch on such a replica, so any replica of a deployment can serve any request while exactly one of them polls.

The owning replica answers alert views from its published snapshot without I/O. Right after a handover that snapshot is still empty: until the first successful poll of the new session an alert view is empty and a fingerprint-based silence answers 404 `unknown fingerprint`, where a replica that does not own the target would fetch fresh. The window closes with the first poll, which starts at once after the grant.

Metric `amrelay_lease_active{target}` is 1 on the owning replica and 0 everywhere else. Two alerting rules cover a multi-replica deployment:

- `amrelay_lease_active{target} == 1 and amrelay_up{target} == 0` - the owner sees the target down;
- `sum by (target) (amrelay_lease_active) == 0` - no replica owns the target.

### Coordination type `k8s`

`coordination.type: k8s` elects one owner per target through a Kubernetes `coordination.k8s.io/v1` Lease, so replicas can join, leave and crash without a fixed partition:

```yaml
coordination:
  type: k8s
  # lease_duration: 30s          # D: renewal every D/3, loss after 2D/3 (whole seconds)
  # namespace: amrelay            # default: the pod's service account namespace
  # identity: amrelay-0           # default: the OS hostname (the pod name)
```

- One Lease per target, named `amrelay-<sha256(target)[:16 hex]>` (`billing` -> `amrelay-0c95c7ece1ce1a97`, `network` -> `amrelay-3009be769fb8f956`, `payments` -> `amrelay-df384ae97c77ad30`). The name is deterministic, so RBAC can be scoped with precomputed `resourceNames`. The Lease carries the `amrelay.target` label with the target name (`kubectl get leases -l amrelay.target=billing`); it is a label rather than an annotation because client-go's `LeaseLock` propagates labels from the lock metadata, not annotations.
- The replica owns the target while it renews the Lease. With `coordination.lease_duration` = D (default 30 s, a whole number of seconds - client-go writes the same number of seconds into the Lease object): renewals every D/3 (10 s), the target is lost when renewals fail for 2D/3 (20 s), and `coordination.identity` is the Lease holder identity. It MUST be unique per replica (the default pod name is). Every request the coordinator issues to the API server, the readiness probe included, is bounded by one retry period (D/3; 333 ms at the 1 s minimum), so very small `lease_duration` values need a fast API server; with the default 30 s (10 s per request) the risk is nil.
- After a graceful stop the Leases are released at once, so another replica takes the targets over immediately; after a crash the takeover takes `lease_duration` plus up to 2.2 x `lease_duration` / 3 of jittered retry delay, because the contender notices the expired Lease on its next acquire attempt and client-go's acquire loop sleeps between one and 2.2 retry periods (a jitter of up to 1.2 times the period is added on top of it). A replica that loses a target stops polling it and clears its state without `resolved` events - the new owner's reconciliation closes what resolved during the handover. A replica that does not own a target still serves the whole silence API and the Alertmanager facade, exactly like in `static` mode.
- Readiness (`/readyz`) answers 200 in `k8s` mode only after the Kubernetes API answered, and it stays 200 afterwards even when the API becomes unreachable later: readiness gates the startup, while a later API outage is what the loss detection and the alerting rules are for. Outside a cluster the mode refuses to start with exit code 1.
- Shutdown: the poller stops first (its work is what the ownership guards), then the coordinator releases the Leases in parallel with the dispatcher drain - a release can take up to the renew deadline when the API server hangs, so it does not eat the drain budget. A graceful stop logs the release as `target released` at Info; a Lease lost to failed renewals is logged as `target lost` at Warn.
- API server load: every replica issues about `targets x 3` requests per `lease_duration` (one probe on startup, then per-target renewals with occasional conflict retries). A replica that does not own a target also issues about three GET requests per target per `lease_duration` - the contender's acquire attempts against the held Lease.
- client-go logs through klog; the coordinator bridges those records into the structured log with `component=klog`. The first record of a message appears at its klog level (E as error, W as warning, the rest as debug), and repeats of the same message within one minute drop to debug with a `repeats` count, so a persistent failure such as lost RBAC cannot flood the log.

The Lease work needs RBAC in the Lease namespace. `create` cannot be scoped with `resourceNames` (the name is not known at authorization time), so it gets its own rule; `get` and `update` are scoped to the deterministic names:

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: amrelay
  namespace: amrelay
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: amrelay-leases
  namespace: amrelay
rules:
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    verbs: ["create"]
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    resourceNames:
      - amrelay-0c95c7ece1ce1a97   # billing
      - amrelay-3009be769fb8f956   # network
      - amrelay-df384ae97c77ad30   # payments
    verbs: ["get", "update"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: amrelay-leases
  namespace: amrelay
subjects:
  - kind: ServiceAccount
    name: amrelay
    namespace: amrelay
roleRef:
  kind: Role
  name: amrelay-leases
  apiGroup: rbac.authorization.k8s.io
```

The two HA alerting rules above apply to `k8s` unchanged.

## Configuration

Configuration comes from a YAML file (`--config`, default `config.yaml`), `AMRELAY_*` environment variables and command-line flags, in that order of increasing precedence. Secret values support the `_FILE` pattern (`keep.api_key_file`, `password_file`, `bearer_token_file` and friends), so they can be mounted as files. Use secrets of at least 8 characters: the log redaction of shorter values also hits unrelated log values. Never put secrets into URL query parameters of the target and Keep URLs: URLs are shown as configured on the unauthenticated telemetry server and also surface in poll error texts, so keep secrets in `password`, `bearer_token` or custom headers, which the server redacts. Never put secrets into URL query parameters of the target and Keep URLs: URLs are shown as configured on the unauthenticated telemetry server and also surface in poll error texts, so keep secrets in `password`, `bearer_token` or custom headers, which the server redacts. amrelay sets no limit on the number of concurrent connections per server: slow clients are bounded only by the header read timeout and the body read deadline. When `api.auth.type` is `none`, keep both listeners behind a load balancer or a NetworkPolicy that limits connections.

## Observability

### Status endpoints

The telemetry server (default `:8081`) serves four Prometheus API style endpoints next to `/metrics`, `/healthz` and `/readyz`. All four answer the `{"status":"success","data":...}` envelope; they read in-memory snapshots and answer even while a target's poll hangs.

- `GET /api/v1/status/config` - the effective configuration as YAML with every secret replaced by `<redacted>` (`*_file` paths stay visible);
- `GET /api/v1/status/targets` - per target, in configuration order: the URL list with the `up`/`down`/`unknown` state of each, the time and duration of the last poll, the last poll error, consecutive failures, the ownership flag, the firing and suppressed alert counts, the sent/failed/dropped event counters, the queue depth, the last send time and error, and the last reconciliation result;
- `GET /api/v1/status/runtimeinfo` - start time, relay mode, coordination (type, identity, namespace, readiness) and the Keep connection state;
- `GET /api/v1/status/buildinfo` - version, commit, build date, Go version.

The telemetry server is unauthenticated by design: it serves metrics, probes and status data only, and must not be published through an Ingress or any other public entry point. `telemetry.ui_enabled: false` switches off only the WEB UI pages; the status endpoints and the metrics stay.

### WEB UI

The telemetry server serves a small read-only WEB UI in the style of the Prometheus and VictoriaMetrics `/targets` and `/config` pages:

- `/` - the Alertmanager connections: per target every URL with its `up`/`down`/`unknown` state, the time and duration of the last poll, the last error, the ownership flag, the firing and suppressed alert counts, the sent/failed/dropped event counters, the queue depth, the last send time and the last reconciliation result. There is no alert list - the alert views live on the API server.
- `/config` - the effective configuration as YAML; the server redacts every secret, and `*_file` paths stay visible.
- The page header carries the common facts: relay mode, version, uptime, the Keep address with its connection state and the coordination description.

The pages refresh themselves every `telemetry.refresh_interval` (default 5 s) while the tab is visible; a refresh missed in a hidden tab happens at once when it becomes visible again, and a failed refresh shows a banner while the last data stays on screen.

HTML, CSS and JavaScript are embedded in the binary - no CDN, no frontend build step - so the UI works in an isolated network. The UI is strictly read-only and carries no authentication: the telemetry server is unauthenticated by design, so keep it off the public internet and do not publish it through an Ingress. Two settings control it:

- `telemetry.ui_enabled` (default `true`) - `false` switches the pages off; the status endpoints and the metrics stay;
- `telemetry.refresh_interval` (default `5s`) - the auto-refresh period of the pages.

## Status

In development, no release yet.

## Documentation

ARCHITECTURE.md and usage documentation will appear in version 0.1.0.

## License

Apache License 2.0 - see [LICENSE](./LICENSE) for details.
