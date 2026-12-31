# amrelay

[![Go Version](https://img.shields.io/badge/go-1.25-00ADD8.svg)](https://golang.org/)
[![License](https://img.shields.io/badge/license-Apache%202.0-green.svg)](./LICENSE)

**Alert relay between Prometheus Alertmanager instances and a centralized Keep**

[Русская версия (README.ru.md)](./README.ru.md)

**amrelay** is a Go service that relays alerts between several Prometheus Alertmanager instances and a centralized Keep (keephq). It polls the Alertmanager API (`GET /api/v2/alerts`) of every configured Alertmanager, delivers alert events to Keep, and in `fork` mode also manages Alertmanager silences through a single controlled entry point. The architecture is described in [ARCHITECTURE.md](./ARCHITECTURE.md).

The service runs two independent HTTP listeners: the main API on `:8080` (silence management and the Alertmanager facade) and a telemetry server on `:8081` (metrics, probes, status endpoints, and a built-in WEB UI).

## Status

In development, no release yet (pre-1.0). The Alertmanager side speaks the Alertmanager HTTP API v2 only. Both Keep delivery modes are supported: `classic` (Alertmanager webhook messages) and `fork` (Keep-native DTOs matching the fork's Prometheus provider).

## How it works

One goroutine per configured target polls its Alertmanager (an HA cluster is polled as one target: all URLs in parallel, alerts merged). The poll result is decorated with the target's configured labels, fed into a per-target alert state machine, and every state change becomes an event. A per-target dispatcher queue delivers the events of one poll cycle to Keep as one request. A reconciler compares what Keep still shows as active with what Alertmanager reports and resolves the orphans. Several amrelay replicas can share one set of Alertmanagers through replica coordination.

## Features

- Polling of every configured Alertmanager with HA cluster support, per-target basic or bearer authentication, custom headers, TLS and an optional Alertmanager `filter`
- Per-target alert state machine with `resolve_after`, `firing`/`suppressed`/`resolved` events and periodic re-send
- Two relay modes: `classic` (Alertmanager webhook payload) and `fork` (Keep-native DTOs, silence API, Alertmanager facade)
- Configured labels with a conflict policy and a stable relayed fingerprint
- Reconciliation with Keep that closes alerts Keep still shows as active
- Bounded per-target delivery queues with exponential-backoff retries
- Replica coordination: `none`, `static` (deterministic sharding) and `k8s` (one Kubernetes Lease per target)
- Silence management API and an Alertmanager facade for the fork's Keep provider, with an audit log
- Metrics, probes, four Prometheus API style status endpoints and a read-only WEB UI on an unauthenticated telemetry server
- Configuration from YAML, `AMRELAY_*` environment variables and flags, with the `_FILE` pattern for secrets and `amrelay check-config` validation
- Authentication and TLS on the API server, hardened distroless container

## Quick start with docker compose

A single-replica stand in `fork` mode: one amrelay, one demo Alertmanager, and a feed that posts one demo alert every 30 s. Full walkthrough: [deploy/compose/README.md](./deploy/compose/README.md).

```sh
cd deploy/compose
cp secrets/keep-api-key.example secrets/keep-api-key   # then paste your Keep API key into the file
docker compose up -d
open http://localhost:8081   # WEB UI + telemetry; the demo alert appears within ~30 s
```

Then point a Keep webhook workflow at the silence API (`http://localhost:8080/api/v1/silences`); see [examples/keep/](./examples/keep/) for a ready workflow.

## Quick start with Kubernetes

The Helm chart deploys amrelay with a Service exposing both listeners, Lease-scoped RBAC for `coordination.type: k8s`, and an optional Ingress or Gateway API HTTPRoute for the API. Full walkthrough: [charts/amrelay/README.md](./charts/amrelay/README.md).

```sh
helm install amrelay charts/amrelay -f my-values.yaml
```

The chart refuses to render a release without a configuration source: set `config.inline` (rendered into a ConfigMap) or point `config.existingConfigMap` at your own. Secrets never go into the ConfigMap - use the `_FILE` keys with `secrets.existingSecret`.

## Configuration

Configuration comes from a YAML file (`--config`, `AMRELAY_CONFIG`, default `config.yaml`), `AMRELAY_*` environment variables and command-line flags, in that order of increasing precedence. Unknown keys are rejected. A separate `targets_file` adds targets from another YAML file (a list under a `targets` key or a plain list).

Secret values support the `_FILE` pattern (`keep.api_key_file`, `password_file`, `bearer_token_file`, `api.auth.tokens_file`, `api.auth.users[].password_file`): after all sources are merged, every `*_file` field is read and the file content wins over an inline value, so secrets can be mounted as files. `amrelay check-config` validates the configuration and prints the effective one with every secret replaced by `<redacted>`.

Use secrets of at least 8 characters: the log redaction of shorter values also hits unrelated log values. Never put secrets into URL query parameters of the target and Keep URLs: URLs are shown as configured on the unauthenticated telemetry server and also surface in poll error texts, so keep secrets in `password`, `bearer_token` or custom headers, which the server redacts. amrelay sets no limit on the number of concurrent connections per server: slow clients are bounded only by the header read timeout and the body read deadline. When `api.auth.type` is `none`, keep both listeners behind a load balancer or a NetworkPolicy that limits connections.

Complete commented examples for both modes live in [examples/config/](./examples/config/).

### Key reference

Top-level keys (defaults in parentheses):

| Key | Default | Description |
|---|---|---|
| `mode` | required | Relay mode: `classic` or `fork` |
| `keep.url` | required | Base URL of the centralized Keep (http or https) |
| `keep.api_key` / `keep.api_key_file` | required | Keep API key, sent as `X-API-KEY` (secret; the file wins) |
| `keep.ca_file` | - | PEM file with root certificates for https to Keep |
| `keep.insecure_skip_verify` | `false` | Skip TLS certificate verification to Keep (opt-in) |
| `keep.server_name` | - | Override the TLS server name to Keep |
| `keep.reconcile_enabled` | `true` | Run the reconciliation step |
| `keep.reconcile_interval` | `10m` | Reconciliation period |
| `log.level` | `info` | `debug`, `info`, `warn` or `error` |
| `log.format` | `json` | `json` or `text`; secrets are redacted before serialization in both |
| `poll_interval` | `30s` | Alertmanager poll period (per target overridable) |
| `resolve_after` | `2` | Consecutive successful polls an alert may stay absent before it is sent as `resolved` |
| `refresh_interval` | `0` (off) | Periodic re-send of the current alert state |
| `queue_size` | `10000` | Per-target event queue capacity in events (about 1 KiB per event, about 10 MiB per target) |
| `shutdown_timeout` | `15s` | Graceful stop budget (drain the queues, release the Leases) |
| `labels` | - | Labels added to every relayed event of every target |
| `coordination.*` | `none` | Replica coordination, see [Replica coordination](#replica-coordination) |
| `api.listen` | `:8080` | Main API server (silences, facade) |
| `api.tls.*` | - | `cert_file` and `key_file` (together); `client_ca_file` enables mTLS on the API server |
| `api.auth.type` | `none` | Incoming authentication of the API server: `none`, `basic` or `bearer` |
| `api.auth.tokens` / `api.auth.tokens_file` | - | Bearer tokens (secret; the file holds one token per line) |
| `api.auth.users[]` | - | Basic auth users: `username`, `password` or `password_file` (secrets) |
| `telemetry.listen` | `:8081` | Telemetry server (metrics, probes, status, WEB UI) |
| `telemetry.tls.*` | - | `cert_file` and `key_file` for the telemetry server |
| `telemetry.ui_enabled` | `true` | Serve the built-in WEB UI pages; status endpoints and metrics stay |
| `telemetry.refresh_interval` | `5s` | WEB UI auto-refresh period |
| `targets[]` | required | Alertmanager targets, at least one, see below |
| `targets_file` | - | Extra YAML file with targets |

Target keys:

| Key | Default | Description |
|---|---|---|
| `name` | required | Target name (`a-z0-9`, `-`, `_`, up to 64 characters); unique across targets |
| `url` | required | One Alertmanager base URL; prepended into `urls` |
| `urls` | - | URLs of one Alertmanager HA cluster, polled in parallel and merged |
| `username` / `password` / `password_file` | - | Basic auth to Alertmanager (password is a secret) |
| `bearer_token` / `bearer_token_file` | - | Bearer token to Alertmanager (secret); never together with basic auth |
| `headers` | - | Custom request headers; every value is a secret |
| `ca_file` | - | PEM file with root certificates for https to this target |
| `insecure_skip_verify` | `false` | Skip TLS certificate verification (opt-in) |
| `server_name` | - | Override the TLS server name |
| `timeout` | `10s` | Request timeout of one poll |
| `poll_interval` | global `poll_interval` | Per-target poll period |
| `filter` | - | Alertmanager matchers string passed as the `filter` query parameter |
| `labels` | - | Labels added to this target's events (target value wins over the global one) |
| `label_conflict` | `override` | When the alert already carries a label: `override` replaces it, `keep` preserves the Alertmanager value |
| `keep.provider_id` | required in `fork` | Provider identity sent to Keep; must be unique across targets while reconciliation is enabled |
| `keep.provider_name` | - | Meaningful on the classic endpoint only |

Coordination keys (`coordination.*`):

| Key | Default | Description |
|---|---|---|
| `type` | `none` | `none`, `static` or `k8s` |
| `identity` | OS hostname | Holder identity (`k8s` only); MUST be unique per replica |
| `lease_duration` | `30s` | Timing base D of the `k8s` type; a whole number of seconds, at least 1s |
| `namespace` | pod's service account namespace | Lease namespace (`k8s` only) |
| `shard_index` / `shard_count` | - | Shard of this replica and the shard count (`static` only) |

Most scalar settings have an `AMRELAY_*` environment variable named after the key path (`AMRELAY_MODE`, `AMRELAY_KEEP_URL`, `AMRELAY_KEEP_API_KEY`, `AMRELAY_POLL_INTERVAL`, `AMRELAY_COORDINATION_TYPE`, `AMRELAY_TELEMETRY_LISTEN`, ...). Target fields and per-user or per-token secrets have no environment variables. Explicitly passed flags (`--mode`, `--keep-url`, `--poll-interval`, `--api-listen`, ...) override both other sources; an unset flag never clobbers a value from YAML or the environment.

## Relay modes

The mode selects what amrelay delivers to Keep and what it serves itself.

### `classic`

Plain relay. The events of one poll cycle are sent as one Alertmanager webhook message to `POST /alerts/event/prometheus` with the `X-API-KEY` header and the `provider_id` or `provider_name` of the target as query parameters. The silence API and the Alertmanager facade do not exist and answer 404. A Keep webhook provider is optional; `keep.provider_id` and `keep.provider_name` are optional and only tag the events.

### `fork`

Relay plus control plane. Delivery sends the events of one poll cycle as a JSON array of Keep-native DTOs to `POST /alerts/event?provider_id=...`; every target needs its own `keep.provider_id`. The DTO repeats the fork's Prometheus provider formatter (`id` and `name` from `alertname`, `description` from the annotations, severity by the `severity` label, `environment`, `service`, `labels` with lowercase names, `annotations`, `payload`, labels as top-level attributes). `sourceLabels` and `sourceFingerprint` carry the Alertmanager originals, and an alert under a silence is sent with the status `suppressed` and `payload.silencedBy`. Two labels are deliberately never emitted as top-level attributes: `url` and `description_format` - the generic endpoint validates these fields and would reject the whole request. In `fork` mode amrelay also serves the silence management API and the Alertmanager facade (see [Silence management](#silence-management)).

The Keep side of `fork` mode:

- Create one Prometheus provider per target in Keep with
  `alertmanager_url: http://<amrelay>:8080/am/<target>` (the amrelay facade
  route of that target; behind a proxy: `https://amrelay.example.com/am/<target>`).
  Authenticate with basic auth against `api.auth.type: basic` of amrelay -
  the fork's Prometheus provider only does basic auth, so `bearer` API auth
  or a client-certificate requirement produce startup warnings in amrelay.
  The provider pulls active alerts from the facade; amrelay holds the real
  Alertmanager credentials and forwards with them.
- Create a webhook provider (for example `amrelay-silences`) pointing at
  `https://amrelay.example.com/api/v1/silences` for the silence workflow.
- Import the workflow [examples/keep/workflow-silence.yaml](./examples/keep/workflow-silence.yaml)
  (a manual trigger that silences the source alert of a Keep alert through
  amrelay); conventions and fingerprint semantics are described in
  [examples/keep/README.md](./examples/keep/README.md).

A worked example of both sides lives in [examples/config/fork.yaml](./examples/config/fork.yaml) and [examples/keep/provider-prometheus.yaml](./examples/keep/provider-prometheus.yaml).

## Alert processing

### Labels and fingerprints

The top-level `labels` section applies to every target, a target's `labels` section only to that target; on a name collision the target value wins. The merged labels are applied to the poll result BEFORE the state machine. When an alert already carries the label, `label_conflict` decides: `override` (default) replaces the Alertmanager value, `keep` preserves it. A conflict is logged at warning level once per label and target, then at debug level with a per-poll count, so a persistent conflict cannot flood the log.

When configured labels change the label set, the relayed fingerprint is recomputed as SHA-256 over the target name and the sorted `name=value` pairs; otherwise the Alertmanager fingerprint is passed unchanged. The original labels and fingerprint stay on the alert as the source of the `fork` mode payload (`sourceLabels`, `sourceFingerprint`). Keep deduplicates by the relayed fingerprint.

### The state machine

Every target has its own tracker. Per successful poll:

- A new alert becomes `firing`, or `suppressed` in `fork` mode when Alertmanager reports it under an active silence (`status.silencedBy` not empty); `status.state` and inhibition never change the classification, and `classic` mode never suppresses.
- Appearance, status change and content change (labels, annotations, `startsAt`, `generatorURL`) each produce exactly one event; `endsAt` is ignored because Alertmanager rewrites it on every send.
- An alert missing from `resolve_after` consecutive successful polls (default 2) becomes `resolved`. Alerts still in the countdown emit nothing and count as present for reconciliation.
- Alerts that collapse into one label set under `override` remain tracked as separate alerts (by their source fingerprints), and the surviving one is re-sent when its twin disappears instead of resolving the shared fingerprint.
- A poll flagged as refresh (`refresh_interval`) re-sends every alert currently present, so Keep updates `lastReceived`.

HA semantics: an alert counts as present when at least one URL of the cluster reports it; when every URL is unreachable the alert state stays untouched and no `resolved` event is produced - a full outage never produces false resolutions.

### Reconciliation with Keep

At the first successful poll after start, then every `keep.reconcile_interval` (default 10 min) and at the start of every ownership session, amrelay asks Keep for the active alerts of the target's provider (`POST /alerts/query`, statuses `firing`, `suppressed` and `acknowledged`) and sends one `resolved` event per alert that Alertmanager no longer reports. The step runs inline in the target's poll loop right after a successful poll, so it compares exactly the state that produced the events of that poll and its own events keep the order of the target queue.

Two guards against a false `resolved` (the one irreversible mistake this step can make):

- Alerts still in the `resolve_after` countdown count as present, so an alert that merely missed one poll cannot be resolved before the countdown had its say.
- When Alertmanager reports alerts but none of the active Keep alerts matches them, the whole step is skipped with a warning - that shape is how a custom Keep deduplication rule shows up.

Orphan fingerprints are sent back verbatim: Keep matches the resolved event to its stored alert by fingerprint. A failed attempt (Keep unreachable, a 4xx or 5xx answer, a query over its 60 s budget) is retried after one minute.

Reconciliation needs `keep.provider_id`: targets without one are skipped with a warning at startup, and `keep.provider_id` must be unique across targets (two targets on one provider would make each target's reconciliation resolve the alerts of the other). `keep.reconcile_enabled: false` switches the step off. Metric `amrelay_reconcile_total{target,result}` counts the completed attempts of enabled targets: `ok` (the step ran, including an attempt that found nothing to resolve), `skipped` (the guard stepped back), `error` (the Keep query failed).

## Delivery to Keep

One worker goroutine per target drains a FIFO queue of batches. Each batch of one poll cycle is rendered once and sent as one request; a batch is never split. The queue is bounded by `queue_size` events (default 10000, about 10 MiB per target at roughly 1 KiB per event): a batch is accepted when it fits, or when the queue is empty; otherwise it is dropped whole. Network errors, 5xx, 408 and 429 are retried with exponential backoff (1 s doubling up to 60 s), so the order inside a target is preserved; any other 4xx answer drops the batch and the queue continues. On shutdown the queue is drained within `shutdown_timeout`.

Metrics: `amrelay_events_sent_total{target}`, `amrelay_events_failed_total{target,reason}` (the `reason` is `error` for attempts that are retried, `rejected` for batches Keep refused for good, `shutdown` for events lost when the stop budget ends), `amrelay_events_dropped_total{target}` and `amrelay_queue_depth{target}`.

## Replica coordination

Several amrelay replicas can share one set of Alertmanagers: while every replica is up, every target is polled by exactly one of them. When a replica is down, nobody polls the targets it owned - the second alerting rule below catches exactly that. The behavior is selected with the `coordination` section and applies to both relay modes:

- `coordination.type: none` (default) - the replica runs alone and owns every target.
- `coordination.type: static` - the targets are partitioned across a fixed number of replicas by shard: a replica owns the target exactly when `uint64(sha256(name)[0:8], big-endian) % shard_count == shard_index`. The rule needs no communication: every replica computes the same partition from the target names alone. Set `shard_index` (0-based) and `shard_count` per replica. A multi-shard deployment needs one release per shard, not a multi-replica deployment.

A replica that does not own a target does not poll it: the target status carries `owned: false` and the state `unowned`. It still serves the whole silence API and the Alertmanager facade - alert views and fingerprint-based silences are answered from a fresh Alertmanager fetch on such a replica, so any replica of a deployment can serve any request while exactly one of them polls. The facade forwards on every replica, writes included: a silence write goes straight to Alertmanager, and the owning replica picks the change up on its next poll.

The owning replica answers alert views from its published snapshot without I/O. Right after a handover that snapshot is still empty: until the first successful poll of the new session an alert view is empty and a fingerprint-based silence answers 404 `unknown fingerprint`, where a replica that does not own the target would fetch fresh. The window closes with the first poll, which starts at once after the grant.

Metric `amrelay_lease_active{target}` is 1 on the owning replica and 0 everywhere else. Two alerting rules cover a multi-replica deployment (see [Observability](#observability)).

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
- After a graceful stop the Leases are released at once, so another replica takes the targets over immediately; after a crash the takeover takes `lease_duration` plus up to 2.2 x `lease_duration` / 3 of jittered retry delay, because the contender notices the expired Lease on its next acquire attempt and client-go's acquire loop sleeps between one and 2.2 retry periods (a jitter of up to 1.2 times the period is added on top of it). A replica that loses a target stops polling it and clears its state without `resolved` events - the new owner's reconciliation closes what resolved during the handover. Reconciliation is triggered at the start of every ownership session, so a moved target is reconciled at once. A replica that does not own a target still serves the whole silence API and the Alertmanager facade, exactly like in `static` mode.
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

The Helm chart renders this Role and RoleBinding from `config.inline.targets[].name` or `rbac.leaseTargetNames`.

## Silence management

`fork` mode only; in `classic` mode the endpoints do not exist and the mux answers 404. All routes answer in the Prometheus API style envelope (`{"status":"success","data":...}` or `{"status":"error","errorType":...,"error":...}`):

- `GET /api/v1/targets` - the configured targets with their states (`active`, `down`, `unknown`, `unowned`);
- `GET /api/v1/targets/{target}/alerts` - the current alerts of a target;
- `GET /api/v1/silences?target={target}` - the silences of a target (`active`, `silenced`, `expired`, `sort` and `filter` pass through);
- `POST /api/v1/silences` - create a silence: `target`, `comment`, `createdBy`, `duration` or `endsAt`, and `fingerprint` or `matchers`;
- `DELETE /api/v1/silences/{target}/{id}` - delete a silence (a 404 from Alertmanager counts as success).

For a fingerprint the matchers are built from the alert's original Alertmanager labels as exact-equality pairs sorted by name; the source fingerprint is tried first, the relayed one second. A relayed fingerprint shared by collapsed twins is refused with a hint to use the source fingerprint. `createdBy` must be a non-empty static text; amrelay rejects an empty one with 400.

Ownership decides where the alert views come from: the owning replica answers from its published snapshot without I/O, a replica without the target fetches fresh from Alertmanager. Operations that need no poll state (create by matchers, delete, list and get silences) are served by any replica unchanged.

### The Alertmanager facade

The facade serves the fork's Keep provider at `/am/{target}`: exactly `/api/v2/alerts`, `/api/v2/silences`, `/api/v2/silence/{id}` and `/api/v2/status` are forwarded with the method, the raw query string and the body, using the target's configured credentials - the caller's own credentials never reach Alertmanager. Every other path under `/am/` answers 404 with Alertmanager's error shape, and a wrong method answers 405 with `Allow`. The facade and the Silence API share one limit of 32 concurrent upstream calls; an over-limit request answers 503 (for the Silence API with the `errorType` `unavailable`), counted as a failed operation and without an audit record. A single forwarded request to an HA cluster tries the URLs in configured order: a GET is retried after any failure; a write (POST or DELETE) is only retried when the transport never handed a connection to the attempt, which means not a single byte of it was written - once a connection was handed over a write is never replayed, so one request never creates two silences.

### The audit log

Every silence create and delete through the API and the facade is logged with `audit=true`: target, silence id, matchers, author, comment, source (`api` or `facade`), subject, remote host and result (`created`, `deleted`, `already_absent`, `already_expired` or the error text). A delete fetches the silence first, best effort, so the record says what was deleted. Caller-supplied texts are capped at 500 runes with control characters stripped.

## Observability

The telemetry server (default `:8081`) serves `/metrics`, `/healthz` and `/readyz` plus four Prometheus API style status endpoints. All four answer the `{"status":"success","data":...}` envelope; they read in-memory snapshots and answer even while a target's poll hangs. HEAD answers like GET with the GET headers and no body; an unknown path under the prefix answers 404 regardless of the method, a wrong method on a real endpoint answers 405 with `Allow: GET`.

- `GET /api/v1/status/config` - the effective configuration as YAML with every secret replaced by `<redacted>` (`*_file` paths stay visible);
- `GET /api/v1/status/targets` - per target, in configuration order: the URL list with the `up`/`down`/`unknown` state of each, the time and duration of the last poll, the last poll error, consecutive failures, the ownership flag, the firing and suppressed alert counts, the sent/failed/dropped event counters, the queue depth, the last send time and error, and the last reconciliation result;
- `GET /api/v1/status/runtimeinfo` - start time, relay mode, coordination (type, identity, namespace, readiness) and the Keep connection state (`unknown` before any send, `error` when any target's last delivery attempt failed, `ok` otherwise);
- `GET /api/v1/status/buildinfo` - version, commit, build date, Go version.

### Metrics

| Metric | Labels | Meaning |
|---|---|---|
| `amrelay_poll_total` | `target`, `result` | Polls by outcome: `success` (every URL answered), `partial` (an HA cluster answered with failures), `error` (no URL answered) |
| `amrelay_poll_duration_seconds` | `target` | Wall time of one poll (all URLs), histogram |
| `amrelay_up` | `target` | 1 when at least one URL answered in the last poll; 0 before the first poll and on a target this replica does not own |
| `amrelay_alerts_active` | `target`, `status` | Firing and suppressed alert counts of the last successful poll (`firing`, `suppressed`); 0 for an unowned target |
| `amrelay_events_sent_total` | `target` | Events delivered to Keep |
| `amrelay_events_failed_total` | `target`, `reason` | Events lost permanently: `rejected` (Keep refused for good) or `shutdown` (stop budget ended) |
| `amrelay_events_dropped_total` | `target` | Events dropped on queue overflow |
| `amrelay_queue_depth` | `target` | Events currently queued |
| `amrelay_reconcile_total` | `target`, `result` | Completed reconciliation attempts of enabled targets: `ok`, `skipped`, `error` |
| `amrelay_facade_requests_total` | `target`, `method`, `route`, `code` | Facade requests |
| `amrelay_silence_operations_total` | `target`, `operation`, `result` | Silence API operations |
| `amrelay_lease_active` | `target` | 1 while this replica owns the target, 0 otherwise |
| `amrelay_build_info` | `version`, `commit`, `build_date`, `goversion` | 1 |
| `amrelay_uptime_seconds` | - | Process uptime |

### HA alerting rules

Two rules cover a multi-replica deployment:

- `amrelay_lease_active{target} == 1 and amrelay_up{target} == 0` - the owner sees the target down;
- `sum by (target) (amrelay_lease_active) == 0` - no replica owns the target.

Both apply to `static` and `k8s` unchanged.

## WEB UI

The telemetry server serves a small read-only WEB UI in the style of the Prometheus and VictoriaMetrics `/targets` and `/config` pages:

- `/` - the Alertmanager connections: per target every URL with its `up`/`down`/`unknown` state, the time and duration of the last poll, the last error, the ownership flag, the firing and suppressed alert counts, the sent/failed/dropped event counters, the queue depth, the last send time and the last reconciliation result. There is no alert list - the alert views live on the API server.

![Targets page](./docs/images/ui-targets.png)

- `/config` - the effective configuration as YAML; the server redacts every secret, and `*_file` paths stay visible.

![Config page](./docs/images/ui-config.png)

The page header carries the common facts: relay mode, version, uptime, the Keep address with its connection state and the coordination description.

The pages refresh themselves every `telemetry.refresh_interval` (default 5 s) while the tab is visible; a refresh missed in a hidden tab happens at once when it becomes visible again, and a failed refresh shows a banner while the last data stays on screen.

HTML, CSS and JavaScript are embedded in the binary - no CDN, no frontend build step - so the UI works in an isolated network. The UI is strictly read-only and carries no authentication: the telemetry server is unauthenticated by design, so keep it off the public internet and do not publish it through an Ingress. Every response carries strict security headers and the page script renders dynamic values through `textContent`, so upstream error texts can never run as markup. Two settings control it:

- `telemetry.ui_enabled` (default `true`) - `false` switches the pages off; the status endpoints and the metrics stay;
- `telemetry.refresh_interval` (default `5s`) - the auto-refresh period of the pages.

## Security

The posture in one line: the telemetry server is unauthenticated by design and must never leave the cluster; everything that can change state lives on the authenticated API server.

- **Telemetry server** - no authentication, on purpose: it serves metrics, probes and status data only. Do not publish it through an Ingress or any other public entry point. The chart never routes it; the compose example keeps the port local.
- **API server authentication** - `api.auth.type` `none` (default), `basic` (users) or `bearer` (tokens). Every user and every token is compared through SHA-256 digests with `subtle.ConstantTimeCompare` without an early exit; a failure answers 401 with `WWW-Authenticate`. A target may use either basic authentication or a bearer token, never both.
- **TLS** - both servers accept `cert_file`/`key_file`; the API server additionally accepts `client_ca_file` for mTLS. Outbound connections to Alertmanager and Keep take `ca_file`, `insecure_skip_verify` and `server_name` per target and for Keep.
- **Redaction** - log records redact every configured secret before serialization (including JSON-escaped and overlapping values); URLs with embedded credentials are rejected and validation messages mask credentials; status endpoints, error texts and audit records are built so secrets, response bodies and raw query strings never reach them.
- **Bounds** - Alertmanager responses are capped at 32 MiB with redirects not followed; Keep query answers at 64 MiB; facade request bodies at 1 MiB and Silence API bodies at 64 KiB, both must arrive within 30 s; caller-supplied texts in answers and audit records are capped.
- **The container** - distroless `static`, nonroot user 65532:65532, no shell; the Helm chart adds a read-only root filesystem, no privilege escalation, all capabilities dropped and a RuntimeDefault seccomp profile.

## Development

Everything runs in Docker - no local Go toolchain is needed (and nothing is run outside containers):

| Target | What |
|---|---|
| `make pull` | Download the required Docker images (first run) |
| `make build` | Compile all packages |
| `make vet` | Run go vet |
| `make test` | Run tests with race detection |
| `make test-coverage` | Tests with a coverage report |
| `make test-integration` | Integration test against a real `prom/alertmanager` container |
| `make lint` | Static analysis with golangci-lint |
| `make fmt` | Format code with goimports and gofmt |
| `make docker` | Build the multi-arch image (`linux/amd64`, `linux/arm64`) into an OCI archive; `PUSH=1` publishes it to the registry |
| `make docker-load` | Build a single-platform image for the local host and load it |
| `make clean` | Remove the Docker cache volumes |

Release conventions live in [GIT-WORKFLOW.md](./GIT-WORKFLOW.md).

## License

Apache License 2.0 - see [LICENSE](./LICENSE) for details.
