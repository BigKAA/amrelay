# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

Nothing yet.

## [0.1.0] - 2026-12-31

### Added

- Configuration assembled from a YAML file, `AMRELAY_*` environment variables and
  command-line flags (in that order of increasing precedence), with the `_FILE`
  pattern for secrets, a separate `targets_file` and strict unknown-key rejection
- `amrelay check-config` validates the configuration and prints the effective one
  with every secret replaced by `<redacted>`
- Two independent HTTP servers: the API server on `api.listen` (default `:8080`)
  and the telemetry server on `telemetry.listen` (default `:8081`) with
  `/metrics`, `/healthz` and `/readyz`
- Structured JSON or text logging with secret redaction applied before
  serialization
- `amrelay version`; graceful shutdown within `shutdown_timeout`, a second
  SIGINT/SIGTERM exits with code 130
- Multi-arch Docker image (`linux/amd64`, `linux/arm64`) based on distroless
  `static` with a non-root user
- GitHub Actions CI (lint, race tests, multi-arch image build without
  publication) and Makefile targets that run every Go task in Docker
- Polling of every configured Alertmanager: one goroutine per target requests
  `GET /api/v2/alerts` every `poll_interval` (default 30 s, per target
  overridable) with per-target basic or bearer authentication, custom headers,
  TLS (`ca_file`, `insecure_skip_verify`, `server_name`), request `timeout`
  (default 10 s) and the `filter` matchers parameter
- HA cluster support: all URLs of a target are polled in parallel and merged. An
  alert counts as present when at least one URL reports it; when every URL is
  unreachable the alert state stays untouched and no `resolved` event is
  produced
- Per-target alert state machine: new alerts become `firing`, in `fork` mode an
  alert under a silence becomes `suppressed`, an alert missing from
  `resolve_after` consecutive polls (default 2) becomes `resolved`; events are
  produced on appearance, status change and content change (`endsAt` is ignored
  because Alertmanager rewrites it on every send)
- Periodic re-send of the current alert state every `refresh_interval` (0, off,
  by default)
- Configured labels: the top-level `labels` section applies to every target, a
  target's `labels` section only to that target (the target value wins when a
  name occurs in both). When an alert already carries the label,
  `label_conflict` decides: `override` (default) replaces the Alertmanager
  value, `keep` preserves it. A conflict is logged at warning level once per
  label and target, then at debug level with a per-poll count, so a persistent
  conflict cannot flood the log
- When configured labels change the label set, the relayed fingerprint is
  recomputed as SHA-256 over the target name and the sorted `name=value` pairs;
  otherwise the Alertmanager fingerprint is passed unchanged. The original
  labels and fingerprint stay on the alert as the source of the fork mode
  payload. Alerts that collapse into one label set under `override` remain
  tracked as separate alerts, and the surviving one is re-sent when its twin
  disappears instead of resolving the shared fingerprint
- Metrics `amrelay_poll_total{target,result}`, `amrelay_poll_duration_seconds`
  and `amrelay_up{target}` on `/metrics`
- `make test-integration` and the CI job `Integration (alertmanager)` that run
  the client against a real `prom/alertmanager` container
- Delivery to Keep in `classic` mode: the events of one poll cycle are sent as
  one Alertmanager webhook message to `POST /alerts/event/prometheus` with the
  `X-API-KEY` header and the `provider_id` or `provider_name` of the target
- Per-target delivery queue bounded by `queue_size` events (default 10000). A
  batch is never split: it is accepted when it fits, or when the queue is
  empty; otherwise it is dropped whole. Network errors, 5xx, 408 and 429 are
  retried with exponential backoff (1 s doubling up to 60 s); any other 4xx
  answer drops the batch and the queue continues. On shutdown the queue is
  drained within `shutdown_timeout`
- Metrics `amrelay_events_sent_total{target}`,
  `amrelay_events_failed_total{target,reason}`,
  `amrelay_events_dropped_total{target}` and `amrelay_queue_depth{target}`. The
  `reason` label of the failed metric is `error` for attempts that are retried,
  `rejected` for batches Keep refused for good and `shutdown` for events lost
  when the stop budget ends
- Delivery to Keep in `fork` mode: the events of one poll cycle are sent as a
  JSON array of Keep-native DTOs to `POST /alerts/event?provider_id=...`. The
  DTO repeats the fork's Prometheus provider formatter (`id` and `name` from
  `alertname`, `description` from the annotations, severity by the `severity`
  label, `environment`, `service`, `labels` with lowercase names,
  `annotations`, `payload`, labels as top-level attributes); the conformance
  is pinned by fixtures generated from the fork's formatter with
  `tools/gen-fixtures.sh`. `sourceLabels` and `sourceFingerprint` carry the
  Alertmanager originals, an alert under a silence is sent with the status
  `suppressed` and `payload.silencedBy`
- Two deliberate divergences from the formatter in `fork` mode: labels named
  `url` and `description_format` are not emitted as top-level attributes,
  because the generic endpoint validates these fields and would reject the
  whole request, while the fork's own formatter path bypasses validation;
  the set of reserved attribute names is derived from the fork's `AlertDto`
  model when the fixtures are generated
- Reconciliation with Keep: at the first successful poll after start, then
  every `keep.reconcile_interval` (default 10 min) and whenever the replica
  coordination triggers it, amrelay asks Keep for the active alerts of the
  target's provider (`POST /alerts/query`, statuses `firing`, `suppressed`
  and `acknowledged`) and sends one `resolved` event per alert that
  Alertmanager no longer reports. The step runs in the poll loop of the
  target right after a successful poll, so it compares exactly the state
  that produced the events of that poll and its own events keep the order
  of the target queue
- Two guards against a false `resolved`: alerts still in the `resolve_after`
  countdown count as present, and when Alertmanager reports alerts but none
  of the active Keep alerts matches them, the step is skipped with a warning
- Reconciliation needs `keep.provider_id`: targets without one are skipped
  with a warning at startup, and `keep.reconcile_enabled` switches the step
  off. A failed attempt (Keep unreachable, a 4xx or 5xx answer, a query over
  its 60 s budget) is retried after one minute
- Metric `amrelay_reconcile_total{target,result}` counts the completed
  attempts of enabled targets only: `ok` - the step ran, including an
  attempt that found nothing to resolve (an empty Keep answer resolves
  nothing and is not a skip), `skipped` - the FR-R2 guard stepped back
  (Alertmanager reports alerts, Keep reports active alerts, and none of
  them match the tracked fingerprints), `error` - the Keep query failed. A
  target without `keep.provider_id` (or with reconciliation switched off)
  never runs the step, produces no samples and reports `enabled: false`
  with the reason in the reconciliation status instead
- The Keep client reads the alerts of a provider: `POST /alerts/query` with
  a CEL filter, pages of 1000 in fingerprint order, a 64 MiB cap per answer
  and one 60 s budget for the whole paged query
- Authentication of the main API server: `api.auth.type` `none` (default),
  `basic` (users) or `bearer` (tokens). Every user and every token is
  compared through SHA-256 digests with `subtle.ConstantTimeCompare` without
  an early exit; a failure answers 401 with `WWW-Authenticate`. The
  telemetry server stays without authentication by design
- TLS for both servers (`cert_file`, `key_file`) and mTLS for the API server
  (`client_ca_file`), covered by tests with generated certificates
- Startup warnings in `fork` mode when the facade cannot serve the fork's
  Keep provider: `api.auth.type: bearer` (the provider only does basic auth)
  and `client_ca_file` (the provider presents no client certificate)
- Alertmanager silence calls of the client: `Silences`, `GetSilence`,
  `CreateSilence`, `DeleteSilence`, `UpstreamError` carrying Alertmanager's
  own error text (500 characters at most, control characters stripped),
  `ValidSilenceID` before an id enters a URL, and `Forward` for the facade.
  A single request to an HA cluster fails over to the next URL by the
  connection, not by the error type: a GET is retried after any failure, a
  write (POST or DELETE) only when the transport never handed a connection
  to the request, which means not a single byte of it was written. Once a
  connection was handed over a write is never replayed, so one request
  never creates two silences. An outright TLS handshake failure (an
  untrusted certificate) still fails a write over; a TLS 1.3 server alert
  that arrives only after the handshake (for example a required client
  certificate) does not, because the request was already written on that
  connection
- Silence API in `fork` mode, Prometheus-style envelope: `GET /api/v1/targets`,
  `GET /api/v1/targets/{target}/alerts`, `GET /api/v1/silences?target={target}`
  (`active`, `silenced`, `expired`, `sort` and `filter` pass through),
  `POST /api/v1/silences` (`target`, `comment`, `createdBy`, `duration` or
  `endsAt`, and `fingerprint` or `matchers`) and
  `DELETE /api/v1/silences/{target}/{id}` (a 404 from Alertmanager counts as
  success). For a fingerprint the matchers are built from the alert's
  original Alertmanager labels as exact-equality pairs; the source
  fingerprint is tried first, and a relayed fingerprint shared by collapsed
  twins is refused with a hint to use the source fingerprint
- Alertmanager facade for the fork's Prometheus provider
  (`alertmanager_url: https://<amrelay>/am/{target}`): exactly
  `/api/v2/alerts`, `/api/v2/silences`, `/api/v2/silence/{id}` and
  `/api/v2/status` are forwarded with the method, the raw query string and
  the body, using the target's configured credentials; every other path
  under `/am/` answers 404 with Alertmanager's error shape and a wrong
  method answers 405 with `Allow`. The facade and the Silence API share one
  limit of 32 concurrent upstream calls; an over-limit request answers 503
  (for the Silence API with the `errorType` `unavailable`, counted as a
  failed operation and without an audit record). In `classic` mode the
  facade and the Silence API do not exist and answer 404
- Audit record for every silence create and delete through the API and the
  facade, marked `audit=true`: target, silence id, matchers, author, comment,
  source (`api` or `facade`), subject, remote host and result (`created`,
  `deleted`, `already_absent`, `already_expired` or the error text). A
  delete fetches the silence first, best effort, so the record says what was
  deleted
- Metrics `amrelay_facade_requests_total{target,method,route,code}` and
  `amrelay_silence_operations_total{target,operation,result}`
- Example Keep workflow `examples/keep/workflow-silence.yaml` with a README:
  a manual trigger that silences the source alert of a Keep alert through
  amrelay
- A Helm chart `charts/amrelay` deploying amrelay with a Service exposing
  both listeners, Lease-scoped RBAC for `coordination.type: k8s`, secret
  mounting through the `_FILE` pattern and an optional Ingress or Gateway
  API HTTPRoute for the API
- A docker compose quick start `deploy/compose`: a single-replica fork-mode
  stand with a demo Alertmanager and an alert feed
- `ARCHITECTURE.md` with mermaid diagrams of the components, the poll
  cycle, the alert state machine, the ownership session, the facade
  credential paths and the deployment views, and complete commented
  configuration examples in `examples/config`
- Replica coordination of the poll targets (`coordination.type`, applies to
  both relay modes): `none` - the replica runs alone and owns every target;
  `static` - the targets are partitioned across a fixed number of replicas
  by shard, a replica owns the target exactly when
  `uint64(sha256(name)[0:8], big-endian) % shard_count == shard_index`, so
  every target has exactly one owner while every replica is up and the rule
  needs no communication (every replica computes the same partition from the
  target names alone). The configuration section also carries `identity`
  (the holder identity, default the OS hostname) and `lease_duration` (the
  timing base of the `k8s` type, see below)
- Ownership semantics of the poller: under the coordinator every target
  starts not owned and waits. The ownership grant starts a session with a
  full state reset and a first poll; a loss stops the polling, resets the
  state and publishes the unowned snapshot, without `resolved` events (the
  reconciliation of the new owner closes what resolved during the
  handover). Reconciliation is triggered at the start of every ownership
  session, so a moved target is reconciled at once
- The `k8s` coordination type: one Kubernetes Lease per target through
  client-go leader election. The Lease lives in `coordination.namespace`
  (default: the namespace projected into the pod's service account) and is
  named `amrelay-<sha256(target)[:16 hex]>` (`billing` ->
  `amrelay-0c95c7ece1ce1a97`), deterministic so RBAC can be scoped with
  precomputed `resourceNames`; it carries the `amrelay.target` label with
  the target name (a label, because client-go's `LeaseLock` propagates
  labels from the lock metadata and drops annotations). Timings derive from
  `coordination.lease_duration` (D, default 30 s, a whole number of
  seconds): the owner renews every D/3, loses the target when renewals fail
  for 2D/3, and takes the target back itself once the Lease is free again.
  Every request to the API server, the readiness probe included, is bounded
  by one retry period (D/3; 333 ms at the 1 s minimum), so very small
  `lease_duration` values need a fast API server; with the default 30 s
  (10 s per request) the risk is nil. A graceful stop releases the Leases
  (the poller stops first, so all guarded work is complete) and logs the
  release as `target released` at Info, while a Lease lost to failed
  renewals is `target lost` at Warn; a crash hands the target to another
  replica within `lease_duration` plus up to 2.2 x `lease_duration` / 3 of
  jittered retry delay (client-go's acquire loop sleeps between one and 2.2
  retry periods). While a replica does not own a target it
  keeps serving the silence API and the facade. In `k8s` mode readiness
  waits for the Kubernetes API to answer and stays ready afterwards, even
  when the API becomes unreachable later - readiness gates the startup,
  and a later API outage is what the loss detection and the alerting rules
  are for; outside a cluster the mode refuses to start. Requires the
  `k8s.io/client-go` dependency (v0.35.12, the newest release compatible
  with Go 1.25) and `leases` `get`/`create`/`update` permissions in the
  Lease namespace; the README shows the Role snippet. client-go logs
  through klog: the coordinator bridges klog into the structured log
  (severity-mapped records with `component=klog`; the first record of a
  message logs at its mapped klog level and repeats of the same message
  within one minute drop to debug with a `repeats` count, so a persistent
  failure cannot flood the log)
- Metric `amrelay_lease_active{target}`: 1 while this replica owns the
  target, 0 otherwise. Alerting on a multi-replica deployment: the owner
  sees the target down is `amrelay_lease_active{target} == 1 and
  amrelay_up{target} == 0`, and no replica owns the target at all is
  `sum by (target) (amrelay_lease_active) == 0`
- The `owned` flag in the target status and in every entry of `GET
  /api/v1/targets`: a target this replica does not own answers the state
  `unowned`. The alerts view and the fingerprint create on such a replica
  fetch fresh from Alertmanager (an upstream call under the shared limiter)
  instead of answering from an empty snapshot, so every replica of a
  deployment can serve the silence API while exactly one of them polls; a
  failed fetch answers 502 `upstream`
- The Alertmanager facade forwards on every replica, writes included: a
  silence write goes straight to Alertmanager and the owning replica picks
  the change up on its next poll
- Readiness (`/readyz`) answers 200 once the configuration is loaded,
  telemetry is up and the coordination channel is established; on a stop
  signal it answers 503 at once as before
- Shutdown order under coordination: the poller stops first (its work is
  what the ownership guards, so it must finish before anything is
  released), then the coordinator is cancelled in parallel with the
  dispatcher drain
- A status collector that merges the published snapshots of the poller,
  the dispatcher, the reconciler and the coordinator into one view on
  demand: the telemetry server reads it without waiting on any worker
  goroutine, so probes, metrics and status endpoints answer even while a
  target's poll hangs (the components bind late through an atomic
  pointer; before the binding the view reports zero targets and the Keep
  connection in state `unknown`)
- Metrics `amrelay_build_info{version,commit,build_date,goversion}` = 1,
  `amrelay_uptime_seconds` and `amrelay_alerts_active{target,
  status=firing|suppressed}` (the counts of the last successful poll, 0
  for a target this replica does not own)
- Four Prometheus API style status endpoints on the telemetry server
  (`telemetry.ui_enabled` switches only the WEB UI off, these stay):
  `GET /api/v1/status/config` - the effective configuration as YAML with
  every secret replaced by `<redacted>` and every `*_file` path visible;
  `GET /api/v1/status/targets` - per target in configuration order: the
  URL list with the `up`/`down`/`unknown` state of each, the time and
  duration of the last poll, the last poll error, consecutive failures,
  the ownership flag, firing and suppressed alert counts, the sent,
  failed and dropped event counters, the queue depth, the last send time
  and error, and the last reconciliation result (`enabled: false` with
  the reason when the step never ran); `GET /api/v1/status/runtimeinfo` -
  start time, relay mode, coordination (type, identity, namespace,
  readiness) and the Keep connection state (`unknown` before any send,
  `error` when any target's last delivery attempt failed, `ok`
  otherwise); `GET /api/v1/status/buildinfo` - version, commit, build
  date, Go version. All four answer the
  `{"status":"success","data":...}` envelope; HEAD answers like GET with
  the GET headers and no body, in the Prometheus API style; an unknown
  path under the prefix answers 404 `not_found` regardless of the method,
  and a wrong method on a real endpoint answers 405 `method_not_allowed`
  with `Allow: GET`. The telemetry server stays
  unauthenticated by design and must not be published through an Ingress
- `amrelay version` prints the commit, the build date and the Go version
  next to the version (unset stamps print `unknown`). The Dockerfile
  takes `COMMIT` and `BUILD_DATE` build args; `make docker` and
  `make docker-load` fill them from git and the UTC clock, and the CI
  image build passes the short sha and the UTC build time
- A built-in read-only WEB UI on the telemetry server, in the style of
  the Prometheus and VictoriaMetrics `/targets` and `/config` pages:
  `/` shows the Alertmanager connections - per target every URL with its
  `up`/`down`/`unknown` state, the time and duration of the last poll,
  the last error, the ownership flag, the firing and suppressed alert
  counts, the sent/failed/dropped event counters, the queue depth, the
  last send time and the last reconciliation result (no alert list);
  `/config` shows the effective configuration with every secret redacted
  by the server and the `*_file` paths visible. The page header carries
  the mode, the version, the uptime, the Keep address with its
  connection state and the coordination description. The pages refresh
  themselves every `telemetry.refresh_interval` (default 5 s) while the
  tab is visible. HTML, CSS and JavaScript are embedded in the binary
  (`go:embed`, no CDN, no frontend build step), so the UI works in an
  isolated network. The UI is strictly read-only: write operations live
  on the authenticated API server. Every response carries strict
  security headers (`Content-Security-Policy` without `unsafe-inline`,
  `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`),
  and the page script renders every dynamic value through `textContent`,
  so upstream error texts can never run as markup.
  `telemetry.ui_enabled` (default `true`) switches the pages off; the
  status endpoints and the metrics stay

### Changed

- `coordination.lease_duration` must be a whole number of seconds, at least
  1s, for the `k8s` coordination type: client-go writes the Lease duration
  truncated to whole seconds and every elector timing derives from it, so a
  sub-second part would be silently dropped. The default 30s is unaffected
- `keep.provider_id` must be unique across targets while reconciliation is
  enabled: two targets on one provider would make each target's
  reconciliation resolve the alerts of the other

### Fixed

- `make -C <directory> ...` mounted the caller's working directory instead of the
  repository
- A second SIGINT/SIGTERM could be lost when the first signal reached the
  process through two signal sinks at once; the process then exited with code 0
  after a full graceful shutdown instead of 130
- A poll cancelled by the shutdown was recorded as a target outage (`amrelay_up`
  dropped to 0 and a `target is down` warning was logged)
- The dispatcher status could show a fresh counter next to the bookkeeping of
  an earlier delivery (`LastSend`, `LastError`) when a reader was preempted
  between its two reads
- An all-down poll error carried the upstream URL with its query and the
  configured filter into the 502 bodies of the non-owner silence lookups and
  the logs: the endpoint error was wrapped as text, so the transport error
  rendering could not drop the query

### Security

- URLs with embedded credentials are rejected, and validation messages mask
  credentials that may appear in a URL
- Log records redact every configured secret before serialization, including
  JSON-escaped and overlapping values
- A target may use either basic authentication or a bearer token, never both
- Bearer tokens with characters that are not allowed in an HTTP header value are
  rejected at startup, so a malformed token cannot reach error texts that the
  status endpoints publish without authentication
- Alertmanager responses are capped at 32 MiB and redirects are not followed;
  error messages never include response bodies
- The Keep API key is validated as an HTTP header value at startup and never
  appears in errors, logs or status data; event responses are not read beyond
  a small drain, query answers are capped at 64 MiB, and redirects are not
  followed
- The facade forwards only four Alertmanager API paths and validates silence
  ids before they enter a URL; the caller's `Authorization`, `Cookie` and
  forwarding headers never reach Alertmanager; request bodies are capped
  (1 MiB for the facade, 64 KiB for the Silence API) and must arrive within
  30 s; audit and access logs never carry headers, secrets or the upstream
  query string
- Configuration validation problems never echo a raw URL: every URL a
  problem reports passes through the credential mask, including the
  wrong-shape case `admin:secret@host` where `url.Parse` reports no
  userinfo, so a password in a miswritten URL cannot reach stderr
- yaml decode errors never quote the document value they failed on: the
  scalar is replaced by `<redacted>` and every problem line is stripped of
  control characters and capped at 200 runes, so a misplaced secret cannot
  reach stderr before the redacting logger exists
- Audit records bound the caller-supplied `createdBy` and `comment` texts
  at 500 runes with control characters stripped (both through the Silence
  API and the facade, on failed operations too), and the echoed duration of
  an invalid-duration create answer is capped at 100 runes

[unreleased]: https://github.com/BigKAA/amrelay/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/BigKAA/amrelay/releases/tag/v0.1.0
