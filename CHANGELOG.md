# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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

### Fixed

- `make -C <directory> ...` mounted the caller's working directory instead of the
  repository
- A second SIGINT/SIGTERM could be lost when the first signal reached the
  process through two signal sinks at once; the process then exited with code 0
  after a full graceful shutdown instead of 130
- A poll cancelled by the shutdown was recorded as a target outage (`amrelay_up`
  dropped to 0 and a `target is down` warning was logged)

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
