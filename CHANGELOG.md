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
- Alertmanager API v2 client (`internal/alertmanager`) polling every URL of a
  target in parallel with HA cluster union semantics: an alert counts as
  present when at least one URL reports it, a silence reported by any URL wins
  over the active variant, and a fully unreachable target yields `ErrAllDown`
  with per-URL errors so alert states are kept instead of falsely resolved
- Per-target authentication for the alerts poll (basic auth, bearer token,
  custom headers that may deliberately override `Authorization`), TLS via
  `ca_file`, `insecure_skip_verify` and `server_name`, the per request
  `timeout` and the `filter` query parameter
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

### Security

- URLs with embedded credentials are rejected, and validation messages mask
  credentials that may appear in a URL
- Log records redact every configured secret before serialization, including
  JSON-escaped and overlapping values
