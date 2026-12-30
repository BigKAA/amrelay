# AGENTS.md

This file provides guidance to AI coding agents when working in this repository.

## Project Overview

**amrelay** is a Go service that relays alerts between several Prometheus Alertmanager instances and a centralized Keep (keephq). It polls `GET /api/v2/alerts` of each configured Alertmanager, delivers alert events to Keep, and (in `fork` mode) manages Alertmanager silences through a single controlled entry point.

- Module path: `github.com/BigKAA/amrelay`, binary: `amrelay`, Go 1.25
- Two independent HTTP listeners: the main API on `:8080` (silence management and the Alertmanager facade) and a telemetry server on `:8081` (metrics, probes, status endpoints, WEB UI)
- Configuration comes from a YAML file, `AMRELAY_*` environment variables, and command-line arguments
- Images are published only to Yandex Container Registry:
  `cr.cloud.yandex.net/crpklna5l8v5m7c0ipst/amrelay`

## Communication Requirements

- **Russian language** for all communication and discussion
- **English** for all code, comments, and documentation
- Ask the user if uncertain rather than making assumptions

## Typography: ASCII punctuation only (MANDATORY)

In ALL produced text - commit messages, PRs, comments, docs, code comments, Russian and English alike:

- Use only basic ASCII punctuation and whitespace: hyphen-minus `-` instead of em/en dashes, straight quotes `"` and `'` instead of curly quotes, three periods `...` instead of the ellipsis character, `->` instead of arrow glyphs
- Never emit invisible Unicode: zero-width spaces, non-breaking spaces, BOM, soft hyphens
- No emojis

## Development Environment

**CRITICAL**: All development, debugging, and testing MUST be done using Docker containers or Kubernetes. Never run `go`, the service, or lint tools directly on the workstation.

**CRITICAL**: Docker images must be built as multi-platform for `linux/amd64` and `linux/arm64` using buildx. The final image is based on distroless `static` and runs as a non-root user.

- Local Docker is OrbStack. Run Docker containers strictly one at a time; the workstation is weak. "One at a time" refers to build and test containers; the lightweight Alertmanager dependency container started by `make test-integration` is the only permitted companion, and the target removes it when the run finishes or fails
- Use named volumes for caches so repeated runs are fast: `amrelay-go-mod:/go/pkg/mod` and `amrelay-go-build:/root/.cache/go-build` (the Makefile handles this)
- All Go work goes through `make` targets that wrap `docker run`

### Common Commands

```bash
make pull           # pull required Docker images (first run)
make build          # go build ./... (in Docker)
make vet            # go vet ./...
make test           # go test -race -count=1 ./...
make test-coverage  # tests with coverage report
make test-integration  # integration test against a real Alertmanager container
make lint           # golangci-lint (in Docker)
make fmt            # goimports + gofmt (in Docker)
make docker         # multi-arch image build into an OCI archive in tmp/; PUSH=1 to publish
make docker-load    # single-platform image build for the local host, loaded into Docker
make clean          # remove Docker cache volumes
make help           # list targets
```

## Git Workflow

**MANDATORY**: Follow [GIT-WORKFLOW.md](./GIT-WORKFLOW.md) for all changes.

- Branches grow from `main`: `feature/`, `bugfix/`, `docs/`, `refactor/`, `test/`, `hotfix/`
- Commit message format (Conventional Commits): `<type>(<scope>): <subject>`
- Types: `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`, `build`, `ci`, `chore`
- Atomic commits: one logical change per commit, every commit buildable and passing tests on its own
- Small fixes (typos, minor tweaks) can be committed directly to `main`

## Repository Layout

```
amrelay/
|-- cmd/
|   `-- amrelay/            # main command entry point
|-- internal/               # private packages (config, poller, dispatcher, server, ...)
|-- .github/
|   `-- workflows/ci.yml    # CI: lint, vet, tests, multi-arch image build (no push)
|-- Dockerfile              # multi-stage build, distroless static final image
|-- Makefile                # Docker wrappers for all build and test steps
|-- .golangci.yml           # linter configuration
|-- CHANGELOG.md            # Keep a Changelog format
|-- GIT-WORKFLOW.md         # branching and release workflow
|-- AGENTS.md               # this file
|-- README.md               # English readme
|-- README.ru.md            # Russian readme
|-- LICENSE                 # Apache License 2.0
`-- NOTICE
```

## Specification and Plan

The functional specification (technical requirements) and the development plan live in the keephq workspace, outside this repository. They are written in Russian. Do not copy their content into the repository without need, and never put absolute local paths into repository files.

## Constraints

1. **No local execution**: always use Docker or Kubernetes for running and testing
2. **One container at a time**: the workstation is weak; never run Docker builds in parallel
3. **Registry**: release images go only to Yandex Container Registry; do not push anywhere else
4. **Secrets**: never commit credentials, API keys, or absolute local paths
5. **ASCII punctuation**: strictly follow the typography rule above in every produced text
6. **Russian/English split**: communication in Russian, code and docs in English
