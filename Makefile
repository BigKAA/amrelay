# amrelay/Makefile - Docker wrappers for building, testing and linting.
# No local Go or golangci-lint installation is required: every target runs in Docker.
#
# Usage:
#   make pull           - download the required Docker images (first run)
#   make build          - compile all packages
#   make vet            - run go vet
#   make test           - run tests with race detection
#   make test-coverage  - run tests with a coverage report
#   make test-integration - integration test against a real Alertmanager container
#   make lint           - run golangci-lint
#   make fmt            - format code with goimports and gofmt
#   make docker         - build a multi-arch image into an OCI archive (PUSH=1 to publish)
#   make docker-load    - build a single-platform image for the local host
#   make clean          - remove Docker cache volumes
#   make help           - list targets

# --- Variables ---
IMAGE        ?= cr.cloud.yandex.net/crpklna5l8v5m7c0ipst/amrelay
VERSION      ?= dev
# Build stamps passed into the image: the short commit of the working tree
# and the UTC build time. "unknown" keeps a git-less checkout honest.
COMMIT       ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
BUILD_DATE   ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || echo unknown)
GO_VERSION   ?= 1.25
LINT_VERSION ?= v2.8.0

# Directory for local build output (OCI archives)
DIST_DIR ?= tmp

# Multi-arch buildx builder
BUILDER ?= amrelay-builder

# Docker volumes for the Go module and build caches (keep repeated runs fast)
GO_MOD_VOLUME     = amrelay-go-mod
GO_BUILD_VOLUME   = amrelay-go-build
LINT_CACHE_VOLUME = amrelay-go-cache-lint

# Docker images
GO_IMAGE   = golang:$(GO_VERSION)
LINT_IMAGE = golangci/golangci-lint:$(LINT_VERSION)

# Alertmanager used by test-integration (override to test another version)
ALERTMANAGER_IMAGE ?= prom/alertmanager:v0.35.1

# Tiny image for the readiness probe of test-integration (busybox wget)
PROBE_IMAGE ?= busybox:stable

# Container name prefix
CN = amrelay

# Integration test: dedicated network and the base URL of the Alertmanager
# container inside it (user-defined networks resolve container names)
INTEGRATION_NETWORK = amrelay-it
INTEGRATION_URL     = http://$(CN)-it-alertmanager:9093

# Remove the previous container (if left over after an interruption)
define remove_old
	@docker rm -f $(CN)-$(1) 2>/dev/null || true
endef

# Common docker run flags
# CURDIR (not PWD) is used so `make -C /path/to/repo` from another directory
# still mounts the Makefile's directory into the container.
DOCKER_RUN = docker run --rm \
	-v $(CURDIR):/workspace \
	-v $(GO_MOD_VOLUME):/go/pkg/mod \
	-v $(GO_BUILD_VOLUME):/root/.cache/go-build \
	-w /workspace \
	-e GOFLAGS=-buildvcs=false

.PHONY: pull build vet test test-coverage test-integration lint fmt docker docker-load clean help

## build: compile all packages
# The output is written into /tmp inside the container, outside the mounted
# repository, so the working tree stays clean: `go build ./...` would
# otherwise drop a binary into the repository root when it matches exactly
# one main package. With several main packages every executable still lands
# in /tmp/amrelay-bin/.
build:
	$(call remove_old,build)
	$(DOCKER_RUN) --name $(CN)-build $(GO_IMAGE) \
		sh -c 'mkdir -p /tmp/amrelay-bin && go build -o /tmp/amrelay-bin/ ./...'

## vet: run go vet on all packages
vet:
	$(call remove_old,vet)
	$(DOCKER_RUN) --name $(CN)-vet $(GO_IMAGE) go vet ./...

## test: run tests with race detection
test:
	$(call remove_old,test)
	$(DOCKER_RUN) --name $(CN)-test $(GO_IMAGE) go test -race -count=1 ./...

## test-coverage: run tests with a coverage report
test-coverage:
	$(call remove_old,coverage)
	$(DOCKER_RUN) --name $(CN)-coverage $(GO_IMAGE) \
		sh -c 'go test -race -count=1 -coverprofile=/tmp/coverage.out ./... && go tool cover -func=/tmp/coverage.out'

## test-integration: run the integration test against a real Alertmanager container
# Starts a disposable Alertmanager on the dedicated amrelay-it network, waits
# until GET /-/ready answers 200, then runs the integration-tagged tests
# against it. The container and the network are always removed afterwards -
# also when the test fails or the run is interrupted - and a failing test
# fails the target with the test's exit status. The Go readiness-wait inside
# the test covers the same race for CI service containers.
test-integration:
	$(call remove_old,it-alertmanager)
	$(call remove_old,test-integration)
	docker network rm $(INTEGRATION_NETWORK) 2>/dev/null || true
	docker network create $(INTEGRATION_NETWORK)
	sh -c '\
		set -e; \
		cleanup() { \
			docker rm -f $(CN)-it-alertmanager $(CN)-test-integration 2>/dev/null || true; \
			docker network rm $(INTEGRATION_NETWORK) 2>/dev/null || true; \
		}; \
		trap "exit 130" INT; \
		trap "exit 143" TERM; \
		trap "rc=\$$?; cleanup; exit \$$rc" EXIT; \
		docker run -d --name $(CN)-it-alertmanager \
			--network $(INTEGRATION_NETWORK) \
			--restart no \
			$(ALERTMANAGER_IMAGE) 1>/dev/null; \
		tries=0; \
		until docker run --rm --network $(INTEGRATION_NETWORK) $(PROBE_IMAGE) \
			wget -q -O /dev/null $(INTEGRATION_URL)/-/ready; do \
			tries=$$((tries + 1)); \
			if [ "$$tries" -ge 30 ]; then \
				echo "Alertmanager at $(INTEGRATION_URL) did not become ready in time" >&2; \
				exit 1; \
			fi; \
			sleep 1; \
		done; \
		$(DOCKER_RUN) --network $(INTEGRATION_NETWORK) \
			-e AMRELAY_TEST_ALERTMANAGER_URL=$(INTEGRATION_URL) \
			--name $(CN)-test-integration \
			$(GO_IMAGE) \
			go test -race -count=1 -tags=integration ./internal/alertmanager -run "^TestIntegration" -v'

## lint: static analysis with golangci-lint
lint:
	$(call remove_old,lint)
	docker run --rm --name $(CN)-lint \
		-v $(CURDIR):/workspace \
		-v $(LINT_CACHE_VOLUME):/root/.cache \
		-w /workspace \
		-e GOFLAGS=-buildvcs=false \
		$(LINT_IMAGE) \
		sh -c 'golangci-lint config verify && golangci-lint run ./...'

## fmt: format code with goimports and gofmt
# goimports is pinned to the newest version that builds with GO_IMAGE (golang 1.25);
# @latest already requires go >= 1.26.
GOIMPORTS_VERSION ?= v0.30.0
fmt:
	$(call remove_old,fmt)
	$(DOCKER_RUN) --name $(CN)-fmt $(GO_IMAGE) \
		sh -c 'go install golang.org/x/tools/cmd/goimports@$(GOIMPORTS_VERSION) && \
			goimports -w -local github.com/BigKAA/amrelay . && \
			gofmt -w .'

## docker: build a multi-arch image (linux/amd64 + linux/arm64) into an OCI archive in tmp/; PUSH=1 publishes it to the registry
# --provenance=false keeps buildx from adding provenance attestation
# manifests, which would appear in the index as unknown/unknown platforms.
docker:
	@mkdir -p $(DIST_DIR)
	@docker buildx inspect $(BUILDER) >/dev/null 2>&1 || docker buildx create --name $(BUILDER)
	docker buildx build --builder $(BUILDER) \
		--platform linux/amd64,linux/arm64 \
		--provenance=false \
		--build-arg VERSION=$(VERSION) \
		--build-arg COMMIT=$(COMMIT) \
		--build-arg BUILD_DATE=$(BUILD_DATE) \
		-t $(IMAGE):$(VERSION) \
		$(if $(PUSH),--push,--output type=oci,dest=$(DIST_DIR)/amrelay-$(VERSION)-multiarch.tar) \
		.

## docker-load: build a single-platform image for the local host architecture and load it into Docker
docker-load:
	docker buildx build --load \
		--build-arg VERSION=$(VERSION) \
		--build-arg COMMIT=$(COMMIT) \
		--build-arg BUILD_DATE=$(BUILD_DATE) \
		-t $(IMAGE):$(VERSION) .

## pull: download all required Docker images
pull:
	docker pull $(GO_IMAGE)
	docker pull $(LINT_IMAGE)
	docker pull $(ALERTMANAGER_IMAGE)
	docker pull $(PROBE_IMAGE)
	docker pull gcr.io/distroless/static-debian12:nonroot
	@echo ""
	@echo "Images pulled:"
	@echo "  $(GO_IMAGE)   - build, test, vet, fmt"
	@echo "  $(LINT_IMAGE) - lint"
	@echo "  $(ALERTMANAGER_IMAGE) - test-integration"
	@echo "  $(PROBE_IMAGE) - test-integration readiness probe"
	@echo "  gcr.io/distroless/static-debian12:nonroot - runtime base image"

## clean: remove Docker volumes with caches
clean:
	docker volume rm $(GO_MOD_VOLUME) 2>/dev/null || true
	docker volume rm $(GO_BUILD_VOLUME) 2>/dev/null || true
	docker volume rm $(LINT_CACHE_VOLUME) 2>/dev/null || true

## help: list targets
help:
	@echo "Targets:"
	@grep -E '^## ' $(MAKEFILE_LIST) | sed 's/^## /  /'
