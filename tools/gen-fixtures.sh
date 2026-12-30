#!/bin/sh
# gen-fixtures.sh - generate the fork formatter fixtures inside the
# keep-test-runner image (see tools/gen_fixtures.py for what is produced).
#
# Usage:
#   tools/gen-fixtures.sh <fork-checkout-dir> [stub-dir]
#
# Arguments:
#   <fork-checkout-dir>  path to a Keep fork checkout. Its git HEAD is
#                        recorded in the generated fixture file. Run this
#                        wrapper again after every fork update to refresh
#                        internal/keep/testdata/fork_formatter_fixtures.json,
#                        then fix the conformance test together with the
#                        fork-side changes.
#   [stub-dir]           optional path to a directory with a stand-in
#                        `playwright` package used by the keep import chain;
#                        mounted read-only at /stub (KEEP_PLAYWRIGHT_STUB
#                        environment variable works too). Omit it when the
#                        import chain does not need playwright.
#
# The amrelay repository itself is mounted read-write at /work so the
# generator can write internal/keep/testdata/. Run it from anywhere; only
# the arguments carry the local paths. Docker containers run strictly one
# at a time on this workstation.
set -e

REPO_DIR=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
FORK_DIR=${1:?usage: tools/gen-fixtures.sh <fork-checkout-dir> [stub-dir]}
STUB_DIR=${2:-${KEEP_PLAYWRIGHT_STUB:-}}

# The fork commit is resolved on the HOST: the checkout may be a git
# worktree whose .git file points at a host path that does not exist
# inside the container, and the image carries no git binary.
FORK_COMMIT=$(git -C "$FORK_DIR" rev-parse HEAD 2>/dev/null || true)

GENERATOR="python /work/tools/gen_fixtures.py /work/internal/keep/testdata/fork_formatter_fixtures.json"

if [ -n "$STUB_DIR" ]; then
    docker run --rm --entrypoint sh \
        -e SKIP_DOCKER=true \
        -e FORK_COMMIT="$FORK_COMMIT" \
        -e PYTHONPATH=/stub:/src \
        -v "$STUB_DIR":/stub:ro \
        -v "$FORK_DIR":/src:ro \
        -v "$REPO_DIR":/work \
        -w /src \
        keep-test-runner:latest \
        -c "$GENERATOR"
else
    docker run --rm --entrypoint sh \
        -e SKIP_DOCKER=true \
        -e FORK_COMMIT="$FORK_COMMIT" \
        -e PYTHONPATH=/src \
        -v "$FORK_DIR":/src:ro \
        -v "$REPO_DIR":/work \
        -w /src \
        keep-test-runner:latest \
        -c "$GENERATOR"
fi
