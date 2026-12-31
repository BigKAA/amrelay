# amrelay - alert relay between Prometheus Alertmanager and Keep.
# Multi-stage build: cross-compile natively on the build platform (no QEMU needed),
# then ship a distroless static image that runs as a non-root user.

# Build stage: pinned to BUILDPLATFORM so the Go compiler runs natively for the
# host architecture; TARGETOS/TARGETARCH select the output platform.
FROM --platform=$BUILDPLATFORM golang:1.25-alpine AS builder

ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
ARG COMMIT=unknown
ARG BUILD_DATE=unknown

WORKDIR /build

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath \
    -ldflags "-s -w -X main.version=${VERSION} -X main.commit=${COMMIT} -X main.buildDate=${BUILD_DATE}" \
    -o /out/amrelay ./cmd/amrelay

# Final stage: distroless static image, non-root user.
FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /out/amrelay /amrelay

# Explicit numeric uid/gid of the distroless "nonroot" user; numeric ids do
# not depend on passwd name resolution (and keep hadolint DL3066 quiet).
USER 65532:65532

EXPOSE 8080 8081

ENTRYPOINT ["/amrelay"]
