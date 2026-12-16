#
# Multi-stage Dockerfile for teranode-bridge. Produces a single static binary
# at /usr/local/bin/teranode-bridge on a distroless nonroot base.
#
# No ENV defaults are baked in: the bridge is configured entirely by flags, so
# pass them as the container command / Helm `args`. See docs/configuration.md.

FROM ghcr.io/lightwebinc/mirror/golang:1.27-alpine@sha256:cb67d552492e97d53bd3b48dd97f8dcb7c18db39fcc5d946c2e8e6524bc31253 AS builder
RUN apk add --no-cache git ca-certificates
WORKDIR /src

COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod \
    go mod download

COPY . .
ARG VERSION=dev
# The platform BuildKit is building for. Declared without a value: a
# default here would replace BuildKit's value, and every platform's image
# would carry binaries for the default architecture.
ARG TARGETOS
ARG TARGETARCH
ARG TARGETPLATFORM
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    set -eux; \
    mkdir -p /out; \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
      go build -trimpath -buildvcs=false \
        -ldflags "-s -w -X main.Version=${VERSION}" \
        -o /out/teranode-bridge ./cmd/teranode-bridge

# Refuse an image whose binaries are not for its platform: each one's ELF
# machine (bytes 18-19) must match TARGETPLATFORM, read apart from the
# TARGETARCH the build used.
RUN set -eu; \
    case "${TARGETPLATFORM}" in linux/amd64*) want='3e 00';; linux/arm64*) want='b7 00';; \
      *) echo "unsupported TARGETPLATFORM '${TARGETPLATFORM}'" >&2; exit 1;; esac; \
    for b in /out/*; do \
      got=$(od -An -tx1 -j18 -N2 "$b" | xargs); \
      [ "$got" = "$want" ] || { echo "$b: ELF machine '$got', want '$want' for ${TARGETPLATFORM}" >&2; exit 1; }; \
    done

FROM gcr.io/distroless/static:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
USER nonroot:nonroot
COPY --from=builder /out/ /usr/local/bin/

# The licences travel with the image, not only with the source tree. The binary
# above is statically linked, so it contains the code of every module in
# LICENSE-THIRD-PARTY and none of their licence files. Apache-2.0 section 4,
# MIT and BSD-3 all require their text to reach the recipient of a binary.
COPY LICENSE NOTICE LICENSE-THIRD-PARTY /usr/share/doc/teranode-bridge/
# tx / subtree / block delivery lanes, the retrieval plane, then the metrics
# and health listener (-metrics-addr, which also serves /health*).
EXPOSE 8725 9143 9144 9145 9146
ENTRYPOINT ["/usr/local/bin/teranode-bridge"]
