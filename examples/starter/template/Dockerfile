# Build with --target server or --target upstream. The context is this module.
FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS build
ARG VERSION=dev
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=1 go build -trimpath -ldflags "-X main.version=${VERSION}" -o /out/server ./cmd/server && \
    CGO_ENABLED=0 go build -trimpath -o /out/upstream ./cmd/upstream

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS base
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
USER 65532:65532

FROM base AS upstream
COPY --from=build /out/upstream /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/upstream"]
CMD ["-http", ":8081"]

FROM base AS server
COPY --from=build /out/server /usr/local/bin/
# Deleted at every start, so a crash leaves no working copies in a restarted container.
ENV CACHE_DIR=/tmp/cache
ENTRYPOINT ["/usr/local/bin/server"]
CMD ["-http", ":8080", "-health", ":7001"]
