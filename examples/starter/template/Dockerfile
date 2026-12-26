# Build with --target server or --target upstream. The context is this module.
FROM golang:1.27.5-bookworm@sha256:d4287285014a0f2664e06158c254c19ac707abbdc2120e66cf6a5b6b6d29ed8f AS build
ARG VERSION=dev
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=1 go build -trimpath -ldflags "-X main.version=${VERSION}" -o /out/server ./cmd/server && \
    CGO_ENABLED=0 go build -trimpath -o /out/upstream ./cmd/upstream

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS base
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
USER 65532:65532

FROM base AS upstream
COPY --from=build /out/upstream /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/upstream"]
CMD ["-http", ":8081"]

FROM base AS server
COPY --from=build /out/server /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/server"]
CMD ["-http", ":8080", "-health", ":7001"]
