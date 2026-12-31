# The build context is this module alone: go.mod, go.sum and your source.
FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=1 go build -trimpath -o /inventory .

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /inventory /usr/local/bin/
# Deleted at every start, so a crash leaves no working copies in a restarted container.
ENV CACHE_DIR=/tmp/cache
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/inventory"]
CMD ["-http", ":8080", "-health", ":7000"]
