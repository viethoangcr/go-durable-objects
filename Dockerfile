ARG VERSION=dev
FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS build
ARG VERSION
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/godo/go.mod cmd/godo/go.sum cmd/godo/
COPY examples/go.mod examples/go.sum examples/
RUN go mod download && go -C cmd/godo mod download
COPY *.go ./
COPY actor/ actor/
COPY cmd/ cmd/
COPY durable/ durable/
COPY examples/agents/ examples/agents/
COPY examples/chat/ examples/chat/
COPY examples/demo/ examples/demo/
COPY examples/editor/ examples/editor/
COPY internal/ internal/
COPY proto/ proto/
RUN export CGO_ENABLED=1 GOFLAGS="-trimpath '-ldflags=-X github.com/viethoangcr/go-durable-objects/internal/version.Version=${VERSION}'" && \
    go build -o /bin-out/ ./cmd/doctl && \
    go -C cmd/godo build -o /bin-out/ .

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
ARG VERSION
LABEL org.opencontainers.image.title="godo" \
      org.opencontainers.image.version="${VERSION}"
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /bin-out/ /usr/local/bin/
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/godo"]
CMD ["-pod"]
