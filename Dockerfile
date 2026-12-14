FROM golang:1.27.5-bookworm@sha256:d4287285014a0f2664e06158c254c19ac707abbdc2120e66cf6a5b6b6d29ed8f AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY actor/ actor/
COPY cmd/ cmd/
COPY durable/ durable/
COPY examples/agents/ examples/agents/
COPY examples/chat/ examples/chat/
COPY examples/editor/ examples/editor/
COPY internal/ internal/
COPY proto/ proto/
RUN CGO_ENABLED=1 go build -trimpath -o /bin-out/ ./cmd/...

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /bin-out/ /usr/local/bin/
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/godo"]
CMD ["-pod"]
