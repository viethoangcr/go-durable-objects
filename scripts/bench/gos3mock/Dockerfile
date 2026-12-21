FROM golang:1.27.5-bookworm@sha256:d4287285014a0f2664e06158c254c19ac707abbdc2120e66cf6a5b6b6d29ed8f AS build
WORKDIR /src
COPY main.go ./
RUN go mod init gos3mock && CGO_ENABLED=0 go build -trimpath -o /gos3mock .

FROM scratch
COPY --from=build /gos3mock /gos3mock
USER 65532:65532
ENTRYPOINT ["/gos3mock"]
