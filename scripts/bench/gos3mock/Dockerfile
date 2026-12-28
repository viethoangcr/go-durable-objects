FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS build
WORKDIR /src
COPY main.go ./
RUN go mod init gos3mock && CGO_ENABLED=0 go build -trimpath -o /gos3mock .

FROM scratch
COPY --from=build /gos3mock /gos3mock
USER 65532:65532
ENTRYPOINT ["/gos3mock"]
