FROM golang:1.26.11-bookworm@sha256:ea47ee45f1284d60f9cc09cb2c3bb4f508c256b640bd8bb30342ff13d1adcb52 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/parquet-writer ./cmd/parquet-writer
COPY internal ./internal
COPY migrations ./migrations
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /parquet-writer ./cmd/parquet-writer

FROM alpine:3.23@sha256:469c9ea410b9215eaee7976ba6c0639039b444be8e5d638f7abbada189971eb2
RUN mkdir -p /data/telemetry && chown 65534:65534 /data/telemetry
COPY --from=build /parquet-writer /usr/local/bin/parquet-writer
USER 65534:65534
ENTRYPOINT ["/usr/local/bin/parquet-writer"]
