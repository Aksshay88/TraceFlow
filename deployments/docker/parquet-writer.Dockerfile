FROM golang:1.26.11-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/parquet-writer ./cmd/parquet-writer
COPY internal ./internal
COPY migrations ./migrations
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /parquet-writer ./cmd/parquet-writer

FROM alpine:3.23
RUN mkdir -p /data/telemetry && chown 65534:65534 /data/telemetry
COPY --from=build /parquet-writer /usr/local/bin/parquet-writer
USER 65534:65534
ENTRYPOINT ["/usr/local/bin/parquet-writer"]
