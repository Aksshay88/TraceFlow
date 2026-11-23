FROM golang:1.26.11-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/ingestor ./cmd/ingestor
COPY internal ./internal
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /ingestor ./cmd/ingestor

FROM alpine:3.23
COPY --from=build /ingestor /usr/local/bin/ingestor
USER 65534:65534
ENTRYPOINT ["/usr/local/bin/ingestor"]
