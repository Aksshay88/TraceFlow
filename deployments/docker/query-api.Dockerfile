FROM golang:1.26.11-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/query-api ./cmd/query-api
COPY internal ./internal
COPY migrations ./migrations
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=1 go build -trimpath -o /query-api ./cmd/query-api

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends wget libstdc++6 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /query-api /usr/local/bin/query-api
WORKDIR /tmp
USER 65534:65534
ENTRYPOINT ["/usr/local/bin/query-api"]
