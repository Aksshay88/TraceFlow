FROM golang:1.26.11-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/processor ./cmd/processor
COPY internal ./internal
COPY migrations ./migrations
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /processor ./cmd/processor

FROM alpine:3.23
COPY --from=build /processor /usr/local/bin/processor
USER 65534:65534
ENTRYPOINT ["/usr/local/bin/processor"]
