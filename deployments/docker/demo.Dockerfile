FROM golang:1.26.11-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/demo ./cmd/demo
COPY internal ./internal
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /demo ./cmd/demo

FROM alpine:3.23
COPY --from=build /demo /usr/local/bin/traceflow-demo
USER 65534:65534
ENTRYPOINT ["/usr/local/bin/traceflow-demo"]
