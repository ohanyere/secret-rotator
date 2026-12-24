FROM golang:1.25.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY api api
COPY internal internal
COPY cmd cmd
ENV GOMAXPROCS=2 CGO_ENABLED=0
RUN go build -p 1 -trimpath -o /out/manager ./cmd/manager && \
    go build -p 1 -trimpath -o /out/secret-rotator-report ./cmd/secret-rotator-report

FROM build AS fixture
COPY examples/demo examples/demo
RUN go build -p 1 -tags=integration -trimpath -o /out/demo ./examples/demo

FROM alpine:3.23 AS base
WORKDIR /app
USER 65532:65532
HEALTHCHECK --interval=15s --timeout=3s CMD wget -q -O /dev/null http://127.0.0.1:8080/healthz || exit 1

FROM base AS demo
COPY --from=fixture /out/demo /app/demo
ENTRYPOINT ["/app/demo"]

FROM base AS manager
COPY --from=build /out/ /app/
ENTRYPOINT ["/app/manager"]
