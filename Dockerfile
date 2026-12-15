# syntax=docker/dockerfile:1
FROM golang:1.27.5-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends libsystemd-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=1 go build -trimpath -o /out/sreplane ./cmd/sreplane \
    && CGO_ENABLED=1 go build -trimpath -o /out/sred ./cmd/sred

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libsystemd0 \
    && rm -rf /var/lib/apt/lists/*

FROM runtime AS sreplane
COPY --from=build /out/sreplane /usr/local/bin/sreplane
USER 65532:65532
EXPOSE 8443 8080
ENTRYPOINT ["/usr/local/bin/sreplane"]

FROM runtime AS sred
RUN mkdir -p /var/lib/sred && chown 65532:65532 /var/lib/sred
COPY --from=build /out/sred /usr/local/bin/sred
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/sred"]
