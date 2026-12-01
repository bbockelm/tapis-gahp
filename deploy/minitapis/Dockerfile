# syntax=docker/dockerfile:1
#
# minitapis: a mock Tapis v3 API for CI.
#
# Build from the root of the tapis-gahp repository:
#
#   docker build -f deploy/minitapis/Dockerfile -t minitapis .
#
# Run (seed config mounted read-only, data on a volume):
#
#   docker run --rm -p 8080:8080 -v $PWD/seed.yaml:/etc/minitapis/seed.yaml:ro \
#       -e MINITAPIS_CONFIG=/etc/minitapis/seed.yaml minitapis

FROM golang:1.26-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY minitapis/ ./minitapis/
COPY cmd/minitapis/ ./cmd/minitapis/
RUN CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o /out/minitapis ./cmd/minitapis

FROM debian:bookworm-slim
# Jobs are shell scripts unpacked from zip/tar archives: bash, unzip and
# tar (with gzip) must exist, as on a real Tapis exec host. tini reaps any
# background processes a job leaves behind.
RUN apt-get update \
 && apt-get install -y --no-install-recommends bash unzip tar gzip ca-certificates tini coreutils \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --uid 1000 --create-home --shell /bin/bash tapis \
 && mkdir -p /var/lib/minitapis /etc/minitapis \
 && chown tapis:tapis /var/lib/minitapis
COPY --from=build /out/minitapis /usr/local/bin/minitapis
USER tapis
ENV MINITAPIS_LISTEN=:8080 \
    MINITAPIS_DATA=/var/lib/minitapis
VOLUME /var/lib/minitapis
EXPOSE 8080
HEALTHCHECK --interval=5s --timeout=3s --retries=10 \
    CMD bash -c 'exec 3<>/dev/tcp/127.0.0.1/8080 && printf "GET /v3/jobs/healthcheck HTTP/1.0\r\n\r\n" >&3 && grep -q "200" <&3'
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/minitapis"]
