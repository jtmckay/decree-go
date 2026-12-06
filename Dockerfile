# decree-go and the decree binary it runs, on Debian slim. CI publishes it
# as ghcr.io/jtmckay/decree-go (.github/workflows/docker.yml).
#
# Mount the project's .decree/ at /project/.decree, read-only: the config is
# .decree/decree-go.yml, and decree-go writes nothing there. Every message it
# queues goes through the running daemon's socket, .decree/daemon.sock, so it
# needs no write access to inbox/, only permission to connect to the socket:
# run it as inbox/'s owner or in its group, the same uid/gid as the daemon's
# container (USER below is 1000:1000; compose's `user:` overrides it). Keep
# .decree/ on a local volume or bind mount, shared by both containers on one
# host: a Unix socket does not cross a network filesystem.
# Arguments follow the -config, so `docker run … decree-go -check` checks the
# mounted config; the image's decree binary is what -check runs.
# The daemon is off (DECREE_GO_DAEMON=false): it runs your scripts, which
# need their own tools and the project read-write, so run `decree daemon` in a
# container of its own (example/compose.yml). /healthz is healthy for
# daemon.grace (10 s) before the daemon's socket is up, then only while
# decree-go is connected to it.
#
#   docker build -t decree-go .
#   docker build --build-arg DECREE_TAG=v0.6.3 --build-arg VERSION=v1.0.0 -t decree-go .

ARG DECREE_TAG=v0.6.3

FROM golang:1.22-bookworm AS build
ARG DECREE_TAG
# The release's own install.sh fetches its static Linux x86-64 binary and checks its sha256.
RUN curl -fsSL -o /tmp/install.sh "https://github.com/jtmckay/decree/releases/download/${DECREE_TAG}/install.sh" \
    && XDG_BIN_HOME=/out sh /tmp/install.sh "${DECREE_TAG}"
# The version `decree-go -version` prints; CI passes the git tag or commit.
ARG VERSION=devel
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w -X main.version=${VERSION}" -o /out/decree-go ./cmd/decree-go

FROM debian:bookworm-slim
ARG DECREE_TAG
LABEL org.opencontainers.image.source="https://github.com/jtmckay/decree-go" \
      org.opencontainers.image.description="HTTP front door of a decree project, with decree ${DECREE_TAG}"
RUN apt-get update \
    && apt-get install -y --no-install-recommends bash ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/decree /usr/local/bin/decree
COPY --from=build /out/decree-go /usr/local/bin/decree-go
WORKDIR /project
# Inside a container, listen on every interface; publish the port, or keep it on the
# compose network behind a reverse proxy.
ENV DECREE_GO_LISTEN=0.0.0.0:8801 \
    DECREE_GO_DAEMON=false
EXPOSE 8801
USER 1000:1000
HEALTHCHECK --interval=30s --timeout=5s CMD ["decree-go", "-config", "/project/.decree/decree-go.yml", "-healthcheck"]
ENTRYPOINT ["decree-go", "-config", "/project/.decree/decree-go.yml"]
