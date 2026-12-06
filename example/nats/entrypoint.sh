#!/bin/sh
# Starts nats-server, creates the DECREE stream when it is missing, and
# hands the server SIGTERM.
nats-server -c /etc/nats/nats.conf &
pid=$!
trap 'kill -TERM "$pid"' TERM INT
until nats -s nats://127.0.0.1:4222 account info >/dev/null 2>&1; do
  kill -0 "$pid" 2>/dev/null || exit 1
  sleep 0.2
done
nats -s nats://127.0.0.1:4222 stream info DECREE >/dev/null 2>&1 \
  || nats -s nats://127.0.0.1:4222 stream add DECREE --config /etc/nats/stream.json \
  || { kill -TERM "$pid"; exit 1; }
# The first wait ends at the trap; the second waits for the server to exit.
wait "$pid"
wait "$pid"
