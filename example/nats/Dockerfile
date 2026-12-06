# NATS with JetStream for example/compose.yml, and the stream decree-go
# reads from and publishes to, created at start when missing:
#
#   DECREE: decree.emit.>   messages to queue (NATS emit endpoints)
#           decree.reply.>  replies to waiting runs (NATS reply endpoints)
#           decree.runs.>   every run event (NATS egress)
#
# decree-go creates no stream: its retention, limits and duplicate window
# (stream.json) are yours. Request subjects, such as decree.status, stay
# outside every stream, or the stream would answer a request with its ack.
# nats-box brings the nats CLI that creates the stream.

FROM nats:2-alpine AS server

FROM natsio/nats-box:latest
COPY --from=server /usr/local/bin/nats-server /usr/local/bin/nats-server
COPY nats.conf stream.json /etc/nats/
COPY entrypoint.sh /usr/local/bin/nats-entrypoint.sh
EXPOSE 4222
ENTRYPOINT ["/usr/local/bin/nats-entrypoint.sh"]
