# Minimal Kafka discovery client

Go 1.22+, standard library only. Start the three-broker lab with `../lab.sh`
from its directory, then run:

```bash
go test ./...
go vet ./...
go run . -bootstrap 127.0.0.1:19092 -topic orders
```

The client sends ApiVersions v0 (header v1, empty body) and Metadata v7 (header
v1, orders topic, auto-creation disabled). It reads response header v0, validates
correlations, decodes full v0/v7 bodies and prints broker and partition leader
maps. It repeats discovery on every advertised endpoint to check reachability.

Each exchange has a deadline. Frames are capped at 8 MiB before allocation;
strings and array counts are bounded against remaining bytes. This limit is
for this discovery exercise, not a Kafka-wide maximum. Errors terminate the
program and the connection is closed. NULL rack/cluster ID fields are read but
not retained because they are unnecessary for these routing tables.

The tests include exact article bytes, a literal synthetic Metadata fixture,
truncated data, invalid lengths/counts, short reads/writes, correlation mismatch
and deadlines. To explore malformed input further:

```bash
go test -race ./...
go test -fuzz=FuzzDecoders -fuzztime=10s
```

This educational client implements no Produce, Fetch, groups, transactions,
compression, flexible bodies, TLS, SASL, bootstrap failover, metadata refresh or
retry/reconnect policy. It serializes requests, so it has no concurrent in-flight
request scheduler. It is not a production client.
