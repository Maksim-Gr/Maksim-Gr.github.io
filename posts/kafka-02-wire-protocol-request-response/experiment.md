# Reproduce the wire protocol lab

## Scope and versions

This experiment was executed locally on macOS with OrbStack, Docker Engine 29.8.2,
Apache Kafka 4.1.2 and TShark 5.0.0. It uses three combined broker/controller nodes,
three KRaft voters, one `orders` topic with three partitions and three replicas,
and one group named `analytics-group`. No throughput benchmark was run.

Kafka is pinned by tag and multi-platform image digest in `compose.yml`.
The optional capture tool is pinned in `capture.sh`. The client needs Go 1.22+
and has no dependencies outside the standard library. Allow roughly 2 GiB of
container memory for the three JVMs and their overhead. This is a lab sizing
suggestion, not a measured production requirement.

All exposed ports bind to host loopback only. Internal and controller listeners
are reachable on the private Compose network, not published host ports. The lab
uses plaintext without authentication. Use a trusted local machine; do not expose
these listeners as a production service.

## Start a fresh cluster

From the repository root:

```bash
cd posts/kafka-02-wire-protocol-request-response
bash lab.sh up
bash lab.sh topic
```

The topic command explicitly assigns replicas:

```text
orders-0: 3,1,2
orders-1: 1,2,3
orders-2: 2,3,1
```

On initial creation, the first replica is the preferred leader. Later failures
can change the current leader. `lab.sh topic` describes the actual result and
uses `--if-not-exists`; it does not rewrite an existing topic's assignment.

Inside containers, use `broker1:9092`; metadata returns `brokerN:9092` addresses.
On the host, use `127.0.0.1:19092`; metadata returns host ports 19092, 29092, 39092.
The distinction comes from separate INTERNAL and CLIENT advertised listeners.
The internal offsets topic uses three partitions for a small, explicit hashing
example. This is independent of the three data partitions.

## Capture before creating traffic

The host-facing Go client can be captured directly. On Linux:

```bash
sudo tcpdump -i any -s 0 -w kafka.pcap \
  'tcp port 19092 or tcp port 29092 or tcp port 39092'
```

On macOS:

```bash
sudo tcpdump -i lo0 -s 0 -w kafka.pcap \
  'tcp port 19092 or tcp port 29092 or tcp port 39092'
```

Stop with Ctrl-C after the test. `tcpdump -D` lists available interfaces. macOS
loopback captures do not necessarily include container-to-container traffic in
Docker Desktop or OrbStack's Linux VM. A Linux `any` capture also sees only the
interfaces in its own network namespace.

The console producer and consumers run inside broker 1. For the saved evidence,
tcpdump shared broker 1's network namespace. The helper uses only a separate
capture container and two capture capabilities; it does not mount the host
filesystem or change the Kafka image:

```bash
bash capture.sh start
```

This runs the equivalent of:

```bash
broker=$(docker compose -f compose.yml ps -q broker1)
docker run -d --name kafka-wire-capture --network "container:$broker" \
  --cap-add NET_RAW --cap-add NET_ADMIN \
  nicolaka/netshoot:v0.14@sha256:7f08c4aff13ff61a35d30e30c5c1ea8396eac6ab4ce19fd02d5a4b3b5d0d09a2 \
  tcpdump -i any -s 0 -U -w /tmp/kafka.pcap 'tcp port 9092 or tcp port 19092'
```

The capture includes replication Fetch traffic, CLI clients and periodic
health-check metadata requests. It includes incoming host connections to broker
1 but not the Go client's direct connections to brokers 2 and 3. It cannot show
broker2 ↔ broker3 exchanges that never cross broker1's interfaces. Starting after
the cluster is healthy also means existing replication TCP streams begin partway
through their lifetime. Prefer newly established client streams for decoding.

## Produce, consume and run discovery

```bash
bash lab.sh produce
bash lab.sh consume
bash lab.sh client
bash lab.sh test
```

The producer emits 30 keyed synthetic orders with `acks=all`. The classic consumer
reads up to 30 records and prints a total. A new `analytics-group` has no saved
position, so `--from-beginning` starts it at the earliest available offsets.
Committed offsets take precedence on repeated runs. Data is ordered within each
partition, not across the printed combined stream.

The Go discovery command is:

```bash
cd client
go test ./...
go vet ./...
go run . -bootstrap 127.0.0.1:19092 -topic orders
cd ..
```

It checks all advertised brokers, not just the bootstrap endpoint. Its fixed API
versions are ApiVersions v0 and Metadata v7. Console clients use their own
negotiated versions; compare the version column rather than assuming it matches
the simplified article examples.

After the classic consumer exits, optionally run:

```bash
bash lab.sh modern
```

This uses the same group with `group.protocol=consumer`. It does not reset
committed offsets. After a successful classic read, it may print no records and
end with a TimeoutException because its 10-second idle timeout expires. That
still allows capture of membership heartbeats. Do not run both protocol paths
concurrently for this simple experiment. A real migration has group configuration
and compatibility rules beyond this demonstration.

## Save and inspect

```bash
bash capture.sh stop
bash capture.sh cleanup
```

The script stops tcpdump with SIGINT, copies its pcap and converts it to
`build/broker1.pcapng` using tshark. It also writes `build/client-headers.tsv`.
The build directory is excluded from website downloads. These fresh files do
not overwrite the checked-in evidence. If interrupted after `start`, use `stop`
and `cleanup` to release the named recorder container.

Open the pcapng in Wireshark. Enable TCP reassembly and Decode As Kafka on TCP
ports 9092 and 19092. Suggested display filters:

```text
kafka.client_id == "c1"
kafka.api_key == 18
kafka.api_key == 3
kafka.api_key == 0
kafka.api_key == 1 && kafka.client_id == "wire-consumer"
kafka.api_key == 68 && kafka.client_id == "wire-modern"
tcp.stream == 20
```

Stream numbers are capture-local; 20 is the saved evidence's first Go connection,
not a stable number for a new run. Correlation IDs are connection-local too.
Requests carry API keys/versions; response decoding depends on remembered request
state. A dissector may display a response's inferred API key, but it is not an
API key physically present in the response header.

For the checked-in capture:

```bash
tshark -r evidence/broker1.pcapng \
  -d tcp.port==9092,kafka -d tcp.port==19092,kafka \
  -Y kafka -T fields -e frame.number -e tcp.stream \
  -e kafka.api_key -e kafka.api_version -e kafka.correlation_id

tshark -r evidence/broker1.pcapng \
  -d tcp.port==9092,kafka -d tcp.port==19092,kafka \
  -Y 'kafka.client_id == "c1" && kafka.api_key == 18' \
  -T fields -e frame.number -e tcp.payload
```

Expand Metadata requests/responses to inspect topic names, broker addresses and
leaders. Expand Produce and Fetch record sets to inspect record batches, magic,
base offsets, CRC, attributes, record counts and key/value bytes. A compressed
batch may require a supported codec in the dissector. TLS would hide these Kafka
fields from ordinary packet inspection; endpoint session secrets or endpoint
instrumentation would then be required.

The installed TShark 5.0.0 printed missing optional JSON/TRDP dictionary warnings
for its local installation. It still decoded the Kafka requests used below.
Dissectors in older Wireshark releases may not understand the latest negotiated
flexible bodies. Decode the custom client's v0/v7 exchange first, or use the
pinned Kafka source schemas to inspect a reassembled byte stream.

## Actual saved output

The following files come from the executed lab, not from invented transcripts:

- [broker1.pcapng](evidence/broker1.pcapng): the complete broker1 namespace capture.
- [client.txt](evidence/client.txt): discovery output and all three endpoint checks.
- [consumer.txt](evidence/consumer.txt): 30 consumed synthetic orders and total.
- [modern.txt](evidence/modern.txt): zero new records, followed by the configured timeout.
- [client-headers.tsv](evidence/client-headers.tsv): focused request headers extracted from that capture.
- [capture.txt](evidence/capture.txt): tcpdump's actual capture statistics.
- [versions.txt](evidence/versions.txt): tool and Kafka versions queried for the run.
- [SHA256SUMS.txt](evidence/SHA256SUMS.txt): hashes of the saved evidence.

The TSV columns, without a header row, are frame number, TCP stream, API key,
API version, correlation ID and client ID. Selected rows from the saved file:

```text
450     10      0       13      6       wire-producer
875     20      18      0       42      c1
879     20      3       7       43      c1
2379    44      11      9       8       wire-consumer
2384    44      14      5       10      wire-consumer
10106   164     68      1       20      wire-modern
```

Frame 875's actual TCP payload is:

```text
0000000c001200000000002a00026331
```

This matches the constructed sixteen-byte request and its unit test. The actual
client output reports `orders-0 -> broker 3 epoch 0`, `orders-1 -> broker 1 epoch
0`, and `orders-2 -> broker 2 epoch 0`. Epochs 8/5/6 in the article are illustrative
state, not values claimed from this fresh cluster.

The captured producer uses Produce v13 and the captured consumers use Fetch v18;
the article uses v8/v11 for readable, explicitly selected examples. The short
classic consume run did not capture a periodic Heartbeat key 12. Group heartbeat
behavior there is explained from its official schema, not asserted as an
observation in this capture. Fetch packets also include broker replication traffic;
filter by client ID to separate it from consumer activity.

No leadership-failure injection, TLS decryption, latency benchmark or long-poll
threshold timing measurement is claimed. Those timelines are explanatory diagrams.

## Shut down

```bash
bash lab.sh down
```

This removes this Compose project's disposable containers and network. No external
cluster is used. Keep any fresh capture you want before removing its capture
container. The helper's `cleanup` removes only the recorder named
`kafka-wire-capture`; it fails rather than force-removing a running recorder.
