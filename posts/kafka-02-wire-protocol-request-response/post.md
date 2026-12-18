---
title: "Kafka Wire Protocol: From Bootstrap to Produce and Fetch"
date: 2026-12-17
description: "Trace Kafka requests from bootstrap to partition leaders and group coordinators, decode real binary layouts, and build a small Go discovery client."
tags: [kafka, networking]
slug: kafka-wire-protocol-request-response
series: Kafka Under the Hood
part: 2
tested_on: Apache Kafka 4.1.2
---

In [Part 01](/posts/kafka-producer-on-the-wire/), I followed an order into Kafka's binary protocol. The client discovers brokers, writes batches and fetches records over TCP. I want to make that conversation concrete now. What does the first request contain? Which broker receives the next one? What changes when that broker fails?

I'll keep one cluster throughout and separate the bytes we can decode exactly from the larger request bodies that are easier to read as field maps. The practical example uses Apache Kafka 4.1.2 in KRaft mode and a small Go client built with the standard library.

## TL;DR

A Kafka client keeps routing state. Metadata maps broker IDs to addresses and topic partitions to leaders. FindCoordinator discovers the broker responsible for a consumer group. Produce and Fetch go to data brokers; group membership and committed offsets go to the coordinator.

Every exchange has a length prefix and a correlation ID. API versions select binary schemas independently for each request. When a route becomes stale, the client refreshes the relevant state and retries within its deadline. A successful TCP connection to a bootstrap broker establishes only the first of those routes.

## 1. One cluster, several broker roles

Our topic is `orders`, with three partitions and replication factor three. There is one producer and one consumer group, `analytics-group`. A single consumer initially owns all three partitions.

| Partition | Leader | Replicas in preferred order | ISR in the healthy example |
|---|---:|---|---|
| `orders-0` | 3 | 3, 1, 2 | 3, 1, 2 |
| `orders-1` | 1 | 1, 2, 3 | 1, 2, 3 |
| `orders-2` | 2 | 2, 3, 1 | 2, 3, 1 |

![Three brokers with one orders partition leader on each broker](diagrams/topology.svg)

Broker 1 is a *bootstrap broker* because I put its address in the client's configuration. It has no special forwarding role. Broker 3 is the partition leader for `orders-0`; brokers 1 and 2 are its followers. Broker 1 is simultaneously the leader for `orders-1`.

For the decoded examples, assume broker 2 coordinates `analytics-group`. The lab discovers this role; its actual placement can differ. The *group coordinator* is a broker that tracks membership and offsets. In the classic protocol, the *consumer group leader* is a consumer member selected to compute the assignment. With one consumer, that consumer is the group leader. It does not become a broker or relay other consumers' Fetch traffic.

The *KRaft controller* manages cluster metadata and partition leadership through the controller quorum. Clients do not send ordinary Produce, Fetch or group membership requests to a dedicated controller listener. Our small lab runs broker and controller roles together on each node, with one active controller elected from the three voters. Production deployments can separate them. These are logical roles, and their placement is independent. See Kafka's [KRaft operations documentation](https://kafka.apache.org/41/operations/kraft/).

## 2. Where does a TCP message end?

A socket gives the receiver a byte stream. One read may return two bytes of a four-byte length. Another may return the rest of the prefix and part of the body. Several Kafka messages can also arrive together. A successful write may accept only part of the supplied buffer. The implementation must advance through the buffer until all bytes are written, then use complete reads for the prefix and the declared payload.

Kafka puts a signed big-endian `INT32` length before each request and response. The length counts the bytes following it. It excludes the prefix's own four bytes. A receiver must reject negative, implausibly short and oversized lengths before allocating memory.

```text
Request:
[Length prefix: INT32]
[API key: INT16]
[API version: INT16]
[Correlation ID: INT32]
[Client ID: NULLABLE_STRING]
[Optional header tagged fields]
[Request body]

Response:
[Length prefix: INT32]
[Correlation ID: INT32]
[Optional header tagged fields]
[Response body]
```

![Request fields, including optional header tags](diagrams/request-frame.svg)

![Response fields and lookup of the outstanding request schema](diagrams/response-frame.svg)

Fixed-width integers use network byte order. For example, decimal 42 is `00 00 00 2A` as an `INT32`. Ordinary `STRING` fields have an `INT16` byte length followed by UTF-8 bytes; ordinary arrays have an `INT32` element count followed by their elements. A nullable ordinary string or array encodes null as `-1`, while zero means an empty value. Null is valid only where the schema permits it.

Flexible API versions use compact strings and arrays in their bodies. Their length prefix is an `UNSIGNED_VARINT` containing `N + 1`; zero represents null for nullable fields. An empty compact string is `01`, and `c1` is `03 63 31`. This unsigned base-128 encoding uses seven payload bits per byte and a continuation bit. It differs from the signed, zigzag `VARINT` and `VARLONG` used inside individual records.

Flexible structures also end with tagged fields: an unsigned-varint tag count, then ordered tag ID, byte size and payload for each tag. A zero count is the single byte `00`. A decoder can skip an unknown tag using its size. Nested structures have their own tag sections; there is no single global tag area that replaces all of them. The design is specified in [KIP-482](https://cwiki.apache.org/confluence/display/KAFKA/KIP-482%3A+The+Kafka+Protocol+should+Support+Optional+Tagged+Fields).

The API version selects the header version too. Ordinary client requests here use request header v1; flexible requests normally use v2, which appends header tags. The client ID still uses the old `INT16` length even in request header v2. Non-flexible responses normally use response header v0; flexible responses normally use v1 with tags. ApiVersions is an important exception: its responses use header v0 even when the response body is flexible. These rules are visible in the [request header schema](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/RequestHeader.json), [response header schema](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/ResponseHeader.json) and [ApiVersions response schema](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/ApiVersionsResponse.json).

A response needs no API key or version because the client has already stored them with the outstanding request. For example:

```text
(connection A, correlation 42) -> ApiVersions v0, response header v0
(connection A, correlation 43) -> Metadata v7, response header v0
```

The client first reads the correlation ID, then selects the stored response schema. IDs must distinguish outstanding requests on that connection. Multiple requests can be in flight, and Kafka sends their responses in request order on a connection; connections to different brokers have no shared response order. Correlation IDs still provide explicit matching and detect a broken assumption or decoder. Requests such as Produce with `acks=0` have no normal response to match. The [NetworkClient implementation](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java) keeps this per-connection request state.

## 3. Decode the first sixteen bytes

Here is an exact, constructed ApiVersionsRequest v0. It uses API key 18, correlation ID 42 and client ID `c1`. The v0 body is empty.

```text
00 00 00 0C
00 12
00 00
00 00 00 2A
00 02 63 31
```

| Byte offset, from zero | Hexadecimal | Field | Binary type | Decoded value |
|---|---|---|---|---|
| 0–3 | `00 00 00 0C` | length | INT32 | 12 bytes after prefix |
| 4–5 | `00 12` | request_api_key | INT16 | 18, ApiVersions |
| 6–7 | `00 00` | request_api_version | INT16 | 0 |
| 8–11 | `00 00 00 2A` | correlation_id | INT32 | 42 |
| 12–13 | `00 02` | client_id length | INT16 | 2 bytes |
| 14–15 | `63 31` | client_id contents | UTF-8 bytes | `c1` |

![Byte offsets and values of the sixteen-byte request](diagrams/hex-request.svg)

The declared 12 bytes comprise a 12-byte header and an empty body. The complete frame occupies 16 bytes. The [ApiVersions request schema](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/ApiVersionsRequest.json) adds software name and version only in later versions; they do not belong in this v0 request.

For a response we must also choose a version. This is a valid illustrative ApiVersionsResponse v0 from a hypothetical peer advertising just three API ranges. It is not a network capture or the complete API list returned by our Kafka broker.

```text
00 00 00 1C
00 00 00 2A
00 00
00 00 00 03
00 01 00 04 00 12
00 03 00 00 00 0D
00 12 00 00 00 04
```

| Byte offset | Hexadecimal | Field | Binary type | Decoded value |
|---|---|---|---|---|
| 0–3 | `00 00 00 1C` | length | INT32 | 28 bytes |
| 4–7 | `00 00 00 2A` | correlation_id | INT32 | 42 |
| 8–9 | `00 00` | error_code | INT16 | 0, success |
| 10–13 | `00 00 00 03` | api_keys count | INT32 | 3 |
| 14–19 | `00 01 00 04 00 12` | first API range | 3 × INT16 | Fetch, min 4, max 18 |
| 20–25 | `00 03 00 00 00 0D` | second API range | 3 × INT16 | Metadata, min 0, max 13 |
| 26–31 | `00 12 00 00 00 04` | third API range | 3 × INT16 | ApiVersions, min 0, max 4 |

There is no throttle time in v0 and no tagged-field byte in its header or body. The frame is 32 bytes including its prefix. Both literal examples are checked by the Go unit tests.

## 4. Bootstrap gives the client a routing table

The first exchange tells the client which API versions this broker understands. The next asks where the data lives.

![TCP connection followed by ApiVersions and Metadata exchanges](diagrams/bootstrap.svg)

For plaintext without authentication, the lifecycle is TCP connect → ApiVersions → Metadata. TLS and SASL add connection setup steps. Version support is learned per broker connection; during upgrades, different brokers can support different ranges. Our educational client deliberately selects Metadata v7 if that version is within the returned range.

The following blocks are simplified decoded representations, with omitted fields indicated in prose. Kafka transmits none of this as JSON. Field names use the protocol guide's snake_case notation.

MetadataRequest v7 to broker 1 has this complete body:

```json
{
  "topics": [{"name": "orders"}],
  "allow_auto_topic_creation": false
}
```

An illustrative MetadataResponse v7 contains these routing fields. Throttle time, nullable rack/cluster ID, controller ID, internal-topic flag and offline-replica arrays are omitted here, but the Go decoder reads them in schema order.

```json
{
  "brokers": [
    {"node_id": 1, "host": "127.0.0.1", "port": 19092},
    {"node_id": 2, "host": "127.0.0.1", "port": 29092},
    {"node_id": 3, "host": "127.0.0.1", "port": 39092}
  ],
  "topics": [{
    "error_code": 0,
    "name": "orders",
    "partitions": [
      {"error_code": 0, "partition_index": 0, "leader_id": 3,
       "leader_epoch": 8, "replica_nodes": [3,1,2], "isr_nodes": [3,1,2]},
      {"error_code": 0, "partition_index": 1, "leader_id": 1,
       "leader_epoch": 5, "replica_nodes": [1,2,3], "isr_nodes": [1,2,3]},
      {"error_code": 0, "partition_index": 2, "leader_id": 2,
       "leader_epoch": 6, "replica_nodes": [2,3,1], "isr_nodes": [2,3,1]}
    ]
  }]
}
```

Those epochs are illustrative. A fresh lab can report zero. Metadata v7 introduced the leader epoch; older schemas do not contain it. Topic IDs arrive in later versions, so they are absent from this example. Compare the pinned [Metadata request](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/MetadataRequest.json) and [response](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/MetadataResponse.json) schemas.

The client constructs two lookups:

```text
broker_id -> network endpoint
1 -> 127.0.0.1:19092
2 -> 127.0.0.1:29092
3 -> 127.0.0.1:39092

topic_partition -> partition leader
orders-0 -> 3
orders-1 -> 1
orders-2 -> 2
```

`bootstrap.servers` supplies initial addresses. Broker `listeners` define where sockets bind. `advertised.listeners` defines addresses that brokers publish to clients for the listener they used. Binding `0.0.0.0` accepts connections on interfaces; it is not a useful address to advertise. See the [broker listener configuration](https://kafka.apache.org/41/configuration/broker-configs/#advertised.listeners).

This explains a common failure after successful bootstrap. A host application connects to a Docker port mapping, then receives `broker3:9092`, a name resolvable only inside the container network. A Kubernetes pod can use service DNS while an external application needs externally reachable per-broker endpoints. NAT or a load balancer can expose the bootstrap address without exposing all advertised addresses. The client's routing table must contain endpoints reachable from that client's network. Our lab has separate internal and host listeners for this reason.

## 5. Follow the producer to the partition leader

The producer must select a partition before it can look up a destination. An explicit partition wins. Otherwise the configured partitioner decides. Kafka's Java producer normally hashes a serialized key when present; with no key it uses batching-aware partition selection. These choices happen in the client. A broker does not redistribute one ordinary Produce partition entry across topic partitions. The [partitioning code](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/producer/internals/BuiltInPartitioner.java) is separate from group coordinator hashing.

Suppose our order selects `orders-0`. Metadata says leader ID 3; the endpoint map resolves that to `127.0.0.1:39092`. The producer opens or reuses a connection to broker 3, negotiates APIs on a new connection and sends Produce.

![Producer selects orders-0, resolves broker 3 and sends Produce](diagrams/producer.svg)

This simplified ProduceRequest v8 goes to broker 3:

```text
transactional_id = null
acks = -1                         # acks=all
timeout_ms = 30000
topic_data = [
  {name: "orders", partition_data: [
    {index: 0, records: <serialized record batches>}
  ]}
]
```

`records` is a binary records field, not a JSON object. A magic-2 record batch has a fixed header including base offset, batch length, leader epoch, CRC, attributes, timestamps, producer identity/sequence fields and record count. The record area encodes key/value lengths, headers and deltas. Compression applies to that batch's record area, with the codec indicated by the batch attributes. Several records share the batch envelope. The broker assigns offsets when appending. The [record batch implementation](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/common/record/DefaultRecordBatch.java) defines the byte offsets; a Produce API version and a record-format magic are different version numbers.

The producer groups ready partition batches by destination broker. One Produce request can contain several topics and several partitions led by that broker. With our current leader layout, the three `orders` partitions require requests to three brokers. If broker 3 later leads another partition, one request to broker 3 can carry both. See the [Sender](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java) and the [Produce v8 schema](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/ProduceRequest.json).

| Setting | Broker/client behavior |
|---|---|
| `acks=0` | Broker sends no normal Produce response. The client cannot infer append success from sending bytes. |
| `acks=1` | Leader responds after its local append; follower replication need not have completed. This is not a per-record disk fsync guarantee. |
| `acks=all` (`-1`) | Leader waits for the required ISR replication. `min.insync.replicas` can reject writes when too few replicas remain in sync. This does not mean waiting for every configured replica regardless of ISR membership. |

An illustrative successful ProduceResponse v8 includes:

```text
responses = [{name: "orders", partition_responses: [
  {index: 0, error_code: 0, base_offset: 120,
   log_append_time_ms: -1, log_start_offset: 0,
   record_errors: [], error_message: null}
]}]
throttle_time_ms = 0
```

The base offset identifies the beginning of the appended partition result. For our single batch, the first record receives offset 120; subsequent records use the batch's offset deltas. Results and errors are per partition. A request carrying several partitions can partially succeed, so the client must inspect every partition result before choosing what to retry. The [Produce response schema](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/ProduceResponse.json) defines these fields.

With `acks=0`, waiting for this response would hang until the connection deadline. Batching queues, buffer pressure, idempotent retry sequencing and producer state are reserved for [Part 03](/posts/kafka-producer-internals/).

## 6. The consumer has two different routes

The consumer needs the data partition's leader and its group's coordinator. These resolve different keys. Metadata maps `orders-0` to broker 3. FindCoordinator maps `analytics-group` to the broker leading the relevant internal offsets partition.

Kafka 4.1.2 implements that internal partition choice in [GroupCoordinatorService.partitionFor](https://github.com/apache/kafka/blob/4.1.2/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupCoordinatorService.java):

```java
return Utils.abs(groupId.hashCode()) % numPartitions;
```

`hashCode()` is Java's signed 32-bit string hash, computed over UTF-16 code units. For `analytics-group` it is `-609982088`. Kafka's [Utils.abs](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/common/utils/Utils.java) returns zero for `Integer.MIN_VALUE`, avoiding the negative result of Java's ordinary `Math.abs` in that one case. Our lab configures three `__consumer_offsets` partitions, so `609982088 % 3 = 2`. The current leader of `__consumer_offsets-2` is the group coordinator. With 50 internal partitions, the result would be 38.

![Group ID hash resolves an internal offsets partition and its leader](diagrams/coordinator.svg)

Clients normally use FindCoordinator rather than reproduce this calculation and track internal topic leadership themselves. Here is a simplified v1 request/response pair to any available broker:

```text
FindCoordinator v1 request:
  key = "analytics-group"
  key_type = 0                    # consumer group, not transactional ID

FindCoordinator v1 response:
  throttle_time_ms = 0
  error_code = 0
  error_message = null
  node_id = 2
  host = "127.0.0.1"
  port = 29092
```

The client caches the returned coordinator endpoint. Broker 2 can coordinate the group even while broker 3 serves its `orders-0` reads. See the [FindCoordinator request](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/FindCoordinatorRequest.json) and [response](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/FindCoordinatorResponse.json) schemas.

### Join the classic group

We'll use the classic protocol first. This sequence shows an established successful round; retries during joining are omitted. API versions below are deliberately selected readable schemas, not a claim that the 4.1.2 Java consumer negotiates these exact versions.

![Classic consumer sends group requests to its coordinator and Fetch to the data leader](diagrams/classic-consumer.svg)

A JoinGroup v2 request goes to coordinator broker 2:

```text
group_id = "analytics-group"
session_timeout_ms = 10000
rebalance_timeout_ms = 30000
member_id = ""                    # first join
protocol_type = "consumer"
protocols = [{name: "range", metadata: <consumer subscription bytes>}]
```

The `metadata` field is itself bytes containing a versioned consumer subscription, such as topic `orders`, plus optional user data. It is not an embedded JSON document. The successful JoinGroup v2 response looks like:

```text
throttle_time_ms = 0
error_code = 0
generation_id = 7
protocol_name = "range"
leader = "consumer-a"
member_id = "consumer-a"
members = [{member_id: "consumer-a", metadata: <subscription bytes>}]
```

The broker generates actual member IDs; `consumer-a` is an illustrative label. The consumer stores its member ID and generation. The leader uses member subscriptions to compute assignments. Non-leaders do not receive the full member subscription set. These are [JoinGroup request](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/JoinGroupRequest.json) and [response](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/JoinGroupResponse.json) fields.

The group leader then sends SyncGroup v1 to broker 2:

```text
group_id = "analytics-group"
generation_id = 7
member_id = "consumer-a"
assignments = [{member_id: "consumer-a", assignment: <orders: [0,1,2]>}]

Response:
  throttle_time_ms = 0
  error_code = 0
  assignment = <this member's encoded orders: [0,1,2]>
```

The angle-bracket assignment is a human explanation of binary subscription-protocol bytes. Other members send an empty assignment array and receive their own assignment from the coordinator. SyncGroup distributes the leader's result; the classic coordinator does not normally run the consumer's assignor. See the [SyncGroup request](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/SyncGroupRequest.json) and [response](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/SyncGroupResponse.json).

### Recover a position, then read the data

OffsetFetch retrieves committed progress from the coordinator. This simplified v5 pair asks for one assigned partition:

```text
To broker 2, OffsetFetch v5:
  group_id = "analytics-group"
  topics = [{name: "orders", partition_indexes: [0]}]

Response:
  throttle_time_ms = 0
  topics = [{name: "orders", partitions: [
    {partition_index: 0, committed_offset: 120, committed_leader_epoch: 8,
     metadata: "", error_code: 0}
  ]}]
  error_code = 0
```

The client resumes at offset 120. A missing commit is represented by committed offset `-1`. It then needs its configured reset policy, or it must report that a position is unavailable. The [OffsetFetch schemas](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/OffsetFetchResponse.json) separate partition errors from the group-level error.

If no committed position exists and the reset policy is `earliest`, the consumer sends ListOffsets to the data leader, broker 3. This simplified v4 exchange requests the earliest available offset:

```text
ListOffsets v4 request:
  replica_id = -1                 # ordinary consumer
  isolation_level = 0
  topics = [{name: "orders", partitions: [
    {partition_index: 0, current_leader_epoch: 8, timestamp: -2}
  ]}]

Response:
  throttle_time_ms = 0
  topics = [{name: "orders", partitions: [
    {partition_index: 0, error_code: 0, timestamp: -1, offset: 0, leader_epoch: 8}
  ]}]
```

Timestamp `-2` asks for earliest and `-1` asks for latest; positive timestamps ask for a corresponding log position. The result selects a starting position. ListOffsets does not retrieve the group's commit. The pinned [request](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/ListOffsetsRequest.json) and [response](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/ListOffsetsResponse.json) describe these fields.

Fetch then goes directly to broker 3 with the selected offset. It does not pass through broker 2. A normal Fetch response provides partition errors, log boundaries and record batches; the next section gives a complete readable v11 request. Preferred read replicas are an exception to leader-based reads: with rack-aware follower fetching configured, the leader can return `preferred_read_replica`, and the consumer can fetch from that replica. This requires appropriate client/broker support and metadata; it is not permission to read from any follower. See [KIP-392](https://cwiki.apache.org/confluence/display/KAFKA/KIP-392%3A+Allow+consumers+to+fetch+from+closest+replica).

### Keep membership and committed progress separate

Heartbeat v1 goes to broker 2 while membership is active:

```text
Request:  {group_id: "analytics-group", generation_id: 7, member_id: "consumer-a"}
Response: {throttle_time_ms: 0, error_code: 0}
```

This keeps membership alive and can signal that a rejoin is required. It does not advance the committed data offset. Its membership fields are defined in the [Heartbeat schema](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/HeartbeatRequest.json).

After processing through offset 124, the consumer can send OffsetCommit v6 to broker 2:

```text
group_id = "analytics-group"
generation_id_or_member_epoch = 7
member_id = "consumer-a"
topics = [{name: "orders", partitions: [
  {partition_index: 0, committed_offset: 125,
   committed_leader_epoch: 8, committed_metadata: ""}
]}]

Response:
  throttle_time_ms = 0
  topics = [{name: "orders", partitions: [{partition_index: 0, error_code: 0}]}]
```

Committed offsets normally identify the *next position to consume*. Committing 125 means a later member can resume there, after processing through 124. Fetching, processing and committing are separate operations. The broker cannot infer application completion from a Fetch response. Compare the [OffsetCommit request](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/OffsetCommitRequest.json) and [response](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/OffsetCommitResponse.json).

On departure, LeaveGroup v1 goes to broker 2:

```text
Request:  {group_id: "analytics-group", member_id: "consumer-a"}
Response: {throttle_time_ms: 0, error_code: 0}
```

The client uses this to leave without waiting for session expiry. Static membership has different departure details in later schemas. The selected [LeaveGroup v1 request](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/LeaveGroupRequest.json) has a single member ID, not the member array added in v3.

A consumer using manual partition assignment does not necessarily join a group or participate in rebalancing. It still needs metadata and Fetch routing; if it uses group offset storage, it also needs coordinator discovery. That distinction matters when inspecting traffic that has Fetch and OffsetCommit but no JoinGroup.

## 7. What changes with the modern consumer protocol?

[KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol) introduced the next-generation consumer group protocol, generally available since Kafka 4.0. The official [consumer rebalance documentation](https://kafka.apache.org/40/operations/consumer-rebalance-protocol/) explains the client opt-in through `group.protocol=consumer`. Classic and consumer are distinct protocol paths; use the configured path when interpreting a trace.

| Classic | Modern consumer protocol |
|---|---|
| JoinGroup registers subscription and establishes a generation | ConsumerGroupHeartbeat registers or updates membership and subscription |
| Group leader computes assignment on the client | Coordinator runs a server-side assignor in Kafka 4.1.2 |
| SyncGroup distributes assignment | Heartbeat responses carry assignment changes |
| Generation ID identifies a group membership round | Member epochs track individual members' progress |
| Join/sync rounds involve group synchronization; cooperative assignors can reduce revocation | Members incrementally reconcile toward assignments without a group-wide synchronization barrier |

![Modern consumer uses repeated heartbeats to join and reconcile assignment](diagrams/modern-consumer.svg)

For example, a simplified ConsumerGroupHeartbeat v1 request to the coordinator can begin with:

```text
group_id = "analytics-group"
member_id = "11111111-1111-4111-8111-111111111111"  # generated by this example client
member_epoch = 0                 # join
instance_id = null
rack_id = null
rebalance_timeout_ms = 30000
subscribed_topic_names = ["orders"]
subscribed_topic_regex = null
server_assignor = "uniform"
topic_partitions = []            # no owned partitions yet
```

A successful response supplies `member_id`, a positive `member_epoch`, `heartbeat_interval_ms`, and an optional `assignment` listing topic IDs and partition numbers. For example, the decoded v1 response can include:

```text
throttle_time_ms = 0
error_code = 0
error_message = null
member_id = "11111111-1111-4111-8111-111111111111"
member_epoch = 1
heartbeat_interval_ms = 5000
assignment = {topic_partitions: [
  {topic_id: "22222222-2222-4222-8222-222222222222", partitions: [0,1,2]}
]}
```

The topic UUID is illustrative. Modern clients obtain topic IDs through newer
Metadata schemas; the educational Metadata v7 decoder does not supply them.
On later heartbeats, unchanged optional fields can be null; the consumer reports its owned topic partitions and current epoch as it revokes or acquires work. A dynamic member sends epoch `-1` to leave. API v1 requires the consumer to generate its member ID. See the pinned [ConsumerGroupHeartbeat request](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/ConsumerGroupHeartbeatRequest.json) and [response](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/ConsumerGroupHeartbeatResponse.json).

This replaces the classic JoinGroup/SyncGroup/Heartbeat coordination exchange for these consumers. It does not replace Metadata, FindCoordinator or direct Fetch routing. The data still lives on partition replicas. [Part 04](/posts/kafka-consumer-internals/) will follow ownership transitions and rebalance state in more detail.

## 8. Fetch is a pull request that can wait

This is a non-flexible FetchRequest v11 body to broker 3. It includes all of v11's top-level fields and one partition. `replica_id=-1` denotes a consumer; a follower broker's replication Fetch has a different identity and purpose.

```text
replica_id = -1
max_wait_ms = 500
min_bytes = 1024
max_bytes = 52428800
isolation_level = 0               # read_uncommitted
session_id = 0
session_epoch = -1                # disable session for this standalone request
topics = [{topic: "orders", partitions: [
  {partition: 0, current_leader_epoch: 8, fetch_offset: 120,
   log_start_offset: -1, partition_max_bytes: 1048576}
]}]
forgotten_topics_data = []
rack_id = ""
```

`fetch_offset` is `INT64`. The byte limits, wait, session fields, partition ID and current leader epoch are `INT32`; isolation level is `INT8`. The request's `log_start_offset` is an `INT64` used for follower replication, so an ordinary consumer sets it to `-1`. The [Fetch request schema](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/FetchRequest.json) keeps these version boundaries explicit.

Consumption is pull-based: the consumer specifies a position and asks for data. If enough eligible data is available, the broker can respond immediately. Otherwise it can register a delayed Fetch and complete it when data becomes available or its wait expires. `min_bytes=1024` is a minimum target across the request, not a condition that must hold for every partition. `max_wait_ms=500` bounds the broker's intentional wait for data; scheduling, quotas and network time can add latency outside that wait.

![At 200 milliseconds eligible data reaches the requested minimum and Fetch completes](diagrams/fetch-ready.svg)

![At the wait deadline Fetch returns the available data below the minimum](diagrams/fetch-timeout.svg)

The timeout response can carry fewer than 1024 bytes, including no records. Errors can also complete a delayed request. A broker does not create one blocked operating-system thread per waiting Fetch; [DelayedFetch](https://github.com/apache/kafka/blob/4.1.2/core/src/main/scala/kafka/server/DelayedFetch.scala) participates in delayed-operation completion.

`max_bytes` limits data for the whole request and `partition_max_bytes` limits a partition's data. These are not absolute frame allocation limits. Kafka can return the first record batch from the first non-empty partition even when it exceeds a configured fetch size, so the consumer can make progress. Headers and other response fields also occupy bytes. A client must account for the configured maximum accepted record batch and its own memory policy. [KIP-74](https://cwiki.apache.org/confluence/display/KAFKA/KIP-74%3A+Add+Fetch+Response+Size+Limit+in+Bytes) describes this exception.

A simplified FetchResponse v11 for our partition looks like:

```text
throttle_time_ms = 0
error_code = 0
session_id = 0
responses = [{topic: "orders", partitions: [
  {partition_index: 0, error_code: 0,
   high_watermark: 130, last_stable_offset: 128, log_start_offset: 0,
   aborted_transactions: null, preferred_read_replica: -1,
   records: <record batches starting at or covering the requested position>}
]}]
```

The *high watermark* is an exclusive boundary: offsets below it are committed by replication and eligible for ordinary consumer visibility. The *last stable offset* is an exclusive boundary for `read_committed`, limited by unresolved transactions. With LSO 128, committed-mode fetching cannot yet expose offsets 128 and above, even if the high watermark is 130. Aborted transaction metadata lets a committed-mode consumer filter aborted transactional records; an LSO does not turn every record below it into an application record. The example uses `read_uncommitted`, which can see transaction data up to the high watermark before transaction outcome is resolved. See the [Fetch response schema](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/FetchResponse.json).

Fetch sessions reduce repeated partition metadata in later requests. With the session mechanism introduced in [KIP-227](https://cwiki.apache.org/confluence/display/KAFKA/KIP-227%3A+Introduce+Incremental+FetchRequests+To+Increase+Partition+Scalability), an initial full request can create broker-side session state. Subsequent requests identify the session and epoch and send changed partitions plus partitions to forget. A missing or invalid session requires rebuilding that state. Our `session_id=0, session_epoch=-1` example deliberately avoids it.

The application's `poll()` is a library method with its own deadline, buffering, deserialization and membership work. It can return records already buffered from earlier Fetch responses, and one call can cause several requests or none. `poll(500 ms)` and Fetch's `max_wait_ms=500` describe different waits.

## 9. When a cached leader disappears

Assume `orders-0` was led by broker 3 at epoch 8. Broker 3 fails, and broker 1 is an eligible in-sync replica. The controller elects broker 1, which becomes leader at epoch 9. A client can first observe a disconnect, timeout or protocol error, depending on timing.

![Client refreshes metadata and reroutes orders-0 from broker 3 to broker 1](diagrams/failure.svg)

The client invalidates the stale route, asks a surviving broker for metadata, then sends later `orders-0` requests to broker 1. Retrying against the old address without refreshing metadata cannot discover the new leader. Reconnecting to a dead broker also cannot repair the cached route.

| Error | Code | Meaning | Client recovery |
|---|---:|---|---|
| `NOT_LEADER_OR_FOLLOWER` | 6 | A leader-only request reached a non-leader, or the requested replica role is unavailable here | Refresh partition metadata, resolve the destination and retry if permitted |
| `LEADER_NOT_AVAILABLE` | 5 | No usable partition leader is currently available, often during election | Back off, refresh metadata, retry within the operation deadline |
| `FENCED_LEADER_EPOCH` | 74 | The request's leader epoch is older than the broker's | Refresh the cached epoch/leader; consumers may need position validation before continuing |
| `UNKNOWN_LEADER_EPOCH` | 75 | The request's epoch is newer than the broker knows | Back off and retry; refresh metadata if needed while broker metadata catches up |
| `NOT_COORDINATOR` | 16 | This broker no longer coordinates the specified group | Invalidate coordinator state and run FindCoordinator again |
| `COORDINATOR_NOT_AVAILABLE` | 15 | The coordinator cannot currently be located or used | Back off and repeat coordinator discovery |
| `COORDINATOR_LOAD_IN_PROGRESS` | 14 | The coordinator is loading its state | Back off and retry the coordinator request; rediscover if availability changes |

These codes and descriptions come from the pinned [Errors implementation](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/common/protocol/Errors.java). They identify which kind of state might be stale. Authorization and invalid-schema errors require different handling; retrying every error forever would hide the problem.

A *metadata refresh* updates data routes. *Coordinator rediscovery* updates a group route. *TCP reconnection* replaces a transport connection. A *request retry* repeats an operation after deciding whether it is safe, while *retry backoff* spaces attempts so an unavailable broker is not flooded. A *group rebalance* changes partition ownership among consumers. These mechanisms can occur together, but one does not imply the others.

In particular, changing the leader of `orders-0` need not change which consumer owns `orders-0`. If the coordinator and members remain healthy, the consumer can continue after refreshing its data route without a group rebalance. If the failed broker also coordinated the group, or the outage causes session timeouts, group recovery can be involved too.

A lost Produce response leaves an ambiguity: the broker may have appended before the connection failed. Blind retries can duplicate records without idempotence. Leader epochs also help consumers detect situations requiring log-position validation after changes. Those mechanisms belong in the producer and replication parts, rather than treating a TCP retry as a complete delivery guarantee.

## 10. Implement the first exchanges in Go

The complete implementation is next to this post: [main.go](client/main.go), [main_test.go](client/main_test.go) and [go.mod](client/go.mod). It opens a TCP connection, sends ApiVersions v0, verifies Metadata v7 support, decodes its response and builds both routing tables. It then repeats discovery against every advertised broker endpoint, which tests the networking assumption hidden by a successful bootstrap.

The frame encoder serializes a header first, then prefixes its size:

```go
var e encoder
e.i16(key)
e.i16(version)
e.i32(correlation)
if err := e.str(clientID); err != nil {
    return nil, err
}
e.Write(body)
var out encoder
out.i32(int32(e.Len()))
out.Write(e.Bytes())
```

`i16` and `i32` use `encoding/binary` with `binary.BigEndian`. The full implementation bounds request sizes and rejects strings too large for the signed `INT16` length.

The receiver validates the size before allocating:

```go
var prefix [4]byte
if _, err := io.ReadFull(r, prefix[:]); err != nil {
    return nil, err
}
n := int32(binary.BigEndian.Uint32(prefix[:]))
if n < 4 || n > maxFrame {
    return nil, fmt.Errorf("invalid response size %d", n)
}
p := make([]byte, int(n))
if _, err := io.ReadFull(r, p); err != nil {
    return nil, err
}
```

It checks the correlation ID before returning the body to the version-specific decoder. The 8 MiB limit is an educational-client policy for these discovery responses, not a universal Kafka response limit. Array counts and string lengths are checked against remaining bytes, and trailing data is rejected. Every socket exchange has a deadline; `writeFull` handles partial writes and rejects writes that make no progress.

From the repository root:

```bash
cd posts/kafka-02-wire-protocol-request-response/client
go test ./...
go vet ./...
go run . -bootstrap 127.0.0.1:19092 -topic orders
```

This is a discovery client, not a complete producer or consumer. It has one outstanding request at a time and implements only ApiVersions v0 and Metadata v7. It does not support TLS, SASL, flexible bodies, Produce/Fetch serialization, record compression, automatic metadata refresh, reconnect/retry policy, consumer membership or transactions. It accepts a single bootstrap endpoint and exits on an error. Reusing correlation IDs 42 and 43 on a new connection is safe here because no request with those IDs remains outstanding on that connection. [Part 10](/posts/kafka-client-from-scratch-go/) will expand the client after the intervening parts establish the state it needs.

## 11. Inspect the conversation in Wireshark

The [Compose file](compose.yml) pins `apache/kafka:4.1.2` by image digest and starts three combined broker/controller nodes. Host client ports are bound to `127.0.0.1:19092`, `29092` and `39092`. The internal and controller listeners are not published to the host. Everything is plaintext for this local lab; there is no authentication. Run it on a trusted local machine.

The [lab script](lab.sh) contains the topic, producer, consumer and Go commands:

```bash
cd posts/kafka-02-wire-protocol-request-response
bash lab.sh up
bash lab.sh topic
bash lab.sh produce
bash lab.sh consume
bash lab.sh client
bash lab.sh down
```

The topic command uses explicit replica assignment `3:1:2,1:2:3,2:3:1`, giving the leaders used throughout this post on a fresh cluster. The producer sends 30 synthetic keyed orders; the consumer uses `analytics-group` and explicitly selects `group.protocol=classic`. Use a fresh lab for the first run; previously committed offsets change what a repeated consume command returns. `bash lab.sh modern` runs the modern protocol separately after the classic consumer exits. Its timeout ends an otherwise idle demonstration.

Start a capture before running the producer, consumer or discovery client. On Linux, to inspect host-facing traffic:

```bash
sudo tcpdump -i any -s 0 -w kafka.pcap \
  'tcp port 19092 or tcp port 29092 or tcp port 39092'
```

On macOS, host loopback traffic uses `lo0`:

```bash
sudo tcpdump -i lo0 -s 0 -w kafka.pcap \
  'tcp port 19092 or tcp port 29092 or tcp port 39092'
```

Use `tcpdump -D` to inspect available interfaces. Docker Desktop and OrbStack run container networking inside a Linux VM; a host capture does not necessarily see container-to-container requests. The console clients in this lab run inside broker 1 and use the internal listener. To capture those too, use the broker network namespace. The exact commands, pinned capture image, cleanup and evidence inspection steps are in [experiment.md](experiment.md) and [capture.sh](capture.sh).

Open the capture in Wireshark. If needed, use Decode As → Kafka for TCP ports 19092, 29092 and 39092; for internal traffic use port 9092. TCP reassembly must be enabled. A single packet can contain part of a Kafka frame, several frames, or both.

Inspect the Kafka request header's API key, API version and correlation ID. Match responses within the same TCP stream. ApiVersions is key 18; Metadata is 3; Produce is 0; Fetch is 1. Expand Metadata to compare the advertised addresses with the routes the client opens. Expand Produce or Fetch record sets to find record batch magic, base offset, attributes and record count. Some dissector versions lack newer flexible schemas: an undecoded body can mean a dissector limitation rather than an invalid Kafka message.

For a terminal summary of the saved lab capture:

```bash
tshark -r evidence/broker1.pcapng \
  -d tcp.port==9092,kafka -d tcp.port==19092,kafka \
  -Y kafka -T fields -e frame.number -e tcp.stream \
  -e kafka.api_key -e kafka.api_version -e kafka.correlation_id
```

The experiment was executed with Kafka 4.1.2. The Go client reported all three
advertised endpoints, and the classic consumer read all 30 synthetic records.
Frame 875 in the [saved capture](evidence/broker1.pcapng) contains this actual
ApiVersions v0 payload:

```text
0000000c001200000000002a00026331
```

The capture also contains Produce v13, Fetch v18 and ConsumerGroupHeartbeat v1
requests from the official clients. Their negotiated versions differ from the
readable v8/v11 examples above. The short classic read did not capture a periodic
Heartbeat key 12. The modern run resumed at committed offsets and timed out
without new records; its heartbeats are still present in the capture.

The lab's [experiment record](experiment.md) distinguishes actual saved output from the constructed protocol examples above. It also describes the scope of the capture: broker 1's interfaces cannot show exchanges occurring only between brokers 2 and 3.

TLS encrypts Kafka headers and bodies after the TLS handshake. An ordinary capture then shows TLS records and connection behavior, not API keys or record batches. Inspecting encrypted sessions requires suitable session secrets and tooling, or instrumentation at an endpoint. This plaintext experiment deliberately makes that distinction visible; it is not a production listener configuration.

## 12. Protocol reference cheat sheet

Fields below identify the interaction, not a complete schema. Versions name the decoded examples in this post. Modern library traffic can use newer negotiated versions.

| API | Key / example version | Destination | Purpose | Important request fields | Important response fields |
|---|---|---|---|---|---|
| ApiVersions | 18 / v0 | Each newly used broker connection | Discover supported versions | Empty v0 body; header correlation | error_code, api_keys with min/max |
| Metadata | 3 / v7 | Any available broker | Discover topology | topics, allow_auto_topic_creation | brokers, leader_id, leader_epoch, replica_nodes, isr_nodes |
| Produce | 0 / v8 | Partition leader | Append batches | acks, timeout_ms, topic_data, records | Per-partition error_code and base_offset; no normal response for acks=0 |
| FindCoordinator | 10 / v1 | Any available broker | Locate group coordinator | key, key_type=0 | node_id, host, port, error_code |
| JoinGroup | 11 / v2 | Group coordinator | Join classic group | group_id, member_id, protocols | generation_id, leader, member_id, members |
| SyncGroup | 14 / v1 | Group coordinator | Distribute classic assignment | generation_id, member_id, assignments | assignment, error_code |
| OffsetFetch | 9 / v5 | Group coordinator | Recover committed positions | group_id, topics, partition_indexes | committed_offset, committed_leader_epoch, errors |
| ListOffsets | 2 / v4 | Data leader | Resolve earliest/latest/time position | timestamp, current_leader_epoch | offset, timestamp, leader_epoch, errors |
| Fetch | 1 / v11 | Leader or designated preferred read replica | Read batches | fetch_offset, min_bytes, max_wait_ms, byte limits | records, high_watermark, last_stable_offset, preferred_read_replica |
| OffsetCommit | 8 / v6 | Group coordinator | Save group progress | generation_id_or_member_epoch, committed_offset | Per-partition errors |
| Heartbeat | 12 / v1 | Group coordinator | Keep classic membership alive | group_id, generation_id, member_id | error_code |
| LeaveGroup | 13 / v1 | Group coordinator | Leave classic group | group_id, member_id | error_code |
| ConsumerGroupHeartbeat | 68 / v1 | Group coordinator | Join, reconcile and maintain modern group | member_id, member_epoch, subscription, topic_partitions | member_epoch, heartbeat_interval_ms, assignment, error_code |

The pinned [message schemas](https://github.com/apache/kafka/tree/4.1.2/clients/src/main/resources/common/message), [official protocol guide](https://kafka.apache.org/41/design/protocol/) and [KIP index](https://cwiki.apache.org/confluence/display/KAFKA/Kafka+Improvement+Proposals) are the references I use when a field or version matters.

Kafka puts broker selection in the client. The bootstrap endpoint supplies the first metadata, the metadata cache supplies data routes, and coordinator discovery supplies group routes. When a request fails, I can ask which of those mappings is stale, which connection carried it and whether repeating the operation is safe. That is a more useful starting point than treating the cluster as one TCP endpoint.
