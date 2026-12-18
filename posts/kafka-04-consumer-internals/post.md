---
title: "Kafka Consumer Internals: Coordination, Fetching and Rebalancing"
date: 2026-12-17
description: "Trace partition ownership, fetch buffers and offset progress through classic and modern consumer group state machines."
tags: [kafka, networking]
slug: kafka-consumer-internals
series: Kafka Under the Hood
part: 4
draft: true
---

<!-- Outline only. No experiment results or tested_on until this part is implemented and verified.
Pin the implementation release and inspect its feature levels before writing version-sensitive claims. -->

This planned part builds on the [series](/series/kafka-under-the-hood/) and [wire protocol walkthrough](/posts/kafka-wire-protocol-request-response/).

## Technical outline

### 1. The consumer state to track

Separate assignment, fetch position, delivered position and committed offset. Begin with the routes established in Part 02, and distinguish subscribe from assign.

### 2. From Fetch response to poll

Follow per-broker requests, fetch buffers, deserialization and max.poll.records. Explain why poll timeout, fetch wait and processing time describe different intervals.

### 3. Classic assignment transitions

Trace JoinGroup and SyncGroup states using two members and three partitions. Compare eager and cooperative revocation while retaining the classic group synchronization model.

### 4. Liveness and progress

Follow background heartbeats, session timeout, max.poll.interval.ms and static membership. Inject application stalls and distinguish dead membership from slow processing.

### 5. Modern reconciliation

Trace ConsumerGroupHeartbeat, target/current assignment and member epochs. Show revoke-before-acquire ordering with server-side assignment and incremental progress; verify release-specific behavior.

### 6. Commit and shutdown races

Test commits during assignment changes, graceful close and lost ownership. Explain why committing fetched records before processing can skip work; leave transactional commits to Part 07.

## KIPs to read

- [KIP-62: Allow consumer to send heartbeats from a background thread](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/63406974/KIP-62+Allow+consumer+to+send+heartbeats+from+a+background+thread)
- [KIP-345: Introduce static membership protocol to reduce consumer rebalances](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/87300241/KIP-345+Introduce+static+membership+protocol+to+reduce+consumer+rebalances)
- [KIP-429: Kafka Consumer Incremental Rebalance Protocol](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/103090108/KIP-429+Kafka+Consumer+Incremental+Rebalance+Protocol)
- [KIP-848: The Next Generation of the Consumer Rebalance Protocol](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/217387038/KIP-848+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)

Treat each KIP as design history; verify implemented behavior in the selected release before publication.

## Source components

- [ConsumerCoordinator.java](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java)
- [AbstractCoordinator.java](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java)
- [ConsumerMembershipManager.java](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerMembershipManager.java)
- [FetchCollector.java](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/consumer/internals/FetchCollector.java)
- [GroupMetadataManager.java](https://github.com/apache/kafka/blob/4.1.2/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java)

Source links start at Kafka 4.1.2 for continuity with Part 02. Re-pin them together if the experiments target another release.

## Planned diagrams

- Fetch position versus delivered and committed positions.
- Classic eager/cooperative transition timelines.
- Modern ownership reconciliation and member epochs.

## Planned practical experiments

- Add and remove a second consumer with a fixed three-partition topic and collect assignment/heartbeat traces.
- Stall processing beyond max.poll.interval.ms separately from disconnecting heartbeats.
- Repeat membership changes with group.protocol=classic and consumer, recording actual partition revocations.

Store commands, pinned configuration and genuine output next to this draft. Keep hypothetical timelines separate from observed behavior.

## Official references

- [Kafka 4.1 documentation](https://kafka.apache.org/41/)
- [Protocol specification](https://kafka.apache.org/41/design/protocol/)
- [Pinned source tree](https://github.com/apache/kafka/tree/4.1.2)
- [Kafka Improvement Proposals](https://cwiki.apache.org/confluence/display/KAFKA/Kafka+Improvement+Proposals)
