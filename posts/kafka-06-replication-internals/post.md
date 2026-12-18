---
title: "Kafka Replication Internals: ISR, Leader Epochs and High Watermarks"
date: 2026-12-17
description: "Follow follower Fetch progress, ISR changes, leader epochs and committed log boundaries through failures."
tags: [kafka, networking]
slug: kafka-replication-internals
series: Kafka Under the Hood
part: 6
draft: true
---

<!-- Outline only. No experiment results or tested_on until this part is implemented and verified.
Pin the implementation release and inspect its feature levels before writing version-sensitive claims. -->

This planned part builds on the [series](/series/kafka-under-the-hood/) and [wire protocol walkthrough](/posts/kafka-wire-protocol-request-response/).

## Technical outline

### 1. Follower replication is another Fetch path

Start with the three replicas of orders-0. Identify follower identity, fetch offsets, local log end offsets and leader tracking; reuse Part 02 framing.

### 2. Commitment and ISR

Derive the high watermark from replica progress and eligibility. Distinguish ISR membership, configured replicas, min.insync.replicas and acks=all.

### 3. Falling behind and catching up

Trace ISR shrink/expand, lag detection, AlterPartition updates and recovery. Verify which controller requests the selected Kafka release uses instead of assuming historical API names.

### 4. Leader epochs and divergent tails

Construct an epoch history and show truncation decisions using OffsetForLeaderEpoch. Separate client current-leader fencing from follower log reconciliation.

### 5. Failure and leader eligibility

Compare losing one broker, losing quorum for metadata and exhausting in-sync data replicas. Introduce ELR with its feature/version prerequisites; do not treat its rules as universally enabled.

### 6. What consumers can observe

Connect exclusive high watermark boundaries to readable offsets and durability. Leave the last stable offset and transaction markers to Part 07 and Raft consensus to Part 09.

## KIPs to read

- [KIP-101 - Alter Replication Protocol to use Leader Epoch rather than High Watermark for Truncation](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/67634337/KIP-101+-+Alter+Replication+Protocol+to+use+Leader+Epoch+rather+than+High+Watermark+for+Truncation)
- [KIP-320: Allow fetchers to detect and handle log truncation](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/87295403/KIP-320+Allow+fetchers+to+detect+and+handle+log+truncation)
- [KIP-497: Add inter-broker API to alter ISR](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/120722411/KIP-497+Add+inter-broker+API+to+alter+ISR)
- [KIP-966: Eligible Leader Replicas](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/263426970/KIP-966+Eligible+Leader+Replicas)

Treat each KIP as design history; verify implemented behavior in the selected release before publication.

## Source components

- [ReplicaManager.scala](https://github.com/apache/kafka/blob/4.1.2/core/src/main/scala/kafka/server/ReplicaManager.scala)
- [ReplicaFetcherThread.scala](https://github.com/apache/kafka/blob/4.1.2/core/src/main/scala/kafka/server/ReplicaFetcherThread.scala)
- [Partition.scala](https://github.com/apache/kafka/blob/4.1.2/core/src/main/scala/kafka/cluster/Partition.scala)
- [LeaderEpochFileCache.java](https://github.com/apache/kafka/blob/4.1.2/storage/src/main/java/org/apache/kafka/storage/internals/epoch/LeaderEpochFileCache.java)
- [ReplicationControlManager.java](https://github.com/apache/kafka/blob/4.1.2/metadata/src/main/java/org/apache/kafka/controller/ReplicationControlManager.java)

Source links start at Kafka 4.1.2 for continuity with Part 02. Re-pin them together if the experiments target another release.

## Planned diagrams

- Three replica log ends and one high watermark.
- ISR shrink and rejoin timeline.
- Divergent tails resolved by leader epoch.

## Planned practical experiments

- Throttle one follower, observe ISR changes and acks=all errors under min.insync.replicas=2.
- Fail the current leader and record metadata epoch changes alongside replica offsets.
- Test unclean/eligible election settings separately in disposable data, and label all expected-data-loss scenarios explicitly.

Store commands, pinned configuration and genuine output next to this draft. Keep hypothetical timelines separate from observed behavior.

## Official references

- [Kafka 4.1 documentation](https://kafka.apache.org/41/)
- [Protocol specification](https://kafka.apache.org/41/design/protocol/)
- [Pinned source tree](https://github.com/apache/kafka/tree/4.1.2)
- [Kafka Improvement Proposals](https://cwiki.apache.org/confluence/display/KAFKA/Kafka+Improvement+Proposals)
