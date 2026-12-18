---
title: "Kafka Storage Internals: Log Segments, Indexes and Page Cache"
date: 2026-12-17
description: "Trace a record batch through segment files, sparse indexes, cache-backed reads and retention."
tags: [kafka, networking]
slug: kafka-storage-internals
series: Kafka Under the Hood
part: 5
draft: true
---

<!-- Outline only. No experiment results or tested_on until this part is implemented and verified.
Pin the implementation release and inspect its feature levels before writing version-sensitive claims. -->

This planned part builds on the [series](/series/kafka-under-the-hood/) and [wire protocol walkthrough](/posts/kafka-wire-protocol-request-response/).

## Technical outline

### 1. From append to segment files

Map a real batch offset to its .log file and explain active versus closed segments. Relate the on-disk magic-2 batch format to Part 02 without re-decoding the request header.

### 2. Offset and time indexes

Follow sparse offset and timestamp indexes to a byte position, then scan batches. Distinguish absolute offsets from index-relative offsets and timestamps from physical ordering.

### 3. Read path and page cache

Trace FileRecords and the operating-system cache. Explain sequential access, dirty pages, writeback and eligible zero-copy transfers; qualify the paths affected by TLS and conversions.

### 4. Durability boundaries

Separate successful append, replication commitment, kernel cache and stable storage. Inspect flush settings and avoid claiming that acks implies fsync per record.

### 5. Retention and compaction

Explain segment granularity of deletion, retention.bytes/time, log start offset and tombstones. Separate compaction from retention and do not assume immediate physical deletion.

### 6. Remote storage boundary

Introduce local versus remote segments and where KIP-405 changes lookup. Keep controller consensus and replication progress in their own parts.

## KIPs to read

- [KIP-32 - Add timestamps to Kafka message](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/61318265/KIP-32+-+Add+timestamps+to+Kafka+message)
- [KIP-33 - Add a time based log index](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/61318517/KIP-33+-+Add+a+time+based+log+index)
- [KIP-405: Kafka Tiered Storage](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/97554472/KIP-405+Kafka+Tiered+Storage)

Treat each KIP as design history; verify implemented behavior in the selected release before publication.

## Source components

- [LogSegment.java](https://github.com/apache/kafka/blob/4.1.2/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java)
- [LocalLog.java](https://github.com/apache/kafka/blob/4.1.2/storage/src/main/java/org/apache/kafka/storage/internals/log/LocalLog.java)
- [OffsetIndex.java](https://github.com/apache/kafka/blob/4.1.2/storage/src/main/java/org/apache/kafka/storage/internals/log/OffsetIndex.java)
- [TimeIndex.java](https://github.com/apache/kafka/blob/4.1.2/storage/src/main/java/org/apache/kafka/storage/internals/log/TimeIndex.java)
- [FileRecords.java](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java)
- [UnifiedLog.java](https://github.com/apache/kafka/blob/4.1.2/storage/src/main/java/org/apache/kafka/storage/internals/log/UnifiedLog.java)

Source links start at Kafka 4.1.2 for continuity with Part 02. Re-pin them together if the experiments target another release.

## Planned diagrams

- Segment directory and offset ranges.
- Sparse index lookup followed by a batch scan.
- Broker file read → page cache → socket.

## Planned practical experiments

- Force small segment rolls, list files and decode batches with kafka-dump-log.sh.
- Find one known offset by sparse index entry and compare physical positions.
- Observe retention eligibility with explicit time bounds; report cache observations only when the platform exposes the needed counters.

Store commands, pinned configuration and genuine output next to this draft. Keep hypothetical timelines separate from observed behavior.

## Official references

- [Kafka 4.1 documentation](https://kafka.apache.org/41/)
- [Protocol specification](https://kafka.apache.org/41/design/protocol/)
- [Pinned source tree](https://github.com/apache/kafka/tree/4.1.2)
- [Kafka Improvement Proposals](https://cwiki.apache.org/confluence/display/KAFKA/Kafka+Improvement+Proposals)
