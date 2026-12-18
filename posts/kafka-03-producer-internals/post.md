---
title: "Kafka Producer Internals: Batching, Buffering and Idempotence"
date: 2026-12-17
description: "Follow one send through the accumulator, sender and broker sequence checks, including the limits of idempotent retries."
tags: [kafka, networking]
slug: kafka-producer-internals
series: Kafka Under the Hood
part: 3
draft: true
---

<!-- Outline only. No experiment results or tested_on until this part is implemented and verified.
Pin the implementation release and inspect its feature levels before writing version-sensitive claims. -->

This planned part builds on the [series](/series/kafka-under-the-hood/) and [wire protocol walkthrough](/posts/kafka-wire-protocol-request-response/).

## Technical outline

### 1. From send to an owned buffer

Trace serializer and partition choice into RecordAccumulator; identify which work runs on the application thread. Separate serializer failure from enqueue failure and asynchronous delivery failure.

### 2. Batch readiness and memory pressure

Explain per-partition ProducerBatch queues, buffer.pool, batch.size and linger.ms. Distinguish max.block.ms, request.timeout.ms and delivery.timeout.ms, and measure blocking without claiming a universal throughput gain.

### 3. Drain and send

Trace Sender readiness, node grouping, in-flight limits, compression and callbacks. Reuse Part 02 framing and routing without another byte-level protocol introduction.

### 4. Retry without duplicating one producer session

Follow InitProducerId, producer ID, epoch and per-partition sequence numbers. Show how the broker deduplicates a retransmitted batch, handles fencing and bounds sequence history.

### 5. Ordering and configuration interactions

Compare retries with and without idempotence; explain allowed in-flight requests and acks dependencies for the selected release. Distinguish idempotence from transactions and from application-level duplicate business events.

### 6. Failure boundaries

Trace an ambiguous response loss, process restart, exhausted delivery deadline and permanent serialization error. Hand off multi-partition atomicity and exactly-once processing to Part 07.

## KIPs to read

- [KIP-91 Provide Intuitive User Timeouts in The Producer](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/66851583/KIP-91+Provide+Intuitive+User+Timeouts+in+The+Producer)
- [KIP-98 - Exactly Once Delivery and Transactional Messaging](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/66854913/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging)
- [KIP-480: Sticky Partitioner](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/120722025/KIP-480+Sticky+Partitioner)
- [KIP-794: Strictly Uniform Sticky Partitioner](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/191336857/KIP-794+Strictly+Uniform+Sticky+Partitioner)

Treat each KIP as design history; verify implemented behavior in the selected release before publication.

## Source components

- [KafkaProducer.java](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java)
- [RecordAccumulator.java](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java)
- [Sender.java](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java)
- [TransactionManager.java](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/producer/internals/TransactionManager.java)
- [ProducerStateManager.java](https://github.com/apache/kafka/blob/4.1.2/storage/src/main/java/org/apache/kafka/storage/internals/log/ProducerStateManager.java)

Source links start at Kafka 4.1.2 for continuity with Part 02. Re-pin them together if the experiments target another release.

## Planned diagrams

- Application thread → accumulator → sender → broker sequence check.
- Per-partition batches sharing a bounded buffer pool.
- Ambiguous response and idempotent retransmission.

## Planned practical experiments

- Vary linger and batch size with a fixed input and record actual batch sizes, not only send latency.
- Exhaust buffer.memory against a deliberately stalled destination and record max.block.ms behavior.
- Interrupt a response after append; compare persisted offsets and keys with idempotence enabled and disabled. Keep transaction tests for Part 07.

Store commands, pinned configuration and genuine output next to this draft. Keep hypothetical timelines separate from observed behavior.

## Official references

- [Kafka 4.1 documentation](https://kafka.apache.org/41/)
- [Protocol specification](https://kafka.apache.org/41/design/protocol/)
- [Pinned source tree](https://github.com/apache/kafka/tree/4.1.2)
- [Kafka Improvement Proposals](https://cwiki.apache.org/confluence/display/KAFKA/Kafka+Improvement+Proposals)
