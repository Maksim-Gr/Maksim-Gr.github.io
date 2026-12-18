---
title: "Kafka Delivery Semantics: Transactions and Exactly-Once Processing"
date: 2026-12-17
description: "Trace transaction state, control batches and atomic offset commits, then define the boundary of exactly-once processing."
tags: [kafka, networking]
slug: kafka-delivery-semantics
series: Kafka Under the Hood
part: 7
draft: true
---

<!-- Outline only. No experiment results or tested_on until this part is implemented and verified.
Pin the implementation release and inspect its feature levels before writing version-sensitive claims. -->

This planned part builds on the [series](/series/kafka-under-the-hood/) and [wire protocol walkthrough](/posts/kafka-wire-protocol-request-response/).

## Technical outline

### 1. Name the unit of delivery

Separate a record append, a consumer processing attempt and an external side effect. Build on Part 03 idempotence; duplicate business events remain an application concern.

### 2. Transaction coordinator and producer identity

Locate the transaction coordinator and follow InitProducerId, transactional.id, producer epoch and fencing. Keep group and transaction coordinators distinct even when colocated.

### 3. Writing one transaction

Trace partition registration, Produce and EndTxn under a pinned transaction protocol feature level. Verify KIP-890 behavior rather than mixing older and newer flows.

### 4. Markers and read_committed

Follow commit/abort control batches, pending transactions, last stable offset and aborted transaction metadata. Explain the visibility delay caused by an open transaction.

### 5. Consume-transform-produce

Trace sendOffsetsToTransaction, group metadata validation and atomic output/offset progression. Explain what happens when ownership changes or a producer crashes.

### 6. Boundaries outside Kafka

Compare Kafka-to-Kafka exactly-once processing with database writes, emails and HTTP effects. Explain why an external system needs its own atomicity or deduplication design.

## KIPs to read

- [KIP-98 - Exactly Once Delivery and Transactional Messaging](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/66854913/KIP-98+-+Exactly+Once+Delivery+and+Transactional+Messaging)
- [KIP-447: Producer scalability for exactly once semantics](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/103093950/KIP-447+Producer+scalability+for+exactly+once+semantics)
- [KIP-890: Transactions Server-Side Defense](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/235834631/KIP-890+Transactions+Server-Side+Defense)

Treat each KIP as design history; verify implemented behavior in the selected release before publication.

## Source components

- [TransactionManager.java](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/producer/internals/TransactionManager.java)
- [TransactionCoordinator.scala](https://github.com/apache/kafka/blob/4.1.2/core/src/main/scala/kafka/coordinator/transaction/TransactionCoordinator.scala)
- [TransactionStateManager.scala](https://github.com/apache/kafka/blob/4.1.2/core/src/main/scala/kafka/coordinator/transaction/TransactionStateManager.scala)
- [ProducerStateManager.java](https://github.com/apache/kafka/blob/4.1.2/storage/src/main/java/org/apache/kafka/storage/internals/log/ProducerStateManager.java)
- [OffsetMetadataManager.java](https://github.com/apache/kafka/blob/4.1.2/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/OffsetMetadataManager.java)

Source links start at Kafka 4.1.2 for continuity with Part 02. Re-pin them together if the experiments target another release.

## Planned diagrams

- Transaction coordinator versus group coordinator.
- Open transaction, marker and LSO timeline.
- Atomic output records and group offset commit.

## Planned practical experiments

- Compare read_committed and read_uncommitted during commit, abort and a deliberately open transaction.
- Crash the processor before and after EndTxn and compare visible output with committed group progress.
- Reuse transactional.id from two producers to observe fencing; keep all data disposable.

Store commands, pinned configuration and genuine output next to this draft. Keep hypothetical timelines separate from observed behavior.

## Official references

- [Kafka 4.1 documentation](https://kafka.apache.org/41/)
- [Protocol specification](https://kafka.apache.org/41/design/protocol/)
- [Pinned source tree](https://github.com/apache/kafka/tree/4.1.2)
- [Kafka Improvement Proposals](https://cwiki.apache.org/confluence/display/KAFKA/Kafka+Improvement+Proposals)
