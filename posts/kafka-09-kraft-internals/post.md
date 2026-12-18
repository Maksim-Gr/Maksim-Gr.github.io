---
title: "Kafka KRaft Internals: Metadata, Controllers and Consensus"
date: 2026-12-17
description: "Follow metadata records through the controller quorum, committed log and broker metadata images."
tags: [kafka, networking]
slug: kafka-kraft-internals
series: Kafka Under the Hood
part: 9
draft: true
---

<!-- Outline only. No experiment results or tested_on until this part is implemented and verified.
Pin the implementation release and inspect its feature levels before writing version-sensitive claims. -->

This planned part builds on the [series](/series/kafka-under-the-hood/) and [wire protocol walkthrough](/posts/kafka-wire-protocol-request-response/).

## Technical outline

### 1. Separate data and metadata replication

Compare orders partitions from Part 06 with the cluster metadata log. Explain why their leaders, quorums and failure conditions are different.

### 2. Controller quorum state

Trace voter identity, election epoch, leader discovery and quorum majority. Map Vote, BeginQuorumEpoch, EndQuorumEpoch and Fetch interactions to the pinned source.

### 3. One metadata mutation

Follow topic creation or a partition leadership change from the active controller through appended metadata records, quorum commitment and broker application.

### 4. Metadata images and snapshots

Trace replay into broker metadata images, snapshot installation and restart. Distinguish controller log offsets from data partition offsets.

### 5. Membership and feature levels

Explain static versus dynamic controller quorum configuration and KIP-853 prerequisites. Treat combined-role nodes as a lab choice and verify supported bootstrap procedures.

### 6. Failure boundaries

Compare losing one controller, a metadata quorum majority and a data leader. Explain what remains available under each condition without assuming every operation stops simultaneously.

## KIPs to read

- [KIP-500: Replace ZooKeeper with a Self-Managed Metadata Quorum](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/123898922/KIP-500+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum)
- [KIP-595: A Raft Protocol for the Metadata Quorum](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/148647470/KIP-595+A+Raft+Protocol+for+the+Metadata+Quorum)
- [KIP-631: The Quorum-based Kafka Controller](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/158864865/KIP-631+The+Quorum-based+Kafka+Controller)
- [KIP-853: KRaft Controller Membership Changes](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/217391519/KIP-853+KRaft+Controller+Membership+Changes)

Treat each KIP as design history; verify implemented behavior in the selected release before publication.

## Source components

- [KafkaRaftClient.java](https://github.com/apache/kafka/blob/4.1.2/raft/src/main/java/org/apache/kafka/raft/KafkaRaftClient.java)
- [QuorumState.java](https://github.com/apache/kafka/blob/4.1.2/raft/src/main/java/org/apache/kafka/raft/QuorumState.java)
- [QuorumController.java](https://github.com/apache/kafka/blob/4.1.2/metadata/src/main/java/org/apache/kafka/controller/QuorumController.java)
- [ReplicationControlManager.java](https://github.com/apache/kafka/blob/4.1.2/metadata/src/main/java/org/apache/kafka/controller/ReplicationControlManager.java)
- [MetadataDelta.java](https://github.com/apache/kafka/blob/4.1.2/metadata/src/main/java/org/apache/kafka/image/MetadataDelta.java)
- [BrokerMetadataPublisher.scala](https://github.com/apache/kafka/blob/4.1.2/core/src/main/scala/kafka/server/metadata/BrokerMetadataPublisher.scala)

Source links start at Kafka 4.1.2 for continuity with Part 02. Re-pin them together if the experiments target another release.

## Planned diagrams

- Controller voters and broker metadata observers.
- One metadata record from append to applied image.
- Controller election and majority-loss timelines.

## Planned practical experiments

- Observe metadata quorum status and one topic creation using kafka-metadata-quorum.sh.
- Stop the active controller and record election epoch and metadata progress.
- Lose a quorum majority in an isolated lab and compare metadata mutations with existing data traffic; restore it and inspect recovery.

Store commands, pinned configuration and genuine output next to this draft. Keep hypothetical timelines separate from observed behavior.

## Official references

- [Kafka 4.1 documentation](https://kafka.apache.org/41/)
- [Protocol specification](https://kafka.apache.org/41/design/protocol/)
- [Pinned source tree](https://github.com/apache/kafka/tree/4.1.2)
- [Kafka Improvement Proposals](https://cwiki.apache.org/confluence/display/KAFKA/Kafka+Improvement+Proposals)
