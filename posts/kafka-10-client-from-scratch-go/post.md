---
title: "Building a Kafka Client from Scratch in Go"
date: 2026-12-17
description: "Extend the Part 02 decoder into a bounded educational producer and manually assigned consumer with explicit routing and failure handling."
tags: [kafka, networking]
slug: kafka-client-from-scratch-go
series: Kafka Under the Hood
part: 10
draft: true
---

<!-- Outline only. No experiment results or tested_on until this part is implemented and verified.
Pin the implementation release and inspect its feature levels before writing version-sensitive claims. -->

This planned part builds on the [series](/series/kafka-under-the-hood/) and [wire protocol walkthrough](/posts/kafka-wire-protocol-request-response/).

## Technical outline

### 1. Scope the client before extending it

Reuse the standard-library discovery example from Part 02. Define a finite supported API/version matrix and plaintext-only scope; explicitly exclude production parity and automatic consumer group management.

### 2. Build a bounded transport

Add per-connection request state, monotonic correlation IDs, deadlines and bounded response buffers. Handle fragmented reads/writes, disconnects and cancellation with deterministic transport tests.

### 3. Serialize and append a record batch

Encode magic-2 records, CRC32C and uncompressed batches, then Produce to the selected leader. Add compression only if the implementation and test oracle remain understandable.

### 4. Read one assigned partition

Resolve start position, implement Fetch and decode batches, offsets, headers and errors. Start with manual assignment so group membership does not obscure data-plane correctness.

### 5. Refresh routing and retry carefully

Invalidate metadata on leadership errors, reconnect to advertised endpoints and apply bounded retry/backoff. Expose ambiguous write outcomes instead of silently claiming exactly-once behavior.

### 6. Interoperate and state the limits

Compare bytes with a pinned official client and real packet captures. Use fuzzing and malformed fixtures, then document omitted TLS/SASL, groups, transactions and complete broker compatibility; decide later whether idempotence fits the article scope.

## KIPs to read

- [KIP-35 - Retrieving protocol version](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/61320744/KIP-35+-+Retrieving+protocol+version)
- [KIP-482: The Kafka Protocol should Support Optional Tagged Fields](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/120722234/KIP-482+The+Kafka+Protocol+should+Support+Optional+Tagged+Fields)
- [KIP-511: Collect and Expose Client's Name and Version in the Brokers](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/125309609/KIP-511+Collect+and+Expose+Client+s+Name+and+Version+in+the+Brokers)
- [KIP-227: Introduce Incremental FetchRequests to Increase Partition Scalability](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/74687799/KIP-227+Introduce+Incremental+FetchRequests+to+Increase+Partition+Scalability)
- [KIP-320: Allow fetchers to detect and handle log truncation](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/87295403/KIP-320+Allow+fetchers+to+detect+and+handle+log+truncation)

Treat each KIP as design history; verify implemented behavior in the selected release before publication.

## Source components

- [ApiVersionsRequest.json](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/ApiVersionsRequest.json)
- [MetadataResponse.json](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/MetadataResponse.json)
- [ProduceRequest.json](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/ProduceRequest.json)
- [FetchResponse.json](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/resources/common/message/FetchResponse.json)
- [DefaultRecordBatch.java](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/common/record/DefaultRecordBatch.java)
- [NetworkClient.java](https://github.com/apache/kafka/blob/4.1.2/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java)

Source links start at Kafka 4.1.2 for continuity with Part 02. Re-pin them together if the experiments target another release.

## Planned diagrams

- Transport/request state and per-broker connections.
- Record batch byte layout and CRC coverage.
- Metadata invalidation and bounded retry state machine.

## Planned practical experiments

- Use golden bytes and official message schemas as independent oracles.
- Produce with Go and consume with the Kafka CLI, then reverse directions.
- Inject short reads/writes, oversized frames, leader changes and lost responses; run Go race checks and decoder fuzzing.

Store commands, pinned configuration and genuine output next to this draft. Keep hypothetical timelines separate from observed behavior.

## Official references

- [Kafka 4.1 documentation](https://kafka.apache.org/41/)
- [Protocol specification](https://kafka.apache.org/41/design/protocol/)
- [Pinned source tree](https://github.com/apache/kafka/tree/4.1.2)
- [Kafka Improvement Proposals](https://cwiki.apache.org/confluence/display/KAFKA/Kafka+Improvement+Proposals)
