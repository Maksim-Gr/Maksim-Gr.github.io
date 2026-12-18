---
title: "Kafka under the hood: a binary protocol over TCP"
date: 2026-12-05
description: "What binary over TCP means in Kafka, how metadata directs clients to brokers, and why producers and consumers send different requests."
tags: [kafka, networking]
slug: kafka-producer-on-the-wire
series: Kafka Under the Hood
part: 1
---

I wanted to understand what happens between a Kafka client and a broker. In application code, I call `send()` or `poll()`, and the library takes care of the rest. The docs describe this as a binary protocol over TCP. But what does that mean for the record I'm sending?

How does the client know which broker to contact? How does the broker know which operation the client wants? And why does a consumer have a different conversation from a producer?

I'll use a small order event to explain it. The field layouts are already in the protocol docs; I want to connect them to what the client does.

## TL;DR

TCP carries bytes. Kafka defines how to read those bytes as requests and responses, including which operation to run and where the record belongs. Metadata tells the client which broker to contact.

A producer asks Kafka to write batches of records. A consumer asks for records at particular offsets and, when using a group, coordinates its work with other consumers. A JSON value can travel inside either exchange; the Kafka message around it has a binary format.

## What does binary over TCP mean?

Suppose I send this order to Kafka:

```json
{"order_id":1,"status":"created"}
```

The producer turns the value into bytes using a serializer. It puts those bytes in a record, collects records into a batch, and sends the batch inside a Produce request.

TCP delivers those bytes in order, but it doesn't know where a Kafka message ends. Kafka adds a 4-byte length prefix to each request and response. The receiver reads the length, collects that many bytes, and then reads the fields according to the message format.

One Kafka message can cross several TCP packets. A packet can also contain bytes from more than one message, so a packet and a Kafka request are different things.

“Binary” means those fields follow agreed encodings. An operation code is stored as a number in a fixed-width field. A string has a length and its bytes; some lengths and other numbers use variable-length integers. The [protocol guide](https://kafka.apache.org/41/design/protocol/) defines how to read each field.

The order is still JSON in this example. The broker uses the surrounding Kafka fields to work out where to write it, without needing to understand what `status` means.

## How does the broker know what the client wants?

The request header contains an *API key*, a number identifying the operation. For our order, the producer sends `0`, which means Produce. The broker reads that number and knows how to handle the request.

The same connection can carry other operations:

| API key | Operation | What the client asks for |
|---:|---|---|
| `18` | ApiVersions | Which versions of the APIs do you support? |
| `3` | Metadata | What partitions does this topic have, and which brokers lead them? |
| `0` | Produce | Write these record batches to these partitions. |
| `1` | Fetch | Return records from these partitions, starting at these offsets. |
| `10` | FindCoordinator | Which broker coordinates this group? |
| `8` | OffsetCommit | Save this consumer group's progress for these partitions. |

The header also includes an API version, so the broker knows which layout to read. Produce and Metadata can use different API versions on the same connection. These numbers refer to the request formats, not the Kafka release.

The client can send several requests before their replies arrive. Responses come back in request order, and a correlation ID connects each response to its request on that connection.

The response tells the client what happened. Error code `0` means success. Produce and Fetch include results for individual partitions, so I would check those too: one request can succeed for some partitions and fail for others. The [error code reference](https://kafka.apache.org/41/design/protocol/#error-codes) lists the meanings.

## How does the client find the right broker?

Before the producer can write our order, it needs to find the broker responsible for its partition. I give it addresses in `bootstrap.servers`, and it asks a broker for metadata. The response describes the topic's partitions and their leaders, together with the broker addresses.

The producer then sends the order to the partition leader. That broker accepts writes and normally serves reads for the partition. A consumer group also has a coordinator, responsible for group coordination and saved offsets. The coordinator can be another broker, or the same one holding a different role.

The client works out where to send each request. The bootstrap address gets it started; it doesn't make that broker a forwarding point for all later traffic.

This is where [`advertised.listeners`](https://kafka.apache.org/41/configuration/broker-configs/#advertised.listeners) comes in. It controls the addresses the broker publishes. If the application can reach the bootstrap address but cannot reach an address returned in metadata, the next connection can fail. With containers or NAT, I'd check which addresses the client receives and whether it can reach them.

## Why do producers and consumers behave differently?

For our order, the producer's job is to prepare a batch, send it, and handle the write result. What it waits for depends on the acknowledgment setting. With `acks=0`, it does not wait for a Produce response; other acknowledgment settings require a broker result. The [producer configuration documentation](https://kafka.apache.org/41/configuration/producer-configs/#acks) describes those choices.

The consumer asks for records using Fetch requests, specifying where to start reading. Our order comes back as part of the response. A consumer with a group subscription also takes part in assigning partitions and keeping its group membership active. When it sends OffsetCommit, it saves a position from which the group can resume ([consumer docs](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)).

The exact coordination requests depend on the consumer's group protocol. Kafka 4.1 supports the newer ConsumerGroupHeartbeat API as well as the classic JoinGroup, SyncGroup, and Heartbeat APIs; the [group protocol setting](https://kafka.apache.org/41/configuration/consumer-configs/#group.protocol) determines which path the Java consumer uses.

So when the producer reports that our order was written, the consumer may still have work to do. Fetching the order, processing it, and committing progress happen separately.

I don't need to memorize the byte layout to work with Kafka. But it helps to know what the library is doing behind a small API call. It discovers brokers and sends specific requests over TCP, then uses their responses to decide what to do next. When a client can connect but still cannot produce or consume, that gives me something more useful to check than the connection alone.
