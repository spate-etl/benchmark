---
id: roadmap
title: Roadmap
description: Which systems are implemented, which are not yet, and exactly what each unimplemented one is waiting on.
---

A partial comparison invites one accusation above all others: *you only measured
the ones you beat*. The only defence is to name what is missing and what it is
waiting on, in the descriptors CI checks — which this page mirrors — rather than
in prose that quietly rots.

The Implemented table lists the systems whose descriptors are `active`. Each one
has published results. The results table shows the version of each. Each entry
under "Not yet measured" comes from `[planned].blockers` in that system's
`entrant.toml`; validation refuses a planned entrant that does not say why.

## Implemented

| System | Runtime | Arms |
|---|---|---|
| **Spate** | native (Rust) | Native with lz4, Native with zstd at two levels, and RowBinaryWithNamesAndTypes |
| **Apache Flink** | JVM | RowBinaryWithNamesAndTypes, via the official ClickHouse connector |
| **Vector** | native (Rust) | JSONEachRow |
| **Kafka Connect + `clickhouse-kafka-connect`** | JVM | RowBinary into a Null-engine landing table, flattened by a ClickHouse materialized view — Connect has no fan-out operator, so the transform's CPU moves to the server and the arm leans on ClickHouse's own profiling, declared in `[[deviations]]` |
| **ClickHouse Kafka table engine** | native (C++) | Native — a dedicated ClickHouse *is* the whole data-plane envelope (its own ingest tier), forwarding synchronously through a Distributed table to the shared ClickHouse; one hop like every arm, declared in its deviations |

The Kafka Connect arm's former licence gate is **closed**: it runs on the ASF's
own `apache/kafka` image with an Apache-2.0 connector and a POM-verified
Apache-2.0 Avro converter — no Confluent-distributed image, and no
Community-Licence artefact, is present. The converter's non-Central origin is
declared as a deviation on the entrant.

## Not yet measured

### Redpanda Connect

No native ClickHouse output at all, so the arm goes through `sql_insert` with the
Go driver. Its results would name that insert path, because it does not put the
same amount of work on the server.

Batching defaults to disabled. Running it unbatched would produce a meaninglessly
bad number, and publishing that would be exactly the failure the rules exist to
prevent: a slow competitor arm is a bug in the benchmark, not a result.

**Publication is additionally gated on a licence review** — BSL 1.1 with a
Community Licence over parts of the connector set.

### Apache Iggy connectors

Three properties of Iggy's connector runtime block this arm. They were read in
its source at commit `412014a`, and they say nothing about the Iggy broker.

- It cannot deliver a decoded Avro payload to any sink. The ClickHouse sink gets
  the payload under the wrong label and drops it, with no error.
- It commits its position in the stream with the poll, before the sink has the
  batch. A crash between the two loses the batch, and every arm here must deliver
  at least once.
- It uses one connection with one request in flight, so it cannot use 32 cores.

[Issue #65](https://github.com/spate-etl/benchmark/issues/65) tracks this arm.

## Beyond the entrant list

- **Failure modes.** Withdraw ClickHouse for sixty seconds and record what each
  system does — buffer, drop, block, or crash — and whether any rows are lost.
  Cheapest of the outstanding work and likely the most interesting result.
- **A latency curve.** Percentiles against offered load, which needs a sweep mode
  the harness does not have yet.
- **Sending competitor configurations upstream** and asking whether we
  handicapped anyone, then linking whatever comes back — including "they told us
  to change X and we did".
