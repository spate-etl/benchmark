---
id: roadmap
title: Roadmap
description: Which systems are measured, how to add another, and what the benchmark measures next.
---

The Implemented table lists the systems whose descriptors are `active`. Each one
has published results. The results table shows the version of each.

## Implemented

| System | Runtime | Arms |
|---|---|---|
| **Spate** | native (Rust) | Native with lz4, Native with zstd at two levels, and RowBinaryWithNamesAndTypes |
| **Apache Flink** | JVM | RowBinaryWithNamesAndTypes, via the official ClickHouse connector |
| **Vector** | native (Rust) | JSONEachRow |
| **Kafka Connect + `clickhouse-kafka-connect`** | JVM | RowBinary into a Null-engine landing table, flattened by a ClickHouse materialized view — Connect has no fan-out operator, so the transform's CPU moves to the server and the arm leans on ClickHouse's own profiling, declared in `[[deviations]]` |
| **ClickHouse Kafka table engine** | native (C++) | Native — a dedicated ClickHouse *is* the whole data-plane envelope (its own ingest tier), forwarding synchronously through a Distributed table to the shared ClickHouse; one hop like every arm, declared in its deviations |

The Kafka Connect arm contains only Apache-2.0 software. It runs on the ASF's
own `apache/kafka` image with an Apache-2.0 connector and a POM-verified
Apache-2.0 Avro converter — no Confluent-distributed image, and no
Community-Licence artefact, is present. The converter's non-Central origin is
declared as a deviation on the entrant.

## Other systems

These are the systems measured so far. Other systems can run this test.
[Adding a system](https://github.com/spate-etl/benchmark/blob/main/CONTRIBUTING.md#adding-a-system)
explains how to add one.

## Beyond the entrant list

- **Failure modes.** Withdraw ClickHouse for sixty seconds and record what each
  system does — buffer, drop, block, or crash — and whether any rows are lost.
  Cheapest of the outstanding work and likely the most interesting result.
- **A latency curve.** Percentiles against offered load, which needs a sweep mode
  the harness does not have yet.
- **Sending competitor configurations upstream** and asking whether we
  handicapped anyone, then linking whatever comes back — including "they told us
  to change X and we did".
