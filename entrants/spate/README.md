# The Spate arm

Kafka → Confluent-framed Avro → `flat_map` → ClickHouse, held to
[the fairness contract](../../methodology/), which is normative. Read that first;
this file records only what is specific to Spate.

Delivery is **at-least-once**, with offsets committed every 5 s and never past
unacknowledged data. Two wire formats are published — `native` and `rowbinary` —
because they are not the same amount of server-side work.

**This is the vendor's own entrant.** Everything below is written to be attacked.
If a competitor's arm is tuned worse than this one, that is a bug in the benchmark
— open an issue.

## Configuration

Every knob is set by the driver from the descriptor, and the record carries what
was in force.

| Knob | Value | What it controls |
|---|---|---|
| `threads` | **32** | Hot-path threads, one per **partition**, not one per CPU. The drain is paced by the busiest consumer thread: any thread owning two partitions paces the drain at half rate, so the count matches the 32-partition topic on the 32-CPU envelope. |
| `shards` | **32** | Independent workers, each with its own queue, encoder and in-flight permits. Several shards against one server is how a single-node target gets concurrent inserts, and width buys more than depth: sixteen concurrent INSERTs as 8 × 2 are worth **52% more** than the same sixteen as 2 × 8, which is why shard count and request depth are separate knobs. |
| `inflight` | **4** | Concurrent INSERTs per shard, so 128 across the arm. Where the curve flattens; 8 and 16 measure the same rate and hold more rows in flight. |
| `linger_ms` | **500** `rowbinary`, **2000** `native` | Batch timer, and a hard p99 floor in sustained mode. The larger `native` batch needs longer to fill before the timer would seal it early. |
| `max_rows` | **262144** `rowbinary`, **1048576** `native` | Rows per INSERT. Above the cap the linger timer seals the batch instead, so a larger one would declare a number that never takes effect. Read the batch a run actually sealed from `ch_rows_per_insert`. |
| `compression` | **lz4**; **zstd:3** `native-zstd`, **zstd:1** `native-zstd1` | Codec for each block inside ClickHouse's checksummed frame. `lz4` is the framework default. The sink compresses on the pipeline threads and ClickHouse decompresses on arrival. On this single-host rig a smaller body saves no transfer time, so the zstd variants measure the CPU cost on both sides. |
| `io_threads` | **2** | Workers in the I/O runtime, which runs every shard worker and every insert write. The framework default. Swept at 2, 4, 8 and 16 under every codec, throughput is flat within the A/A control's drift, and the I/O workers use about 0.6 of a core at every value ([#104](https://github.com/spate-etl/benchmark/issues/104)). |
| `consumers` | **1** | Kafka consumers the source runs in the process. Each is a separate member of the consumer group with its own share of the partitions and its own fetch in flight to the broker, and its partitions are drained by any pipeline thread. The framework default. |

Fixed by the contract rather than chosen: `commit_interval` is **5 s**, matched to
Flink's `AT_LEAST_ONCE` checkpoint interval so both arms pay for the same
guarantee at the same cadence. `async_insert` is **0**, matching every other arm —
async inserts would move batching into the server and make the comparison one of
ClickHouse settings rather than of frameworks. `metrics.exporter` is **none**;
nothing this arm reports about itself is used for any published number.

Two values are the framework's and are **not reachable from any descriptor**, so
no record reports them:

| Setting | Value | Why it matters |
|---|---|---|
| `chunk.target_bytes` | 64 KiB (framework default) | Under `native` this is the ClickHouse **block** size, and the encoder seals each block at about 42 KB and 640 rows ([spate#1139](https://github.com/spate-etl/spate/issues/1139)). One 1,048,576-row INSERT is therefore about 1,640 concatenated blocks. |
| `max_inflight_bytes` | derived | Scales with `shards × inflight × max_rows`, so widening egress cannot backpressure on a budget *we* chose. Sound here only because rows bind long before bytes do. |

`chunk.target_bytes` and `compression` are why the committed **Native ingest
ceilings describe a different insert from this arm's**. The ceiling rig POSTs one
large uncompressed block per request, where this arm seals many smaller blocks
and compresses each with its `compression` codec. Larger blocks amortise
per-block work, which favours the rig. Which way compression moves the ceiling
has not been measured.

## Build

```sh
bench build spate
```

The build context is the repository root: the arm is a cargo workspace member and
needs the workspace manifest and lockfile. The framework crates come from
crates.io.

The binary is built the way Spate's
[tuning page](https://spate.kainth.dev/docs/user-guide/deployment/tuning#build-the-binary-for-throughput)
tells a user to build one. The `arm` profile in the workspace manifest sets fat
LTO with one codegen unit, and `main.rs` declares mimalloc as the global
allocator. The harness builds with the `release` profile, so its broker ceiling
measurement does not change when the arm's build does.

## Run

```sh
bench run spate --reps 3
```

One container, the full 32 CPU / 96 GiB data-plane envelope, no control plane.
`FORMAT` selects `native` or `rowbinary`; the eight knobs above arrive as
`THREADS`, `SHARDS`, `INFLIGHT`, `LINGER_MS`, `MAX_ROWS`, `COMPRESSION`,
`IO_THREADS` and `CONSUMERS`.

## Versions

Resolved by running the built image — `spate-arm --version` — so the recorded
version is the one that was linked rather than one a human typed. The Rust
toolchain is pinned in `rust-toolchain.toml` and a test asserts the image's base
matches it, because codegen moves throughput and a silent divergence would make
the recorded toolchain wrong.

## Differences worth knowing

- **This arm sends `insert_deduplication_token` and no other arm does.**
  `spate-clickhouse`'s writer sets it, so the behaviour arrives with the framework
  under test rather than from anything in this directory — which is why it is easy
  to miss and why it is written down here. The target sets
  `non_replicated_deduplication_window = 1000` identically for every arm, so
  ClickHouse skips hashing this arm's blocks and hashes everybody else's. That is
  real server-side work avoided by the arm the benchmark's author wrote. Any
  framework could send tokens and none of the others currently does; the cost it
  avoids belongs in the published server-side figure rather than in a footnote.
- **The workload suits us.** Kafka → Avro → ClickHouse is the pipeline this
  framework was built for, and the benchmark was written by its author. A workload
  chosen by someone else would be a stronger test, which is why the corpus, the
  DDL and the rules are all committed rather than described.
- **`native` is not like-for-like with Flink.** It is what a real deployment runs,
  so it is published — but the arm to read against Flink is `rowbinary`,
  because ClickHouse's official Flink connector can only write
  `RowBinaryWithNamesAndTypes`, which is what the framework's `rowbinary`
  setting sends. The gap between the two is server-side rather than
  in our encoder: client CPU per row is near enough equal, while ClickHouse's own
  cost differs by more than 3×. The site's charts show each system's default
  variant, so they draw `native` beside Flink. The results table shows both of our
  formats. Read Flink against the `rowbinary` row there.
- **`rowbinary` sits closest to the headroom limit.** When ClickHouse is
  saturated over the window, it can limit the arm's speed. The harness records
  such a run as `infra_bound`, and the site labels it.
  Pinning that variant to a slower configuration to duck the gate would be tuning
  around the gate, so it is left where the search put it and the gate is allowed
  to fire.

## What this arm shares with the harness, and what it must not

The wire contract is shared, and only the wire contract: every arm decodes the
registry-served `sensor_batch.avsc`, the one schema committed in
`workload/schema/`, and the Flink arm parses that same `.avsc`. A schema is not
the transform, and sharing it shares nothing an arm is supposed to write.

**The transform is not shared.** The filter, the ASCII uppercase, the
scaled-value arithmetic and both constants are restated here rather than imported
from `spate_benchmark_harness::corpus` — the module that computes the closed-form
expectations the correctness gate holds every arm to. Were they imported, this arm
and the marking scheme could not disagree by construction, while the Flink arm,
which reimplements all of it in Java, could.
`harness/tests/each_arm_restates_the_transform.rs` fails if such an import
appears or if either arm's constants drift from `workload/workload.toml`.
