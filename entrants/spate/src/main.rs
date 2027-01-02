//! The Spate arm of the streaming ETL benchmark, as a containerised
//! long-running process.
//!
//! This runs in a container like every other arm, including when the system
//! under test is our own: an in-process host run would get all of the host's
//! cores and make the 4-CPU envelope meaningless. Measuring ourselves outside
//! the constraints we hold competitors to would void the comparison before it
//! started.
//!
//! It never decides when to stop. The driver watches rows landing in ClickHouse
//! and removes the container, exactly as it does for Flink — so no arm gets a
//! shutdown path the others lack.
//!
//! It also does not report on itself. `metrics.exporter` is `none`: every
//! published figure comes from the driver's cgroup sampler and from ClickHouse.
//! `methodology/` is normative. A tuning box can set `METRICS_TAP=1` to read
//! the pipeline's own series; no published run sets it.
//!
//! Env:
//! - `FORMAT` (`native`) — `native` or `rowbinary`. Both are published: `native`
//!   is what a real deployment runs, `rowbinary` is the control that separates
//!   "the framework is faster" from "we chose a faster wire format".
//! - `BOOTSTRAP`, `REGISTRY_URL`, `CLICKHOUSE_URL`, `TOPIC`, `GROUP_ID`
//! - `THREADS`, `IO_THREADS`, `CONSUMERS`, `SHARDS`, `INFLIGHT`, `LINGER_MS`,
//!   `MAX_ROWS`, `BUDGET_MIB`
//! - `COMPRESSION` (`lz4`) — the sink's `compression` value: `lz4`, `zstd` or
//!   `zstd:<level>`.
//! - `METRICS_TAP` (`0`) — `1` on a tuning box only; see above.

use spate_arm::rows;
use spate_avro::AvroFormat;
use spate_benchmark_harness::corpus;
use spate_benchmark_harness::{env_str, env_u64};
use spate_clickhouse::{ClickHouseFormat, ClickHouseSinkBuilder};
use spate_core::config::PipelineConfig;
use spate_core::ops::chain;
use spate_core::pipeline::Pipeline;
use spate_core::sink::KeyHashRouter;
use spate_kafka::KafkaSource;

/// The framework version and revision this binary linked, baked in by
/// `build.rs` from `Cargo.lock`.
///
/// The driver executes the arm with `--version` and parses this, which is how a
/// result record comes to name the code it measured. `driver::parse_version`
/// does the reading: the first whitespace token starting with a digit and
/// containing a dot is the version, a parenthesised hex string is the commit,
/// and a `toolchain:` line is the compiler. Changing the shape below means
/// changing that parser.
fn version_line() -> String {
    format!(
        "spate-arm {} ({})",
        env!("SPATE_ARM_FRAMEWORK_VERSION"),
        env!("SPATE_ARM_FRAMEWORK_COMMIT"),
    )
}

// Spate's tuning page tells a user to replace glibc's allocator, and names
// mimalloc.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() {
    // Answered before anything else, and without touching the broker: the driver
    // calls this against the built image before a run to resolve provenance, so
    // it must work with no infrastructure present.
    if std::env::args().any(|a| a == "--version") {
        println!("{}", version_line());
        println!("toolchain: {}", env!("SPATE_ARM_TOOLCHAIN"));
        return;
    }

    let format = match env_str("FORMAT", "native").as_str() {
        "native" => ClickHouseFormat::Native,
        "rowbinary" => ClickHouseFormat::RowBinary,
        other => panic!("unknown FORMAT {other} (native|rowbinary)"),
    };

    println!("{} format={format:?}", version_line());

    run(format);
}

/// The whole pipeline as one configuration, in the shape a user's YAML file
/// takes: one store per external system, and a section per component that
/// names its store.
fn pipeline_config(format: ClickHouseFormat) -> PipelineConfig {
    let threads = env_u64("THREADS", 2);
    let io_threads = env_u64("IO_THREADS", 2);
    let consumers = env_u64("CONSUMERS", 1);
    let egress = Egress::from_env();
    // `BUDGET_MIB=0` (the default) derives the budget from the egress shape; an
    // explicit value overrides it, for deliberately probing budget-bound
    // behaviour.
    let budget_mib = match env_u64("BUDGET_MIB", 0) {
        0 => egress.budget_mib(),
        explicit => explicit,
    };
    println!("egress={egress:?} budget={budget_mib}MiB consumers={consumers}");

    let format_key = match format {
        ClickHouseFormat::Native => "native",
        ClickHouseFormat::RowBinary => "rowbinary",
        other => panic!("{}", unsupported(other)),
    };
    // Several shards pointing at the same server is how a single-node target
    // gets concurrent inserts: each shard is an independent worker with its own
    // in-flight permits, so `shards x inflight` is the real egress concurrency.
    let url = env_str("CLICKHOUSE_URL", "http://spate-bench-clickhouse:8123");
    let replicas = (0..egress.shards)
        .map(|_| format!("        - replicas: [{url:?}]\n"))
        .collect::<String>();
    let Egress {
        inflight,
        linger_ms,
        max_rows,
        ..
    } = egress;

    let yaml = format!(
        "pipeline: {{ name: comparison, threads: {threads}, io_threads: {io_threads} }}\n\
         checkpoint: {{ interval: 5s, max_pending_batches: 8192 }}\n\
         backpressure: {{ max_inflight_bytes: {budget_mib}MiB }}\n\
         {metrics}\
         stores:\n  \
           broker:\n    \
             kafka: {{ brokers: {brokers:?} }}\n  \
           registry:\n    \
             schema_registry: {{ url: {registry:?} }}\n  \
           warehouse:\n    \
             clickhouse:\n      \
               username: {user:?}\n      \
               password: {password:?}\n      \
               shards:\n{replicas}\
         source:\n  \
           store: broker\n  \
           kafka:\n    \
             topic: {topic:?}\n    \
             group_id: {group:?}\n    \
             consumers: {consumers}\n    \
             commit_interval: 5s\n    \
             startup_timeout: 60s\n    \
             statistics_interval: 5s\n    \
             rdkafka: {{ auto.offset.reset: {offset_reset:?} }}\n\
         deserializer:\n  \
           store: registry\n  \
           avro: {{ mode: confluent }}\n\
         sink:\n  \
           store: warehouse\n  \
           batch: {{ linger: {linger_ms}ms, max_rows: {max_rows} }}\n  \
           inflight: {{ max_per_shard: {inflight} }}\n  \
           clickhouse:\n    \
             table: {table}\n    \
             format: {format_key}\n    \
             compression: {compression:?}\n    \
             settings: {{ async_insert: \"0\" }}\n",
        metrics = if metrics_tap_on() {
            "metrics: { exporter: prometheus, per_partition_detail: true }\n\
             admin: { listen: 127.0.0.1:9090 }\n"
        } else {
            "metrics: { exporter: none }\n"
        },
        brokers = env_str("BOOTSTRAP", "spate-bench-redpanda:29092"),
        registry = env_str("REGISTRY_URL", "http://spate-bench-redpanda:8081"),
        user = env_str("CLICKHOUSE_USER", "default"),
        password = env_str("CLICKHOUSE_PASSWORD", "bench"),
        topic = env_str("TOPIC", "comparison-sensor-batches"),
        group = env_str("GROUP_ID", "comparison-spate"),
        // `earliest` replays a prefilled corpus from the beginning (drain
        // mode). `latest` starts at the tail, which sustained mode requires:
        // with a backlog present the consumer runs flat out draining it, so
        // the measured throughput would be catch-up speed rather than the
        // rate we offered, and would read as higher than the offered rate.
        offset_reset = env_str("OFFSET_RESET", "earliest"),
        table = corpus::TABLE,
        compression = env_str("COMPRESSION", "lz4"),
    );
    PipelineConfig::from_str(&yaml).expect("pipeline config")
}

/// The egress shape the driver's sweep varies.
#[derive(Clone, Copy, Debug)]
struct Egress {
    shards: u64,
    inflight: u64,
    linger_ms: u64,
    max_rows: u64,
}

impl Egress {
    fn from_env() -> Self {
        Self {
            shards: env_u64("SHARDS", 1).max(1),
            inflight: env_u64("INFLIGHT", 2).max(1),
            linger_ms: env_u64("LINGER_MS", 500),
            max_rows: env_u64("MAX_ROWS", 262_144).max(1),
        }
    }

    /// In-flight byte budget for this egress shape, in MiB.
    ///
    /// This has to scale with the egress shape or the sweep measures the wrong
    /// thing: `shards x inflight` sealed batches can be pending at once, and if
    /// the budget cannot hold them the pipeline backpressures on the *budget*
    /// rather than on the sink. A sweep that widened egress while leaving the
    /// budget fixed would show throughput plateauing and invite the conclusion
    /// that egress concurrency does not help, when the real limit was a number
    /// we chose.
    fn budget_mib(self) -> u64 {
        const ROW_BYTES: u64 = 128;
        const HEADROOM: u64 = 4;
        let pending = self.shards * self.inflight * self.max_rows * ROW_BYTES;
        (pending * HEADROOM / (1024 * 1024)).max(512)
    }
}

fn run(format: ClickHouseFormat) {
    if metrics_tap_on() {
        metrics_tap();
    }
    let pipeline = Pipeline::from_config(pipeline_config(format)).expect("pipeline");

    let source =
        KafkaSource::from_component_config(&pipeline.config().source).expect("kafka source");
    let d = AvroFormat::from_component_config(
        pipeline
            .config()
            .deserializer_config()
            .expect("deserializer section"),
        &pipeline.io_handle(),
    )
    .expect("avro format")
    .datum_deserializer::<rows::BatchFam>()
    .expect("datum deserializer");

    // `connect` reads the table's columns from the server and checks them
    // against `rows::Row`'s field order. The encoder it hands out writes the
    // sink's configured `format`.
    let sink = pipeline
        .block_on(
            ClickHouseSinkBuilder::from_component_config(
                pipeline
                    .config()
                    .sink_config("default")
                    .expect("sink section"),
            )
            .expect("ch sink config")
            .connect::<rows::RowFam>(),
        )
        .expect("ch sink");
    let enc = sink.encoder::<rows::RowFam>();

    let report = pipeline
        .sink(sink)
        .expect("sink")
        .chains(move |ctx| {
            let (d, enc) = (d.clone(), enc.clone());
            let chunk = ctx.chunk();
            chain::<rows::BatchFam, _>(d, &ctx.pipeline, "main")
                // A borrowing record family needs a `fn` item here, not a
                // closure. `rows::explode` carries the `Flow`-discard rules.
                .flat_map::<rows::RowFam, _>(rows::explode)
                .sink(enc, KeyHashRouter, chunk, ctx.queues, ctx.budget)
                .build()
        })
        .run(source);

    let report = report.expect("pipeline run");
    report.log();
    std::process::exit(report.exit_code());
}

/// The refusal for a wire format this arm does not publish.
fn unsupported(format: ClickHouseFormat) -> String {
    format!("unsupported wire format {format:?} (native|rowbinary)")
}

/// Tuning only: `METRICS_TAP=1` turns on the Prometheus exporter and the admin
/// server, and prints the pipeline's own series to the arm's log. A published
/// run leaves it unset and runs with metrics off.
fn metrics_tap_on() -> bool {
    env_str("METRICS_TAP", "0") == "1"
}

/// Polls the admin server's `/metrics` every five seconds and prints every
/// `spate_*` series to stderr, so the arm's log carries them. Histogram buckets
/// are skipped; `_sum` and `_count` remain.
fn metrics_tap() {
    use std::io::{Read, Write};
    use std::time::Duration;
    std::thread::spawn(move || {
        loop {
            std::thread::sleep(Duration::from_secs(5));
            let Ok(mut s) = std::net::TcpStream::connect("127.0.0.1:9090") else {
                continue;
            };
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            if s.write_all(b"GET /metrics HTTP/1.0\r\n\r\n").is_err() {
                continue;
            }
            let mut body = String::new();
            let _ = s.read_to_string(&mut body);
            for line in body.lines() {
                if line.starts_with("spate_") && !line.contains("_bucket{") {
                    eprintln!("metrics {line}");
                }
            }
        }
    });
}
