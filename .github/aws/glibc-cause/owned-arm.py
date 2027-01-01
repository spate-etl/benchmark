"""Tuning only: the arm with owned records and owned rows, through the same flatten rules.
Usage: owned-arm.py <spate-src> <json|avro>, from the arm's worktree. json decodes with spate-json."""
import os, sys
simd = os.environ.get("ARM_SIMD") == "1"
src, mode = sys.argv[1:3]
def edit(path, pairs):
    s = open(path).read()
    for a, b in pairs:
        assert s.count(a) == 1, (path, a, s.count(a))
        s = s.replace(a, b)
    open(path, "w").write(s)
OUT = [
    (".connect::<rows::RowFam>()", ".connect::<Owned<rows::JsonRow>>()"),
    ("sink.encoder::<rows::RowFam>()", "sink.encoder::<Owned<rows::JsonRow>>()"),
    ("chain::<rows::BatchFam, _>", "chain::<Owned<corpus::SensorBatch>, _>"),
    (".flat_map::<rows::RowFam, _>(rows::explode)", ".flat_map::<Owned<rows::JsonRow>, _>(rows::explode_json)"),
]
if mode == "json":
    edit("Cargo.toml", [(f'spate-avro = {{ path', f'spate-json = {{ path = "{src}/crates/spate-json"{", features = [\"simd-json\"]" if simd else ""} }}\nspate-avro = {{ path')])
    edit("entrants/spate/Cargo.toml", [("spate-avro = { workspace = true }", "spate-avro = { workspace = true }\nspate-json = { workspace = true }")])
    edit("entrants/spate/src/main.rs", [
        ("use spate_avro::AvroFormat;\n", "use spate_json::JsonFormat;\nuse spate_core::deser::Owned;\n"),
        ('         deserializer:\\n  \\\n           store: registry\\n  \\\n           avro: {{ mode: confluent }}\\n\\\n',
         '         deserializer:\\n  \\\n           json: {{}}\\n\\\n'),
        ('           registry:\\n    \\\n             schema_registry: {{ url: {registry:?} }}\\n  \\\n', ''),
        ('        registry = env_str("REGISTRY_URL", "http://spate-bench-redpanda:8081"),\n', ''),
        ("AvroFormat::from_component_config(", "JsonFormat::from_component_config("),
        ("            .expect(\"deserializer section\"),\n        &pipeline.io_handle(),\n", "            .expect(\"deserializer section\"),\n"),
        ('.expect("avro format")\n    .datum_deserializer::<rows::BatchFam>()\n    .expect("datum deserializer");',
         '.expect("json format")\n    ' + (".with_simd_json()\n    " if simd else "") + '.serde_deserializer::<corpus::SensorBatch>();'),
    ] + OUT)
else:
    edit("entrants/spate/src/main.rs", [
        ("use spate_avro::AvroFormat;\n", "use spate_avro::AvroFormat;\nuse spate_core::deser::Owned;\n"),
        (".datum_deserializer::<rows::BatchFam>()", ".serde_datum_deserializer::<corpus::SensorBatch>()"),
    ] + OUT)
edit("entrants/spate/src/rows.rs", [("#[cfg(test)]\nmod tests {", '''/// [`Row`] with owned strings, as a JSON pipeline builds it.
#[derive(Debug, Serialize, ClickHouseRow)]
#[allow(missing_docs)]
pub struct JsonRow {
    pub batch_id: u64,
    pub event_seq: u16,
    pub sensor: String,
    pub region: String,
    pub name_upper: String,
    pub unit: String,
    pub value: i64,
    pub value_scaled: i64,
    pub quality: Option<f64>,
    pub tags: Vec<String>,
    pub batch_ts: DateTime64Millis,
    pub send_ts: DateTime64Micros,
}

/// [`explode`] over the owned batch.
pub fn explode_json(
    batch: spate_benchmark_harness::corpus::SensorBatch,
    out: &mut Emitter<'_, spate_core::deser::Owned<JsonRow>>,
) {
    let batch_id = u64::try_from(batch.batch_id).expect("batch_id non-negative");
    let region = batch.region.unwrap_or_default();
    for e in batch.events {
        if e.unit == DROP_UNIT || matches!(e.quality, Some(q) if q < QUALITY_FLOOR) {
            continue;
        }
        let seq = u32::try_from(e.seq).expect("seq non-negative");
        out.emit(JsonRow {
            batch_id,
            event_seq: u16::try_from(e.seq).expect("seq fits u16"),
            sensor: batch.sensor.clone(),
            region: region.clone(),
            name_upper: ascii_upper(&e.name),
            unit: e.unit,
            value: e.value,
            value_scaled: value_scaled(e.value, seq),
            quality: e.quality,
            tags: e.tags,
            batch_ts: DateTime64Millis(batch.batch_ts_ms),
            send_ts: DateTime64Micros(batch.send_ts_us),
        });
    }
}

#[cfg(test)]
mod tests {''')])
