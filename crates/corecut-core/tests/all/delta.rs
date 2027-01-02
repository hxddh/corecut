//! Delta Lake: log replay over checkpoints (classic, multi-part, v2 with
//! sidecars), deletion vectors, column mapping, clustering, reachability,
//! the reader-feature allowlist and maintenance scripts. Tables are built
//! here: commits with serde_json, data files and checkpoints with parquet.

use crate::common;

use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::builder::{ListBuilder, MapBuilder, StringBuilder};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field, Fields, Schema};
use common::{file, has_warning, scan_local};
use corecut_core::Location;
use corecut_core::keys::KeySource;
use corecut_core::model::{FileKind, Format, OrphanAnalysis, ProbeStatus, Reachability};
use corecut_core::probe::ProbeCx;
use corecut_core::probe::local::LocalReader;
use corecut_core::report;
use corecut_core::rules::{RuleConfig, RuleId};
use corecut_core::scan::{ScanOptions, scan_with};
use corecut_core::sim::scripts::{Dialect, ScriptOptions, emit};
use corecut_core::sim::{SimPlan, project};
use corecut_testkit::{GenFile, parquet_gen, write_dir};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde_json::{Value as Json, json};

const DAY: u64 = 86_400;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn log(v: u64) -> String {
    format!("_delta_log/{v:020}.json")
}

fn commit(actions: &[Json]) -> Vec<u8> {
    actions
        .iter()
        .map(|a| a.to_string())
        .collect::<Vec<_>>()
        .join("\n")
        .into_bytes()
}

fn schema_string(fields: &[(&str, &str)]) -> String {
    json!({"type": "struct", "fields": fields.iter().map(|(n, t)|
        json!({"name": n, "type": t, "nullable": true, "metadata": {}})).collect::<Vec<_>>()})
    .to_string()
}

fn protocol(reader: i64, writer: i64, features: &[&str]) -> Json {
    let mut p = json!({"minReaderVersion": reader, "minWriterVersion": writer});
    if reader >= 3 {
        p["readerFeatures"] = json!(features);
        p["writerFeatures"] = json!(features);
    }
    json!({ "protocol": p })
}

fn metadata(schema: &str, parts: &[&str], config: Json) -> Json {
    json!({"metaData": {
        "id": "a0b1c2d3-0000-0000-0000-000000000001",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": schema,
        "partitionColumns": parts,
        "configuration": config,
        "createdTime": 0
    }})
}

fn add(path: &str, size: usize, rows: u64) -> Json {
    json!({"add": {
        "path": path, "partitionValues": {}, "size": size,
        "modificationTime": now_ms(), "dataChange": true,
        "stats": json!({"numRecords": rows}).to_string()
    }})
}

fn remove(path: &str, deleted_ms_ago: i64) -> Json {
    json!({"remove": {"path": path, "deletionTimestamp": now_ms() - deleted_ms_ago, "dataChange": true}})
}

fn commit_info(op: &str) -> Json {
    json!({"commitInfo": {"timestamp": now_ms(), "operation": op, "engineInfo": "Apache-Spark/3.5.1 Delta-Lake/3.2.0"}})
}

fn ids(from: i64, n: i64) -> Vec<i64> {
    (from..from + n).collect()
}

/// A data file `id: long, tag: string`.
fn data(from: i64, n: i64) -> Vec<u8> {
    parquet_gen::int_file(&ids(from, n), 4, n as usize)
}

/// Z85 (the Delta deletion vector path encoding).
fn z85(bytes: &[u8]) -> String {
    const A: &[u8; 85] =
        b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";
    let mut out = String::new();
    for c in bytes.chunks(4) {
        let mut v = u32::from_be_bytes([c[0], c[1], c[2], c[3]]);
        let mut d = [0u8; 5];
        for i in (0..5).rev() {
            d[i] = A[(v % 85) as usize];
            v /= 85;
        }
        out.push_str(std::str::from_utf8(&d).unwrap());
    }
    out
}

/// `(pathOrInlineDv, file name)` of a UUID-addressed vector.
fn dv_path(uuid: &str) -> (String, String) {
    let bytes = hex_decode(&uuid.replace('-', ""));
    (z85(&bytes), format!("deletion_vector_{uuid}.bin"))
}

fn hex_decode(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn write_props() -> WriterProperties {
    WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
        .build()
}

fn write_batch(batch: &RecordBatch) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new(&mut buf, batch.schema(), Some(write_props())).unwrap();
    w.write(batch).unwrap();
    w.close().unwrap();
    buf
}

// --- Parquet checkpoints from JSON actions ---------------------------------

fn strs<'a>(v: impl Iterator<Item = Option<&'a str>>) -> ArrayRef {
    Arc::new(StringArray::from(v.collect::<Vec<_>>()))
}

fn longs(v: impl Iterator<Item = Option<i64>>) -> ArrayRef {
    Arc::new(Int64Array::from(v.collect::<Vec<_>>()))
}

fn strukt(cols: Vec<(&str, ArrayRef)>, valid: &[bool]) -> ArrayRef {
    let fields: Fields = cols
        .iter()
        .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
        .collect();
    let arrays = cols.into_iter().map(|(_, a)| a).collect();
    Arc::new(StructArray::try_new(fields, arrays, Some(valid.to_vec().into())).unwrap())
}

fn str_map(rows: &[Option<&Json>]) -> ArrayRef {
    let mut b = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for r in rows {
        match r.and_then(Json::as_object) {
            Some(o) => {
                for (k, v) in o {
                    b.keys().append_value(k);
                    match v.as_str() {
                        Some(s) => b.values().append_value(s),
                        None => b.values().append_null(),
                    }
                }
                b.append(true).unwrap();
            }
            None => b.append(false).unwrap(),
        }
    }
    Arc::new(b.finish())
}

fn str_list(rows: &[Option<&Json>]) -> ArrayRef {
    let mut b = ListBuilder::new(StringBuilder::new());
    for r in rows {
        match r.and_then(Json::as_array) {
            Some(a) => {
                for v in a {
                    b.values().append_value(v.as_str().unwrap());
                }
                b.append(true);
            }
            None => b.append(false),
        }
    }
    Arc::new(b.finish())
}

/// A checkpoint (or sidecar) Parquet file holding `actions`, one per row.
fn checkpoint(actions: &[Json]) -> Vec<u8> {
    let col = |kind: &str| -> Vec<Option<&Json>> { actions.iter().map(|a| a.get(kind)).collect() };
    let field = |rows: &[Option<&Json>], k: &str| -> Vec<Option<Json>> {
        rows.iter()
            .map(|r| r.and_then(|j| j.get(k)).cloned())
            .collect()
    };
    let s = |v: &[Option<Json>]| strs(v.iter().map(|x| x.as_ref().and_then(Json::as_str)));
    let l = |v: &[Option<Json>]| longs(v.iter().map(|x| x.as_ref().and_then(Json::as_i64)));
    let valid = |rows: &[Option<&Json>]| rows.iter().map(Option::is_some).collect::<Vec<_>>();
    let files = |rows: &[Option<&Json>], is_add: bool| {
        let dvs: Vec<Option<&Json>> = rows
            .iter()
            .map(|r| r.and_then(|j| j.get("deletionVector")))
            .collect();
        let dv = strukt(
            vec![
                ("storageType", s(&field(&dvs, "storageType"))),
                ("pathOrInlineDv", s(&field(&dvs, "pathOrInlineDv"))),
                ("offset", l(&field(&dvs, "offset"))),
                ("sizeInBytes", l(&field(&dvs, "sizeInBytes"))),
                ("cardinality", l(&field(&dvs, "cardinality"))),
            ],
            &valid(&dvs),
        );
        let parts: Vec<Option<Json>> = field(rows, "partitionValues");
        let mut cols = vec![
            ("path", s(&field(rows, "path"))),
            (
                "partitionValues",
                str_map(&parts.iter().map(Option::as_ref).collect::<Vec<_>>()),
            ),
            ("size", l(&field(rows, "size"))),
            ("modificationTime", l(&field(rows, "modificationTime"))),
            ("deletionVector", dv),
        ];
        if is_add {
            cols.push(("stats", s(&field(rows, "stats"))));
        } else {
            cols.push(("deletionTimestamp", l(&field(rows, "deletionTimestamp"))));
        }
        strukt(cols, &valid(rows))
    };
    let (adds, removes, metas, protos, sides) = (
        col("add"),
        col("remove"),
        col("metaData"),
        col("protocol"),
        col("sidecar"),
    );
    let pc = field(&metas, "partitionColumns");
    let cf = field(&metas, "configuration");
    let rf = field(&protos, "readerFeatures");
    let meta = strukt(
        vec![
            ("id", s(&field(&metas, "id"))),
            ("schemaString", s(&field(&metas, "schemaString"))),
            (
                "partitionColumns",
                str_list(&pc.iter().map(Option::as_ref).collect::<Vec<_>>()),
            ),
            (
                "configuration",
                str_map(&cf.iter().map(Option::as_ref).collect::<Vec<_>>()),
            ),
        ],
        &valid(&metas),
    );
    let proto = strukt(
        vec![
            ("minReaderVersion", l(&field(&protos, "minReaderVersion"))),
            ("minWriterVersion", l(&field(&protos, "minWriterVersion"))),
            (
                "readerFeatures",
                str_list(&rf.iter().map(Option::as_ref).collect::<Vec<_>>()),
            ),
        ],
        &valid(&protos),
    );
    let side = strukt(
        vec![
            ("path", s(&field(&sides, "path"))),
            ("sizeInBytes", l(&field(&sides, "sizeInBytes"))),
        ],
        &valid(&sides),
    );
    let cols: Vec<(&str, ArrayRef)> = vec![
        ("protocol", proto),
        ("metaData", meta),
        ("add", files(&adds, true)),
        ("remove", files(&removes, false)),
        ("sidecar", side),
    ];
    let schema = Arc::new(Schema::new(
        cols.iter()
            .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
            .collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(schema, cols.into_iter().map(|(_, a)| a).collect()).unwrap();
    write_batch(&batch)
}

async fn scan(dir: &Path) -> corecut_core::model::Dataset {
    scan_local(dir, &ScanOptions::default()).await.0.dataset
}

fn snapshot(ds: corecut_core::model::Dataset) -> corecut_core::archive::Snapshot {
    report::snapshot(ds, &RuleConfig::default(), None)
}

// --- Tests ------------------------------------------------------------------

/// A table of three commits: adds, a remove inside the retention, a remove
/// past it, an orphan, a recent unreferenced file and a change-data file.
fn basic_table(dir: &Path) {
    let schema = schema_string(&[("id", "long"), ("tag", "string")]);
    let (a, b, c, d) = (data(0, 100), data(100, 100), data(200, 100), data(300, 100));
    let files = vec![
        GenFile::new(
            &log(0),
            commit(&[
                commit_info("CREATE TABLE AS SELECT"),
                protocol(1, 2, &[]),
                metadata(&schema, &[], json!({})),
                add("a.parquet", a.len(), 100),
                add("d%20old.parquet", d.len(), 100),
            ]),
        )
        .aged(20 * DAY),
        GenFile::new(
            &log(1),
            commit(&[commit_info("WRITE"), add("b.parquet", b.len(), 100)]),
        ),
        GenFile::new(
            &log(2),
            commit(&[
                commit_info("DELETE"),
                remove("a.parquet", 3_600_000),
                remove("d%20old.parquet", 10 * 86_400_000),
                add("c.parquet", c.len(), 100),
            ]),
        ),
        GenFile::new("a.parquet", a).aged(20 * DAY),
        GenFile::new("b.parquet", b),
        GenFile::new("c.parquet", c),
        GenFile::new("d old.parquet", d).aged(20 * DAY),
        GenFile::new("stray.parquet", data(0, 10)).aged(30 * DAY),
        GenFile::new("fresh.parquet", data(0, 10)).aged(3600),
        GenFile::new("_change_data/cdc-0.parquet", data(0, 10)).aged(30 * DAY),
    ];
    write_dir(dir, &files);
}

#[tokio::test]
async fn adds_and_removes_replay_to_the_live_set() {
    let d = tempfile::tempdir().unwrap();
    basic_table(d.path());
    let ds = scan(d.path()).await;
    assert_eq!(ds.meta.format, Format::Delta);
    assert_eq!(ds.meta.format_version, "1/2");
    assert_eq!(ds.meta.current_snapshot_id, Some(2));
    assert_eq!(ds.meta.orphan_analysis, OrphanAnalysis::Enabled);
    // The default retention (7 days) is longer than the 72h grace.
    assert_eq!(ds.meta.orphan_grace_hours, 168);
    for p in ["b.parquet", "c.parquet"] {
        let f = file(&ds, p);
        assert_eq!(
            (f.kind, f.reachability),
            (FileKind::Data, Reachability::Active)
        );
        assert_eq!(f.probe, ProbeStatus::Ok, "{p}");
        assert_eq!(f.row_count, Some(100));
    }
    let a = file(&ds, "a.parquet");
    assert_eq!(
        a.reachability,
        Reachability::HistoricalOnly,
        "inside retention"
    );
    let old = file(&ds, "d old.parquet");
    assert_eq!(
        old.reachability,
        Reachability::UnreferencedOrphan,
        "past retention"
    );
    assert_eq!(
        file(&ds, "stray.parquet").reachability,
        Reachability::UnreferencedOrphan
    );
    assert_eq!(
        file(&ds, "fresh.parquet").reachability,
        Reachability::UnreferencedRecent
    );
    assert!(!ds.files.iter().any(|f| f.path.contains("_change_data")));
    let log0 = file(&ds, &log(0));
    assert_eq!(
        (log0.kind, log0.reachability),
        (FileKind::Metadata, Reachability::Active)
    );
    // History from commitInfo.
    assert_eq!(ds.snapshots.len(), 3);
    let ops: Vec<_> = ds.snapshots.iter().map(|s| s.operation.clone()).collect();
    assert_eq!(
        ops,
        vec![
            Some("CREATE TABLE AS SELECT".into()),
            Some("WRITE".into()),
            Some("DELETE".into())
        ]
    );
    assert!(
        ds.snapshots
            .iter()
            .any(|s| s.is_current && s.snapshot_id == 2)
    );
    assert_eq!(ds.fragments.len(), 2);
    let s = snapshot(ds);
    assert!(
        s.assessment.findings.iter().any(|f| f.rule == RuleId::R9),
        "{:?}",
        s.assessment.findings
    );
}

#[tokio::test]
async fn as_parquet_keeps_the_old_reading() {
    let d = tempfile::tempdir().unwrap();
    basic_table(d.path());
    let opts = ScanOptions {
        as_parquet: true,
        ..ScanOptions::default()
    };
    let ds = scan_local(d.path(), &opts).await.0.dataset;
    assert_eq!(ds.meta.format, Format::Parquet);
    assert!(has_warning(&ds, "W_FOREIGN_TABLE_FORMAT"));
    // Every Parquet file counts, the removed ones too.
    assert!(
        ds.files
            .iter()
            .any(|f| f.path == "a.parquet" && f.is_live_data())
    );
}

#[tokio::test]
async fn deletion_vectors_count_as_deleted_rows() {
    let d = tempfile::tempdir().unwrap();
    let schema = schema_string(&[("id", "long"), ("tag", "string")]);
    let (x, y, z) = (data(0, 100), data(100, 100), data(200, 100));
    let (enc, dv_file) = dv_path("d2c639aa-8816-431a-aaf6-d3fe2512ff61");
    let dv = |off: i64, card: i64| {
        json!({"storageType": "u", "pathOrInlineDv": format!("ab{enc}"), "offset": off,
               "sizeInBytes": 40, "cardinality": card})
    };
    let with_dv = |mut a: Json, v: Json| {
        a["add"]["deletionVector"] = v;
        a
    };
    let mut rm = remove("y.parquet", 3_600_000);
    rm["remove"]["deletionVector"] = dv(1, 10);
    write_dir(
        d.path(),
        &[
            GenFile::new(
                &log(0),
                commit(&[
                    protocol(3, 7, &["deletionVectors"]),
                    metadata(&schema, &[], json!({"delta.enableDeletionVectors": "true"})),
                    add("x.parquet", x.len(), 100),
                    add("y.parquet", y.len(), 100),
                    add("z.parquet", z.len(), 100),
                ]),
            ),
            GenFile::new(
                &log(1),
                commit(&[
                    commit_info("DELETE"),
                    remove("x.parquet", 3_600_000),
                    with_dv(add("x.parquet", x.len(), 100), dv(41, 30)),
                    remove("y.parquet", 3_600_000),
                    with_dv(add("y.parquet", y.len(), 100), dv(1, 10)),
                ]),
            ),
            // y's vector replaced: the old one is gone, the new one counts.
            GenFile::new(
                &log(2),
                commit(&[
                    commit_info("DELETE"),
                    rm,
                    with_dv(add("y.parquet", y.len(), 100), dv(81, 25)),
                    remove("z.parquet", 3_600_000),
                    with_dv(
                        add("z.parquet", z.len(), 100),
                        json!({"storageType": "i", "pathOrInlineDv": "wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L",
                               "sizeInBytes": 40, "cardinality": 60}),
                    ),
                ]),
            ),
            GenFile::new("x.parquet", x),
            GenFile::new("y.parquet", y),
            GenFile::new("z.parquet", z),
            GenFile::new(&format!("ab/{dv_file}"), vec![0u8; 128]),
        ],
    );
    let ds = scan(d.path()).await;
    let deleted = |p: &str| {
        let f = file(&ds, p);
        ds.fragments
            .iter()
            .find(|x| Some(x.fragment_id) == f.fragment_id)
            .unwrap()
            .deleted_rows
    };
    assert_eq!(deleted("x.parquet"), 30);
    assert_eq!(deleted("y.parquet"), 25);
    assert_eq!(deleted("z.parquet"), 60, "inline vector");
    assert_eq!(
        ds.files.iter().filter(|f| f.path == "y.parquet").count(),
        1,
        "one row per live file, whatever its vectors"
    );
    let dvf = file(&ds, &format!("ab/{dv_file}"));
    assert_eq!(
        (dvf.kind, dvf.reachability),
        (FileKind::DeletionVector, Reachability::Active)
    );
    assert_eq!(dvf.row_count, Some(55));
    // Two data files share the vector file: charged to each, not twice.
    assert_eq!(dvf.probe, ProbeStatus::Skipped("spread".into()));
    let s = snapshot(ds);
    let r6 = s
        .assessment
        .findings
        .iter()
        .find(|f| f.rule == RuleId::R6)
        .expect("R6 fires on 115 of 300 rows deleted");
    assert_eq!(r6.detail["deleted_rows"], 115);
    let p = project(&s, &SimPlan::default(), None).unwrap();
    let spark = emit(
        Dialect::Spark,
        &s,
        &SimPlan::default(),
        &p,
        &ScriptOptions::default(),
    )
    .unwrap();
    assert!(spark.contains("APPLY (PURGE);"), "{spark}");
}

/// A data file with physical (column-mapped) names and field ids.
fn mapped_data(from: i64, n: i64) -> Vec<u8> {
    let f = |name: &str, id: &str, t: DataType| {
        Field::new(name, t, false).with_metadata(
            [("PARQUET:field_id".to_string(), id.to_string())]
                .into_iter()
                .collect::<std::collections::HashMap<_, _>>(),
        )
    };
    let schema = Arc::new(Schema::new(vec![
        f("col-5a1f", "1", DataType::Int64),
        f("col-9c2e", "2", DataType::Utf8),
        f("col-dead", "9", DataType::Int64),
    ]));
    let ids = ids(from, n);
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(StringArray::from(
                ids.iter().map(|i| format!("user-{i}")).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(vec![7i64; n as usize])),
        ],
    )
    .unwrap();
    write_batch(&batch)
}

fn mapped_schema() -> String {
    let f = |name: &str, t: &str, id: i64, phys: &str| {
        json!({"name": name, "type": t, "nullable": true, "metadata": {
            "delta.columnMapping.id": id, "delta.columnMapping.physicalName": phys}})
    };
    json!({"type": "struct", "fields": [
        f("event_id", "long", 1, "col-5a1f"),
        f("user_name", "string", 2, "col-9c2e"),
        f("region", "string", 3, "col-77aa"),
    ]})
    .to_string()
}

#[tokio::test]
async fn column_mapping_reports_logical_names() {
    let d = tempfile::tempdir().unwrap();
    let (a, b) = (mapped_data(0, 100), mapped_data(100, 100));
    let mut add_a = add("col-77aa=eu/a.parquet", a.len(), 100);
    add_a["add"]["partitionValues"] = json!({"col-77aa": "eu"});
    let mut add_b = add("col-77aa=us/b.parquet", b.len(), 100);
    add_b["add"]["partitionValues"] = json!({"col-77aa": "us"});
    write_dir(
        d.path(),
        &[
            GenFile::new(
                &log(0),
                commit(&[
                    protocol(2, 5, &[]),
                    metadata(
                        &mapped_schema(),
                        &["region"],
                        json!({"delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "9"}),
                    ),
                    add_a,
                    add_b,
                ]),
            ),
            GenFile::new("col-77aa=eu/a.parquet", a),
            GenFile::new("col-77aa=us/b.parquet", b),
        ],
    );
    let ds = scan(d.path()).await;
    let names: Vec<&str> = ds.fields.iter().map(|f| f.path.as_str()).collect();
    assert!(
        names.contains(&"event_id") && names.contains(&"user_name"),
        "{names:?}"
    );
    assert!(
        !names.iter().any(|n| *n == "col-5a1f" || *n == "col-9c2e"),
        "{names:?}"
    );
    let event = ds.field_by_name("event_id").unwrap();
    assert_eq!(event.field_id, 1);
    assert!(
        ds.chunks
            .iter()
            .any(|c| c.field_id == 1 && c.min_sort_key.is_some())
    );
    // The dropped column (id 9, not in the schema) is dead bytes.
    let dead = ds.fields.iter().find(|f| f.field_id == 9).unwrap();
    assert!(dead.is_tombstoned);
    assert!(ds.files.iter().any(|f| f.tombstoned_bytes > 0));
    // Partition values by logical name.
    let parts: Vec<_> = ds
        .fragments
        .iter()
        .filter_map(|f| f.partition.clone())
        .collect();
    assert!(
        parts.contains(&r#"{"region":"eu"}"#.to_string()),
        "{parts:?}"
    );
    // Scripts name logical columns.
    let s = snapshot(ds);
    let plan = SimPlan {
        order_by: vec!["event_id".into()],
        ..SimPlan::default()
    };
    let p = project(&s, &plan, None).unwrap();
    let spark = emit(Dialect::Spark, &s, &plan, &p, &ScriptOptions::default()).unwrap();
    assert!(spark.contains("ZORDER BY (`event_id`)"), "{spark}");
}

#[tokio::test]
async fn multi_part_checkpoint_replays_with_later_commits() {
    let d = tempfile::tempdir().unwrap();
    let schema = schema_string(&[("id", "long"), ("tag", "string")]);
    let (a, b, c) = (data(0, 100), data(100, 100), data(200, 100));
    let part1 = checkpoint(&[
        protocol(1, 2, &[]),
        metadata(&schema, &[], json!({})),
        add("a.parquet", a.len(), 100),
    ]);
    let part2 = checkpoint(&[
        add("b.parquet", b.len(), 100),
        remove("gone.parquet", 3_600_000),
    ]);
    write_dir(
        d.path(),
        &[
            // Commits the checkpoint covers are never parsed.
            GenFile::new(&log(0), b"not json".to_vec()),
            GenFile::new(&log(1), b"not json".to_vec()),
            GenFile::new(
                "_delta_log/00000000000000000001.checkpoint.0000000001.0000000002.parquet",
                part1,
            ),
            GenFile::new(
                "_delta_log/00000000000000000001.checkpoint.0000000002.0000000002.parquet",
                part2,
            ),
            // An incomplete newer checkpoint (one of three parts) is ignored.
            GenFile::new(
                "_delta_log/00000000000000000002.checkpoint.0000000001.0000000003.parquet",
                b"partial".to_vec(),
            ),
            GenFile::new(
                "_delta_log/_last_checkpoint",
                json!({"version": 1, "size": 4, "parts": 2})
                    .to_string()
                    .into_bytes(),
            ),
            GenFile::new(
                &log(2),
                commit(&[commit_info("WRITE"), add("c.parquet", c.len(), 100)]),
            ),
            GenFile::new("a.parquet", a),
            GenFile::new("b.parquet", b),
            GenFile::new("c.parquet", c),
            GenFile::new("gone.parquet", data(0, 5)),
        ],
    );
    let ds = scan(d.path()).await;
    assert_eq!(ds.meta.current_snapshot_id, Some(2));
    assert_eq!(
        ds.meta.metadata_resolution.as_deref(),
        Some("checkpoint 1 (multi-part) + 1 commit(s)")
    );
    for p in ["a.parquet", "b.parquet", "c.parquet"] {
        assert!(file(&ds, p).is_live_data(), "{p}");
    }
    assert_eq!(
        file(&ds, "gone.parquet").reachability,
        Reachability::HistoricalOnly
    );
    assert!(!has_warning(&ds, "W_DELTA_CHECKPOINT_FALLBACK"));
}

#[tokio::test]
async fn v2_checkpoint_reads_its_sidecars() {
    let d = tempfile::tempdir().unwrap();
    let schema = schema_string(&[("id", "long"), ("tag", "string")]);
    let (a, b) = (data(0, 100), data(100, 100));
    let sidecar = checkpoint(&[
        add("a.parquet", a.len(), 100),
        add("b.parquet", b.len(), 100),
    ]);
    let sc_name = "016ae953-37a9-438e-8683-9a9a4a79a395.parquet";
    let top = commit(&[
        json!({"checkpointMetadata": {"version": 3}}),
        protocol(3, 7, &["v2Checkpoint", "columnMapping", "timestampNtz"]),
        metadata(&schema, &[], json!({"delta.checkpointPolicy": "v2"})),
        json!({"sidecar": {"path": sc_name, "sizeInBytes": sidecar.len(), "modificationTime": 0}}),
    ]);
    write_dir(
        d.path(),
        &[
            GenFile::new(&log(3), b"not json".to_vec()),
            GenFile::new(
                "_delta_log/00000000000000000003.checkpoint.80a083e8-7026-4e79-81be-64bd76c43a11.json",
                top,
            ),
            GenFile::new(&format!("_delta_log/_sidecars/{sc_name}"), sidecar),
            GenFile::new(
                "_delta_log/_sidecars/00000000-1111-2222-3333-444444444444.parquet",
                b"old".to_vec(),
            )
            .aged(40 * DAY),
            // _last_checkpoint points at a checkpoint that no longer exists.
            GenFile::new(
                "_delta_log/_last_checkpoint",
                json!({"version": 9, "size": 3}).to_string().into_bytes(),
            ),
            GenFile::new("a.parquet", a),
            GenFile::new("b.parquet", b),
        ],
    );
    let ds = scan(d.path()).await;
    assert_eq!(ds.meta.current_snapshot_id, Some(3));
    assert_eq!(
        ds.meta.metadata_resolution.as_deref(),
        Some("checkpoint 3 (v2) + 0 commit(s)")
    );
    assert!(file(&ds, "a.parquet").is_live_data());
    assert!(file(&ds, "b.parquet").is_live_data());
    let sc = file(&ds, &format!("_delta_log/_sidecars/{sc_name}"));
    assert_eq!(sc.reachability, Reachability::Active);
    let old = file(
        &ds,
        "_delta_log/_sidecars/00000000-1111-2222-3333-444444444444.parquet",
    );
    assert_eq!(
        old.reachability,
        Reachability::HistoricalOnly,
        "never an orphan"
    );
    assert!(has_warning(&ds, "W_DELTA_CHECKPOINT_FALLBACK"));
}

async fn scan_err(dir: &Path) -> corecut_core::CoreError {
    scan_with(
        &Location::Local(dir.to_path_buf()),
        Arc::new(LocalReader),
        &ScanOptions::default(),
        &ProbeCx::unlimited(),
    )
    .await
    .expect_err("refused")
}

#[tokio::test]
async fn unknown_reader_features_are_refused() {
    let schema = schema_string(&[("id", "long")]);
    for (proto, needle) in [
        (
            protocol(3, 7, &["deletionVectors", "catalogManaged"]),
            "catalogManaged",
        ),
        (
            json!({"protocol": {"minReaderVersion": 4, "minWriterVersion": 7}}),
            "version 4",
        ),
    ] {
        let d = tempfile::tempdir().unwrap();
        write_dir(
            d.path(),
            &[
                GenFile::new(
                    &log(0),
                    commit(&[protocol(1, 2, &[]), metadata(&schema, &[], json!({}))]),
                ),
                // The upgrade comes later in the log: the latest protocol counts.
                GenFile::new(&log(1), commit(&[proto])),
            ],
        );
        let e = scan_err(d.path()).await;
        assert_eq!(e.code(), "E_UNSUPPORTED");
        assert!(e.to_string().contains(needle), "{e}");
    }
}

#[tokio::test]
async fn a_gap_in_the_log_is_corrupt() {
    let d = tempfile::tempdir().unwrap();
    let schema = schema_string(&[("id", "long")]);
    write_dir(
        d.path(),
        &[
            GenFile::new(
                &log(0),
                commit(&[protocol(1, 2, &[]), metadata(&schema, &[], json!({}))]),
            ),
            GenFile::new(&log(2), commit(&[commit_info("WRITE")])),
        ],
    );
    assert_eq!(scan_err(d.path()).await.code(), "E_CORRUPT_METADATA");
}

#[tokio::test]
async fn clustering_columns_are_query_keys_and_shape_scripts() {
    let d = tempfile::tempdir().unwrap();
    let schema = schema_string(&[("id", "long"), ("tag", "string")]);
    let files: Vec<(String, Vec<u8>)> = (0..4)
        .map(|i| (format!("part-{i}.parquet"), data(i * 100, 100)))
        .collect();
    let mut actions = vec![
        protocol(3, 7, &["domainMetadata", "clustering"]),
        metadata(
            &schema,
            &[],
            json!({"delta.deletedFileRetentionDuration": "interval 2 weeks"}),
        ),
        json!({"domainMetadata": {"domain": "delta.clustering",
            "configuration": json!({"clusteringColumns": [["id"]]}).to_string(), "removed": false}}),
    ];
    actions.extend(files.iter().map(|(p, b)| add(p, b.len(), 100)));
    let mut gfiles = vec![GenFile::new(&log(0), commit(&actions))];
    gfiles.extend(files.into_iter().map(|(p, b)| GenFile::new(&p, b)));
    write_dir(d.path(), &gfiles);
    let ds = scan(d.path()).await;
    let id = ds.field_by_name("id").unwrap().field_id;
    assert!(
        ds.meta
            .table_keys
            .iter()
            .any(|k| k.field_id == id && k.source == KeySource::Clustering)
    );
    assert_eq!(ds.meta.orphan_grace_hours, 336, "two weeks of retention");
    let s = snapshot(ds);
    assert_eq!(s.assessment.keys.keys[0].path, "id");
    assert_eq!(s.assessment.keys.keys[0].source, KeySource::Clustering);

    // Same clustering: OPTIMIZE FULL alone (every file, as projected).
    let plan = SimPlan {
        order_by: vec!["id".into()],
        ..SimPlan::default()
    };
    let p = project(&s, &plan, None).unwrap();
    let spark = emit(Dialect::Spark, &s, &plan, &p, &ScriptOptions::default()).unwrap();
    let loc = s.dataset.meta.location.clone();
    assert!(
        spark.contains(&format!("OPTIMIZE delta.`{loc}` FULL;")),
        "{spark}"
    );
    assert!(!spark.contains("ZORDER"), "{spark}");
    assert!(!spark.contains("CLUSTER BY"), "{spark}");
    assert!(spark.contains("VACUUM delta.`"), "{spark}");
    assert!(spark.contains("RETAIN 336 HOURS;"), "{spark}");
    // Part of a multi-column clustering is a new clustering too.
    {
        let mut ds = s.dataset.clone();
        let mut tag = ds.meta.table_keys[0].clone();
        tag.field_id = ds.field_by_name("tag").unwrap().field_id;
        ds.meta.table_keys.push(tag);
        let s2 = snapshot(ds);
        let plan = SimPlan {
            order_by: vec!["id".into()],
            ..SimPlan::default()
        };
        let p = project(&s2, &plan, None).unwrap();
        let spark = emit(Dialect::Spark, &s2, &plan, &p, &ScriptOptions::default()).unwrap();
        assert!(
            spark.contains("-- Note: replaces existing clustering (id, tag); dropped: tag."),
            "{spark}"
        );
        assert!(spark.contains("CLUSTER BY (`id`);"), "{spark}");
    }
    // Another key: re-cluster.
    let plan = SimPlan {
        order_by: vec!["tag".into()],
        ..SimPlan::default()
    };
    let p = project(&s, &plan, None).unwrap();
    let opts = ScriptOptions {
        table: Some("main.sales.orders".into()),
        ..ScriptOptions::default()
    };
    let spark = emit(Dialect::Spark, &s, &plan, &p, &opts).unwrap();
    assert!(
        spark.contains("ALTER TABLE `main`.`sales`.`orders` CLUSTER BY (`tag`);"),
        "{spark}"
    );
    assert!(
        spark.contains("OPTIMIZE `main`.`sales`.`orders` FULL;"),
        "{spark}"
    );
    let duck = emit(Dialect::Duckdb, &s, &plan, &p, &ScriptOptions::default()).unwrap();
    assert!(
        duck.contains(&format!("FROM delta_scan('{loc}')")),
        "{duck}"
    );
    assert!(!duck.contains("COPY"), "{duck}");
    assert!(emit(Dialect::Iceberg, &s, &plan, &p, &opts).is_err());
}

#[tokio::test]
async fn partitioned_tables_optimize_by_partition_with_zorder() {
    let d = tempfile::tempdir().unwrap();
    let schema = schema_string(&[("id", "long"), ("tag", "string"), ("day", "date")]);
    let mut actions = vec![protocol(1, 2, &[]), metadata(&schema, &["day"], json!({}))];
    let mut gfiles = Vec::new();
    for (i, day) in ["2026-01-01", "2026-01-02"].iter().enumerate() {
        let b = data(i as i64 * 100, 100);
        let p = format!("day={day}/part-{i}.parquet");
        let mut a = add(&p, b.len(), 100);
        a["add"]["partitionValues"] = json!({"day": day});
        actions.push(a);
        gfiles.push(GenFile::new(&p, b));
    }
    gfiles.push(GenFile::new(&log(0), commit(&actions)));
    write_dir(d.path(), &gfiles);
    let ds = scan(d.path()).await;
    let s = snapshot(ds);
    let plan = SimPlan {
        order_by: vec!["id".into(), "tag".into()],
        curve: corecut_core::sim::Curve::ZOrder,
        ..SimPlan::default()
    };
    let p = project(&s, &plan, None).unwrap();
    let opts = ScriptOptions {
        partitions: vec![r#"{"day":"2026-01-02"}"#.into()],
        ..ScriptOptions::default()
    };
    let spark = emit(Dialect::Spark, &s, &plan, &p, &opts).unwrap();
    assert!(
        spark.contains("WHERE (`day` = DATE '2026-01-02') ZORDER BY (`id`, `tag`);"),
        "{spark}"
    );
}

#[tokio::test]
async fn empty_string_partition_value_is_null() {
    let d = tempfile::tempdir().unwrap();
    let schema = schema_string(&[("id", "long"), ("tag", "string"), ("region", "string")]);
    let b = data(0, 50);
    let mut a = add(
        "region=__HIVE_DEFAULT_PARTITION__/part-0.parquet",
        b.len(),
        50,
    );
    a["add"]["partitionValues"] = json!({"region": ""});
    write_dir(
        d.path(),
        &[
            GenFile::new(
                &log(0),
                commit(&[
                    protocol(1, 2, &[]),
                    metadata(&schema, &["region"], json!({})),
                    a,
                ]),
            ),
            GenFile::new("region=__HIVE_DEFAULT_PARTITION__/part-0.parquet", b),
        ],
    );
    let ds = scan(d.path()).await;
    assert_eq!(
        ds.fragments[0].partition.as_deref(),
        Some(r#"{"region":null}"#)
    );
}

#[tokio::test]
async fn skipping_orphans_lists_the_log_only() {
    let d = tempfile::tempdir().unwrap();
    basic_table(d.path());
    let opts = ScanOptions {
        skip_orphans: true,
        ..ScanOptions::default()
    };
    let ds = scan_local(d.path(), &opts).await.0.dataset;
    assert_eq!(ds.meta.format, Format::Delta);
    assert!(file(&ds, "b.parquet").is_live_data());
    assert!(!ds.files.iter().any(|f| f.path == "stray.parquet"));
    assert!(matches!(
        ds.meta.orphan_analysis,
        OrphanAnalysis::Disabled(_)
    ));
}
