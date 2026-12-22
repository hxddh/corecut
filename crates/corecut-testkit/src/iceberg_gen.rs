//! Iceberg tables: metadata JSON, Avro manifest lists and manifests, and real
//! Parquet data files.

use apache_avro::types::Value;
use apache_avro::{Codec, DeflateSettings, Schema, Writer};
use serde_json::json;

use crate::{GenFile, parquet_gen};

const MANIFEST_LIST_SCHEMA: &str = r#"{"type":"record","name":"manifest_file","fields":[
 {"name":"manifest_path","type":"string"},
 {"name":"manifest_length","type":"long"},
 {"name":"partition_spec_id","type":"int"},
 {"name":"content","type":"int"},
 {"name":"sequence_number","type":"long"},
 {"name":"min_sequence_number","type":"long"},
 {"name":"added_snapshot_id","type":"long"},
 {"name":"added_files_count","type":"int"},
 {"name":"existing_files_count","type":"int"},
 {"name":"deleted_files_count","type":"int"},
 {"name":"added_rows_count","type":"long"},
 {"name":"existing_rows_count","type":"long"},
 {"name":"deleted_rows_count","type":"long"}]}"#;

const MANIFEST_SCHEMA: &str = r#"{"type":"record","name":"manifest_entry","fields":[
 {"name":"status","type":"int"},
 {"name":"snapshot_id","type":["null","long"],"default":null},
 {"name":"sequence_number","type":["null","long"],"default":null},
 {"name":"file_sequence_number","type":["null","long"],"default":null},
 {"name":"data_file","type":{"type":"record","name":"r2","fields":[
   {"name":"content","type":"int"},
   {"name":"file_path","type":"string"},
   {"name":"file_format","type":"string"},
   {"name":"partition","type":{"type":"record","name":"r102","fields":[]}},
   {"name":"record_count","type":"long"},
   {"name":"file_size_in_bytes","type":"long"},
   {"name":"referenced_data_file","type":["null","string"],"default":null},
   {"name":"content_offset","type":["null","long"],"default":null},
   {"name":"content_size_in_bytes","type":["null","long"],"default":null},
   {"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int"},{"name":"value","type":"long"}]}}],"default":null},
   {"name":"null_value_counts","type":["null",{"type":"array","items":"k117_v118"}],"default":null},
   {"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int"},{"name":"value","type":"bytes"}]}}],"default":null},
   {"name":"upper_bounds","type":["null",{"type":"array","items":"k126_v127"}],"default":null}]}}]}"#;

fn write_avro(schema: &str, rows: Vec<Value>) -> Vec<u8> {
    let schema = Schema::parse_str(schema).expect("schema");
    let mut w = Writer::with_codec(
        &schema,
        Vec::new(),
        Codec::Deflate(DeflateSettings::default()),
    )
    .expect("writer");
    for r in rows {
        w.append_value(r).expect("append");
    }
    w.into_inner().expect("finish")
}

fn opt_long(v: Option<i64>) -> Value {
    match v {
        Some(x) => Value::Union(1, Box::new(Value::Long(x))),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn opt_str(v: Option<&str>) -> Value {
    match v {
        Some(x) => Value::Union(1, Box::new(Value::String(x.into()))),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

/// One manifest list row.
fn list_row(path: &str, len: usize, content: i32, seq: i64, snap: i64) -> Value {
    list_row_n(path, len, content, seq, snap, 0)
}

/// One manifest list row listing `files` live files.
fn list_row_n(path: &str, len: usize, content: i32, seq: i64, snap: i64, files: i32) -> Value {
    Value::Record(vec![
        ("manifest_path".into(), Value::String(path.into())),
        ("manifest_length".into(), Value::Long(len as i64)),
        ("partition_spec_id".into(), Value::Int(0)),
        ("content".into(), Value::Int(content)),
        ("sequence_number".into(), Value::Long(seq)),
        ("min_sequence_number".into(), Value::Long(seq)),
        ("added_snapshot_id".into(), Value::Long(snap)),
        ("added_files_count".into(), Value::Int(files)),
        ("existing_files_count".into(), Value::Int(0)),
        ("deleted_files_count".into(), Value::Int(0)),
        ("added_rows_count".into(), Value::Long(0)),
        ("existing_rows_count".into(), Value::Long(0)),
        ("deleted_rows_count".into(), Value::Long(0)),
    ])
}

/// A manifest entry.
#[derive(Debug, Clone, Default)]
pub struct Entry {
    pub status: i32,
    pub snapshot: i64,
    pub content: i32,
    pub path: String,
    pub format: &'static str,
    pub records: i64,
    pub size: i64,
    pub referenced: Option<String>,
    pub offset: Option<i64>,
    /// Lower and upper bounds by field id.
    pub bounds: Vec<(i32, Vec<u8>, Vec<u8>)>,
    /// Compressed bytes by field id.
    pub sizes: Vec<(i32, i64)>,
}

fn long_map(items: &[(i32, i64)]) -> Value {
    if items.is_empty() {
        return Value::Union(0, Box::new(Value::Null));
    }
    Value::Union(
        1,
        Box::new(Value::Array(
            items
                .iter()
                .map(|(k, v)| {
                    Value::Record(vec![
                        ("key".into(), Value::Int(*k)),
                        ("value".into(), Value::Long(*v)),
                    ])
                })
                .collect(),
        )),
    )
}

fn bounds_map(e: &Entry, upper: bool) -> Value {
    if e.bounds.is_empty() {
        return Value::Union(0, Box::new(Value::Null));
    }
    let items = e
        .bounds
        .iter()
        .map(|(k, lo, hi)| {
            Value::Record(vec![
                ("key".into(), Value::Int(*k)),
                (
                    "value".into(),
                    Value::Bytes(if upper { hi.clone() } else { lo.clone() }),
                ),
            ])
        })
        .collect();
    Value::Union(1, Box::new(Value::Array(items)))
}

fn entry_row(e: &Entry) -> Value {
    Value::Record(vec![
        ("status".into(), Value::Int(e.status)),
        ("snapshot_id".into(), opt_long(Some(e.snapshot))),
        ("sequence_number".into(), opt_long(None)),
        ("file_sequence_number".into(), opt_long(None)),
        (
            "data_file".into(),
            Value::Record(vec![
                ("content".into(), Value::Int(e.content)),
                ("file_path".into(), Value::String(e.path.clone())),
                ("file_format".into(), Value::String(e.format.into())),
                ("partition".into(), Value::Record(vec![])),
                ("record_count".into(), Value::Long(e.records)),
                ("file_size_in_bytes".into(), Value::Long(e.size)),
                (
                    "referenced_data_file".into(),
                    opt_str(e.referenced.as_deref()),
                ),
                ("content_offset".into(), opt_long(e.offset)),
                (
                    "content_size_in_bytes".into(),
                    opt_long(e.offset.map(|_| 40)),
                ),
                ("column_sizes".into(), long_map(&e.sizes)),
                (
                    "null_value_counts".into(),
                    long_map(&e.sizes.iter().map(|(k, _)| (*k, 0)).collect::<Vec<_>>()),
                ),
                ("lower_bounds".into(), bounds_map(e, false)),
                ("upper_bounds".into(), bounds_map(e, true)),
            ]),
        ),
    ])
}

pub fn manifest(entries: &[Entry]) -> Vec<u8> {
    write_avro(MANIFEST_SCHEMA, entries.iter().map(entry_row).collect())
}

/// Classification the reference table must produce.
#[derive(Debug, Clone, Default)]
pub struct TableTruth {
    pub active_data: Vec<String>,
    pub historical_data: Vec<String>,
    pub position_deletes: Vec<String>,
    pub deletion_vectors: Vec<String>,
    pub orphans: Vec<String>,
    pub recent: Vec<String>,
    pub active_meta: Vec<String>,
    pub historical_meta: Vec<String>,
    pub current_snapshot: i64,
    pub snapshots: usize,
    /// Deleted rows attributed to the data file of each fragment.
    pub deleted_rows: Vec<(String, u64)>,
}

fn schema_json() -> serde_json::Value {
    json!([{"type":"struct","schema-id":0,"fields":[
        {"id":1,"name":"id","required":true,"type":"long"},
        {"id":2,"name":"tag","required":true,"type":"string"}]}])
}

fn snapshot(id: i64, parent: Option<i64>, list: &str, op: &str) -> serde_json::Value {
    let mut s = json!({"snapshot-id": id, "sequence-number": id, "timestamp-ms": 1_700_000_000_000i64 + id,
        "summary": {"operation": op}, "manifest-list": list, "schema-id": 0});
    if let Some(p) = parent {
        s["parent-snapshot-id"] = json!(p);
    }
    s
}

fn metadata(
    base: &str,
    version: i64,
    snaps: Vec<serde_json::Value>,
    current: i64,
    log: Vec<&str>,
) -> Vec<u8> {
    let md = json!({
        "format-version": version, "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1", "location": base,
        "last-sequence-number": current, "last-updated-ms": 1_700_000_000_000i64 + current, "last-column-id": 2,
        "current-schema-id": 0, "schemas": schema_json(),
        "default-spec-id": 0, "partition-specs": [{"spec-id":0,"fields":[]}], "last-partition-id": 999,
        "default-sort-order-id": 0, "sort-orders": [{"order-id":0,"fields":[]}],
        "properties": {}, "current-snapshot-id": current,
        "refs": {"main": {"snapshot-id": current, "type": "branch"}},
        "snapshots": snaps,
        "metadata-log": log.iter().map(|m| json!({"timestamp-ms": 1, "metadata-file": m})).collect::<Vec<_>>(),
    });
    serde_json::to_vec_pretty(&md).expect("json")
}

/// The v2 reference table (spec §10.1): two snapshots, a data file removed in
/// the second (historical-only), a position delete file, an old orphan and a
/// freshly written unreferenced file. `base` is the table location URI.
pub fn reference_table_v2(base: &str) -> (Vec<GenFile>, TableTruth) {
    let p = |rel: &str| format!("{base}/{rel}");
    let a = parquet_gen::int_file(&(0..100).collect::<Vec<_>>(), 4, 100);
    let bfile = parquet_gen::int_file(&(50..150).collect::<Vec<_>>(), 4, 100);
    let c = parquet_gen::int_file(&(100..200).collect::<Vec<_>>(), 4, 100);
    let del = parquet_gen::int_file(&[3, 5, 7], 1, 10);
    let e =
        |status, snap, content, rel: &str, bytes: &Vec<u8>, records, referenced: Option<String>| {
            Entry {
                status,
                snapshot: snap,
                content,
                path: p(rel),
                format: "PARQUET",
                records,
                size: bytes.len() as i64,
                referenced,
                offset: None,
                bounds: Vec::new(),
                sizes: Vec::new(),
            }
        };
    let m1 = manifest(&[
        e(1, 1, 0, "data/a.parquet", &a, 100, None),
        e(1, 1, 0, "data/b.parquet", &bfile, 100, None),
    ]);
    let m2 = manifest(&[
        e(0, 1, 0, "data/a.parquet", &a, 100, None),
        e(2, 2, 0, "data/b.parquet", &bfile, 100, None),
        e(1, 2, 0, "data/c.parquet", &c, 100, None),
    ]);
    let m3 = manifest(&[e(
        1,
        2,
        1,
        "data/del-1.parquet",
        &del,
        3,
        Some(p("data/a.parquet")),
    )]);
    let l1 = write_avro(
        MANIFEST_LIST_SCHEMA,
        vec![list_row(&p("metadata/m1.avro"), m1.len(), 0, 1, 1)],
    );
    let l2 = write_avro(
        MANIFEST_LIST_SCHEMA,
        vec![
            list_row(&p("metadata/m2.avro"), m2.len(), 0, 2, 2),
            list_row(&p("metadata/m3.avro"), m3.len(), 1, 2, 2),
        ],
    );
    let s1 = snapshot(1, None, &p("metadata/snap-1.avro"), "append");
    let s2 = snapshot(2, Some(1), &p("metadata/snap-2.avro"), "overwrite");
    let v1 = metadata(base, 2, vec![s1.clone()], 1, vec![]);
    let v1_path = p("metadata/v1.metadata.json");
    let v2 = metadata(base, 2, vec![s1, s2], 2, vec![&v1_path]);
    let old = 200 * 3600;
    let files = vec![
        GenFile::new("data/a.parquet", a).aged(old),
        GenFile::new("data/b.parquet", bfile).aged(old),
        GenFile::new("data/c.parquet", c).aged(old),
        GenFile::new("data/del-1.parquet", del).aged(old),
        GenFile::new("metadata/m1.avro", m1).aged(old),
        GenFile::new("metadata/m2.avro", m2).aged(old),
        GenFile::new("metadata/m3.avro", m3).aged(old),
        GenFile::new("metadata/snap-1.avro", l1).aged(old),
        GenFile::new("metadata/snap-2.avro", l2).aged(old),
        GenFile::new("metadata/v1.metadata.json", v1).aged(old),
        GenFile::new("metadata/v2.metadata.json", v2).aged(old),
        GenFile::new("metadata/version-hint.text", b"2".to_vec()).aged(old),
        GenFile::new("data/orphan-old.parquet", vec![1u8; 1234]).aged(100 * 3600),
        GenFile::new("data/tmp-new.parquet", vec![1u8; 321]).aged(600),
    ];
    let truth = TableTruth {
        active_data: vec!["data/a.parquet".into(), "data/c.parquet".into()],
        historical_data: vec!["data/b.parquet".into()],
        position_deletes: vec!["data/del-1.parquet".into()],
        deletion_vectors: vec![],
        orphans: vec!["data/orphan-old.parquet".into()],
        recent: vec!["data/tmp-new.parquet".into()],
        active_meta: vec![
            "metadata/m2.avro".into(),
            "metadata/m3.avro".into(),
            "metadata/snap-2.avro".into(),
            "metadata/v2.metadata.json".into(),
            "metadata/version-hint.text".into(),
        ],
        historical_meta: vec![
            "metadata/m1.avro".into(),
            "metadata/snap-1.avro".into(),
            "metadata/v1.metadata.json".into(),
        ],
        current_snapshot: 2,
        snapshots: 2,
        deleted_rows: vec![("data/a.parquet".into(), 3), ("data/c.parquet".into(), 0)],
    };
    (files, truth)
}

/// A format-version 3 table whose deletes are a Puffin deletion vector.
/// Metadata uses `NNNNN-uuid` names and no version hint (catalog style).
pub fn dv_table_v3(base: &str) -> (Vec<GenFile>, TableTruth) {
    let p = |rel: &str| format!("{base}/{rel}");
    let d = parquet_gen::int_file(&(0..50).collect::<Vec<_>>(), 2, 50);
    let puffin = vec![0x50u8; 128];
    let m_data = manifest(&[Entry {
        status: 1,
        snapshot: 7,
        content: 0,
        path: p("data/d.parquet"),
        format: "PARQUET",
        records: 50,
        size: d.len() as i64,
        referenced: None,
        offset: None,
        bounds: Vec::new(),
        sizes: Vec::new(),
    }]);
    let m_del = manifest(&[Entry {
        status: 1,
        snapshot: 7,
        content: 1,
        path: p("data/dv.puffin"),
        format: "PUFFIN",
        records: 7,
        size: puffin.len() as i64,
        referenced: Some(p("data/d.parquet")),
        offset: Some(4),
        bounds: Vec::new(),
        sizes: Vec::new(),
    }]);
    let list = write_avro(
        MANIFEST_LIST_SCHEMA,
        vec![
            list_row(&p("metadata/md.avro"), m_data.len(), 0, 1, 7),
            list_row(&p("metadata/mdel.avro"), m_del.len(), 1, 1, 7),
        ],
    );
    let s = snapshot(7, None, &p("metadata/snap-7.avro"), "overwrite");
    let older = metadata(base, 3, vec![], -1, vec![]);
    let current = metadata(base, 3, vec![s], 7, vec![]);
    let old = 200 * 3600;
    let files = vec![
        GenFile::new("data/d.parquet", d).aged(old),
        GenFile::new("data/dv.puffin", puffin).aged(old),
        GenFile::new("metadata/md.avro", m_data).aged(old),
        GenFile::new("metadata/mdel.avro", m_del).aged(old),
        GenFile::new("metadata/snap-7.avro", list).aged(old),
        GenFile::new("metadata/00000-1b2c.metadata.json", older).aged(old),
        GenFile::new("metadata/00001-9f8e.metadata.json", current).aged(old),
    ];
    let truth = TableTruth {
        active_data: vec!["data/d.parquet".into()],
        deletion_vectors: vec!["data/dv.puffin".into()],
        current_snapshot: 7,
        snapshots: 1,
        deleted_rows: vec![("data/d.parquet".into(), 7)],
        ..TableTruth::default()
    };
    (files, truth)
}

/// A v3 merge-on-read table with the cases a naive reader gets wrong:
/// - one Puffin file holding deletion vectors for two live data files and
///   for one that was since rewritten (the last applies to nothing);
/// - a v2-style position delete file whose `file_path` bounds name only the
///   rewritten file (dangling);
/// - an equality delete file of 1000 keys;
/// - data files that still store a column (field 3) dropped from the schema.
pub fn mor_table_v3(base: &str) -> (Vec<GenFile>, TableTruth) {
    let p = |rel: &str| format!("{base}/{rel}");
    let d1 = parquet_gen::int_file_with_dropped(&(0..100).collect::<Vec<_>>());
    let d2 = parquet_gen::int_file_with_dropped(&(100..200).collect::<Vec<_>>());
    let gone = parquet_gen::int_file_with_dropped(&(0..200).collect::<Vec<_>>());
    let puffin = vec![0x50u8; 256];
    let pd = parquet_gen::int_file(&[1, 2, 3, 4], 1, 10);
    let eq = parquet_gen::int_file(&(0..1000).collect::<Vec<_>>(), 1, 1000);
    let data = |status, snap, rel: &str, bytes: &Vec<u8>| Entry {
        status,
        snapshot: snap,
        content: 0,
        path: p(rel),
        format: "PARQUET",
        records: 100,
        size: bytes.len() as i64,
        ..Entry::default()
    };
    let dv = |target: &str, records, offset| Entry {
        status: 1,
        snapshot: 2,
        content: 1,
        path: p("data/dvs.puffin"),
        format: "PUFFIN",
        records,
        size: puffin.len() as i64,
        referenced: Some(p(target)),
        offset: Some(offset),
        ..Entry::default()
    };
    let m1 = manifest(&[data(1, 1, "data/gone.parquet", &gone)]);
    let m2 = manifest(&[
        data(2, 2, "data/gone.parquet", &gone),
        data(1, 2, "data/d1.parquet", &d1),
        data(1, 2, "data/d2.parquet", &d2),
    ]);
    let gone_path = p("data/gone.parquet").into_bytes();
    let m3 = manifest(&[
        dv("data/d1.parquet", 5, 4),
        dv("data/d2.parquet", 6, 60),
        dv("data/gone.parquet", 9, 120),
        Entry {
            status: 1,
            snapshot: 2,
            content: 1,
            path: p("data/pd.parquet"),
            format: "PARQUET",
            records: 4,
            size: pd.len() as i64,
            bounds: vec![(2_147_483_546, gone_path.clone(), gone_path)],
            ..Entry::default()
        },
        Entry {
            status: 1,
            snapshot: 2,
            content: 2,
            path: p("data/eq.parquet"),
            format: "PARQUET",
            records: 1000,
            size: eq.len() as i64,
            ..Entry::default()
        },
    ]);
    let l1 = write_avro(
        MANIFEST_LIST_SCHEMA,
        vec![list_row(&p("metadata/m1.avro"), m1.len(), 0, 1, 1)],
    );
    let l2 = write_avro(
        MANIFEST_LIST_SCHEMA,
        vec![
            list_row(&p("metadata/m2.avro"), m2.len(), 0, 2, 2),
            list_row(&p("metadata/m3.avro"), m3.len(), 1, 2, 2),
        ],
    );
    let s1 = snapshot(1, None, &p("metadata/snap-1.avro"), "append");
    let s2 = snapshot(2, Some(1), &p("metadata/snap-2.avro"), "overwrite");
    let v1 = metadata(base, 3, vec![s1.clone()], 1, vec![]);
    let v1_path = p("metadata/v1.metadata.json");
    let v2 = metadata(base, 3, vec![s1, s2], 2, vec![&v1_path]);
    let old = 200 * 3600;
    let files = vec![
        GenFile::new("data/d1.parquet", d1).aged(old),
        GenFile::new("data/d2.parquet", d2).aged(old),
        GenFile::new("data/gone.parquet", gone).aged(old),
        GenFile::new("data/dvs.puffin", puffin).aged(old),
        GenFile::new("data/pd.parquet", pd).aged(old),
        GenFile::new("data/eq.parquet", eq).aged(old),
        GenFile::new("metadata/m1.avro", m1).aged(old),
        GenFile::new("metadata/m2.avro", m2).aged(old),
        GenFile::new("metadata/m3.avro", m3).aged(old),
        GenFile::new("metadata/snap-1.avro", l1).aged(old),
        GenFile::new("metadata/snap-2.avro", l2).aged(old),
        GenFile::new("metadata/v1.metadata.json", v1).aged(old),
        GenFile::new("metadata/v2.metadata.json", v2).aged(old),
        GenFile::new("metadata/version-hint.text", b"2".to_vec()).aged(old),
    ];
    let truth = TableTruth {
        active_data: vec!["data/d1.parquet".into(), "data/d2.parquet".into()],
        historical_data: vec!["data/gone.parquet".into()],
        deletion_vectors: vec!["data/dvs.puffin".into()],
        position_deletes: vec!["data/pd.parquet".into()],
        current_snapshot: 2,
        snapshots: 2,
        deleted_rows: vec![("data/d1.parquet".into(), 5), ("data/d2.parquet".into(), 6)],
        ..TableTruth::default()
    };
    (files, truth)
}

/// A table of `files` data files with `cols` columns, as only its metadata
/// describes it (no data file is written): `ts` (field 1, a timestamp)
/// grows with the file number, so the table is written in `ts` order;
/// `id` (field 2) spans the whole range in every file; the other columns
/// are strings. `manifests` manifests, each listing its share of files.
/// The files are written to `dir` one manifest at a time.
pub fn write_metadata_only_table(
    dir: &std::path::Path,
    base: &str,
    files: usize,
    cols: usize,
    manifests: usize,
) {
    let p = |rel: &str| format!("{base}/{rel}");
    let mut fields = vec![
        json!({"id":1,"name":"ts","required":true,"type":"timestamp"}),
        json!({"id":2,"name":"id","required":true,"type":"long"}),
    ];
    for c in 3..=cols {
        fields.push(json!({"id": c, "name": format!("c{c}"), "required": false, "type": "string"}));
    }
    let per = files.div_ceil(manifests.max(1));
    let mut rows = Vec::new();
    std::fs::create_dir_all(dir.join("metadata")).expect("mkdir");
    for m in 0..manifests {
        let lo = m * per;
        let hi = ((m + 1) * per).min(files);
        if lo >= hi {
            break;
        }
        let schema = Schema::parse_str(MANIFEST_SCHEMA).expect("schema");
        let mut w = Writer::with_codec(
            &schema,
            Vec::new(),
            Codec::Deflate(DeflateSettings::default()),
        )
        .expect("writer");
        for f in lo..hi {
            let t0 = 1_700_000_000_000_000i64 + f as i64 * 1_000_000;
            let mut sizes: Vec<(i32, i64)> = vec![(1, 8_000), (2, 8_000)];
            let mut bounds = vec![
                (
                    1,
                    t0.to_le_bytes().to_vec(),
                    (t0 + 999_999).to_le_bytes().to_vec(),
                ),
                (
                    2,
                    0i64.to_le_bytes().to_vec(),
                    1_000_000i64.to_le_bytes().to_vec(),
                ),
            ];
            for c in 3..=cols as i32 {
                sizes.push((c, 20_000));
                bounds.push((c, b"aaaa".to_vec(), b"zzzz".to_vec()));
            }
            let e = Entry {
                status: 0,
                snapshot: 1,
                content: 0,
                path: p(&format!("data/part-{f:07}.parquet")),
                format: "PARQUET",
                records: 1_000,
                size: 8_000 * 2 + 20_000 * (cols as i64 - 2),
                bounds,
                sizes,
                ..Entry::default()
            };
            w.append_value(entry_row(&e)).expect("append");
        }
        let bytes = w.into_inner().expect("finish");
        let rel = format!("metadata/m{m:05}.avro");
        std::fs::write(dir.join(&rel), &bytes).expect("write");
        rows.push(list_row_n(&p(&rel), bytes.len(), 0, 1, 1, (hi - lo) as i32));
    }
    let list = write_avro(MANIFEST_LIST_SCHEMA, rows);
    std::fs::write(dir.join("metadata/snap-1.avro"), list).expect("write");
    let s1 = snapshot(1, None, &p("metadata/snap-1.avro"), "append");
    let md = json!({
        "format-version": 2, "table-uuid": "5d1f5a3c-1111-4693-9a96-a0705ddf69c1", "location": base,
        "last-sequence-number": 1, "last-updated-ms": 1_700_000_000_001i64, "last-column-id": cols,
        "current-schema-id": 0, "schemas": [{"type":"struct","schema-id":0,"fields": fields}],
        "default-spec-id": 0, "partition-specs": [{"spec-id":0,"fields":[]}], "last-partition-id": 999,
        "default-sort-order-id": 0, "sort-orders": [{"order-id":0,"fields":[]}],
        "properties": {}, "current-snapshot-id": 1,
        "refs": {"main": {"snapshot-id": 1, "type": "branch"}},
        "snapshots": [s1], "metadata-log": [],
    });
    std::fs::write(
        dir.join("metadata/v1.metadata.json"),
        serde_json::to_vec(&md).expect("json"),
    )
    .expect("write");
    std::fs::write(dir.join("metadata/version-hint.text"), b"1").expect("write");
}

/// A table of `files` real data files (`id` and `tag`, ten rows each,
/// written in `id` order) whose manifests record each file's column sizes
/// and bounds, as Iceberg writers do.
pub fn many_files_table(base: &str, files: usize) -> Vec<GenFile> {
    let ids = |f: usize| (f as i64 * 10..f as i64 * 10 + 10).collect();
    many_files_table_with(base, files, &ids, 10, true)
}

/// [`many_files_table`] with the ids of file `f` given by `ids_of`, row
/// groups of `rows_per_group` rows, and manifest bounds only if `bounds`.
pub fn many_files_table_with(
    base: &str,
    files: usize,
    ids_of: &dyn Fn(usize) -> Vec<i64>,
    rows_per_group: usize,
    bounds: bool,
) -> Vec<GenFile> {
    let p = |rel: &str| format!("{base}/{rel}");
    let mut out = Vec::new();
    let mut entries = Vec::new();
    for f in 0..files {
        let ids = ids_of(f);
        let bytes = parquet_gen::int_file(&ids, 2, rows_per_group);
        let md = parquet_gen::metadata(&bytes);
        let size_of = |col: usize| -> i64 {
            md.row_groups()
                .iter()
                .map(|rg| rg.column(col).compressed_size())
                .sum()
        };
        let lo = *ids.iter().min().expect("rows");
        let hi = *ids.iter().max().expect("rows");
        let rel = format!("data/part-{f:05}.parquet");
        entries.push(Entry {
            status: 1,
            snapshot: 1,
            content: 0,
            path: p(&rel),
            format: "PARQUET",
            records: ids.len() as i64,
            size: bytes.len() as i64,
            bounds: if bounds {
                vec![(1, lo.to_le_bytes().to_vec(), hi.to_le_bytes().to_vec())]
            } else {
                vec![]
            },
            sizes: vec![(1, size_of(0)), (2, size_of(1))],
            ..Entry::default()
        });
        out.push(GenFile::new(&rel, bytes).aged(200 * 3600));
    }
    let m = manifest(&entries);
    let list = write_avro(
        MANIFEST_LIST_SCHEMA,
        vec![list_row_n(
            &p("metadata/m1.avro"),
            m.len(),
            0,
            1,
            1,
            files as i32,
        )],
    );
    let s1 = snapshot(1, None, &p("metadata/snap-1.avro"), "append");
    let v1 = metadata(base, 2, vec![s1], 1, vec![]);
    let old = 200 * 3600;
    out.push(GenFile::new("metadata/m1.avro", m).aged(old));
    out.push(GenFile::new("metadata/snap-1.avro", list).aged(old));
    out.push(GenFile::new("metadata/v1.metadata.json", v1).aged(old));
    out.push(GenFile::new("metadata/version-hint.text", b"1".to_vec()).aged(old));
    out
}

// ---------------------------------------------------------------------------
// Building blocks for partitioned and v3 tables
// ---------------------------------------------------------------------------

const MANIFEST_V3_SCHEMA: &str = r#"{"type":"record","name":"manifest_entry","fields":[
 {"name":"status","type":"int"},
 {"name":"snapshot_id","type":["null","long"],"default":null},
 {"name":"sequence_number","type":["null","long"],"default":null},
 {"name":"file_sequence_number","type":["null","long"],"default":null},
 {"name":"data_file","type":{"type":"record","name":"r2","fields":[
   {"name":"content","type":"int"},
   {"name":"file_path","type":"string"},
   {"name":"file_format","type":"string"},
   {"name":"partition","type":{"type":"record","name":"r102","fields":[{"name":"p","type":["null","int"],"default":null}]}},
   {"name":"record_count","type":"long"},
   {"name":"file_size_in_bytes","type":"long"},
   {"name":"referenced_data_file","type":["null","string"],"default":null},
   {"name":"content_offset","type":["null","long"],"default":null},
   {"name":"content_size_in_bytes","type":["null","long"],"default":null},
   {"name":"column_sizes","type":["null",{"type":"array","items":{"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int"},{"name":"value","type":"long"}]}}],"default":null},
   {"name":"null_value_counts","type":["null",{"type":"array","items":"k117_v118"}],"default":null},
   {"name":"lower_bounds","type":["null",{"type":"array","items":{"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int"},{"name":"value","type":"bytes"}]}}],"default":null},
   {"name":"upper_bounds","type":["null",{"type":"array","items":"k126_v127"}],"default":null},
   {"name":"key_metadata","type":["null","bytes"],"default":null},
   {"name":"first_row_id","type":["null","long"],"default":null}]}}]}"#;

/// A manifest entry of a table partitioned by one int field `p`, with the
/// v3 fields Corecut reads.
#[derive(Debug, Clone, Default)]
pub struct V3Entry {
    pub entry: Entry,
    /// The data sequence number (`None`: inherited from the manifest).
    pub sequence: Option<i64>,
    pub partition: Option<i32>,
    pub key_metadata: bool,
    pub first_row_id: Option<i64>,
}

/// A manifest of [`V3Entry`] rows.
pub fn manifest_v3(entries: &[V3Entry]) -> Vec<u8> {
    let rows = entries
        .iter()
        .map(|v| {
            let Value::Record(mut top) = entry_row(&v.entry) else {
                unreachable!("entry rows are records")
            };
            top[2].1 = opt_long(v.sequence);
            if let Value::Record(df) = &mut top[4].1 {
                df[3].1 = Value::Record(vec![(
                    "p".into(),
                    match v.partition {
                        Some(p) => Value::Union(1, Box::new(Value::Int(p))),
                        None => Value::Union(0, Box::new(Value::Null)),
                    },
                )]);
                df.push((
                    "key_metadata".into(),
                    if v.key_metadata {
                        Value::Union(1, Box::new(Value::Bytes(vec![1, 2, 3])))
                    } else {
                        Value::Union(0, Box::new(Value::Null))
                    },
                ));
                df.push(("first_row_id".into(), opt_long(v.first_row_id)));
            }
            Value::Record(top)
        })
        .collect();
    write_avro(MANIFEST_V3_SCHEMA, rows)
}

/// One row of a manifest list: path, length, content (0 data, 1 deletes),
/// sequence number, snapshot id, partition spec id.
#[derive(Debug, Clone)]
pub struct ListRow {
    pub path: String,
    pub len: usize,
    pub content: i32,
    pub seq: i64,
    pub snapshot: i64,
    pub spec_id: i32,
}

/// A manifest list of `rows`.
pub fn manifest_list(rows: &[ListRow]) -> Vec<u8> {
    write_avro(
        MANIFEST_LIST_SCHEMA,
        rows.iter()
            .map(|r| {
                let Value::Record(mut f) = list_row(&r.path, r.len, r.content, r.seq, r.snapshot)
                else {
                    unreachable!("list rows are records")
                };
                f[2].1 = Value::Int(r.spec_id);
                Value::Record(f)
            })
            .collect(),
    )
}

/// A snapshot entry of table metadata.
pub fn snapshot_json(id: i64, parent: Option<i64>, list: &str, op: &str) -> serde_json::Value {
    snapshot(id, parent, list, op)
}

/// Table metadata (the reference tables' shape), edited by `patch` (to set
/// schemas, partition specs, `next-row-id`, `encryption-keys`…).
pub fn metadata_with(
    base: &str,
    version: i64,
    snaps: Vec<serde_json::Value>,
    current: i64,
    patch: impl FnOnce(&mut serde_json::Value),
) -> Vec<u8> {
    let mut md: serde_json::Value =
        serde_json::from_slice(&metadata(base, version, snaps, current, vec![])).expect("json");
    patch(&mut md);
    serde_json::to_vec_pretty(&md).expect("json")
}
