//! Corecut 5.0: decode off the I/O path, Parquet statistics put to use
//! (size statistics, variants), Iceberg v3 details and path spelling.

use crate::common;

use std::path::Path;

use bytes::Bytes;
use common::{file_uri, has_warning, scan_local};
use corecut_core::archive::{self, Snapshot};
use corecut_core::model::{Dataset, ProbeStatus};
use corecut_core::report;
use corecut_core::rules::{Finding, RuleConfig, RuleId};
use corecut_core::scan::{self, ScanOptions};
use corecut_core::sim::scripts::{self, Dialect, ScriptOptions};
use corecut_core::sim::{self, SimPlan};
use corecut_core::sql::{Exposure, SandboxOptions, SandboxSession};
use corecut_testkit::iceberg_gen::{self, Entry, ListRow, V3Entry};
use corecut_testkit::{GenFile, lance_gen, parquet_gen, write_dir};

const OLD: u64 = 200 * 3600;

fn rule(s: &Snapshot, r: RuleId) -> Option<&Finding> {
    s.assessment.findings.iter().find(|f| f.rule == r)
}

async fn snapshot_of(dir: &Path, cfg: &RuleConfig) -> Snapshot {
    let (out, _) = scan_local(dir, &ScanOptions::default()).await;
    report::snapshot(out.dataset, cfg, None)
}

/// The rows of an evidence query, run in the sandbox over the archive.
fn evidence(s: &Snapshot, f: &Finding) -> (Vec<String>, Vec<Vec<serde_json::Value>>) {
    let a = archive::read(Bytes::from(archive::write(s, None).unwrap())).unwrap();
    let ev = a
        .snapshot
        .assessment
        .evidence
        .iter()
        .find(|e| e.id == f.evidence_sql_id)
        .unwrap();
    let r = SandboxSession::open(
        &a,
        SandboxOptions {
            exposure: Exposure::Full,
            ..SandboxOptions::default()
        },
    )
    .unwrap()
    .query(&ev.sql)
    .unwrap();
    (r.columns, r.rows)
}

/// What a scan's model holds, without what differs run to run.
fn model(mut d: Dataset) -> Dataset {
    d.meta.scanned_at_ms = 0;
    d.meta.telemetry = Default::default();
    d
}

// ---------------------------------------------------------------------------
// B1: decode on the blocking pool
// ---------------------------------------------------------------------------

fn corpus(root: &Path) -> Vec<std::path::PathBuf> {
    let mut dirs = Vec::new();
    let mut add = |name: &str, files: Vec<GenFile>| {
        let d = root.join(name);
        std::fs::create_dir_all(&d).unwrap();
        write_dir(&d, &files);
        dirs.push(d);
    };
    let base = |name: &str| file_uri(&root.join(name));
    add("ice_v2", iceberg_gen::reference_table_v2(&base("ice_v2")).0);
    add("ice_mor", iceberg_gen::mor_table_v3(&base("ice_mor")).0);
    add("ice_dv", iceberg_gen::dv_table_v3(&base("ice_dv")).0);
    add(
        "lance",
        lance_gen::reference_dataset(lance_gen::DatasetOpts::default()).0,
    );
    add(
        "parquet",
        (0..12)
            .map(|i| {
                let bytes = if i % 3 == 0 {
                    parquet_gen::wide_file(40, 200)
                } else {
                    parquet_gen::int_file(&((i * 100)..(i * 100 + 300)).collect::<Vec<_>>(), 4, 50)
                };
                GenFile::new(&format!("dt={}/part-{i}.parquet", i % 2), bytes)
            })
            .collect(),
    );
    dirs
}

/// Footers and manifests decoded on the blocking pool, with schemas reused
/// across footers, give the model decoding in place did.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decoding_off_the_io_path_changes_nothing() {
    let d = tempfile::tempdir().unwrap();
    for dir in corpus(d.path()) {
        scan::set_inline_decode(true);
        let (before, _) = scan_local(&dir, &ScanOptions::default()).await;
        scan::set_inline_decode(false);
        let (after, _) = scan_local(&dir, &ScanOptions::default()).await;
        assert_eq!(
            model(before.dataset),
            model(after.dataset),
            "{}",
            dir.display()
        );
    }
}

/// `cargo test -p corecut-core --release --test v5_0_lake_stats -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "timing, not a check"]
async fn bench_wide_footer_decode() {
    let d = tempfile::tempdir().unwrap();
    let wide = parquet_gen::wide_file(2000, 64);
    let files: Vec<GenFile> = (0..256)
        .map(|i| GenFile::new(&format!("part-{i:04}.parquet"), wide.clone()))
        .collect();
    write_dir(d.path(), &files);
    for inline in [true, false, true, false] {
        scan::set_inline_decode(inline);
        let t = std::time::Instant::now();
        let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
        println!(
            "inline={inline}: {} chunks in {:?}",
            out.dataset.chunks.len(),
            t.elapsed()
        );
    }
    scan::set_inline_decode(false);
}

// ---------------------------------------------------------------------------
// A3: size statistics and variants
// ---------------------------------------------------------------------------

fn r2_cfg() -> RuleConfig {
    RuleConfig {
        r2_min_column_bytes: 0,
        r2_min_partition_column_bytes: 0,
        ..RuleConfig::default()
    }
}

/// A dictionary of unique random values saves nothing: with size
/// statistics R2 sees the real value bytes and fires; without, the
/// dictionary-only column keeps the benefit of the doubt (as before).
#[tokio::test]
async fn r2_judges_real_value_bytes_from_size_statistics() {
    for stats in [true, false] {
        let d = tempfile::tempdir().unwrap();
        write_dir(
            d.path(),
            &[GenFile::new(
                "part-0.parquet",
                parquet_gen::unique_binary_file(4000, 32, stats),
            )],
        );
        let s = snapshot_of(d.path(), &r2_cfg()).await;
        let chunk = &s.dataset.chunks[0];
        assert_eq!(chunk.data_page_plain_ratio, Some(0.0), "dictionary only");
        let r2 = rule(&s, RuleId::R2);
        if stats {
            // 32 value bytes per row, nothing else.
            assert_eq!(chunk.unencoded_bytes, Some(4000 * 32));
            let f = r2.expect("R2 on a dictionary that saves nothing");
            let (cols, rows) = evidence(&s, f);
            let i = cols.iter().position(|c| c == "compressed_bytes").unwrap();
            let total: u64 = rows.iter().map(|r| r[i].as_u64().unwrap()).sum();
            assert_eq!(total, f.affected_bytes);
        } else {
            assert_eq!(chunk.unencoded_bytes, None);
            assert!(r2.is_none(), "{r2:?}");
        }
    }
}

fn r10_cfg() -> RuleConfig {
    RuleConfig {
        r10_min_column_bytes: 0,
        r2_min_partition_column_bytes: 0,
        ..RuleConfig::default()
    }
}

/// R10: a variant column shredded to an int, while most rows hold other
/// values, keeps its bytes in the residual `value`.
#[tokio::test]
async fn r10_flags_variant_bytes_left_unshredded() {
    let d = tempfile::tempdir().unwrap();
    write_dir(
        d.path(),
        &[GenFile::new(
            "part-0.parquet",
            parquet_gen::variant_file(2000, 300, 40),
        )],
    );
    let s = snapshot_of(d.path(), &r10_cfg()).await;
    let group = s
        .dataset
        .fields
        .iter()
        .find(|f| f.path == "v")
        .expect("the variant group is a field");
    assert_eq!(group.logical_type.as_deref(), Some("Variant"));
    let f = rule(&s, RuleId::R10).expect("R10");
    assert_eq!(f.field_ids, vec![group.field_id]);
    let residual = f.detail[0]["residual_bytes"].as_u64().unwrap();
    let value_col = s.dataset.field_by_name("v.value").unwrap().field_id;
    let stored: u64 = s
        .dataset
        .chunks
        .iter()
        .filter(|c| c.field_id == value_col)
        .map(|c| c.compressed_bytes)
        .sum();
    assert_eq!(residual, stored);
    assert_eq!(f.affected_bytes, residual);
    let (cols, rows) = evidence(&s, f);
    let i = cols.iter().position(|c| c == "residual_bytes").unwrap();
    assert_eq!(rows[0][i].as_u64(), Some(residual));

    // Shredded where the data is: nothing to flag.
    let d = tempfile::tempdir().unwrap();
    write_dir(
        d.path(),
        &[GenFile::new(
            "part-0.parquet",
            parquet_gen::variant_file(2000, 1990, 40),
        )],
    );
    let s = snapshot_of(d.path(), &r10_cfg()).await;
    assert!(rule(&s, RuleId::R10).is_none());
}

// ---------------------------------------------------------------------------
// Iceberg: partition-scoped position deletes, path spelling, v3 details
// ---------------------------------------------------------------------------

struct Table {
    files: Vec<GenFile>,
}

impl Table {
    fn new() -> Self {
        Self { files: Vec::new() }
    }
    fn add(&mut self, rel: &str, bytes: Vec<u8>) {
        self.files.push(GenFile::new(rel, bytes).aged(OLD));
    }
}

fn data_entry(base: &str, rel: &str, bytes: &[u8], records: i64) -> Entry {
    Entry {
        status: 1,
        snapshot: 1,
        content: 0,
        path: format!("{base}/{rel}"),
        format: "PARQUET",
        records,
        size: bytes.len() as i64,
        ..Entry::default()
    }
}

/// Writes a one-snapshot v3 table from data and delete manifests (with
/// their spec ids) and a metadata `patch`.
fn write_table(
    dir: &Path,
    base: &str,
    mut t: Table,
    manifests: Vec<(&str, i32, i32, Vec<V3Entry>)>,
    patch: impl FnOnce(&mut serde_json::Value),
) {
    let mut rows = Vec::new();
    for (rel, content, spec, entries) in manifests {
        let m = iceberg_gen::manifest_v3(&entries);
        rows.push(ListRow {
            path: format!("{base}/{rel}"),
            len: m.len(),
            content,
            seq: 1,
            snapshot: 1,
            spec_id: spec,
        });
        t.add(rel, m);
    }
    let list_rel = "metadata/snap-1.avro";
    t.add(list_rel, iceberg_gen::manifest_list(&rows));
    let snap = iceberg_gen::snapshot_json(1, None, &format!("{base}/{list_rel}"), "append");
    let md = iceberg_gen::metadata_with(base, 3, vec![snap], 1, |md| {
        md["partition-specs"] = serde_json::json!([
            {"spec-id": 0, "fields": [{"source-id": 1, "field-id": 1000, "name": "p", "transform": "identity"}]},
            {"spec-id": 1, "fields": [{"source-id": 1, "field-id": 1001, "name": "p", "transform": "bucket[4]"}]}
        ]);
        patch(md);
    });
    t.add("metadata/v1.metadata.json", md);
    t.add("metadata/version-hint.text", b"1".to_vec());
    write_dir(dir, &t.files);
}

fn probe_of<'a>(d: &'a Dataset, rel: &str) -> &'a ProbeStatus {
    &common::file(d, rel).probe
}

/// A position delete without a referenced data file applies only inside
/// its own spec and partition, however wide its `file_path` bounds are.
#[tokio::test]
async fn position_deletes_stay_in_their_spec_and_partition() {
    let d = tempfile::tempdir().unwrap();
    let base = file_uri(d.path());
    let mut t = Table::new();
    let d1 = parquet_gen::int_file(&(0..100).collect::<Vec<_>>(), 2, 100);
    let d2 = parquet_gen::int_file(&(100..200).collect::<Vec<_>>(), 2, 100);
    let del = parquet_gen::int_file(&[1, 2, 3, 4], 1, 10);
    t.add("data/d1.parquet", d1.clone());
    t.add("data/d2.parquet", d2.clone());
    for name in ["pd_same", "pd_other_part", "pd_other_spec"] {
        t.add(&format!("data/{name}.parquet"), del.clone());
    }
    let bounds = (
        format!("{base}/data/d1.parquet").into_bytes(),
        format!("{base}/data/d2.parquet").into_bytes(),
    );
    let pd = |name: &str, partition| V3Entry {
        entry: Entry {
            content: 1,
            path: format!("{base}/data/{name}.parquet"),
            records: 4,
            size: del.len() as i64,
            bounds: vec![(2_147_483_546, bounds.0.clone(), bounds.1.clone())],
            ..data_entry(&base, "", &del, 4)
        },
        partition: Some(partition),
        ..V3Entry::default()
    };
    let data = |rel: &str, bytes: &[u8], p| V3Entry {
        entry: data_entry(&base, rel, bytes, 100),
        partition: Some(p),
        ..V3Entry::default()
    };
    write_table(
        d.path(),
        &base,
        t,
        vec![
            (
                "metadata/m-data.avro",
                0,
                0,
                vec![
                    data("data/d1.parquet", &d1, 1),
                    data("data/d2.parquet", &d2, 2),
                ],
            ),
            (
                "metadata/m-del0.avro",
                1,
                0,
                vec![pd("pd_same", 1), pd("pd_other_part", 3)],
            ),
            ("metadata/m-del1.avro", 1, 1, vec![pd("pd_other_spec", 1)]),
        ],
        |_| {},
    );
    let s = snapshot_of(d.path(), &RuleConfig::default()).await;
    let ds = &s.dataset;
    let dangling = ProbeStatus::Skipped("dangling".into());
    assert_ne!(probe_of(ds, "data/pd_same.parquet"), &dangling);
    assert_eq!(probe_of(ds, "data/pd_other_part.parquet"), &dangling);
    assert_eq!(probe_of(ds, "data/pd_other_spec.parquet"), &dangling);
}

/// Metadata may spell a path with `//` or name a deletion vector's data
/// file differently from the data file's own entry: they still match, the
/// file is read by the key it is stored under, and it is no orphan.
#[tokio::test]
async fn paths_compare_normalized() {
    let d = tempfile::tempdir().unwrap();
    let base = file_uri(d.path());
    let mut t = Table::new();
    let d1 = parquet_gen::int_file(&(0..100).collect::<Vec<_>>(), 2, 100);
    t.add("data/d1.parquet", d1.clone());
    t.add("data/dv.puffin", vec![0x50; 64]);
    let mut data = data_entry(&base, "data//d1.parquet", &d1, 100);
    data.path = format!("{base}/data//d1.parquet");
    let dv = V3Entry {
        entry: Entry {
            content: 1,
            path: format!("{base}/data/dv.puffin"),
            format: "PUFFIN",
            records: 9,
            size: 64,
            referenced: Some(format!("{base}/data/d1.parquet")),
            offset: Some(4),
            ..data_entry(&base, "", &[], 9)
        },
        ..V3Entry::default()
    };
    write_table(
        d.path(),
        &base,
        t,
        vec![
            (
                "metadata/m-data.avro",
                0,
                0,
                vec![V3Entry {
                    entry: data,
                    ..V3Entry::default()
                }],
            ),
            ("metadata/m-del.avro", 1, 0, vec![dv]),
        ],
        |_| {},
    );
    let s = snapshot_of(d.path(), &RuleConfig::default()).await;
    let ds = &s.dataset;
    let f = ds
        .files
        .iter()
        .find(|f| f.path.ends_with("d1.parquet"))
        .unwrap();
    assert_eq!(f.probe, ProbeStatus::Ok, "read by its stored key");
    assert_eq!(f.reachability, corecut_core::model::Reachability::Active);
    let frag = ds
        .fragments
        .iter()
        .find(|g| Some(g.fragment_id) == f.fragment_id)
        .unwrap();
    assert_eq!(frag.deleted_rows, 9);
    assert!(
        !ds.files.iter().any(|x| x.reachability
            == corecut_core::model::Reachability::UnreferencedOrphan
            && x.path.contains("d1")),
        "a data file spelled with `//` is no orphan"
    );
}

/// The Puffin footer for a deletion vector whose cardinality the manifest
/// does not record.
fn puffin(blobs: &[(u64, u64)]) -> Vec<u8> {
    let mut out = b"PFA1".to_vec();
    out.extend(std::iter::repeat_n(0u8, 60));
    let footer = serde_json::json!({
        "blobs": blobs.iter().map(|(off, card)| serde_json::json!({
            "type": "deletion-vector-v1", "fields": [2147483645], "snapshot-id": 1,
            "sequence-number": 1, "offset": off, "length": 20,
            "properties": {"cardinality": card.to_string()}
        })).collect::<Vec<_>>()
    });
    let payload = serde_json::to_vec(&footer).unwrap();
    out.extend_from_slice(b"PFA1");
    out.extend_from_slice(&payload);
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&[0, 0, 0, 0]);
    out.extend_from_slice(b"PFA1");
    out
}

/// Deletion vectors without a row count take it from the Puffin footer;
/// row lineage and encryption are named; a rewrite plan says what happens
/// to row ids.
#[tokio::test]
async fn v3_deletion_vector_cardinality_lineage_and_encryption() {
    let d = tempfile::tempdir().unwrap();
    let base = file_uri(d.path());
    let mut t = Table::new();
    let d1 = parquet_gen::int_file(&(0..100).collect::<Vec<_>>(), 2, 100);
    t.add("data/d1.parquet", d1.clone());
    let pf = puffin(&[(4, 7)]);
    let dv = V3Entry {
        entry: Entry {
            content: 1,
            path: format!("{base}/data/dv.puffin"),
            format: "PUFFIN",
            records: 0,
            size: pf.len() as i64,
            referenced: Some(format!("{base}/data/d1.parquet")),
            offset: Some(4),
            ..data_entry(&base, "", &[], 0)
        },
        ..V3Entry::default()
    };
    t.add("data/dv.puffin", pf);
    write_table(
        d.path(),
        &base,
        t,
        vec![
            (
                "metadata/m-data.avro",
                0,
                0,
                vec![V3Entry {
                    entry: data_entry(&base, "data/d1.parquet", &d1, 100),
                    first_row_id: Some(0),
                    key_metadata: true,
                    ..V3Entry::default()
                }],
            ),
            ("metadata/m-del.avro", 1, 0, vec![dv]),
        ],
        |md| {
            md["next-row-id"] = serde_json::json!(100);
            md["encryption-keys"] =
                serde_json::json!([{"key-id": "k1", "encrypted-key-metadata": "AA=="}]);
        },
    );
    let s = snapshot_of(d.path(), &RuleConfig::default()).await;
    let ds = &s.dataset;
    assert_eq!(ds.fragments.iter().map(|f| f.deleted_rows).sum::<u64>(), 7);
    assert!(has_warning(ds, "W_ROW_LINEAGE"));
    assert!(has_warning(ds, "W_ENCRYPTED"));
    let plan = SimPlan::default();
    let proj = sim::project(&s, &plan, None).unwrap();
    let script = scripts::emit(
        Dialect::Iceberg,
        &s,
        &plan,
        &proj,
        &ScriptOptions {
            table: Some("db.t".into()),
            ..ScriptOptions::default()
        },
    )
    .unwrap();
    assert!(script.contains("row lineage"), "{script}");
}

/// A column added with a default is absent from older files by design:
/// it is neither dead bytes nor a dropped column.
#[tokio::test]
async fn columns_added_with_a_default_are_not_missing_bytes() {
    let d = tempfile::tempdir().unwrap();
    let base = file_uri(d.path());
    let mut t = Table::new();
    let d1 = parquet_gen::int_file(&(0..100).collect::<Vec<_>>(), 2, 100);
    t.add("data/d1.parquet", d1.clone());
    write_table(
        d.path(),
        &base,
        t,
        vec![(
            "metadata/m-data.avro",
            0,
            0,
            vec![V3Entry {
                entry: data_entry(&base, "data/d1.parquet", &d1, 100),
                ..V3Entry::default()
            }],
        )],
        |md| {
            md["schemas"][0]["fields"]
                .as_array_mut()
                .unwrap()
                .push(serde_json::json!({
                    "id": 3, "name": "region", "required": false, "type": "string",
                    "initial-default": "eu", "write-default": "eu"
                }));
        },
    );
    let s = snapshot_of(d.path(), &RuleConfig::default()).await;
    let region = s.dataset.field_by_name("region").expect("schema field");
    assert!(!region.is_tombstoned);
    assert_eq!(region.extra_bytes, 0);
    assert_eq!(s.assessment.totals.dead_column_bytes, 0);
    assert!(rule(&s, RuleId::R7).is_none());
}

// ---------------------------------------------------------------------------
// A4: Lance structural encodings
// ---------------------------------------------------------------------------

#[tokio::test]
async fn lance_structural_encodings_are_exposed() {
    let d = tempfile::tempdir().unwrap();
    let f = lance_gen::v2_file_with_layouts(
        &[vec![4000, 4000], vec![9000], vec![100]],
        1000,
        &[(0, "id"), (1, "doc"), (2, "x")],
        (2, 1),
        &[1, 3],
    );
    write_dir(d.path(), &[GenFile::new("one.lance", f.bytes)]);
    let (out, _) = scan_local(&d.path().join("one.lance"), &ScanOptions::default()).await;
    let layouts: Vec<Vec<String>> = out
        .dataset
        .chunks
        .iter()
        .map(|c| c.encodings.to_strings())
        .collect();
    assert_eq!(
        layouts,
        vec![
            vec!["layout:mini-block".to_string()],
            vec!["layout:full-zip".to_string()],
            vec![],
        ]
    );
    let s = report::snapshot(out.dataset, &RuleConfig::default(), None);
    let m = corecut_core::forensics::fragment_matrix(&s);
    let cell = &m.fragments[0];
    assert_eq!(cell.structural_encodings.get("mini-block"), Some(&1));
    assert_eq!(cell.structural_encodings.get("full-zip"), Some(&1));
    let p = report::column_physics(&s, "doc", 16, false).unwrap();
    assert_eq!(p.structural_encodings.get("full-zip"), Some(&9000));
}
