//! 7.0: what the readers trust, count and refuse to judge.

use crate::common;

use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use common::{file, file_uri, has_warning, scan_local};
use corecut_core::archive::Snapshot;
use corecut_core::model::{Dataset, Reachability};
use corecut_core::report;
use corecut_core::rules::{RuleConfig, Severity, Unscored};
use corecut_core::scan::ScanOptions;
use corecut_core::scope;
use corecut_proto::table::{BasePath, DataFile, DataFragment, DeletionFile, Manifest};
use corecut_testkit::iceberg_gen::{self, Entry, ListRow, V3Entry};
use corecut_testkit::{GenFile, lance_gen, parquet_gen, write_dir};

const OLD: u64 = 300 * 3600;

async fn scan(dir: &Path) -> Dataset {
    scan_local(dir, &ScanOptions::default()).await.0.dataset
}

fn snap(d: Dataset) -> Snapshot {
    report::snapshot(d, &RuleConfig::default(), None)
}

fn keyed(d: Dataset, key: &str) -> Snapshot {
    let cfg = RuleConfig {
        keys: vec![key.into()],
        ..RuleConfig::default()
    };
    report::snapshot(d, &cfg, None)
}

fn orphans(d: &Dataset) -> Vec<String> {
    d.files
        .iter()
        .filter(|f| f.reachability == Reachability::UnreferencedOrphan)
        .map(|f| f.path.clone())
        .collect()
}

fn orphans_disabled(d: &Dataset) -> bool {
    has_warning(d, "W_ORPHAN_ANALYSIS_DISABLED")
}

// ---------------------------------------------------------------- Lance

fn lance_file(path: &str, f: &lance_gen::V2File, base_id: Option<u32>) -> DataFile {
    DataFile {
        path: path.into(),
        fields: vec![0],
        column_indices: vec![0],
        file_major_version: 2,
        file_minor_version: 1,
        file_size_bytes: f.bytes.len() as u64,
        base_id,
        file_metadata_size_bytes: f.meta_size,
    }
}

fn lance_manifest(version: u64, files: Vec<DataFile>) -> Manifest {
    Manifest {
        fields: vec![corecut_proto::file::Field {
            r#type: corecut_proto::file::field_type::LEAF,
            name: "id".into(),
            id: 0,
            parent_id: -1,
            logical_type: "int64".into(),
            nullable: true,
            ..Default::default()
        }],
        fragments: files
            .into_iter()
            .enumerate()
            .map(|(i, f)| DataFragment {
                id: i as u64,
                files: vec![f],
                physical_rows: 1000,
                ..Default::default()
            })
            .collect(),
        version,
        ..Default::default()
    }
}

fn aged(rel: &str, bytes: Vec<u8>) -> GenFile {
    GenFile::new(rel, bytes).aged(OLD)
}

#[tokio::test]
async fn blob_sidecars_belong_to_their_data_file() {
    let t = tempfile::tempdir().unwrap();
    let f = lance_gen::v2_file(&[vec![4000]], 1000, &[(0, "id")], (2, 1));
    let m1 = lance_manifest(1, vec![lance_file("old.lance", &f, None)]);
    let m2 = lance_manifest(2, vec![lance_file("new.lance", &f, None)]);
    write_dir(
        t.path(),
        &[
            aged(
                &lance_gen::v2_manifest_name(1),
                lance_gen::manifest_file(&m1, &[]),
            ),
            aged(
                &lance_gen::v2_manifest_name(2),
                lance_gen::manifest_file(&m2, &[]),
            ),
            aged("data/old.lance", f.bytes.clone()),
            aged("data/new.lance", f.bytes.clone()),
            aged("data/old/01.blob", vec![1; 700]),
            aged("data/new/01.blob", vec![1; 50_000]),
            aged("data/gone/01.blob", vec![1; 900]),
        ],
    );
    let d = scan(t.path()).await;
    assert_eq!(
        file(&d, "data/new/01.blob").reachability,
        Reachability::Active
    );
    assert_eq!(
        file(&d, "data/old/01.blob").reachability,
        Reachability::HistoricalOnly
    );
    assert_eq!(orphans(&d).len(), 1, "{:?}", orphans(&d));
    let s = snap(d);
    let tot = &s.assessment.totals;
    assert_eq!(tot.active_data_files, 1);
    assert_eq!(tot.active_data_bytes, f.bytes.len() as u64 + 50_000);
    assert_eq!(tot.orphan_bytes, 900);
}

/// A dataset whose version 1 file is read only by a branch.
fn branched(base: &str) -> Vec<GenFile> {
    let f = lance_gen::v2_file(&[vec![4000]], 1000, &[(0, "id")], (2, 1));
    let m1 = lance_manifest(1, vec![lance_file("a.lance", &f, None)]);
    let m2 = lance_manifest(2, vec![lance_file("b.lance", &f, None)]);
    let mut b = lance_manifest(
        2,
        vec![
            lance_file("a.lance", &f, Some(1)),
            lance_file("own.lance", &f, None),
        ],
    );
    b.base_paths = vec![BasePath {
        id: 1,
        path: base.into(),
        is_dataset_root: true,
        ..Default::default()
    }];
    vec![
        aged(
            &lance_gen::v2_manifest_name(1),
            lance_gen::manifest_file(&m1, &[]),
        ),
        aged(
            &lance_gen::v2_manifest_name(2),
            lance_gen::manifest_file(&m2, &[]),
        ),
        aged("data/a.lance", f.bytes.clone()),
        aged("data/b.lance", f.bytes.clone()),
        aged("data/stray.lance", f.bytes.clone()),
        aged(
            "_refs/branches/feat%2Fx.json",
            br#"{"parentBranch":null,"parentVersion":1}"#.to_vec(),
        ),
        aged(
            &format!("tree/feat/x/{}", lance_gen::v2_manifest_name(2)),
            lance_gen::manifest_file(&b, &[]),
        ),
        aged("tree/feat/x/data/own.lance", f.bytes.clone()),
    ]
}

#[tokio::test]
async fn a_branch_keeps_the_files_it_reads() {
    let t = tempfile::tempdir().unwrap();
    let root = t.path().to_string_lossy().into_owned();
    write_dir(t.path(), &branched(&root));
    let d = scan(t.path()).await;
    assert_eq!(file(&d, "data/a.lance").reachability, Reachability::Active);
    assert_eq!(orphans(&d), vec![file(&d, "data/stray.lance").path.clone()]);
    let v1 = d
        .snapshots
        .iter()
        .find(|s| s.snapshot_id == 1)
        .expect("version 1");
    assert!(v1.refs.iter().any(|r| r == "feat/x"), "{:?}", v1.refs);
    let s = snap(d);
    assert_eq!(s.assessment.totals.historical_bytes, 0);
}

#[tokio::test]
async fn an_unresolved_branch_stops_reclaim_claims() {
    // The branch's base is another copy of the dataset; its manifest is
    // gone; its description does not parse.
    let t = tempfile::tempdir().unwrap();
    let ok = branched(&t.path().to_string_lossy());
    let elsewhere = branched("/somewhere/else");
    let missing: Vec<GenFile> = ok
        .iter()
        .filter(|f| !f.rel.starts_with("tree/feat/x/_versions"))
        .cloned()
        .collect();
    let mut garbled = ok.clone();
    for f in &mut garbled {
        if f.rel.starts_with("_refs/") {
            f.bytes = b"{".to_vec();
        }
    }
    for (what, files) in [
        ("elsewhere", elsewhere),
        ("missing", missing),
        ("garbled", garbled),
    ] {
        let t2 = tempfile::tempdir().unwrap();
        // The base path of `ok` names `t`: write there.
        let dir = if what == "elsewhere" {
            t2.path()
        } else {
            t.path()
        };
        let _ = std::fs::remove_dir_all(dir);
        std::fs::create_dir_all(dir).unwrap();
        write_dir(dir, &files);
        let d = scan(dir).await;
        assert!(orphans_disabled(&d), "{what}: {:?}", d.meta.warnings);
        assert!(orphans(&d).is_empty(), "{what}");
        let s = snap(d);
        assert_eq!(s.assessment.totals.historical_bytes, 0, "{what}");
    }
}

#[tokio::test]
async fn lance_rows_exclude_deleted_rows() {
    let t = tempfile::tempdir().unwrap();
    let f = lance_gen::v2_file(&[vec![4000]], 1000, &[(0, "id")], (2, 1));
    let mut m = lance_manifest(1, vec![lance_file("a.lance", &f, None)]);
    m.fragments[0].deletion_file = Some(DeletionFile {
        id: 7,
        read_version: 1,
        num_deleted_rows: 400,
        ..Default::default()
    });
    m.reader_feature_flags = 1;
    m.writer_feature_flags = 1;
    write_dir(
        t.path(),
        &[
            aged(
                &lance_gen::v2_manifest_name(1),
                lance_gen::manifest_file(&m, &[]),
            ),
            aged("data/a.lance", f.bytes.clone()),
            aged("_deletions/0-1-7.arrow", vec![7; 100]),
        ],
    );
    let s = snap(scan(t.path()).await);
    assert_eq!(s.assessment.totals.rows, 600);
    assert_eq!(s.assessment.totals.deleted_rows, 400);
    // The delete ratio is still a share of the stored rows.
    let r6 = s
        .assessment
        .findings
        .iter()
        .find(|f| f.rule == corecut_core::rules::RuleId::R6);
    assert!(r6.is_none_or(|f| f.ratio <= 1.0));
}

// -------------------------------------------------------------- Iceberg

struct Table {
    base: String,
    files: Vec<GenFile>,
}

impl Table {
    fn new(base: &str) -> Self {
        Self {
            base: base.into(),
            files: Vec::new(),
        }
    }

    fn add(&mut self, rel: &str, bytes: Vec<u8>) {
        self.files.push(aged(rel, bytes));
    }

    /// Commit `v` whose only snapshot holds `rels`.
    fn commit(
        &mut self,
        v: i64,
        rels: &[(&str, Option<i32>)],
        patch: impl FnOnce(&mut serde_json::Value),
    ) {
        let entries: Vec<V3Entry> = rels
            .iter()
            .map(|(rel, partition)| {
                let size = self
                    .files
                    .iter()
                    .find(|f| f.rel == *rel)
                    .map_or(1, |f| f.bytes.len());
                V3Entry {
                    entry: Entry {
                        status: 1,
                        snapshot: v,
                        path: format!("{}/{rel}", self.base),
                        format: "PARQUET",
                        records: 100,
                        size: size as i64,
                        ..Entry::default()
                    },
                    partition: *partition,
                    ..V3Entry::default()
                }
            })
            .collect();
        let m = iceberg_gen::manifest_v3(&entries);
        let list = iceberg_gen::manifest_list(&[ListRow {
            path: format!("{}/metadata/m{v}.avro", self.base),
            len: m.len(),
            content: 0,
            seq: v,
            snapshot: v,
            spec_id: 0,
        }]);
        self.add(&format!("metadata/m{v}.avro"), m);
        self.add(&format!("metadata/snap-{v}.avro"), list);
        let snaps = vec![iceberg_gen::snapshot_json(
            v,
            None,
            &format!("{}/metadata/snap-{v}.avro", self.base),
            "append",
        )];
        let md = iceberg_gen::metadata_with(&self.base, 2, snaps, v, |j| {
            j["metadata-log"] = (1..v)
                .map(|i| {
                    serde_json::json!({"timestamp-ms": i, "metadata-file":
                        format!("{}/metadata/v{i}.metadata.json", self.base)})
                })
                .collect();
            patch(j);
        });
        self.add(&format!("metadata/v{v}.metadata.json"), md);
    }
}

fn ids(from: i64) -> Vec<u8> {
    parquet_gen::int_file(&(from..from + 100).collect::<Vec<_>>(), 4, 100)
}

#[tokio::test]
async fn a_stale_version_hint_rolls_forward() {
    let t = tempfile::tempdir().unwrap();
    let mut tb = Table::new(&file_uri(t.path()));
    tb.add("data/a.parquet", ids(0));
    tb.add("data/b.parquet", ids(100));
    tb.commit(1, &[("data/a.parquet", None)], |_| ());
    tb.commit(2, &[("data/b.parquet", None)], |_| ());
    tb.add("metadata/version-hint.text", b"1".to_vec());
    write_dir(t.path(), &tb.files);
    let d = scan(t.path()).await;
    assert_eq!(
        file(&d, "data/b.parquet").reachability,
        Reachability::Active
    );

    // Asking for the older version is honoured, but the newer one's files
    // must not be offered for deletion.
    let (out, _) = scan_local(
        t.path(),
        &ScanOptions {
            metadata: Some(
                t.path()
                    .join("metadata/v1.metadata.json")
                    .to_string_lossy()
                    .into_owned(),
            ),
            ..ScanOptions::default()
        },
    )
    .await;
    let d = out.dataset;
    assert_eq!(
        file(&d, "data/a.parquet").reachability,
        Reachability::Active
    );
    assert!(orphans_disabled(&d), "{:?}", d.meta.warnings);
    assert!(orphans(&d).is_empty());
}

#[tokio::test]
async fn iceberg_file_paths_are_literal() {
    let t = tempfile::tempdir().unwrap();
    let mut tb = Table::new(&file_uri(t.path()));
    tb.add("data/k=a%20b/a.parquet", ids(0));
    tb.commit(1, &[("data/k=a%20b/a.parquet", None)], |_| ());
    write_dir(t.path(), &tb.files);
    let d = scan(t.path()).await;
    assert_eq!(
        file(&d, "data/k=a%20b/a.parquet").reachability,
        Reachability::Active
    );
    assert!(orphans(&d).is_empty());
    assert!(!d.meta.partial);
}

#[tokio::test]
async fn files_without_ids_use_the_name_mapping() {
    let t = tempfile::tempdir().unwrap();
    let mut tb = Table::new(&file_uri(t.path()));
    // Written before `id` was renamed to `order_id`.
    tb.add("data/a.parquet", ids(0));
    tb.commit(1, &[("data/a.parquet", None)], |j| {
        j["schemas"][0]["fields"][0]["name"] = "order_id".into();
        j["properties"]["schema.name-mapping.default"] =
            r#"[{"field-id":1,"names":["id","order_id"]},{"field-id":2,"names":["tag"]}]"#.into();
    });
    write_dir(t.path(), &tb.files);
    let d = scan(t.path()).await;
    let f = d.fields.iter().find(|f| f.path == "order_id").unwrap();
    assert_eq!(f.field_id, 1);
    assert!(d.chunks.iter().any(|c| c.field_id == 1));
    assert!(!d.fields.iter().any(|f| f.path == "id"), "{:?}", d.fields);
}

#[tokio::test]
async fn time_partitions_read_as_dates() {
    let t = tempfile::tempdir().unwrap();
    let mut tb = Table::new(&file_uri(t.path()));
    tb.add("data/a.parquet", ids(0));
    tb.add("data/b.parquet", ids(100));
    tb.commit(
        1,
        &[
            ("data/a.parquet", Some(20_455)),
            ("data/b.parquet", Some(20_456)),
        ],
        |j| {
            j["partition-specs"] = serde_json::json!([{"spec-id": 0, "fields": [
                {"name": "p", "transform": "day", "source-id": 1, "field-id": 1000}]}]);
        },
    );
    write_dir(t.path(), &tb.files);
    let mut s = snap(scan(t.path()).await);
    let parts: Vec<_> = s
        .dataset
        .fragments
        .iter()
        .filter_map(|f| f.partition.clone())
        .collect();
    assert_eq!(parts, [r#"{"p":"2026-01-02"}"#, r#"{"p":"2026-01-03"}"#]);
    let picks = |s: &Snapshot, sc: &str| {
        let sc = sc.parse().unwrap();
        scope::slice(s, &sc).map(|x| x.assessment.totals.active_data_files)
    };
    assert_eq!(picks(&s, "partition=p=2026-01-02").unwrap(), 1);
    assert_eq!(picks(&s, "partition=p=20455").unwrap(), 1);
    // An archive written before 7.0 holds the ordinal.
    for (f, n) in s.dataset.fragments.iter_mut().zip([20_455, 20_456]) {
        f.partition = Some(format!(r#"{{"p":{n}}}"#));
    }
    assert_eq!(picks(&s, "partition=p=2026-01-02").unwrap(), 1);
}

#[tokio::test]
async fn an_unreadable_table_has_no_health_score() {
    let t = tempfile::tempdir().unwrap();
    let mut tb = Table::new(&file_uri(t.path()));
    tb.add("data/a.parquet", ids(0));
    tb.commit(1, &[("data/a.parquet", None)], |_| ());
    write_dir(t.path(), &tb.files);
    std::fs::write(t.path().join("metadata/snap-1.avro"), b"not avro").unwrap();
    let s = snap(scan(t.path()).await);
    assert!(s.dataset.meta.partial && s.assessment.partial);
    assert!(!s.assessment.assessed);
    assert_eq!(s.assessment.health_score, 0);
    let ov = report::overview(&s, None);
    assert!(!ov.assessed);
    let md = corecut_core::document::render(
        &ov,
        &corecut_core::document::DocInput::default(),
        corecut_core::document::DocFormat::Markdown,
    );
    assert!(md.contains("not assessed"), "{md}");
    assert!(!md.contains("passes every rule"), "{md}");
    // It survives the archive.
    let arc = t.path().join("x.corecut");
    let bytes = corecut_core::archive::write(&s, None).unwrap();
    corecut_core::archive::write_file(&arc, &bytes).unwrap();
    let pk = corecut_core::archive::peek(&arc).unwrap();
    assert!(!pk.assessed && pk.partial);
}

// -------------------------------------------------------- plain Parquet

fn with_ids(cols: Vec<(&str, i32, ArrayRef)>) -> Vec<u8> {
    let schema = Schema::new(
        cols.iter()
            .map(|(n, id, a)| {
                Field::new(*n, a.data_type().clone(), true)
                    .with_metadata([("PARQUET:field_id".to_string(), id.to_string())])
            })
            .collect::<Vec<_>>(),
    );
    let batch = RecordBatch::try_new(
        Arc::new(schema),
        cols.into_iter().map(|(_, _, a)| a).collect(),
    )
    .unwrap();
    let mut out = Vec::new();
    let mut w = parquet::arrow::ArrowWriter::try_new(&mut out, batch.schema(), None).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    out
}

fn ints(n: i64) -> ArrayRef {
    Arc::new(Int64Array::from((0..n).collect::<Vec<_>>()))
}

#[tokio::test]
async fn colliding_field_ids_do_not_merge_columns() {
    let t = tempfile::tempdir().unwrap();
    let names: ArrayRef = Arc::new(StringArray::from(vec!["x"; 50]));
    write_dir(
        t.path(),
        &[
            aged(
                "a.parquet",
                with_ids(vec![("id", 1, ints(50)), ("k", 9, ints(50))]),
            ),
            aged(
                "b.parquet",
                with_ids(vec![("name", 1, names), ("k", 9, ints(50))]),
            ),
        ],
    );
    let d = scan(t.path()).await;
    let id = |p: &str| {
        d.fields
            .iter()
            .find(|f| f.path == p)
            .unwrap_or_else(|| panic!("{p}"))
            .field_id
    };
    assert_ne!(id("id"), id("name"));
    // An id every file gives the same column stays.
    assert_eq!(id("k"), 9);
    let of = |i: i32| d.chunks.iter().filter(|c| c.field_id == i).count();
    assert_eq!((of(id("id")), of(id("name")), of(9)), (1, 1, 2));
}

#[tokio::test]
async fn underscore_partition_directories_are_data() {
    let t = tempfile::tempdir().unwrap();
    write_dir(
        t.path(),
        &[
            aged("_date=2026-01-02/a.parquet", ids(0)),
            aged("_temporary/b.parquet", ids(0)),
            aged("_date=2026-01-02/_c.parquet", ids(0)),
        ],
    );
    let s = snap(scan(t.path()).await);
    assert_eq!(s.assessment.totals.active_data_files, 1);
}

#[tokio::test]
async fn strings_with_nan_in_them_keep_their_bounds() {
    let t = tempfile::tempdir().unwrap();
    let names: ArrayRef = Arc::new(StringArray::from(vec!["NaNcy", "Oscar"]));
    write_dir(
        t.path(),
        &[aged(
            "a.parquet",
            parquet_gen::column_file("name", names, 10),
        )],
    );
    let d = scan(t.path()).await;
    assert!(d.chunks[0].min_sort_key.is_some());
}

// --------------------------------------------------------------- health

#[tokio::test]
async fn unreadable_footers_make_the_result_partial() {
    let t = tempfile::tempdir().unwrap();
    write_dir(
        t.path(),
        &[
            aged("a.parquet", ids(0)),
            aged("b.parquet", b"garbage, not a parquet file".to_vec()),
        ],
    );
    let (out, _) = scan_local(t.path(), &ScanOptions::default()).await;
    assert!(out.partial);
    let s = snap(out.dataset);
    // One file was read: its findings show, but half a table has no score.
    assert!(!s.assessment.assessed && s.assessment.partial);
    assert_eq!(s.assessment.unscored, Some(Unscored::Partial));
    std::fs::write(t.path().join("a.parquet"), b"garbage, not a parquet file").unwrap();
    assert!(!snap(scan(t.path()).await).assessment.assessed);
}

#[tokio::test]
async fn an_empty_table_is_assessed() {
    let t = tempfile::tempdir().unwrap();
    let mut tb = Table::new(&file_uri(t.path()));
    tb.commit(1, &[], |_| ());
    write_dir(t.path(), &tb.files);
    let s = snap(scan(t.path()).await);
    assert!(s.assessment.assessed && !s.assessment.partial);
    assert_eq!(s.assessment.health_score, 100);
}

#[tokio::test]
async fn low_findings_do_not_make_a_table_poor() {
    let t = tempfile::tempdir().unwrap();
    // Tiny, but wrong in every way the rules know: only LOW findings.
    let files: Vec<GenFile> = (0..20)
        .map(|i| {
            let v: Vec<i64> = (0..500).map(|x| (x * 7919 + i * 31) % 10_007).collect();
            aged(&format!("p{i}.parquet"), parquet_gen::int_file(&v, 3, 50))
        })
        .collect();
    write_dir(t.path(), &files);
    let s = keyed(scan(t.path()).await, "id");
    let a = &s.assessment;
    assert!(a.findings.len() >= 2, "{:?}", a.findings);
    assert!(a.findings.iter().all(|f| f.severity == Severity::Low));
    assert!(a.health_score >= 85, "{}", a.health_score);
}

// ------------------------------------------------------ footer sampling

async fn key_read(files: &[GenFile], dir: &Path) -> [(f64, usize, u64); 2] {
    write_dir(dir, files);
    let mut out = [(0.0, 0, 0); 2];
    for (o, full_footers) in out.iter_mut().zip([false, true]) {
        let opts = ScanOptions {
            full_footers,
            ..ScanOptions::default()
        };
        let d = scan_local(dir, &opts).await.0.dataset;
        assert_eq!(has_warning(&d, "W_FOOTER_SAMPLE"), !full_footers);
        let s = keyed(d, "id");
        let c = s
            .assessment
            .columns
            .iter()
            .find(|c| c.path == "id")
            .unwrap();
        let r3 = s
            .assessment
            .findings
            .iter()
            .find(|f| f.rule == corecut_core::rules::RuleId::R3)
            .map_or(0, |f| f.affected_bytes);
        *o = (c.overlap.ebsf.unwrap(), c.overlap.intervals, r3);
    }
    out
}

#[tokio::test]
async fn a_footer_sample_reads_like_all_footers() {
    let near = |[a, b]: [(f64, usize, u64); 2], what: &str| {
        assert!((a.0 / b.0 - 1.0).abs() < 0.15, "{what}: {} vs {}", a.0, b.0);
        assert!((a.1 as f64 / b.1 as f64 - 1.0).abs() < 0.05, "{what}");
        assert_eq!(a.2 == 0, b.2 == 0, "{what}: R3");
    };
    let sorted = |f: usize| (f as i64 * 40..f as i64 * 40 + 40).collect::<Vec<_>>();
    // Each file covers a tenth of the key's range.
    let wide = |f: usize| {
        (0..40)
            .map(|i| (f as i64 * 7 % 90) * 1000 + i * 250)
            .collect::<Vec<_>>()
    };
    for (what, ids, bounds) in [
        ("sorted", &sorted as &dyn Fn(usize) -> Vec<i64>, true),
        ("sorted, no bounds", &sorted, false),
        ("overlapping", &wide, true),
        ("overlapping, no bounds", &wide, false),
    ] {
        let t = tempfile::tempdir().unwrap();
        let base = file_uri(t.path());
        let files = iceberg_gen::many_files_table_with(&base, 1_500, ids, 10, bounds);
        near(key_read(&files, t.path()).await, what);
    }
}

#[test]
fn severity_bounds_the_penalty() {
    for (s, x) in [
        (Severity::Low, 0.03),
        (Severity::Medium, 0.1),
        (Severity::High, 0.2),
    ] {
        assert!((s.max_penalty() - x).abs() < 1e-12);
        assert!(Severity::from_impact(x - 1e-9) == s, "{s:?}");
    }
}

#[tokio::test]
async fn a_branch_is_followed_without_a_full_listing() {
    let t = tempfile::tempdir().unwrap();
    write_dir(t.path(), &branched(&t.path().to_string_lossy()));
    let opts = ScanOptions {
        skip_orphans: true,
        ..ScanOptions::default()
    };
    let d = scan_local(t.path(), &opts).await.0.dataset;
    let v1 = d.snapshots.iter().find(|s| s.snapshot_id == 1).unwrap();
    assert!(v1.refs.iter().any(|r| r == "feat/x"), "{:?}", v1.refs);
    assert_eq!(snap(d).assessment.totals.historical_bytes, 0);
}

/// Delta's paths are URI-encoded, absolute `file:` ones included.
#[tokio::test]
async fn delta_absolute_file_uris_are_decoded() {
    let t = tempfile::tempdir().unwrap();
    let data = ids(0);
    let log = [
        serde_json::json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
        serde_json::json!({"metaData": {"id": "t", "format": {"provider": "parquet", "options": {}},
            "schemaString": r#"{"type":"struct","fields":[{"name":"id","type":"long","nullable":true,"metadata":{}}]}"#,
            "partitionColumns": [], "configuration": {}}}),
        serde_json::json!({"add": {"path": format!("{}/a%20b.parquet", file_uri(t.path())),
            "partitionValues": {}, "size": data.len(), "modificationTime": 1, "dataChange": true}}),
    ]
    .map(|j| j.to_string())
    .join("\n");
    write_dir(
        t.path(),
        &[
            aged("a b.parquet", data),
            aged("_delta_log/00000000000000000000.json", log.into_bytes()),
        ],
    );
    let d = scan(t.path()).await;
    assert_eq!(file(&d, "a b.parquet").reachability, Reachability::Active);
    assert!(!d.meta.partial);
}
