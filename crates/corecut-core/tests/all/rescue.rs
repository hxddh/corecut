//! Verdicts on small Delta tables written by hand.

use std::path::Path;

use corecut_core::Location;
use corecut_core::error::Result;
use corecut_core::rescue::{Report, RescueOptions, State, diagnose};
use corecut_core::scan::ScanOptions;
use serde_json::json;

const META: &str = r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"x","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[],"configuration":{}}}
"#;

fn put(dir: &Path, name: &str, text: impl AsRef<[u8]>) {
    let p = dir.join(name);
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(&p, text).unwrap();
    // Old enough that no commit can be under way.
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
    let f = std::fs::File::options().write(true).open(&p).unwrap();
    f.set_modified(old).unwrap();
}

fn log(v: u64, ext: &str) -> String {
    format!("_delta_log/{v:020}.{ext}")
}

fn add(name: &str) -> String {
    let a = json!({"add": {"path": name, "partitionValues": {}, "size": 10,
        "modificationTime": 1, "dataChange": true, "stats": "{\"numRecords\":3}"}});
    format!("{a}\n")
}

fn remove(name: &str) -> String {
    let r = json!({"remove": {"path": name, "size": 10, "dataChange": true}});
    format!("{r}\n")
}

/// A checksum without the list of files, as large tables have.
fn crc(files: u64) -> String {
    let meta: Vec<serde_json::Value> = META
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    json!({"tableSizeBytes": files * 10, "numFiles": files, "domainMetadata": [],
        "protocol": meta[0]["protocol"], "metadata": meta[1]["metaData"]})
    .to_string()
}

async fn look(dir: &Path, opts: RescueOptions) -> Result<Report> {
    let at = dir.display().to_string();
    let opts = RescueOptions {
        source: at.clone(),
        destination: "/new".into(),
        ..opts
    };
    let loc = Location::parse(&at).unwrap();
    let cancel = tokio_util::sync::CancellationToken::new();
    diagnose(&loc, &opts, &ScanOptions::default(), cancel).await
}

fn table(commits: &[(u64, String)], sums: &[(u64, u64)], data: &[&str]) -> tempfile::TempDir {
    let d = tempfile::tempdir().unwrap();
    for (v, c) in commits {
        put(d.path(), &log(*v, "json"), c);
    }
    for (v, files) in sums {
        put(d.path(), &log(*v, "crc"), crc(*files));
    }
    for f in data {
        put(d.path(), f, [0u8; 10]);
    }
    d
}

fn first() -> String {
    format!("{META}{}", add("a.parquet"))
}

#[tokio::test]
async fn a_log_short_of_its_own_totals_is_not_intact() {
    let commits = [(0, first()), (1, "{\"commitInfo\":{}}\n".into())];
    let d = table(&commits, &[(0, 1), (1, 2)], &["a.parquet", "b.parquet"]);
    let r = look(d.path(), RescueOptions::default()).await.unwrap();
    assert_eq!(r.state, State::Undecided, "{r:?}");
    assert_eq!(r.fallback_version, Some(0));
    assert!(r.output.is_empty());
    let loss = RescueOptions {
        accept_loss: true,
        ..RescueOptions::default()
    };
    let r = look(d.path(), loss).await.unwrap();
    assert_eq!(
        (r.state, r.lost_files, r.lost_rows),
        (State::RowsLost, 1, None)
    );
    assert_eq!(r.output.len(), 1);
}

#[tokio::test]
async fn a_lost_commit_that_shows_nothing_is_not_guessed_at() {
    // Commit 1 replaced a by b, of the same size, and b is gone too.
    let commits = [(0, first()), (2, add("c.parquet"))];
    let d = table(&commits, &[(0, 1), (2, 2)], &["a.parquet", "c.parquet"]);
    let r = look(d.path(), RescueOptions::default()).await.unwrap();
    assert_eq!(r.state, State::Undecided, "{r:?}");
    assert!(r.blocked[0].contains("--accept-loss"), "{r:?}");
}

#[tokio::test]
async fn a_file_removed_since_shows_what_a_lost_commit_added() {
    let later = format!("{}{}", remove("b.parquet"), add("c.parquet"));
    let commits = [
        (0, first()),
        (2, "{\"commitInfo\":{}}\n".into()),
        (3, later),
    ];
    // It added b and removed nothing: a and c are left.
    let d = table(&commits, &[(2, 2), (3, 2)], &["a.parquet", "c.parquet"]);
    let r = look(d.path(), RescueOptions::default()).await.unwrap();
    assert_eq!(
        (r.state, r.files, r.rows),
        (State::Recoverable, 2, Some(6)),
        "{r:?}"
    );
    // It replaced a by b: a must not come back.
    let d = table(&commits, &[(2, 1), (3, 1)], &["a.parquet", "c.parquet"]);
    let r = look(d.path(), RescueOptions::default()).await.unwrap();
    assert_eq!(r.state, State::Undecided, "{r:?}");
}

/// Files no commit names are shown as clues, and decide nothing.
#[tokio::test]
async fn a_lost_commit_leaves_clues_and_no_verdict() {
    let commits = [(0, first()), (2, add("c.parquet"))];
    let clues = |r: &Report| -> Vec<String> {
        let clue = |n: &&String| n.starts_with("a clue");
        r.notes.iter().filter(clue).cloned().collect()
    };
    let d = table(&commits, &[], &["a.parquet", "b.parquet", "c.parquet"]);
    for (v, age) in [(0, 3000), (2, 1000)] {
        let f = std::fs::File::options()
            .write(true)
            .open(d.path().join(log(v, "json")))
            .unwrap();
        let at = std::time::SystemTime::now() - std::time::Duration::from_secs(age);
        f.set_modified(at).unwrap();
    }
    let f = std::fs::File::options()
        .write(true)
        .open(d.path().join("b.parquet"))
        .unwrap();
    let at = std::time::SystemTime::now() - std::time::Duration::from_secs(2000);
    f.set_modified(at).unwrap();
    let r = look(d.path(), RescueOptions::default()).await.unwrap();
    assert_eq!(r.state, State::Undecided, "{r:?}");
    assert!(r.output.is_empty());
    let c = clues(&r);
    assert_eq!(c.len(), 1, "{r:?}");
    assert!(c[0].contains("b.parquet") && c[0].contains("between commits 0 and 2"));

    let d = table(&commits, &[], &["a.parquet", "c.parquet"]);
    let r = look(d.path(), RescueOptions::default()).await.unwrap();
    assert_eq!((r.state, clues(&r).len()), (State::Undecided, 0), "{r:?}");
}

#[tokio::test]
async fn a_table_a_catalog_manages_is_not_called_broken() {
    let d = table(&[(0, first()), (2, add("c.parquet"))], &[], &["a.parquet"]);
    put(d.path(), "_delta_log/_staged_commits/1.uuid.json", "{}");
    let e = look(d.path(), RescueOptions::default()).await.unwrap_err();
    assert!(e.to_string().contains("catalog manages"), "{e}");
}

#[tokio::test]
async fn the_address_of_a_part_of_a_table_leads_to_the_table() {
    let d = table(&[(0, first())], &[], &["a.parquet"]);
    let up = format!("Give the directory above: {}", d.path().display());
    for part in ["_delta_log", "_delta_log/", &log(0, "json")] {
        let at = d.path().join(part);
        let e = look(&at, RescueOptions::default());
        let e = e.await.unwrap_err().to_string();
        assert!(e.ends_with(&up), "{part}: {e}");
    }
}

#[tokio::test]
async fn statistics_kept_as_columns_stay() {
    let a = r#"{"add":{"path":"a.parquet","partitionValues":{},"size":10,"modificationTime":1,"dataChange":true,"stats_parsed":{"numRecords":3,"minValues":{"id":1}}}}"#;
    let d = table(
        &[(0, format!("{META}{a}\n{}", add("gone.parquet")))],
        &[],
        &["a.parquet"],
    );
    let r = look(d.path(), RescueOptions::default()).await.unwrap();
    assert_eq!((r.state, r.rows), (State::RowsLost, Some(3)));
    let out = String::from_utf8_lossy(&r.output[0].1).into_owned();
    assert!(out.contains(r#"\"minValues\":{\"id\":1}"#), "{out}");
    assert!(!out.contains("stats_parsed"), "{out}");
}

#[tokio::test]
async fn a_commit_that_holds_less_than_it_says_is_not_intact() {
    let commit = |metrics: serde_json::Value, rest: &str| {
        let info = json!({"commitInfo": {"operationMetrics": metrics}});
        (1, format!("{info}\n{rest}"))
    };
    let state = async |c: (u64, String)| {
        let d = table(&[(0, first()), c], &[], &["a.parquet", "b.parquet"]);
        look(d.path(), RescueOptions::default())
            .await
            .unwrap()
            .state
    };
    for m in [
        json!({"numFiles": "1", "numOutputRows": "3"}),
        json!({"numAddedFiles": "1"}),
        json!({"numRemovedFiles": "2"}),
        json!({"num_added_files": 2}),
        json!({"numDeletionVectorsAdded": "1"}),
    ] {
        assert_eq!(state(commit(m.clone(), "")).await, State::Undecided, "{m}");
    }
    let whole = json!({"numFiles": "1", "numOutputRows": "3"});
    assert_eq!(state(commit(whole, &add("b.parquet"))).await, State::Intact);
    // Files without a row are written and left out.
    let none = json!({"numFiles": "1", "numOutputRows": "0"});
    assert_eq!(state(commit(none, "")).await, State::Intact);
}

#[tokio::test]
async fn a_file_that_is_in_the_table_twice_is_not_intact() {
    let marked = json!({"add": {"path": "a.parquet", "partitionValues": {}, "size": 10,
        "modificationTime": 1, "dataChange": true, "deletionVector":
        {"storageType": "i", "pathOrInlineDv": "wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L",
         "sizeInBytes": 44, "cardinality": 6}}});
    let state = async |c: String| {
        let d = table(&[(0, first()), (1, c)], &[], &["a.parquet"]);
        look(d.path(), RescueOptions::default())
            .await
            .unwrap()
            .state
    };
    assert_eq!(state(format!("{marked}\n")).await, State::Undecided);
    let whole = format!("{marked}\n{}", remove("a.parquet"));
    assert_eq!(state(whole).await, State::Intact);
}

#[tokio::test]
async fn a_thin_crc_on_an_earlier_lost_commit_preserves_later_schema_and_files() {
    // Commit 1 (lost) added b.parquet and left a thin 1.crc (no allFiles).
    // Commit 2 added a column in metaData and added c.parquet.
    let b_bytes = corecut_testkit::parquet_gen::int_file(&[1, 2, 3], 1, 3);
    let b_len = b_bytes.len() as u64;
    let meta: Vec<serde_json::Value> = META
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let v2_meta_obj = json!({
        "id": "x",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": "{\"type\":\"struct\",\"fields\":[{\"name\":\"added_col\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}",
        "partitionColumns": [],
        "configuration": {}
    });
    let v2_meta_line = json!({"metaData": v2_meta_obj}).to_string();
    let commits = [
        (0, first()),
        (2, format!("{v2_meta_line}\n{}", add("c.parquet"))),
    ];
    let d = table(&commits, &[(0, 1)], &["a.parquet", "c.parquet"]);
    put(d.path(), "b.parquet", &b_bytes);
    put(
        d.path(),
        &log(1, "crc"),
        json!({
            "tableSizeBytes": 10 + b_len,
            "numFiles": 2,
            "domainMetadata": [],
            "protocol": meta[0]["protocol"],
            "metadata": meta[1]["metaData"],
        })
        .to_string(),
    );
    put(
        d.path(),
        &log(2, "crc"),
        json!({
            "tableSizeBytes": 20 + b_len,
            "numFiles": 3,
            "domainMetadata": [],
            "protocol": meta[0]["protocol"],
            "metadata": v2_meta_obj,
        })
        .to_string(),
    );
    let r = look(d.path(), RescueOptions::default()).await.unwrap();
    assert_eq!(r.state, State::Recoverable, "{r:?}");
    assert_eq!(r.files, 3, "{r:?}");
    let out = String::from_utf8_lossy(&r.output[0].1).into_owned();
    assert!(
        out.contains("added_col"),
        "later commit schema must not be overwritten by earlier .crc: {out}"
    );
    assert!(
        out.contains("b.parquet") && out.contains("c.parquet"),
        "{out}"
    );
}

#[tokio::test]
async fn a_crc_without_domain_metadata_still_recovers() {
    let b_bytes = corecut_testkit::parquet_gen::int_file(&[1, 2, 3], 1, 3);
    let b_len = b_bytes.len() as u64;
    let meta: Vec<serde_json::Value> = META
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    // Valid Delta .crc omitting optional `domainMetadata`.
    let no_domains = json!({
        "tableSizeBytes": 10 + b_len,
        "numFiles": 2,
        "protocol": meta[0]["protocol"],
        "metadata": meta[1]["metaData"],
    })
    .to_string();
    let d = table(&[(0, first())], &[], &["a.parquet"]);
    put(d.path(), "b.parquet", &b_bytes);
    put(d.path(), &log(1, "crc"), no_domains);
    let r = look(d.path(), RescueOptions::default()).await.unwrap();
    assert_eq!(r.state, State::Recoverable, "{r:?}");
    assert_eq!(r.files, 2, "{r:?}");
}

#[tokio::test]
async fn a_zero_action_cut_commit_is_not_called_intact_even_with_matching_crc() {
    // CoW UPDATE replacing a.parquet with an equal-size file, truncated right
    // after commitInfo so 0 add/remove actions remain while 1.crc still has
    // numFiles=1, tableSizeBytes=10.
    let info = json!({"commitInfo": {"operationMetrics": {
        "numAddedFiles": "1",
        "numRemovedFiles": "1",
    }}});
    let commits = [(0, first()), (1, format!("{info}\n"))];
    let d = table(&commits, &[(0, 1), (1, 1)], &["a.parquet"]);
    let r = look(d.path(), RescueOptions::default()).await.unwrap();
    assert_eq!(r.state, State::Undecided, "{r:?}");
    assert_eq!(r.fallback_version, Some(0));
}

#[tokio::test]
async fn a_cut_dv_commit_is_not_called_intact_when_crc_omits_deleted_rows() {
    // DV DELETE updating 2 files, truncated after the first, and 1.crc lacks
    // numDeletedRecordsOpt so totals alone would still agree.
    let info = json!({"commitInfo": {"operationMetrics": {
        "numDeletionVectorsAdded": "2",
    }}});
    let dv_add = json!({"add": {"path": "a.parquet", "partitionValues": {}, "size": 10,
        "modificationTime": 1, "dataChange": true, "deletionVector":
        {"storageType": "i", "pathOrInlineDv": "wi5b=000010000siXQKl0rr91000f55c8Xg0@@D72lkbi5=-{L",
         "sizeInBytes": 44, "cardinality": 1}}});
    let commits = [
        (0, format!("{META}{}{}", add("a.parquet"), add("b.parquet"))),
        (1, format!("{info}\n{dv_add}\n{}", remove("a.parquet"))),
    ];
    let d = table(&commits, &[(0, 2), (1, 2)], &["a.parquet", "b.parquet"]);
    let r = look(d.path(), RescueOptions::default()).await.unwrap();
    assert_eq!(r.state, State::Undecided, "{r:?}");
    assert_eq!(r.fallback_version, Some(0));
}

#[tokio::test]
async fn lance_rescue_drops_indexes_covering_lost_fragments_and_flags_external_indexes() {
    use corecut_proto::file::Field;
    use corecut_proto::table::{DataFile, DataFragment, IndexFile, IndexMetadata, Manifest, Uuid};
    use corecut_testkit::lance_gen::{manifest_file, v2_file, v2_manifest_name};
    use prost::Message as _;

    let data_bytes = v2_file(&[vec![16]], 4, &[(0, "id")], (2, 0)).bytes;
    let mut bm0 = Vec::new();
    roaring::RoaringBitmap::from_iter([0u32])
        .serialize_into(&mut bm0)
        .unwrap();
    let mut bm1 = Vec::new();
    roaring::RoaringBitmap::from_iter([1u32])
        .serialize_into(&mut bm1)
        .unwrap();
    let u0 = vec![1u8; 16];
    let u1 = vec![2u8; 16];
    let idx0 = IndexMetadata {
        uuid: Some(Uuid { uuid: u0 }),
        fields: vec![0],
        name: "idx_frag0".into(),
        dataset_version: 1,
        fragment_bitmap: bm0,
        files: vec![IndexFile {
            path: "index.idx".into(),
            size_bytes: 4,
        }],
        ..Default::default()
    };
    let idx1 = IndexMetadata {
        uuid: Some(Uuid { uuid: u1 }),
        fields: vec![0],
        name: "idx_frag1".into(),
        dataset_version: 1,
        fragment_bitmap: bm1,
        files: vec![IndexFile {
            path: "index.idx".into(),
            size_bytes: 4,
        }],
        ..Default::default()
    };
    let m = Manifest {
        fields: vec![Field {
            r#type: corecut_proto::file::field_type::LEAF,
            id: 0,
            parent_id: -1,
            name: "id".into(),
            logical_type: "int64".into(),
            nullable: true,
            ..Default::default()
        }],
        fragments: vec![
            DataFragment {
                id: 0,
                files: vec![DataFile {
                    path: "f0.lance".into(),
                    fields: vec![0],
                    file_size_bytes: data_bytes.len() as u64,
                    file_major_version: 2,
                    file_minor_version: 0,
                    ..Default::default()
                }],
                physical_rows: 4,
                ..Default::default()
            },
            DataFragment {
                id: 1,
                files: vec![DataFile {
                    path: "f1.lance".into(),
                    fields: vec![0],
                    file_size_bytes: data_bytes.len() as u64,
                    file_major_version: 2,
                    file_minor_version: 0,
                    ..Default::default()
                }],
                physical_rows: 4,
                ..Default::default()
            },
        ],
        version: 1,
        ..Default::default()
    };
    let d = tempfile::tempdir().unwrap();
    put(
        d.path(),
        &v2_manifest_name(1),
        manifest_file(&m, &[idx0, idx1]),
    );
    // Drop f0.lance so fragment 0 is lost while fragment 1 survives.
    put(d.path(), "data/f1.lance", &data_bytes);
    put(
        d.path(),
        "_indices/01010101-0101-0101-0101-010101010101/index.idx",
        b"idx0",
    );
    put(
        d.path(),
        "_indices/02020202-0202-0202-0202-020202020202/index.idx",
        b"idx1",
    );
    let r = look(d.path(), RescueOptions::default()).await.unwrap();
    assert_eq!(r.state, State::RowsLost, "{r:?}");
    assert!(
        r.notes.iter().any(|n| n.contains("idx_frag0")),
        "expected note about dropped stale index: {:?}",
        r.notes
    );
    // Decode the rescued manifest's index section: idx_frag0 must be gone,
    // idx_frag1 must remain.
    let (_, manifest_bytes) = r
        .output
        .iter()
        .find(|(k, _)| k.ends_with(".manifest"))
        .unwrap();
    let tail_pos = u64::from_le_bytes(
        manifest_bytes[manifest_bytes.len() - 16..manifest_bytes.len() - 8]
            .try_into()
            .unwrap(),
    ) as usize;
    let mlen =
        u32::from_le_bytes(manifest_bytes[tail_pos..tail_pos + 4].try_into().unwrap()) as usize;
    let rescued = Manifest::decode(&manifest_bytes[tail_pos + 4..tail_pos + 4 + mlen]).unwrap();
    let sec_pos = rescued.index_section.expect("idx_frag1 should be kept") as usize;
    let slen =
        u32::from_le_bytes(manifest_bytes[sec_pos..sec_pos + 4].try_into().unwrap()) as usize;
    let sec = corecut_proto::table::IndexSection::decode(
        &manifest_bytes[sec_pos + 4..sec_pos + 4 + slen],
    )
    .unwrap();
    let names: Vec<&str> = sec.indices.iter().map(|i| i.name.as_str()).collect();
    assert_eq!(names, ["idx_frag1"]);

    // Now verify an external unreachable index (unfollowed web URL base path)
    // increments `unchecked` and never reports `Intact`.
    let mut m_ext = m.clone();
    m_ext.fragments.remove(0);
    m_ext.base_paths.push(corecut_proto::table::BasePath {
        id: 7,
        name: Some("ext".into()),
        path: "https://other.example/lance".into(),
        is_dataset_root: true,
    });
    let ext_idx = IndexMetadata {
        uuid: Some(Uuid {
            uuid: vec![3u8; 16],
        }),
        fields: vec![0],
        name: "idx_ext".into(),
        dataset_version: 1,
        base_id: Some(7),
        files: vec![IndexFile {
            path: "index.idx".into(),
            size_bytes: 4,
        }],
        ..Default::default()
    };
    let d2 = tempfile::tempdir().unwrap();
    put(
        d2.path(),
        &v2_manifest_name(1),
        manifest_file(&m_ext, &[ext_idx]),
    );
    put(d2.path(), "data/f1.lance", &data_bytes);
    let r2 = look(d2.path(), RescueOptions::default()).await.unwrap();
    assert_eq!(r2.state, State::Unchecked, "{r2:?}");
    assert!(r2.unchecked >= 1, "{r2:?}");
}

#[tokio::test]
async fn iceberg_v3_rebuilt_manifest_uses_added_status_for_row_lineage() {
    use apache_avro::{Reader, Schema, Writer, types::Value};
    use corecut_testkit::{iceberg_gen::metadata_with, parquet_gen};

    let d = tempfile::tempdir().unwrap();
    let base = d.path().display().to_string();
    let data = parquet_gen::int_file(&(0..50).collect::<Vec<_>>(), 2, 50);
    let data_len = data.len();
    put(d.path(), "data/d.parquet", &data);

    // Write a counted v3 manifest list referencing a missing data manifest so
    // rescue must rebuild it via fresh_manifest().
    let list_schema = Schema::parse_str(
        r#"{
          "type": "record",
          "name": "manifest_file",
          "fields": [
            {"name": "manifest_path", "type": "string", "field-id": 500},
            {"name": "manifest_length", "type": "long", "field-id": 501},
            {"name": "partition_spec_id", "type": "int", "field-id": 502},
            {"name": "content", "type": "int", "field-id": 517},
            {"name": "sequence_number", "type": "long", "field-id": 515},
            {"name": "min_sequence_number", "type": "long", "field-id": 516},
            {"name": "added_snapshot_id", "type": "long", "field-id": 503},
            {"name": "added_files_count", "type": "int", "field-id": 504},
            {"name": "existing_files_count", "type": "int", "field-id": 505},
            {"name": "deleted_files_count", "type": "int", "field-id": 506},
            {"name": "added_rows_count", "type": "long", "field-id": 512},
            {"name": "existing_rows_count", "type": "long", "field-id": 513},
            {"name": "deleted_rows_count", "type": "long", "field-id": 514},
            {"name": "first_row_id", "type": ["null", "long"], "default": null, "field-id": 520}
          ]
        }"#,
    )
    .unwrap();
    let mut w = Writer::new(&list_schema, Vec::new()).unwrap();
    w.append_value(Value::Record(vec![
        (
            "manifest_path".into(),
            Value::String(format!("{base}/metadata/md.avro")),
        ),
        ("manifest_length".into(), Value::Long(512)),
        ("partition_spec_id".into(), Value::Int(0)),
        ("content".into(), Value::Int(0)),
        ("sequence_number".into(), Value::Long(1)),
        ("min_sequence_number".into(), Value::Long(1)),
        ("added_snapshot_id".into(), Value::Long(7)),
        ("added_files_count".into(), Value::Int(1)),
        ("existing_files_count".into(), Value::Int(0)),
        ("deleted_files_count".into(), Value::Int(0)),
        ("added_rows_count".into(), Value::Long(50)),
        ("existing_rows_count".into(), Value::Long(0)),
        ("deleted_rows_count".into(), Value::Long(0)),
        (
            "first_row_id".into(),
            Value::Union(1, Box::new(Value::Long(0))),
        ),
    ]))
    .unwrap();
    let list_bytes = w.into_inner().unwrap();
    put(d.path(), "metadata/snap-7.avro", &list_bytes);

    let snap = json!({
        "snapshot-id": 7,
        "sequence-number": 1,
        "timestamp-ms": 1_700_000_000_000i64,
        "manifest-list": format!("{base}/metadata/snap-7.avro"),
        "schema-id": 0,
        "first-row-id": 0,
        "added-rows": 50,
        "summary": {
            "operation": "append",
            "total-data-files": "1",
            "total-records": "50",
            "total-files-size": data_len.to_string(),
        }
    });
    let md_bytes = metadata_with(&base, 3, vec![snap], 7, |md| {
        md["last-sequence-number"] = json!(1);
        md["next-row-id"] = json!(50);
    });
    put(d.path(), "metadata/00001-9f8e.metadata.json", &md_bytes);

    let opts = RescueOptions {
        source: base.clone(),
        destination: "/new".into(),
        ..RescueOptions::default()
    };
    let loc = Location::parse(&base).unwrap();
    let scan = ScanOptions {
        metadata: Some(format!("{base}/metadata/00001-9f8e.metadata.json")),
        ..ScanOptions::default()
    };
    let cancel = tokio_util::sync::CancellationToken::new();
    let r = diagnose(&loc, &opts, &scan, cancel).await.unwrap();
    assert_eq!(r.state, State::Recoverable, "{r:?}");

    // Inspect the newly written manifest list and data manifest.
    let (_, out_list_bytes) = r
        .output
        .iter()
        .find(|(k, _)| k.starts_with("metadata/snap-") && k.ends_with(".avro"))
        .expect("new manifest list");
    let list_rows: Vec<Value> = Reader::new(&out_list_bytes[..])
        .unwrap()
        .map(std::result::Result::unwrap)
        .collect();
    let data_list_row = list_rows
        .iter()
        .find_map(|v| match v {
            Value::Record(fields) => {
                let is_data = fields
                    .iter()
                    .any(|(k, val)| k == "content" && matches!(val, Value::Int(0)));
                is_data.then_some(fields)
            }
            _ => None,
        })
        .expect("data manifest row");
    let field_val = |fields: &[(String, Value)], name: &str| {
        fields
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
    };
    assert_eq!(
        field_val(data_list_row, "added_files_count"),
        Some(Value::Int(1))
    );
    assert_eq!(
        field_val(data_list_row, "existing_files_count"),
        Some(Value::Int(0))
    );
    assert_eq!(
        field_val(data_list_row, "added_rows_count"),
        Some(Value::Long(50))
    );
    let (_, manifest_bytes) = r
        .output
        .iter()
        .find(|(k, _)| k.contains("-m") && k.ends_with(".avro"))
        .expect("rebuilt data manifest");
    let entries: Vec<Value> = Reader::new(&manifest_bytes[..])
        .unwrap()
        .map(std::result::Result::unwrap)
        .collect();
    assert_eq!(entries.len(), 1);
    let Value::Record(fields) = &entries[0] else {
        panic!("expected manifest entry record");
    };
    assert_eq!(
        field_val(fields, "status"),
        Some(Value::Int(1)),
        "v3 rebuilt entry without first_row_id must be ADDED (1), not EXISTING (0)"
    );
}

#[tokio::test]
async fn verify_treats_access_denied_on_listed_file_as_unchecked() {
    use async_trait::async_trait;
    use bytes::Bytes;
    use corecut_core::error::CoreError;
    use corecut_core::probe::{Budget, ListEntry, ProbeCx, RangeReader, SuffixRead};
    use corecut_core::rescue::diagnose_with;
    use std::ops::Range;

    #[derive(Debug)]
    struct DeniedDataReader {
        commit: Bytes,
    }

    #[async_trait]
    impl RangeReader for DeniedDataReader {
        async fn get_suffix(&self, key: &str, _n: u64, _cx: &ProbeCx) -> Result<SuffixRead> {
            if key.ends_with(".json") {
                Ok(SuffixRead {
                    bytes: self.commit.clone(),
                    total_size: self.commit.len() as u64,
                    etag: None,
                })
            } else {
                Err(CoreError::AccessDenied("KMS key denied".into()))
            }
        }
        async fn get_range(
            &self,
            key: &str,
            range: Range<u64>,
            _if_match: Option<&str>,
            _cx: &ProbeCx,
        ) -> Result<Bytes> {
            if key.ends_with(".json") {
                let s = range.start as usize;
                let e = (range.end as usize).min(self.commit.len());
                Ok(self.commit.slice(s..e))
            } else {
                Err(CoreError::AccessDenied("KMS key denied".into()))
            }
        }
        async fn list_prefix(&self, _prefix: &str, _cx: &ProbeCx) -> Result<Vec<ListEntry>> {
            Ok(vec![
                ListEntry {
                    key: "t/_delta_log/00000000000000000000.json".into(),
                    size: self.commit.len() as u64,
                    mtime_ms: Some(1_000),
                    etag: None,
                },
                // Listed with a different size so verify() probes it via
                // get_suffix, which returns AccessDenied (e.g. KMS denied).
                ListEntry {
                    key: "t/a.parquet".into(),
                    size: 12,
                    mtime_ms: Some(1_000),
                    etag: None,
                },
            ])
        }
    }

    let loc = Location::parse("s3://b/t").unwrap();
    let reader = DeniedDataReader {
        commit: Bytes::from(first()),
    };
    let cx = ProbeCx::new(
        Budget::unlimited(),
        tokio_util::sync::CancellationToken::new(),
    );
    let r = diagnose_with(
        &loc,
        &reader,
        &RescueOptions::default(),
        &ScanOptions::default(),
        &cx,
    )
    .await
    .unwrap();
    assert_eq!(r.state, State::Unchecked, "{r:?}");
    assert_eq!(r.unchecked, 1, "{r:?}");
    assert_eq!(r.lost_files, 0, "{r:?}");
}
