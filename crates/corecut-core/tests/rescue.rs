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
