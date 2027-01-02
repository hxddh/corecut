//! 7.0 hardening: each test is a way in that was open before.

use crate::common;

use std::io::{Cursor, Read, Write};
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, DictionaryArray, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use common::scan_local;
use corecut_core::archive::{self, RankSort};
use corecut_core::error::CoreError;
use corecut_core::location::{Location, parse_endpoint};
use corecut_core::probe::http::HttpReader;
use corecut_core::probe::local::ConfinedLocalReader;
use corecut_core::probe::{ProbeCx, RangeReader, StoreOptions};
use corecut_core::redact::{Redactor, scrub};
use corecut_core::rules::RuleConfig;
use corecut_core::scan::ScanOptions;
use corecut_core::sql::check_statement;
use corecut_core::{catalog, report};
use corecut_testkit::mock_s3::MockS3;
use corecut_testkit::{GenFile, iceberg_gen, parquet_gen, write_dir};
use sha2::{Digest, Sha256};

#[test]
fn a_bucket_name_cannot_name_another_host() {
    for bad in [
        "s3://evil%2Ecom:x/k",
        "s3://127%2E0%2E0%2E1:x/k",
        "s3://user@evil/k",
        "s3://evil:80/k",
        "s3://a b/k",
        "s3://a..b/k",
        "s3://.a/k",
        "s3://a-/k",
        "s3://127.0.0.1/k",
        "s3://bücher/k",
        "s3a://a?x/k",
    ] {
        assert!(
            matches!(Location::parse(bad), Err(CoreError::InvalidUri(_))),
            "{bad}"
        );
    }
    for ok in ["s3://b/k", "s3://my.data-1/k", "s3://Old_Bucket/k"] {
        assert!(Location::parse(ok).is_ok(), "{ok}");
    }
    // The reader checks for itself: a bucket need not come from `parse`.
    assert!(HttpReader::s3("evil%2Ecom:x", &StoreOptions::default()).is_err());
}

#[test]
fn an_endpoint_is_a_plain_http_url() {
    for bad in [
        "http:127.0.0.1:18080",
        "http:/127.0.0.1",
        "https:\\\\127.0.0.1",
        "127.0.0.1:9000",
        "localhost:9000",
        "ftp://h",
        "https://key:secret@h",
        "https://h/?x=1",
        "https://",
    ] {
        assert!(parse_endpoint(bad).is_err(), "{bad}");
    }
    assert!(parse_endpoint(" http://127.0.0.1:9000 ").is_ok());
}

const TABLE: &str = "api/v1/wh/namespaces/sales/tables/orders";

/// A catalog that names `endpoint`, with keys for it or not.
async fn catalog_naming(endpoint: &str, keys: bool) -> (MockS3, String) {
    let s3 = MockS3::start().await;
    let keys = if keys {
        r#""s3.access-key-id":"VENDED","s3.secret-access-key":"s","#
    } else {
        ""
    };
    s3.put_json(
        TABLE,
        None,
        &format!(
            r#"{{"metadata-location":"s3://bkt/t/metadata/v1.metadata.json",
                "metadata":{{"location":"s3://bkt/t"}},
                "config":{{{keys}"s3.endpoint":"{endpoint}"}}}}"#
        ),
    );
    let url = format!("{}/{TABLE}", s3.endpoint());
    (s3, url)
}

#[tokio::test]
async fn a_catalogs_endpoint_never_gets_the_users_own_keys() {
    let store = "https://store.example.com";
    let (_s3, url) = catalog_naming(store, false).await;
    // Own keys (environment or a profile): an error that says what to do.
    for profile in [None, Some("work".to_string())] {
        let mut opts = ScanOptions::default();
        opts.store.profile = profile;
        let e = catalog::locate(&url, None, &mut opts).await.unwrap_err();
        assert!(e.to_string().contains("--endpoint"), "{e}");
        assert_eq!(opts.store.endpoint, None);
    }
    // Unsigned: nothing to steal.
    let mut opts = ScanOptions::default();
    opts.store.anonymous = true;
    catalog::locate(&url, None, &mut opts).await.unwrap();
    assert_eq!(
        opts.store.endpoint.as_deref(),
        Some("https://store.example.com/")
    );
    // The user's own endpoint wins, and AWS's is where the keys go anyway.
    let mut opts = ScanOptions::default();
    opts.store.endpoint = Some("https://mine.example.com".into());
    catalog::locate(&url, None, &mut opts).await.unwrap();
    assert_eq!(
        opts.store.endpoint.as_deref(),
        Some("https://mine.example.com")
    );
    let (_s3, url) = catalog_naming("https://s3.eu-west-1.amazonaws.com", false).await;
    let mut opts = ScanOptions::default();
    catalog::locate(&url, None, &mut opts).await.unwrap();
    assert_eq!(opts.store.endpoint, None);

    // Its own keys go to its own store; a profile scan still does not.
    let (_s3, url) = catalog_naming(store, true).await;
    let mut opts = ScanOptions::default();
    catalog::locate(&url, None, &mut opts).await.unwrap();
    assert!(opts.store.vended.is_some());
    assert_eq!(
        opts.store.endpoint.as_deref(),
        Some("https://store.example.com/")
    );
    let mut opts = ScanOptions::default();
    opts.store.profile = Some("work".into());
    assert!(catalog::locate(&url, None, &mut opts).await.is_err());
}

#[test]
fn the_statement_gate_reads_sql_as_duckdb_does() {
    for bad in [
        r"SELECT E'\''; CREATE TABLE z AS SELECT 1; --'",
        r"SELECT e'\\\''; DROP TABLE files; --'",
        r"SELECT 1e'\''; DROP TABLE files; --'",
        "SELECT 1 -- x\r; DROP TABLE files",
        "SELECT $1$ ; DROP TABLE files; SELECT $1$",
        "WITH a AS (SELECT 1) INSERT INTO chunks SELECT * FROM chunks",
        "WITH a(x) AS (SELECT 1), b AS (SELECT ')') DELETE FROM files",
        "with a as materialized (select 1) update files set path = ''",
        "EXPLAIN ANALYZE WITH a AS (SELECT 1) DELETE FROM files",
        "EXPLAIN (ANALYZE) COPY (SELECT 1) TO '/tmp/x'",
        "EXPLAIN (FORMAT json) INSERT INTO files SELECT * FROM files",
    ] {
        assert!(
            matches!(check_statement(bad), Err(CoreError::SqlForbidden(_))),
            "{bad}"
        );
    }
    for ok in [
        r"SELECT E'it\'s; fine'",
        r"SELECT 'c:\'; ",
        "SELECT 'a;b', \"x;y\", $$ ; $$, $t$ ; $t$ -- ;",
        "WITH a AS (SELECT 1) SELECT * FROM a",
        "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3) FROM t",
        "WITH a(x) AS NOT MATERIALIZED (SELECT 1), b AS (SELECT 2) (SELECT * FROM a) UNION SELECT * FROM b",
        "WITH a AS (SELECT 1 AS delete) SELECT delete FROM a",
        "EXPLAIN SELECT 1",
        "EXPLAIN ANALYZE SELECT 1",
        "EXPLAIN (ANALYZE, FORMAT json) SELECT 1",
        "(SELECT 1) UNION (SELECT 2)",
    ] {
        assert!(
            check_statement(ok).is_ok(),
            "{ok}: {:?}",
            check_statement(ok)
        );
    }
}

async fn small_archive() -> Vec<u8> {
    let d = tempfile::tempdir().unwrap();
    write_dir(
        d.path(),
        &[GenFile::new("a.parquet", parquet_gen::dictionary_file(50))],
    );
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    archive::write(
        &report::snapshot(out.dataset, &RuleConfig::default(), None),
        None,
    )
    .unwrap()
}

/// `src` with `table` replaced, its manifest made to match.
fn with_table(src: &[u8], table: &str, bytes: Vec<u8>) -> Vec<u8> {
    let mut zip = zip::ZipArchive::new(Cursor::new(src.to_vec())).unwrap();
    let path = format!("tables/{table}.parquet");
    let mut out = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let stored =
        zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);
    for i in 0..zip.len() {
        let mut f = zip.by_index(i).unwrap();
        let name = f.name().unwrap().to_string();
        let mut b = Vec::new();
        f.read_to_end(&mut b).unwrap();
        if name == path {
            b = bytes.clone();
        } else if name == "manifest.json" {
            let mut m: serde_json::Value = serde_json::from_slice(&b).unwrap();
            for e in m["entries"].as_array_mut().unwrap() {
                if e["path"] == path.as_str() {
                    e["size"] = bytes.len().into();
                    e["sha256"] = hex::encode(Sha256::digest(&bytes)).into();
                }
            }
            b = serde_json::to_vec(&m).unwrap();
        }
        out.start_file(name.as_str(), stored).unwrap();
        out.write_all(&b).unwrap();
    }
    out.finish().unwrap().into_inner()
}

/// A `fragments` table of `rows` rows that all share one partition string.
fn one_string_many_rows(rows: usize, len: usize) -> Vec<u8> {
    let dict = |v: &str| {
        Arc::new(DictionaryArray::new(
            Int32Array::from(vec![0; rows]),
            Arc::new(StringArray::from(vec![v])),
        )) as ArrayRef
    };
    let n = |v: u64| Arc::new(arrow_array::UInt64Array::from(vec![v; rows])) as ArrayRef;
    let text = DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8));
    let schema = Arc::new(Schema::new(vec![
        Field::new("fragment_id", DataType::UInt64, true),
        Field::new("partition", text, true),
        Field::new("row_count", DataType::UInt64, true),
        Field::new("deleted_rows", DataType::UInt64, true),
        Field::new("has_index_coverage", DataType::Boolean, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            n(1),
            dict(&"x".repeat(len)),
            n(1),
            n(0),
            Arc::new(arrow_array::BooleanArray::from(vec![None; rows])),
        ],
    )
    .unwrap();
    let mut out = Vec::new();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_compression(parquet::basic::Compression::ZSTD(Default::default()))
        .build();
    let mut w = parquet::arrow::ArrowWriter::try_new(&mut out, schema, Some(props)).unwrap();
    w.write(&batch).unwrap();
    w.close().unwrap();
    out
}

/// Not a test of its own: [`a_repeated_string_is_budgeted_before_it_is_copied`]
/// runs it in a process with little memory.
#[test]
#[ignore = "run by a_repeated_string_is_budgeted_before_it_is_copied"]
fn open_the_bomb() {
    let p = std::env::var("CORECUT_TEST_BOMB").unwrap();
    let e = archive::open(Path::new(&p), 64 << 20).unwrap_err();
    assert!(matches!(e, CoreError::ArchiveTooLarge { .. }), "{e}");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_repeated_string_is_budgeted_before_it_is_copied() {
    let base = small_archive().await;
    // 60,000 rows of one 30 KB string: 1.8 GB decoded, a few KB stored.
    let bomb = with_table(&base, "fragments", one_string_many_rows(60_000, 30_000));
    assert!(bomb.len() < 1 << 20, "{}", bomb.len());
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("bomb.corecut");
    std::fs::write(&p, bomb).unwrap();
    let out = std::process::Command::new("/bin/sh")
        .args(["-c", "ulimit -c 0; ulimit -v 1000000 && exec \"$0\" --exact v7_0_security::open_the_bomb --ignored --test-threads 1"])
        .arg(std::env::current_exe().unwrap())
        .env("CORECUT_TEST_BOMB", &p)
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && text.contains("1 passed"),
        "{text}{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[tokio::test]
async fn rows_are_budgeted_by_what_they_take_in_memory() {
    let base = small_archive().await;
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("rows.corecut");
    let rows = 200_000;
    std::fs::write(
        &p,
        with_table(&base, "fragments", one_string_many_rows(rows, 1)),
    )
    .unwrap();
    // The rows alone, before their strings.
    let needs = (rows * std::mem::size_of::<corecut_core::model::FragmentRow>()) as u64;
    assert!(matches!(
        archive::open(&p, needs),
        Err(CoreError::ArchiveTooLarge { .. })
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn ranking_opens_only_what_the_caller_allows() {
    let t = tempfile::tempdir().unwrap();
    let hist = t.path().join("hist");
    std::fs::create_dir_all(&hist).unwrap();
    let secret = t.path().join("secret.corecut");
    std::fs::write(&secret, small_archive().await).unwrap();
    std::os::unix::fs::symlink(&secret, hist.join("x.corecut")).unwrap();
    let all = archive::rank_dir(&hist, RankSort::Waste).unwrap();
    assert_eq!(all.len(), 1, "a person's own links are followed");
    let root = hist.canonicalize().unwrap();
    let inside = |p: &Path| p.canonicalize().is_ok_and(|p| p.starts_with(&root));
    let some = archive::rank_dir_where(&hist, RankSort::Waste, &inside).unwrap();
    assert!(some.is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn outside_the_roots_existing_and_missing_look_the_same() {
    let t = tempfile::tempdir().unwrap();
    let root = t.path().join("root");
    std::fs::create_dir_all(root.join("sub")).unwrap();
    std::fs::write(t.path().join("there"), b"x").unwrap();
    std::os::unix::fs::symlink(t.path().join("gone"), root.join("dangling")).unwrap();
    let r = ConfinedLocalReader::new(std::slice::from_ref(&root));
    let cx = ProbeCx::unlimited();
    let code = |p: String| {
        let (r, cx) = (r.clone(), &cx);
        async move { r.get_suffix(&p, 4, cx).await.unwrap_err().code() }
    };
    let base = t.path().display().to_string();
    for p in [
        format!("{base}/there"),
        format!("{base}/gone"),
        format!("{base}/gone/deeper"),
        format!("{base}/root/../gone"),
        format!("{base}/root/none/../../gone"),
        format!("{base}/root/dangling"),
        format!("{base}/root/dangling/x"),
        "/no/such/place".into(),
    ] {
        assert_eq!(code(p.clone()).await, "E_ACCESS_DENIED", "{p}");
    }
    assert_eq!(code(format!("{base}/root/sub/none")).await, "E_NOT_FOUND");
}

#[test]
fn more_secret_parameters_are_scrubbed() {
    for name in [
        "auth",
        "AUTH",
        "security-token",
        "x-oss-security-token",
        "sas",
        "Policy",
        "jwt",
        "id_token",
        "refreshToken",
        "client_secret",
        "api_key",
        "X-Api-Key",
        "password",
        "%61uth",
        "sec%75rity-token",
        "x-ms-signature",
    ] {
        let s = scrub(&format!("https://h/k?{name}=HUSH"));
        assert!(!s.contains("HUSH"), "{s}");
    }
    let kept = "https://h/k?partNumber=1&versionId=abc&tokenizer=bpe";
    assert_eq!(scrub(kept), kept);
}

#[tokio::test]
async fn redaction_keeps_no_free_text() {
    let d = tempfile::tempdir().unwrap();
    let (files, _) = iceberg_gen::reference_table_v2(&common::file_uri(d.path()));
    write_dir(d.path(), &files);
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let mut ds = out.dataset;
    ds.snapshots[0].operation = Some("backfill for ACME".into());
    ds.snapshots[1].operation = Some("append".into());
    ds.files[0].path = "data/part-0.acmecorp".into();
    ds.files[1].path = "data/part-1.PARQUET".into();
    let snap = report::snapshot(ds, &RuleConfig::default(), Some(&Redactor::new(b"s")));
    let ops: Vec<_> = snap
        .dataset
        .snapshots
        .iter()
        .map(|s| s.operation.as_deref().unwrap_or_default())
        .collect();
    assert_eq!(&ops[..2], ["other", "append"]);
    assert!(!snap.dataset.files[0].path.contains("acme"));
    assert!(snap.dataset.files[1].path.ends_with(".PARQUET"));
}
