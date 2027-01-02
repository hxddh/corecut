//! 7.0 queries: parsed, replayed on recorded bounds, predicted on the
//! layout a plan leaves.

use crate::common;

use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, Date32Array, StringArray, TimestampMicrosecondArray};
use common::scan_local;
use corecut_core::archive::Snapshot;
use corecut_core::error::CoreError;
use corecut_core::redact::Redactor;
use corecut_core::report;
use corecut_core::rules::RuleConfig;
use corecut_core::scan::ScanOptions;
use corecut_core::sim::{Curve, Measured, SimPlan};
use corecut_core::workload::{
    Query, QueryReads, ReadsBasis, parse_file, predict, reads, reason_code,
};
use corecut_testkit::{GenFile, iceberg_gen, parquet_gen, write_dir};
use parquet::basic::Compression;

async fn snap(dir: &Path) -> Snapshot {
    let (out, _) = scan_local(dir, &ScanOptions::default()).await;
    report::snapshot(out.dataset, &RuleConfig::default(), None)
}

fn q(s: &str) -> Query {
    Query::parse(s).unwrap()
}

fn units(s: &Snapshot, query: &str) -> u64 {
    reads(s, &q(query)).unwrap().units
}

fn refused(r: corecut_core::error::Result<QueryReads>) -> String {
    match r {
        Err(CoreError::Unsupported(m)) => m,
        other => panic!("expected no estimate, got {other:?}"),
    }
}

/// Bytes and row groups `lo..=hi` on column 0 reads, from the footers
/// alone: another implementation to agree with.
fn footer_reads(files: &[GenFile], lo: i64, hi: i64) -> (u64, u64) {
    let (mut bytes, mut n) = (0, 0);
    for f in files {
        for rg in parquet_gen::metadata(&f.bytes).row_groups() {
            let Some(parquet::file::statistics::Statistics::Int64(s)) = rg.column(0).statistics()
            else {
                panic!("no statistics")
            };
            if *s.min_opt().unwrap() <= hi && *s.max_opt().unwrap() >= lo {
                n += 1;
                bytes += rg
                    .columns()
                    .iter()
                    .map(|c| c.compressed_size() as u64)
                    .sum::<u64>();
            }
        }
    }
    (bytes, n)
}

#[test]
fn queries_parse_print_and_hide_their_values() {
    for (from, to, hidden) in [
        ("user_id=42", "user_id = 42", "user_id = ?"),
        (
            "ts >= '2026-01-01' and ts<2026-02-01;",
            "ts >= '2026-01-01' AND ts < '2026-02-01'",
            "ts >= ? AND ts < ?",
        ),
        (
            "\"odd name\" IN ('a''b', 'c')",
            "\"odd name\" IN ('a''b', 'c')",
            "\"odd name\" IN (?, ?)",
        ),
        (
            "a.b.c BETWEEN -1.5 AND 2e3 AND ok = true # note",
            "a.b.c BETWEEN -1.5 AND 2e3 AND ok = true",
            "a.b.c BETWEEN ? AND ? AND ok = ?",
        ),
        (
            "vector(emb, 10) AND cat = 7",
            "vector(emb, 10) AND cat = 7",
            "vector(emb, 10) AND cat = ?",
        ),
        ("`and` = 1", "\"and\" = 1", "\"and\" = ?"),
    ] {
        let p = q(from);
        assert_eq!(p.text(true), to);
        assert_eq!(p.text(false), hidden);
        // One spelling: it parses back to the same query.
        assert_eq!(Query::parse(&p.text(true)).unwrap(), p);
        assert_eq!(format!("{p:?}"), format!("Query({hidden})"));
    }
    for bad in [
        "",
        "a",
        "a = ",
        "a = 1 OR b = 2",
        "a != 1",
        "a <> 1",
        "a LIKE 'x%'",
        "a IS NULL",
        "a = 'open",
        "a = 1 b = 2",
        "a BETWEEN 1",
        "a IN ()",
        "vector(a)",
        "vector(a, 0)",
        "a = 12abc",
    ] {
        assert!(
            matches!(Query::parse(bad), Err(CoreError::InvalidArgument(_))),
            "{bad}"
        );
    }
    let v = parse_file("# mine\n\na = 1\n  b < 2  # two\n").unwrap();
    assert_eq!(v.len(), 2);
    let e = parse_file("a = 1\n\nb = 'secret' secret2\n")
        .unwrap_err()
        .to_string();
    assert!(e.contains("line 3"), "{e}");
    assert!(!e.contains("secret"), "a message repeats a value: {e}");
    assert!(parse_file("# nothing\n").is_err());
}

#[tokio::test]
async fn reads_agree_with_the_footers() {
    let t = tempfile::tempdir().unwrap();
    // Overlapping files: i*500 .. i*500+1000, row groups of 100.
    let files: Vec<GenFile> = (0..6i64)
        .map(|i| {
            let id: Vec<i64> = (0..1000).map(|r| i * 500 + r).collect();
            let uid: Vec<i64> = (0..1000).map(|r| (r * 7919) % 1000).collect();
            GenFile::new(
                &format!("p{i}.parquet"),
                parquet_gen::two_int_file(&id, &uid, 100),
            )
        })
        .collect();
    write_dir(t.path(), &files);
    let s = snap(t.path()).await;
    let (all, n) = footer_reads(&files, i64::MIN, i64::MAX);
    for (text, lo, hi) in [
        ("id = 0", 0, 0),
        ("id = 999", 999, 999),
        ("id = 1000", 1000, 1000),
        ("id = 3499", 3499, 3499),
        ("id = 3500", 3500, 3500),
        ("id < 100", i64::MIN, 99),
        ("id <= 100", i64::MIN, 100),
        ("id > 3399", 3400, i64::MAX),
        ("id >= 3399", 3399, i64::MAX),
        ("id > 99.5", 100, i64::MAX),
        ("id < 99.5", i64::MIN, 99),
        ("id BETWEEN 700 AND 800", 700, 800),
        ("id >= 700 AND id <= 800", 700, 800),
        ("id < 99999999999999999999", i64::MIN, i64::MAX),
        ("id > 99999999999999999999", 1, 0),
        ("id = 7.5", 1, 0),
    ] {
        let r = reads(&s, &q(text)).unwrap();
        let (bytes, u) = if lo > hi {
            (0, 0)
        } else {
            footer_reads(&files, lo, hi)
        };
        assert_eq!((r.bytes, r.units), (bytes, u), "{text}");
        assert_eq!(r.total_bytes, all);
        assert_eq!(r.basis, ReadsBasis::RowGroups);
        assert_eq!(r.unpruned.is_empty(), u < n, "{text}");
    }
    // Each value of an IN, and a condition that skips nothing.
    assert_eq!(units(&s, "id IN (0, 3499)"), 2);
    let r = reads(&s, &q("id = 0 AND uid = 500")).unwrap();
    assert_eq!(r.units, 1);
    let r = reads(&s, &q("uid = 500")).unwrap();
    assert!(r.units > 30, "{r:?}");

    // What is wrong with a query is an error, not a number.
    for bad in ["nope = 1", "id = 'x'", "id = true", "vector(id, 3)"] {
        let e = reads(&s, &q(bad)).unwrap_err();
        assert!(matches!(e, CoreError::InvalidArgument(_)), "{bad}: {e}");
        assert!(!e.to_string().contains("'x'"), "{e}");
    }
}

#[tokio::test]
async fn literals_follow_the_columns_type() {
    let t = tempfile::tempdir().unwrap();
    let dir = |n: &str| t.path().join(n);
    // Decimals of two scales in one column, two rows a group.
    write_dir(
        &dir("dec"),
        &[
            GenFile::new(
                "a.parquet",
                parquet_gen::decimal_file("d", &[100, 250, 300, 999], 10, 2, 2),
            ),
            GenFile::new(
                "b.parquet",
                parquet_gen::decimal_file("d", &[10_000, 20_000], 12, 3, 2),
            ),
        ],
    );
    let s = snap(&dir("dec")).await;
    assert_eq!(units(&s, "d = 2.5"), 1); // [1.00, 2.50]
    assert_eq!(units(&s, "d = 2.51"), 0);
    assert_eq!(units(&s, "d > 9.99"), 1); // [10.000, 20.000]
    assert_eq!(units(&s, "d >= 9.99"), 2);
    assert_eq!(units(&s, "d = 3.0005"), 0, "no such value at that scale");

    let day = 20_454; // 2026-01-01
    write_dir(
        &dir("date"),
        &[GenFile::new(
            "a.parquet",
            parquet_gen::column_file(
                "d",
                Arc::new(Date32Array::from(vec![day, day + 1, day + 2, day + 3])) as ArrayRef,
                2,
            ),
        )],
    );
    let s = snap(&dir("date")).await;
    assert_eq!(units(&s, "d = '2026-01-02'"), 1);
    assert_eq!(units(&s, "d < DATE '2026-01-03'"), 1);
    assert_eq!(units(&s, "d <= 2026-01-03"), 2);
    // Between two days: after the first one only.
    assert_eq!(units(&s, "d > '2026-01-02 12:00:00'"), 1);
    assert!(reads(&s, &q("d = 20454")).is_err());

    let us = i64::from(day) * 86_400_000_000;
    let ts = |tz: Option<&str>| -> ArrayRef {
        let a = TimestampMicrosecondArray::from(vec![us, us + 1_000_000, us + 2_000_000]);
        Arc::new(match tz {
            Some(z) => a.with_timezone(z),
            None => a,
        })
    };
    for (n, tz) in [("tz", Some("UTC")), ("ntz", None)] {
        write_dir(
            &dir(n),
            &[GenFile::new(
                "a.parquet",
                parquet_gen::column_file("ts", ts(tz), 1),
            )],
        );
        let s = snap(&dir(n)).await;
        assert_eq!(units(&s, "ts = '2026-01-01T00:00:01'"), 1);
        assert_eq!(units(&s, "ts > '2026-01-01'"), 2);
        let zoned = reads(&s, &q("ts = '2026-01-01T01:00:01+01:00'"));
        match tz {
            Some(_) => assert_eq!(zoned.unwrap().units, 1),
            None => assert!(zoned.is_err(), "a zone on a column without one"),
        }
    }

    // Truncated bounds stay open: nothing that may match is skipped.
    let long = |c: char, end: &str| format!("{}{end}", c.to_string().repeat(20));
    write_dir(
        &dir("str"),
        &[GenFile::new(
            "a.parquet",
            parquet_gen::strings_file_truncated(
                "s",
                &[long('a', "1"), long('b', "zz"), long('b', "y")],
                8,
            ),
        )],
    );
    let s = snap(&dir("str")).await;
    assert_eq!(units(&s, &format!("s = '{}'", long('b', "zz"))), 1);
    assert_eq!(units(&s, "s = 'c'"), 0);
    assert_eq!(units(&s, "s < 'a'"), 0);

    // A row group of nulls only holds no value a condition matches.
    write_dir(
        &dir("null"),
        &[GenFile::new(
            "a.parquet",
            nullable(vec![None, None, Some("a"), Some("b")]),
        )],
    );
    let s = snap(&dir("null")).await;
    assert_eq!(units(&s, "s >= 'a'"), 1);
}

fn nullable(v: Vec<Option<&str>>) -> Vec<u8> {
    use arrow_array::RecordBatch;
    use arrow_schema::{DataType, Field, Schema};
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
    let b = RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(v))]).unwrap();
    let props = parquet::file::properties::WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .build();
    let mut out = Vec::new();
    let mut w = parquet::arrow::ArrowWriter::try_new(&mut out, schema, Some(props)).unwrap();
    w.write(&b).unwrap();
    w.close().unwrap();
    out
}

/// `parts` partitions of `rows` shuffled ids over the same range.
fn partitioned(dir: &Path, parts: i64, rows: i64, sorted: bool) -> Vec<GenFile> {
    let mut out = Vec::new();
    for p in 0..parts {
        let ids: Vec<i64> = (0..rows)
            .map(|r| {
                let r = if sorted { r } else { (r * 7919) % rows };
                r * parts + p
            })
            .collect();
        out.push(GenFile::new(
            &format!("dt=2026-01-{:02}/a.parquet", p + 1),
            parquet_gen::keyed_file(&ids, &ids, (rows / 8) as usize),
        ));
    }
    write_dir(dir, &out);
    out
}

#[tokio::test]
async fn hive_partitions_prune_like_columns() {
    let t = tempfile::tempdir().unwrap();
    partitioned(t.path(), 4, 8000, true);
    let s = snap(t.path()).await;
    assert_eq!(units(&s, "dt = '2026-01-02'"), 8);
    assert_eq!(units(&s, "dt >= 2026-01-03"), 16);
    assert_eq!(units(&s, "dt IN ('2026-01-01', '2026-01-04')"), 16);
    assert_eq!(units(&s, "dt = '2027-01-01'"), 0);
    // One row group in every partition; one with the partition named.
    assert_eq!(units(&s, "id = 16500"), 4);
    assert_eq!(units(&s, "id = 16500 AND dt = '2026-01-02'"), 1);
}

#[tokio::test]
async fn delete_files_are_read_beside_their_data() {
    let t = tempfile::tempdir().unwrap();
    let base = common::file_uri(t.path());
    let (files, _) = iceberg_gen::reference_table_v2(&base);
    write_dir(t.path(), &files);
    let s = snap(t.path()).await;
    let all = reads(&s, &q("id >= 0")).unwrap();
    assert!(all.delete_bytes > 0, "{all:?}");
    assert_eq!(all.bytes, all.total_bytes);
    let none = reads(&s, &q("id = 100000")).unwrap();
    assert_eq!((none.bytes, none.delete_bytes), (0, 0));
}

/// The prediction is what the rewritten table then reads.
#[tokio::test]
async fn a_prediction_is_what_the_sorted_table_reads() {
    let t = tempfile::tempdir().unwrap();
    let (b, a) = (t.path().join("b"), t.path().join("a"));
    let rows = 200_000i64;
    partitioned(&b, 3, rows, false);
    let s = snap(&b).await;
    let one = s.assessment.totals.active_data_bytes / 3;
    // Two files of the plan's size a partition.
    let mb = (one / 2).div_ceil(1 << 20).max(1);
    let plan = SimPlan {
        order_by: vec!["id".into()],
        target_file_mb: mb,
        ..SimPlan::default()
    };
    let get = |text: &str| predict(&s, &plan, &q(text), None).unwrap();
    let before = reads(&s, &q("id = 300000")).unwrap();
    assert_eq!(before.units, 24, "nothing skipped before");
    let lookup = get("id = 300000");
    assert_eq!(lookup.basis, ReadsBasis::Quantiles);
    assert_eq!(lookup.units, 3, "one row group in every partition");
    let named = get("id = 300000 AND dt = '2026-01-02'");
    assert_eq!(named.units, 1);
    assert_eq!(get("id < 0").units, 0);
    // The partition alone: all of it, at most.
    let part = get("dt = '2026-01-02'");
    assert_eq!(part.basis, ReadsBasis::UpperBound);
    assert!((part.share() - 1.0 / 3.0).abs() < 0.01, "{part:?}");

    // The layout itself, written and scanned.
    let per_part = (one as f64 / (mb << 20) as f64).ceil() as i64;
    let mut out = Vec::new();
    for p in 0..3i64 {
        let ids: Vec<i64> = (0..rows).map(|r| r * 3 + p).collect();
        for (i, c) in ids.chunks((rows / per_part) as usize + 1).enumerate() {
            out.push(GenFile::new(
                &format!("dt=2026-01-{:02}/{i}.parquet", p + 1),
                parquet_gen::keyed_file(c, c, c.len()),
            ));
        }
    }
    write_dir(&a, &out);
    let after = snap(&a).await;
    for text in [
        "id = 300000",
        "id = 300000 AND dt = '2026-01-02'",
        "id BETWEEN 0 AND 100000",
        "id > 250000",
        "id IN (5, 599000)",
    ] {
        let (p, r) = (get(text), reads(&after, &q(text)).unwrap());
        assert_eq!(p.units, r.units, "{text}");
        assert!(
            (p.share() - r.share()).abs() < 0.02,
            "{text}: predicted {} actual {}",
            p.share(),
            r.share()
        );
    }
}

/// Sorting may shrink the key to nearly nothing: where it is much of the
/// table, only a sample says what is left to read.
#[tokio::test]
async fn a_wide_key_is_predicted_from_a_sample_only() {
    let t = tempfile::tempdir().unwrap();
    let ids: Vec<i64> = (0..80_000).map(|r| (r * 7919) % 80_000).collect();
    write_dir(
        t.path(),
        &[GenFile::new(
            "a.parquet",
            parquet_gen::two_int_file(&ids, &ids, 10_000),
        )],
    );
    let s = snap(t.path()).await;
    let plan = SimPlan {
        order_by: vec!["id".into()],
        target_file_mb: 1,
        ..SimPlan::default()
    };
    let why = refused(predict(&s, &plan, &q("id = 7"), None));
    assert_eq!(reason_code(&why), "wide_key", "{why}");
    let m = Measured::default();
    assert!(predict(&s, &plan, &q("id = 7"), Some(&m)).is_ok());
    // What no row group holds costs nothing, whatever its size.
    assert_eq!(predict(&s, &plan, &q("id = -5"), None).unwrap().bytes, 0);
}

#[tokio::test]
async fn no_number_where_the_metadata_cannot_tell() {
    let t = tempfile::tempdir().unwrap();
    // `7` owns 90% of the rows: every row group holds it, most start at it.
    let ids: Vec<i64> = (0..80_000)
        .map(|r| if r % 10 == 0 { r } else { 7 })
        .collect();
    write_dir(
        t.path(),
        &[GenFile::new(
            "a.parquet",
            parquet_gen::keyed_file(&ids, &ids, 10_000),
        )],
    );
    let s = snap(t.path()).await;
    let plan = |order: &[&str], curve| SimPlan {
        order_by: order.iter().map(|s| s.to_string()).collect(),
        curve,
        target_file_mb: 1,
        ..SimPlan::default()
    };
    let why = refused(predict(&s, &plan(&["id"], Curve::None), &q("id = 7"), None));
    assert!(why.contains("sample"), "{why}");
    // A range around it too; one beside it reads what the bounds say.
    refused(predict(
        &s,
        &plan(&["id"], Curve::None),
        &q("id < 100"),
        None,
    ));
    assert!(predict(&s, &plan(&["id"], Curve::None), &q("id > 100"), None).is_ok());
    let why = refused(predict(
        &s,
        &plan(&["id", "uid"], Curve::ZOrder),
        &q("id = 7"),
        None,
    ));
    assert!(why.contains("Z-order"), "{why}");

    // Ranks for bounds: a redacted archive answers no query.
    let (out, _) = scan_local(t.path(), &ScanOptions::default()).await;
    let red = Redactor::new(b"0123456789abcdef");
    let hidden = report::snapshot(out.dataset, &RuleConfig::default(), Some(&red));
    let e = reads(&hidden, &q("id = 7")).unwrap_err();
    assert!(matches!(e, CoreError::InvalidArgument(_)), "{e}");
}

/// A sample shows what bounds hide: how much of the table one value owns.
#[tokio::test]
async fn sampled_keys_carry_skew() {
    use corecut_core::Location;
    use corecut_core::probe::{ProbeCx, local::LocalReader};
    use corecut_core::sim::sample::{SampleOptions, run};
    let t = tempfile::tempdir().unwrap();
    let rows = 1_600_000i64;
    let ids: Vec<i64> = (0..rows)
        .map(|r| {
            if r % 10 == 0 {
                (r * 7919) % rows
            } else {
                rows / 2
            }
        })
        .collect();
    let uid: Vec<i64> = (0..rows)
        .map(|r| r.wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64))
        .collect();
    write_dir(
        t.path(),
        &[GenFile::new(
            "a.parquet",
            parquet_gen::two_int_file(&ids, &uid, 100_000),
        )],
    );
    let s = snap(t.path()).await;
    let plan = SimPlan {
        order_by: vec!["id".into()],
        target_file_mb: 1,
        ..SimPlan::default()
    };
    let (_, rep) = run(
        &s,
        &plan,
        &SampleOptions {
            sample_mb: 64,
            source: Some(Location::Local(t.path().to_path_buf())),
        },
        &LocalReader,
        &ProbeCx::unlimited(),
    )
    .await
    .unwrap();
    // Sampled keys are values: never in what is printed.
    assert!(!serde_json::to_string(&rep).unwrap().contains("key_sample"));
    let hot = predict(
        &s,
        &plan,
        &q(&format!("id = {}", rows / 2)),
        Some(&rep.measured),
    )
    .unwrap();
    assert_eq!(hot.basis, ReadsBasis::Sampled);
    assert!((0.88..=1.0).contains(&hot.share()), "{hot:?}");
    let cold = predict(&s, &plan, &q("id = 12345"), Some(&rep.measured)).unwrap();
    assert!(cold.share() < 0.12, "{cold:?}");
}

#[tokio::test]
async fn strings_and_quoted_columns() {
    let t = tempfile::tempdir().unwrap();
    let v: Vec<String> = (0..100).map(|i| format!("k{i:03}")).collect();
    write_dir(
        t.path(),
        &[GenFile::new(
            "a.parquet",
            parquet_gen::strings_file("odd name", &v, Compression::UNCOMPRESSED),
        )],
    );
    let s = snap(t.path()).await;
    assert_eq!(units(&s, "\"odd name\" = 'k050'"), 1);
    assert_eq!(units(&s, "\"odd name\" > 'k099'"), 0);
}

/// A large table keeps most footers unread: those files count whole, and
/// the same files are skipped.
#[tokio::test]
async fn files_known_from_manifests_count_whole() {
    let t = tempfile::tempdir().unwrap();
    let files = iceberg_gen::many_files_table(&common::file_uri(t.path()), 1200);
    write_dir(t.path(), &files);
    let fast = snap(t.path()).await;
    let (out, _) = scan_local(
        t.path(),
        &ScanOptions {
            full_footers: true,
            ..ScanOptions::default()
        },
    )
    .await;
    let full = report::snapshot(out.dataset, &RuleConfig::default(), None);
    let mut skipped = false;
    for text in ["id = 500", "id < 1000", "id >= 0", "id = -1"] {
        let (a, b) = (
            reads(&fast, &q(text)).unwrap(),
            reads(&full, &q(text)).unwrap(),
        );
        assert_eq!(a.basis, ReadsBasis::Files);
        assert_eq!(b.basis, ReadsBasis::RowGroups);
        assert_eq!(a.files, b.files, "{text}");
        assert!(
            a.bytes >= b.bytes,
            "{text}: a whole file holds its row groups"
        );
        skipped |= a.files < 1200;
    }
    assert!(skipped);
}

#[tokio::test]
async fn modelled_files_narrow_selected_columns_with_extra_bytes() {
    let t = tempfile::tempdir().unwrap();
    let files = iceberg_gen::many_files_table(&common::file_uri(t.path()), 1200);
    write_dir(t.path(), &files);
    let mut s = snap(t.path()).await;
    // Simulate a wide unplanned `payload` column (10x the table's planned chunks)
    // stored in FieldRow::extra_bytes on modelled files.
    let modelled = corecut_core::rules::modelled_files(&s.dataset);
    assert!(!modelled.is_empty());
    let id_field = s.dataset.field_by_name("id").unwrap().field_id;
    let payload_id = 9999;
    s.dataset.fields.push(corecut_core::model::FieldRow {
        field_id: payload_id,
        name: "payload".into(),
        path: "payload".into(),
        physical_type: "BYTE_ARRAY".into(),
        logical_type: Some("STRING".into()),
        key_kind: corecut_core::keycodec::KeyKind::Bytes,
        is_tombstoned: false,
        is_system_lineage: false,
        extra_bytes: 90_000 * modelled.len() as u64,
    });
    for f in &mut s.dataset.files {
        if modelled.contains(&f.file_id) {
            f.size_bytes = 100_000;
        }
    }
    for c in &mut s.dataset.chunks {
        if modelled.contains(&c.file_id) && c.field_id == id_field {
            c.compressed_bytes = 10_000;
        }
    }
    let s = report::snapshot(s.dataset, &RuleConfig::default(), None);
    let only_id = reads(&s, &q("SELECT id WHERE id >= 0")).unwrap();
    let only_payload = reads(&s, &q("SELECT payload WHERE id >= 0")).unwrap();
    let all = reads(&s, &q("id >= 0")).unwrap();
    // SELECT id must not read 100% of modelled files, and SELECT payload must
    // not report 0 bytes on modelled files.
    assert!(
        only_id.bytes < all.bytes / 2,
        "SELECT id overestimated: {only_id:?} vs {all:?}"
    );
    assert!(
        only_payload.bytes > all.bytes / 2,
        "SELECT payload underestimated (extra_bytes ignored): {only_payload:?} vs {all:?}"
    );
}

#[tokio::test]
async fn iceberg_non_identity_partition_same_name_is_not_pruned_as_identity() {
    let t = tempfile::tempdir().unwrap();
    let (files, _) = iceberg_gen::reference_table_v2(&common::file_uri(t.path()));
    write_dir(t.path(), &files);
    let base = snap(t.path()).await;
    assert!(reads(&base, &q("id = 10")).unwrap().bytes > 0);
    let id_field = base.dataset.field_by_name("id").unwrap().field_id;
    // A bucket[16] partition field named "id" (same name as the column!):
    // partition values are bucket numbers (3), NOT raw ids (10).
    let mut bucket_ds = base.dataset.clone();
    bucket_ds.meta.maintenance.partition_fields = vec![corecut_core::model::PartitionField {
        name: "id".into(),
        source_id: id_field,
        transform: "bucket[16]".into(),
    }];
    for frag in &mut bucket_ds.fragments {
        frag.partition = Some(r#"{"id":3}"#.into());
    }
    let s = report::snapshot(bucket_ds, &RuleConfig::default(), None);
    let r = reads(&s, &q("id = 10")).unwrap();
    assert!(
        r.bytes > 0,
        "non-identity bucket partition named after column must not falsely prune to 0: {r:?}"
    );
    // By contrast, an identity partition on "id" with value 3 DOES prune id = 10.
    let mut ident_ds = base.dataset;
    ident_ds.meta.maintenance.partition_fields = vec![corecut_core::model::PartitionField {
        name: "id".into(),
        source_id: id_field,
        transform: "identity".into(),
    }];
    for frag in &mut ident_ds.fragments {
        frag.partition = Some(r#"{"id":3}"#.into());
    }
    let s_id = report::snapshot(ident_ds, &RuleConfig::default(), None);
    assert_eq!(reads(&s_id, &q("id = 10")).unwrap().bytes, 0);
}
