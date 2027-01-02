//! Parquet golden corpus: dictionary false-positive guard, real degradation,
//! ordering, wide footers, encryption, page index and directory semantics.

use crate::common;

use std::sync::Arc;

use common::{file, has_warning, scan_local};
use corecut_core::formats::parquet::{self, read_page_index};
use corecut_core::model::{Encryption, ProbeStatus};
use corecut_core::probe::ProbeCx;
use corecut_core::probe::local::LocalReader;
use corecut_core::probe::tail::{FetchOpts, WindowCalibrator, fetch_tail};
use corecut_core::scan::ScanOptions;
use corecut_core::thrift_lite;
use corecut_testkit::{GenFile, parquet_gen, write_dir};

fn tag_chunks(out: &corecut_core::scan::ScanOutput) -> Vec<&corecut_core::model::ChunkRow> {
    let tag = out
        .dataset
        .field_by_name("tag")
        .or_else(|| out.dataset.field_by_name("payload"))
        .expect("field");
    out.dataset
        .chunks
        .iter()
        .filter(|c| c.field_id == tag.field_id)
        .collect()
}

#[tokio::test]
async fn dictionary_without_encoding_stats_is_not_degradation() {
    let d = tempfile::tempdir().unwrap();
    let normal = parquet_gen::dictionary_file(2000);
    let stripped = parquet_gen::strip_encoding_stats(&normal);
    // The data region is untouched; only the footer changed.
    let data_end = normal.len() - parquet_gen::footer_total(&normal) as usize;
    assert_eq!(&normal[..data_end], &stripped[..data_end]);
    write_dir(d.path(), &[GenFile::new("stripped.parquet", stripped)]);
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let chunks = tag_chunks(&out);
    assert!(!chunks.is_empty());
    for c in chunks {
        assert_eq!(
            c.data_page_plain_ratio, None,
            "no encoding_stats means no ratio"
        );
        assert!(c.dict_present);
        // The column-level encodings list still mentions PLAIN (the dictionary page).
        assert!(
            c.encodings.iter().any(|e| e == "PLAIN"),
            "{:?}",
            c.encodings
        );
        assert!(
            c.encodings.iter().any(|e| e.contains("DICTIONARY")),
            "{:?}",
            c.encodings
        );
    }
}

#[tokio::test]
async fn dictionary_with_encoding_stats_reports_zero_plain() {
    let d = tempfile::tempdir().unwrap();
    write_dir(
        d.path(),
        &[GenFile::new(
            "dict.parquet",
            parquet_gen::dictionary_file(2000),
        )],
    );
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    for c in tag_chunks(&out) {
        assert_eq!(c.data_page_plain_ratio, Some(0.0));
    }
}

#[tokio::test]
async fn real_degradation_has_mostly_plain_data_pages() {
    let d = tempfile::tempdir().unwrap();
    write_dir(
        d.path(),
        &[GenFile::new(
            "deg.parquet",
            parquet_gen::degraded_dictionary_file(20_000),
        )],
    );
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let chunks = tag_chunks(&out);
    // The first row groups keep their dictionary; the later ones, whose
    // values turn unique, fall back to PLAIN.
    let first = chunks[0]
        .data_page_plain_ratio
        .expect("encoding stats present");
    let last = chunks
        .last()
        .unwrap()
        .data_page_plain_ratio
        .expect("encoding stats present");
    assert!(first < 0.5, "first plain ratio {first}");
    assert!(last > 0.5, "last plain ratio {last}");
    assert!(
        chunks.last().unwrap().dict_present,
        "dictionary was attempted first"
    );
}

fn ranges(out: &corecut_core::scan::ScanOutput) -> Vec<(Vec<u8>, Vec<u8>)> {
    let id = out.dataset.field_by_name("id").unwrap().field_id;
    let mut v: Vec<(Vec<u8>, Vec<u8>)> = out
        .dataset
        .chunks
        .iter()
        .filter(|c| c.field_id == id)
        .map(|c| {
            (
                c.min_sort_key.as_ref().unwrap().to_vec(),
                c.max_sort_key.as_ref().unwrap().to_vec(),
            )
        })
        .collect();
    v.sort();
    v
}

#[tokio::test]
async fn sorted_files_do_not_overlap_and_shuffled_files_do() {
    let sorted = tempfile::tempdir().unwrap();
    let shuffled = tempfile::tempdir().unwrap();
    let mut s_files = Vec::new();
    let mut u_files = Vec::new();
    for i in 0..4i64 {
        let vals: Vec<i64> = (i * 1000..(i + 1) * 1000).collect();
        s_files.push(GenFile::new(
            &format!("part-{i}.parquet"),
            parquet_gen::int_file(&vals, 4, 1000),
        ));
        let vals: Vec<i64> = (0..1000).map(|r| r * 4 + i).collect();
        u_files.push(GenFile::new(
            &format!("part-{i}.parquet"),
            parquet_gen::int_file(&vals, 4, 1000),
        ));
    }
    write_dir(sorted.path(), &s_files);
    write_dir(shuffled.path(), &u_files);
    let (s, _) = scan_local(sorted.path(), &ScanOptions::default()).await;
    let (u, _) = scan_local(shuffled.path(), &ScanOptions::default()).await;
    let sr = ranges(&s);
    assert_eq!(sr.len(), 4);
    for w in sr.windows(2) {
        assert!(w[0].1 < w[1].0, "sorted ranges overlap");
    }
    let ur = ranges(&u);
    assert!(
        ur.windows(2).all(|w| w[0].1 > w[1].0),
        "shuffled ranges should overlap"
    );
    let id = s.dataset.field_by_name("id").unwrap().field_id;
    let first = s
        .dataset
        .chunks
        .iter()
        .find(|c| c.field_id == id && c.min_display.as_deref() == Some("0"));
    assert!(first.is_some());
    assert!(
        s.dataset
            .chunks
            .iter()
            .all(|c| c.codec.as_deref() == Some("ZSTD"))
    );
}

#[tokio::test]
async fn normal_file_costs_one_get_and_wide_footer_two() {
    let d = tempfile::tempdir().unwrap();
    let normal = parquet_gen::dictionary_file(500);
    let wide = parquet_gen::wide_file(1500, 4);
    assert!(
        parquet_gen::footer_total(&wide) > 32 * 1024,
        "wide footer must exceed the window"
    );
    write_dir(d.path(), &[GenFile::new("n.parquet", normal)]);
    let (_, cx) = scan_local(d.path(), &ScanOptions::default()).await;
    let t = cx.telemetry.snapshot();
    assert_eq!((t.head, t.get, t.gap_reads), (0, 1, 0));

    let w = tempfile::tempdir().unwrap();
    write_dir(w.path(), &[GenFile::new("w.parquet", wide.clone())]);
    let (out, cx) = scan_local(w.path(), &ScanOptions::default()).await;
    let t = cx.telemetry.snapshot();
    assert_eq!((t.head, t.get, t.gap_reads), (0, 2, 1));
    let f = file(&out.dataset, "w.parquet");
    assert_eq!(f.meta_bytes, Some(parquet_gen::footer_total(&wide)));
    assert_eq!(out.dataset.chunks.len(), 1500);
}

#[tokio::test]
async fn encrypted_footer_is_recorded_and_skipped() {
    let d = tempfile::tempdir().unwrap();
    write_dir(
        d.path(),
        &[GenFile::new(
            "e.parquet",
            parquet_gen::encrypted_footer_file(1000),
        )],
    );
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let f = file(&out.dataset, "e.parquet");
    assert_eq!(f.encryption, Encryption::EncryptedFooter);
    assert_eq!(f.meta_bytes, Some(72));
    assert!(out.dataset.chunks.is_empty());
    assert!(has_warning(&out.dataset, "W_ENCRYPTED_FILE"));
}

#[tokio::test]
async fn zero_byte_and_hidden_files() {
    let d = tempfile::tempdir().unwrap();
    write_dir(
        d.path(),
        &[
            GenFile::new("empty.parquet", vec![]),
            GenFile::new("_SUCCESS", vec![]),
            GenFile::new(".hidden/x.parquet", parquet_gen::dictionary_file(10)),
            GenFile::new("k=v/ok.parquet", parquet_gen::dictionary_file(10)),
        ],
    );
    let (out, cx) = scan_local(d.path(), &ScanOptions::default()).await;
    assert_eq!(
        out.dataset.files.len(),
        2,
        "_SUCCESS and hidden dirs are excluded"
    );
    assert_eq!(
        file(&out.dataset, "empty.parquet").probe,
        ProbeStatus::ZeroByte
    );
    assert_eq!(cx.telemetry.snapshot().zero_byte_skipped, 1);
    let frag = out
        .dataset
        .fragments
        .iter()
        .find(|f| f.partition.is_some())
        .expect("hive partition");
    assert_eq!(frag.partition.as_deref(), Some(r#"{"k":"v"}"#));
}

#[tokio::test]
async fn foreign_table_formats_disable_orphans_with_warning() {
    let d = tempfile::tempdir().unwrap();
    write_dir(
        d.path(),
        &[
            GenFile::new("_delta_log/00000.json", b"{}".to_vec()),
            GenFile::new("p.parquet", parquet_gen::dictionary_file(10)),
        ],
    );
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    assert!(has_warning(&out.dataset, "W_FOREIGN_TABLE_FORMAT"));
    assert!(matches!(
        out.dataset.meta.orphan_analysis,
        corecut_core::model::OrphanAnalysis::Disabled(_)
    ));
}

#[tokio::test]
async fn real_footer_round_trips_through_thrift_lite() {
    let f = parquet_gen::dictionary_file(100);
    let total = parquet_gen::footer_total(&f) as usize;
    let footer = &f[f.len() - total..f.len() - 8];
    let (fields, used) = thrift_lite::decode_struct(footer).unwrap();
    assert_eq!(used, footer.len());
    assert!(
        thrift_lite::field(&fields, 8).is_none(),
        "no encryption_algorithm"
    );
    let again = thrift_lite::encode_struct(&fields);
    assert_eq!(thrift_lite::decode_struct(&again).unwrap().0, fields);
}

#[tokio::test]
async fn page_index_is_read_with_one_range_request() {
    let d = tempfile::tempdir().unwrap();
    let bytes = parquet_gen::int_file(&(0..5000).collect::<Vec<_>>(), 16, 1000);
    write_dir(d.path(), &[GenFile::new("pi.parquet", bytes.clone())]);
    let key = corecut_core::location::path_to_key(&d.path().join("pi.parquet"));
    let cx = ProbeCx::unlimited();
    let r = LocalReader;
    let tail = fetch_tail(
        &r,
        &key,
        FetchOpts::default(),
        &WindowCalibrator::default(),
        &cx,
        parquet::need,
    )
    .await
    .unwrap()
    .unwrap();
    let footer = parquet::parse_footer(&tail, &key).unwrap();
    let md = footer.metadata.unwrap();
    assert!(parquet::page_index_range(&md).is_some());
    let before = cx.telemetry.snapshot().get;
    let pages = read_page_index(&r, &key, bytes.len() as u64, md, &cx)
        .await
        .unwrap();
    assert_eq!(
        cx.telemetry.snapshot().get - before,
        1,
        "exactly one merged range read"
    );
    assert_eq!(pages.len(), 5 * 2, "5 row groups × 2 columns");
    assert!(pages.iter().all(|p| p.pages >= 1 && p.has_column_index));
    let _ = Arc::new(r);
}

#[tokio::test]
async fn dry_run_estimates_one_get_per_file() {
    let d = tempfile::tempdir().unwrap();
    let small = parquet_gen::dictionary_file(10);
    let size = small.len() as u64;
    write_dir(
        d.path(),
        &[
            GenFile::new("a.parquet", small.clone()),
            GenFile::new("b.parquet", small),
        ],
    );
    let opts = ScanOptions {
        dry_run: true,
        ..ScanOptions::default()
    };
    let (out, cx) = scan_local(d.path(), &opts).await;
    let est = out.dry_run.unwrap();
    assert_eq!((est.files_to_probe, est.estimated_requests), (2, 2));
    assert_eq!(est.estimated_wire_bytes, 2 * size.min(32 * 1024));
    assert_eq!(cx.telemetry.snapshot().get, 0, "dry run reads nothing");
}

/// A writer that truncates statistics marks the max inexact: the bound is
/// extended so the interval still holds every value.
#[tokio::test]
async fn truncated_string_maxima_still_bound_their_values() {
    let d = tempfile::tempdir().unwrap();
    let values: Vec<String> = (0..100)
        .map(|i| format!("https://example.com/path/{i:04}"))
        .collect();
    write_dir(
        d.path(),
        &[GenFile::new(
            "u.parquet",
            parquet_gen::strings_file_truncated("url", &values, 12),
        )],
    );
    let (out, _) = scan_local(d.path(), &ScanOptions::default()).await;
    let c = &out.dataset.chunks[0];
    let max = c.max_sort_key.as_ref().expect("a max").to_vec();
    let real = corecut_core::keycodec::bytes_key(values.last().unwrap().as_bytes(), true);
    assert!(max >= real, "{max:?} < {real:?}");
    assert_eq!(*max.last().unwrap(), 0xff);
}
