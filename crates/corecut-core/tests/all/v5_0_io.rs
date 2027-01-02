//! 5.0 I/O hardening against the mock S3: vended credentials refreshed
//! through the REST catalog, bodies that break off mid-way resumed from the
//! remaining range, URL-encoded listings and parallel partition listing.

use crate::common;

use std::sync::atomic::Ordering;
use std::time::Duration;

use common::s3_opts;
use corecut_core::catalog;
use corecut_core::probe::http::HttpReader;
use corecut_core::probe::{ProbeCx, RangeReader};
use corecut_testkit::mock_s3::MockS3;

fn quick_cx() -> ProbeCx {
    let mut cx = ProbeCx::unlimited();
    cx.retry.base = Duration::from_millis(1);
    cx.retry.cap = Duration::from_millis(5);
    cx
}

fn data(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i * 31 % 251) as u8).collect()
}

fn load_table(access: &str, expires_at_ms: i64) -> String {
    format!(
        r#"{{"metadata-location":"s3://bkt/wh/tbl/metadata/v1.metadata.json",
            "metadata":{{"location":"s3://bkt/wh/tbl"}},
            "config":{{"s3.access-key-id":"{access}","s3.secret-access-key":"s",
                       "s3.session-token":"t","s3.session-token-expires-at-ms":"{expires_at_ms}"}}}}"#
    )
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[tokio::test]
async fn vended_credentials_are_refreshed_through_load_table() {
    let s3 = MockS3::start().await;
    s3.put("bkt", "wh/tbl/data/a.bin", data(100));
    let path = "api/catalog/v1/wh/namespaces/sales/tables/orders";
    // The first keys expire in a minute (inside the refresh margin); later
    // ones last an hour.
    s3.put_json_fn(path, Some("tok"), |n| {
        if n == 0 {
            load_table("A0", now_ms() + 60_000)
        } else {
            load_table(&format!("A{n}"), now_ms() + 3_600_000)
        }
    });
    let url = format!("{}/{path}", s3.endpoint());
    let mut opts = s3_opts(&s3.endpoint());
    opts.store.anonymous = false;
    catalog::locate(&url, Some("tok"), &mut opts).await.unwrap();
    assert_eq!(s3.json_hits(path), 1);
    let vended = opts.store.vended.clone().expect("vended keys");

    // Signing reads through the reader triggers exactly one refresh.
    let r = HttpReader::s3("bkt", &opts.store).unwrap();
    let cx = quick_cx();
    for _ in 0..3 {
        r.get_range("wh/tbl/data/a.bin", 0..10, None, &cx)
            .await
            .unwrap();
    }
    assert_eq!(s3.json_hits(path), 2, "one refresh, then cached");
    assert_eq!(vended.get().await.unwrap().access_key, "A1");
    // Without a /v1/config listing the credentials endpoint, loadTable it is.
    assert_eq!(s3.json_hits(&format!("{path}/credentials")), 0);
}

#[tokio::test]
async fn an_advertised_credentials_endpoint_is_preferred() {
    let s3 = MockS3::start().await;
    let path = "api/catalog/v1/wh/namespaces/sales/tables/orders";
    s3.put_json(path, Some("tok"), &load_table("A0", now_ms() + 30_000));
    s3.put_json(
        "api/catalog/v1/config",
        Some("tok"),
        r#"{"defaults":{},"overrides":{},"endpoints":[
            "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
            "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials"]}"#,
    );
    s3.put_json_fn(&format!("{path}/credentials"), Some("tok"), |_| {
        format!(
            r#"{{"storage-credentials":[{{"prefix":"s3://bkt/wh/tbl","config":{{
                "s3.access-key-id":"FRESH","s3.secret-access-key":"s",
                "s3.session-token-expires-at-ms":"{}"}}}}]}}"#,
            now_ms() + 3_600_000
        )
    });
    let url = format!("{}/{path}", s3.endpoint());
    let mut opts = s3_opts(&s3.endpoint());
    opts.store.anonymous = false;
    catalog::locate(&url, Some("tok"), &mut opts).await.unwrap();
    let vended = opts.store.vended.clone().unwrap();
    assert_eq!(vended.get().await.unwrap().access_key, "FRESH");
    assert_eq!(vended.get().await.unwrap().access_key, "FRESH");
    assert_eq!(s3.json_hits(&format!("{path}/credentials")), 1);
    assert_eq!(s3.json_hits("api/catalog/v1/config"), 1);
    assert_eq!(s3.json_hits(path), 1, "loadTable is not asked again");
}

#[tokio::test]
async fn a_failed_refresh_keeps_the_old_keys_until_they_expire() {
    let s3 = MockS3::start().await;
    let path = "api/catalog/v1/wh/namespaces/sales/tables/orders";
    let url = format!("{}/{path}", s3.endpoint());
    // Valid for 2 more minutes; the catalog then starts refusing the token.
    s3.put_json(
        path,
        Some("s3cr3t-cat"),
        &load_table("OLD", now_ms() + 120_000),
    );
    let mut opts = s3_opts(&s3.endpoint());
    opts.store.anonymous = false;
    catalog::locate(&url, Some("s3cr3t-cat"), &mut opts)
        .await
        .unwrap();
    s3.put_json(path, Some("other"), "{}");
    let vended = opts.store.vended.clone().unwrap();
    assert_eq!(vended.get().await.unwrap().access_key, "OLD");
    assert_eq!(s3.json_hits(path), 2, "the refresh was tried");
    // Backoff: no new attempt right away.
    assert_eq!(vended.get().await.unwrap().access_key, "OLD");
    assert_eq!(s3.json_hits(path), 2);

    // Keys that already expired fail once the refresh fails.
    let s3 = MockS3::start().await;
    let url = format!("{}/{path}", s3.endpoint());
    s3.put_json(
        path,
        Some("s3cr3t-cat"),
        &load_table("GONE", now_ms() - 1_000),
    );
    let mut opts = s3_opts(&s3.endpoint());
    opts.store.anonymous = false;
    catalog::locate(&url, Some("s3cr3t-cat"), &mut opts)
        .await
        .unwrap();
    s3.put_json(path, Some("other"), "{}");
    let e = opts.store.vended.unwrap().get().await.unwrap_err();
    assert_eq!(e.code(), "E_CREDENTIALS", "{e}");
    assert!(e.to_string().contains("could not be refreshed"), "{e}");
    assert!(!e.to_string().contains("s3cr3t"), "{e}");
}

#[tokio::test]
async fn a_body_that_breaks_off_resumes_from_the_remaining_range() {
    let s3 = MockS3::start().await;
    let bytes = data(50_000);
    s3.put("bkt", "k", bytes.clone());
    let opts = s3_opts(&s3.endpoint());
    let r = HttpReader::s3("bkt", &opts.store).unwrap();
    let cx = quick_cx();

    s3.modes().drop_after_bytes.store(1_000, Ordering::SeqCst);
    s3.modes().drop_body_next.store(1, Ordering::SeqCst);
    let got = r.get_range("k", 100..40_100, None, &cx).await.unwrap();
    assert_eq!(&got[..], &bytes[100..40_100]);
    assert_eq!(s3.counters().get_object.load(Ordering::SeqCst), 2);
    // Only the missing bytes were asked for again.
    assert_eq!(
        s3.counters().body_bytes_written.load(Ordering::SeqCst),
        40_000
    );
    assert_eq!(cx.telemetry.snapshot().retries, 1);

    // A suffix read resumes too.
    s3.reset_counters();
    s3.modes().drop_body_next.store(2, Ordering::SeqCst);
    let s = r.get_suffix("k", 20_000, &cx).await.unwrap();
    assert_eq!(s.total_size, 50_000);
    assert_eq!(&s.bytes[..], &bytes[30_000..]);
    assert_eq!(s3.counters().get_object.load(Ordering::SeqCst), 3);

    // The attempt cap still holds.
    s3.modes().drop_body_next.store(100, Ordering::SeqCst);
    let e = r.get_range("k", 0..20_000, None, &cx).await.unwrap_err();
    assert_eq!(e.code(), "E_NETWORK", "{e}");
    s3.modes().drop_body_next.store(0, Ordering::SeqCst);

    // A changed object is not stitched together: the resumed range is
    // pinned to the first response's ETag.
    s3.modes().delay_ms.store(300, Ordering::SeqCst);
    s3.modes().drop_body_next.store(1, Ordering::SeqCst);
    let read = {
        let r = HttpReader::s3("bkt", &opts.store).unwrap();
        let cx = quick_cx();
        tokio::spawn(async move { r.get_range("k", 0..20_000, None, &cx).await })
    };
    tokio::time::sleep(Duration::from_millis(450)).await;
    s3.put("bkt", "k", data(50_001));
    let e = read.await.unwrap().unwrap_err();
    assert_eq!(e.code(), "E_OBJECT_CHANGED", "{e}");
}

#[tokio::test]
async fn a_listing_page_that_breaks_off_is_asked_again() {
    let s3 = MockS3::start().await;
    s3.set_page_size(3);
    for i in 0..7 {
        s3.put("bkt", &format!("l/f{i}"), vec![0u8; 1]);
    }
    let r = HttpReader::s3("bkt", &s3_opts(&s3.endpoint()).store).unwrap();
    let cx = quick_cx();
    s3.modes().drop_after_bytes.store(50, Ordering::SeqCst);
    s3.modes().drop_body_next.store(1, Ordering::SeqCst);
    let keys: Vec<String> = r
        .list_prefix("l/", &cx)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.key)
        .collect();
    assert_eq!(keys.len(), 7);
    // The broken first page again, then the delimited stream of three pages.
    assert_eq!(s3.counters().list.load(Ordering::SeqCst), 5);
}

const ODD_KEYS: [&str; 7] = [
    "o/a&b.parquet",
    "o/x<y>.parquet",
    "o/with space.parquet",
    "o/ünï/cödé.parquet",
    "o/100%/p.parquet",
    "o/plus+sign.parquet",
    "o/k=a b/c%2F.parquet",
];

#[tokio::test]
async fn url_encoded_listings_round_trip_odd_keys() {
    for ignore in [false, true] {
        let s3 = MockS3::start().await;
        s3.modes()
            .ignore_encoding_type
            .store(ignore, Ordering::SeqCst);
        s3.set_page_size(2);
        for k in ODD_KEYS {
            s3.put("bkt", k, vec![1u8; 3]);
        }
        let r = HttpReader::s3("bkt", &s3_opts(&s3.endpoint()).store).unwrap();
        let got: Vec<String> = r
            .list_prefix("o/", &quick_cx())
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.key)
            .collect();
        let mut want: Vec<String> = ODD_KEYS.iter().map(|s| s.to_string()).collect();
        want.sort();
        assert_eq!(got, want, "ignore_encoding_type={ignore}");
    }
}

#[tokio::test]
async fn partitioned_listings_run_in_parallel_and_match_the_serial_listing() {
    let s3 = MockS3::start().await;
    s3.set_page_size(7);
    let mut want = Vec::new();
    for f in ["v1.metadata.json", "snap-1.avro", "m0.avro"] {
        want.push(format!("t/metadata/{f}"));
    }
    for d in 0..6 {
        for h in 0..8 {
            for i in 0..3 {
                want.push(format!("t/data/dt=2026-01-0{d}/h={h}/part-{i}.parquet"));
            }
        }
    }
    want.push("t/README".into());
    want.push("t/data/loose.parquet".into());
    for k in &want {
        s3.put("bkt", k, vec![0u8; 2]);
    }
    // Neighbours outside the prefix stay out.
    s3.put("bkt", "t2/x", vec![0u8; 1]);
    s3.put("bkt", "tx", vec![0u8; 1]);
    want.sort();
    let r = HttpReader::s3("bkt", &s3_opts(&s3.endpoint()).store).unwrap();

    s3.modes().list_delay_ms.store(20, Ordering::SeqCst);
    let started = std::time::Instant::now();
    let got = r.list_prefix("t/", &quick_cx()).await.unwrap();
    let parallel = started.elapsed();
    let keys: Vec<&str> = got.iter().map(|e| e.key.as_str()).collect();
    assert_eq!(keys, want);
    assert!(got.iter().all(|e| e.size == 2 && e.etag.is_some()));
    let calls = s3.counters().list.load(Ordering::SeqCst);
    // A serial listing would be ceil(147 / 7) = 21 sequential pages; the
    // partition walk issues more, smaller requests, concurrently.
    assert!(calls > 21, "{calls}");
    assert!(
        parallel < Duration::from_millis(20 * calls / 2),
        "{parallel:?} for {calls} listings"
    );

    // The same without the trailing slash.
    let got2 = r.list_prefix("t", &quick_cx()).await.unwrap();
    let mut want2 = want.clone();
    want2.extend(["t2/x".to_string(), "tx".to_string()]);
    want2.sort();
    let keys2: Vec<&str> = got2.iter().map(|e| e.key.as_str()).collect();
    assert_eq!(keys2, want2);
}

#[tokio::test]
async fn a_flat_prefix_is_one_paginated_stream() {
    let s3 = MockS3::start().await;
    s3.set_page_size(7);
    for i in 0..20 {
        s3.put("bkt", &format!("flat/f{i:02}"), vec![0u8; 1]);
    }
    let r = HttpReader::s3("bkt", &s3_opts(&s3.endpoint()).store).unwrap();
    let got = r.list_prefix("flat/", &quick_cx()).await.unwrap();
    assert_eq!(got.len(), 20);
    // One plain page that turns out truncated, then the delimited stream.
    assert_eq!(s3.counters().list.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn a_prefix_that_fits_in_one_page_is_one_request() {
    let s3 = MockS3::start().await;
    for d in 0..4 {
        for i in 0..3 {
            s3.put("bkt", &format!("p/dt={d}/f{i}"), vec![0u8; 1]);
        }
    }
    let r = HttpReader::s3("bkt", &s3_opts(&s3.endpoint()).store).unwrap();
    let got = r.list_prefix("p/", &quick_cx()).await.unwrap();
    assert_eq!(got.len(), 12);
    assert_eq!(s3.counters().list.load(Ordering::SeqCst), 1);
}
