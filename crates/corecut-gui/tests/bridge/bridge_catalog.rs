//! A table opened by its REST catalog URL: scanned from the location and
//! metadata file the catalog names, rescanned through the catalog again,
//! and kept in the history folder under the table's name.

use std::time::{Duration, Instant};

use corecut_gui::bridge::{AppBridge, Outcome, ScanRequest};
use corecut_testkit::mock_s3::MockS3;
use corecut_testkit::{iceberg_gen, upload};

fn wait(rx: futures::channel::oneshot::Receiver<Outcome>) -> Outcome {
    let start = Instant::now();
    let out = futures::executor::block_on(rx).unwrap();
    assert!(start.elapsed() < Duration::from_secs(60));
    out
}

#[test]
fn catalog_url_scans_rescans_and_keeps_history() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let s3 = rt.block_on(MockS3::start());
    let (files, _) = iceberg_gen::reference_table_v2("s3://bkt/wh/tbl");
    upload(&s3, "bkt", "wh/tbl", &files);
    let path = "api/catalog/v1/wh/namespaces/sales/tables/orders";
    s3.put_json(
        path,
        None,
        r#"{"metadata-location":"s3://bkt/wh/tbl/metadata/v2.metadata.json","metadata":{"location":"s3://bkt/wh/tbl"}}"#,
    );
    let url = format!("{}/{path}", s3.endpoint());
    let hist = tempfile::tempdir().unwrap();
    let req = ScanRequest {
        endpoint: Some(s3.endpoint()),
        path_style: true,
        anonymous: true,
        region: Some("us-east-1".into()),
        history_dir: Some(hist.path().display().to_string()),
        ..ScanRequest::default()
    };
    let b = AppBridge::new();
    assert_eq!(wait(b.scan(url.clone(), req.clone())), Outcome::Applied);
    let s = b.state();
    let d = s.dataset.as_ref().expect("a dataset");
    assert_eq!(d.dataset.location, "s3://bkt/wh/tbl");
    assert_eq!(d.dataset.current_snapshot_id, Some(2));
    assert!(s.can_rescan);

    // A rescan asks the catalog again.
    assert_eq!(wait(b.rescan(req).unwrap()), Outcome::Applied);
    let kept: Vec<String> = std::fs::read_dir(hist.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert!(
        !kept.is_empty() && kept.iter().all(|n| n.starts_with("orders-")),
        "{kept:?}"
    );
}
