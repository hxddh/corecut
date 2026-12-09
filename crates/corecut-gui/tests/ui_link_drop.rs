//! A link dragged in from a browser is scanned like a typed URI.
//! Its own binary: headless apps in one test process share state.

mod support;

use std::time::Duration;

use support::*;

/// A web link dragged from a browser (Native Shell 0.9 delivers links on
/// drop) is scanned as a location.
#[test]
fn a_dropped_link_is_scanned() {
    use corecut_testkit::mock_s3::MockS3;
    let rt = tokio::runtime::Runtime::new().unwrap();
    let s3 = rt.block_on(MockS3::start());
    let bytes = corecut_testkit::parquet_gen::int_file(&(0..1000).collect::<Vec<_>>(), 4, 250);
    corecut_testkit::upload(
        &s3,
        "bkt",
        "data",
        &[corecut_testkit::GenFile::new("events.parquet", bytes)],
    );
    let link = format!("{}/bkt/data/events.parquet", s3.endpoint());
    let mut app = linux_app();
    app.wait_for("id:empty").unwrap();
    app.drop_files("id:workbench", vec![link]).unwrap();
    app.wait_for_within("id:telemetry", Duration::from_secs(30))
        .unwrap();
}
