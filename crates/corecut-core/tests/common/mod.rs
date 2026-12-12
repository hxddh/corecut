//! Shared helpers for integration tests.
#![allow(dead_code)]

use std::path::Path;
use std::sync::Arc;

use corecut_core::Location;
use corecut_core::model::{Dataset, FileRow};
use corecut_core::probe::local::LocalReader;
use corecut_core::probe::{ProbeCx, StoreOptions};
use corecut_core::scan::{ScanOptions, ScanOutput, scan_with};

pub async fn scan_local(dir: &Path, opts: &ScanOptions) -> (ScanOutput, ProbeCx) {
    let cx = ProbeCx::unlimited();
    let out = scan_with(
        &Location::Local(dir.to_path_buf()),
        Arc::new(LocalReader),
        opts,
        &cx,
    )
    .await
    .expect("scan");
    (out, cx)
}

pub fn s3_opts(endpoint: &str) -> ScanOptions {
    ScanOptions {
        store: StoreOptions {
            endpoint: Some(endpoint.to_string()),
            path_style: true,
            anonymous: true,
            region: Some("us-east-1".into()),
            profile: None,
            vended: None,
        },
        ..ScanOptions::default()
    }
}

pub fn file<'a>(d: &'a Dataset, rel: &str) -> &'a FileRow {
    d.files
        .iter()
        .find(|f| f.path == rel || f.path.ends_with(&format!("/{rel}")))
        .unwrap_or_else(|| {
            panic!(
                "no file {rel} in {:#?}",
                d.files.iter().map(|f| &f.path).collect::<Vec<_>>()
            )
        })
}

pub fn has_warning(d: &Dataset, code: &str) -> bool {
    d.meta.warnings.iter().any(|w| w.code == code)
}

/// `file:` URI of a directory, without a trailing slash (works on Windows).
pub fn file_uri(p: &Path) -> String {
    url::Url::from_directory_path(p)
        .expect("absolute path")
        .as_str()
        .trim_end_matches('/')
        .to_string()
}
