//! Shared setup for the headless UI tests. Each test file is its own
//! process: the bridge is process-wide.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use corecut_core::Location;
use corecut_core::archive;
use corecut_core::probe::ProbeCx;
use corecut_core::probe::local::LocalReader;
use corecut_core::report;
use corecut_core::rules::RuleConfig;
use corecut_core::scan::{ScanOptions, scan_with};
use corecut_gui::bridge::Outcome;
use corecut_testkit::{GenFile, parquet_gen, write_dir};
use nsh_testing::Headless;

/// Eight files, each covering the whole id range (out of order).
pub fn shuffled(dir: &Path, rows: i64, rows_per_group: usize) {
    let files: Vec<GenFile> = (0..8i64)
        .map(|i| {
            let vals: Vec<i64> = (0..rows).map(|r| r * 8 + i).collect();
            GenFile::new(
                &format!("p{i}.parquet"),
                parquet_gen::int_file(&vals, 16, rows_per_group),
            )
        })
        .collect();
    write_dir(dir, &files);
}

/// Two sorted files.
pub fn sorted(dir: &Path) {
    let files: Vec<GenFile> = (0..2i64)
        .map(|i| {
            GenFile::new(
                &format!("p{i}.parquet"),
                parquet_gen::int_file(&(i * 4000..(i + 1) * 4000).collect::<Vec<_>>(), 16, 4000),
            )
        })
        .collect();
    write_dir(dir, &files);
}

/// Scan `dir` and write its archive next to it.
pub fn archive_of(dir: &Path, out: &Path) -> PathBuf {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let cx = ProbeCx::unlimited();
    // `CORECUT_BENCH_KEYS` (comma separated) declares query keys to the
    // scan, as `--key` does: the benchmarks measure reading their page
    // indexes.
    let keys = std::env::var("CORECUT_BENCH_KEYS")
        .map(|k| k.split(',').map(str::to_string).collect())
        .unwrap_or_default();
    let o = rt
        .block_on(scan_with(
            &Location::Local(dir.to_path_buf()),
            Arc::new(LocalReader),
            &ScanOptions {
                keys,
                ..ScanOptions::default()
            },
            &cx,
        ))
        .unwrap();
    // `id` is the column these tables' queries filter on.
    let cfg = RuleConfig {
        keys: vec!["id".into()],
        ..RuleConfig::default()
    };
    let snap = report::snapshot(o.dataset, &cfg, None);
    archive::write_file(out, &archive::write(&snap, None).unwrap()).unwrap();
    out.to_path_buf()
}

pub fn wait(rx: futures::channel::oneshot::Receiver<Outcome>) -> Outcome {
    futures::executor::block_on(rx).unwrap()
}

/// The app, built from its TSX entry against NSH's and Corecut's UI sets.
/// The app as a Linux desktop runs it: a desktop idiom, the in-window menu bar.
#[allow(dead_code)]
pub fn linux_app() -> Headless {
    linux_app_with(None)
}

/// [`linux_app`] with the app's storage given (preferences kept between
/// launches, as a test sets them up).
pub fn linux_app_with(storage: Option<Arc<dyn nsh_core::storage::StorageBackend>>) -> Headless {
    let sets = vec![nsh_base::registry(), corecut_gui::registry()];
    let bundle =
        nsh_testing::compile_tsx(concat!(env!("CARGO_MANIFEST_DIR"), "/app/App.tsx"), &sets)
            .unwrap();
    let mut config = nsh_engine::EngineConfig {
        ui_sets: sets,
        viewport: nsh_core::geometry::size(
            nsh_core::geometry::px(1320.0),
            nsh_core::geometry::px(860.0),
        ),
        ..nsh_engine::EngineConfig::new(bundle)
    };
    config.environment.os = nsh_core::platform::Os::Linux;
    config.environment.idiom = nsh_core::platform::Idiom::Desktop;
    config.storage = storage;
    Headless::start(config).unwrap()
}

pub fn app() -> Headless {
    let sets = vec![nsh_base::registry(), corecut_gui::registry()];
    let mut app =
        nsh_testing::tsx(concat!(env!("CARGO_MANIFEST_DIR"), "/app/App.tsx"), sets).unwrap();
    // The desktop window's default size (nsh.json), not a phone's.
    app.set_viewport(nsh_core::geometry::size(
        nsh_core::geometry::px(1320.0),
        nsh_core::geometry::px(860.0),
    ))
    .unwrap();
    app
}

/// Every laid-out view has finite, non-negative-size bounds.
pub fn assert_finite_layout(app: &Headless) {
    for n in app.screen().layout_nodes() {
        // The bounds only: a text may well say "inferred".
        let b = format!("{:?}", n.bounds);
        assert!(
            !b.contains("NaN") && !b.contains("inf"),
            "non-finite layout: {n:?}"
        );
    }
}

/// Closes Settings: their window on a desktop, else the sheet's Done.
pub fn close_settings(app: &mut Headless) {
    if app
        .window_ids()
        .is_ok_and(|ids| ids.iter().any(|id| id == "settings"))
    {
        app.press_window_close("settings").unwrap();
    } else {
        app.press("id:settings-done").unwrap();
    }
    app.wait_for_gone("id:settings", std::time::Duration::from_secs(5))
        .unwrap();
}

/// Types the table's queries on the summary, and waits until it is judged
/// by them.
pub fn ask(app: &mut Headless, queries: &str) {
    app.press("id:nav-overview").unwrap();
    app.wait_for("id:queries-input").unwrap();
    app.clear("id:queries-input").unwrap();
    app.type_text("id:queries-input", queries).unwrap();
    app.wait_until(
        "judged by the queries",
        std::time::Duration::from_secs(20),
        |_| {
            let s = corecut_gui::bridge().state();
            s.queries == queries && s.busy.is_empty()
        },
    )
    .unwrap();
}
