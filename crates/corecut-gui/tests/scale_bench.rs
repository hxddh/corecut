//! How the workbench responds on a large table: 2,000 files of 120 columns
//! in 400 partitions, and 2,000 files of 10,000 columns. Benchmarks
//! (`--ignored`): CI runs them in release, reports the timings in the job
//! summary and holds the work the app does to budgets.
//!
//! The headless driver settles about 100 ms after every press whatever the
//! app does (a pure UI toggle measures that floor); what a step costs the
//! app is its time above that floor.

mod support;

use std::fmt::Write as _;
use std::time::{Duration, Instant};

use corecut_testkit::{GenFile, parquet_gen, write_dir};
use nsh_core::WorkCounts;
use support::*;

// Work budgets (Native Shell 0.10's work counts), about twice what 5.0
// does (measured in a debug build; the counts do not depend on the
// profile or the machine): a change that does much more work fails here.
// The job summary shows the counts of every step.
const OPEN_MOUNTS: u64 = 18_000; // 8,683
const OPEN_TEXTS: u64 = 600; // 220
const PARTITION_MOUNTS: u64 = 2_000; // 757
const PARTITION_LAYOUTS: u64 = 800; // 262
const HISTORY_MOUNTS: u64 = 1_500; // 576
const HISTORY_LAYOUTS: u64 = 300; // 41
const PAGE_MOUNTS: u64 = 18_000; // 8,440 (the Summary page)
/// Lower bounds on the share of layouts and text measures the caches
/// answer (5.0: 0.50 layouts and 0.95 texts on a partition switch, 0.88
/// texts on a page seen before).
const MIN_LAYOUT_HIT: f64 = 0.3;
const MIN_TEXT_HIT: f64 = 0.6;

/// The benchmark's table of steps, for the job summary.
struct Report {
    title: &'static str,
    out: String,
}

impl Report {
    fn new(title: &'static str) -> Self {
        Self {
            title,
            out: String::from(
                "| Step | Time | Layouts | Layout cache hits | Text measures | Text cache hits | Mounted |\n|---|---:|---:|---:|---:|---:|---:|\n",
            ),
        }
    }

    fn row(&mut self, name: &str, d: Duration, w: Option<WorkCounts>) {
        let cells = w.map_or_else(
            || {
                [
                    "–".to_string(),
                    "–".into(),
                    "–".into(),
                    "–".into(),
                    "–".into(),
                ]
            },
            |w| {
                [
                    w.layouts.to_string(),
                    w.layout_cache_hits.to_string(),
                    w.text_measures.to_string(),
                    w.text_cache_hits.to_string(),
                    w.mount_items.to_string(),
                ]
            },
        );
        let _ = writeln!(
            self.out,
            "| {name} | {:.0} ms | {} |",
            d.as_secs_f64() * 1000.0,
            cells.join(" | ")
        );
        eprintln!("{name}: {d:?} {w:?}");
    }

    fn publish(&self) {
        if let Some(path) = std::env::var_os("GITHUB_STEP_SUMMARY") {
            let text = format!(
                "### Scale benchmark: {}\n\n{}\nThe headless driver adds about 100 ms to every press (its floor is the sidebar toggle).\n",
                self.title, self.out
            );
            let _ = std::fs::OpenOptions::new()
                .append(true)
                .open(path)
                .and_then(|mut f| std::io::Write::write_all(&mut f, text.as_bytes()));
        }
    }
}

/// The work `step` makes the app do, and how long it takes.
fn measure(
    app: &mut nsh_testing::Headless,
    step: impl FnOnce(&mut nsh_testing::Headless),
) -> (Duration, WorkCounts) {
    let (t0, w0) = (Instant::now(), app.work_counts().unwrap());
    step(app);
    (t0.elapsed(), app.work_counts().unwrap().since(w0))
}

/// Opens `arc` in a fresh app: its launch, the snapshot opening and an idle
/// spell, measured.
fn launch_and_open(
    r: &mut Report,
    arc: std::path::PathBuf,
) -> (nsh_testing::Headless, WorkCounts, WorkCounts) {
    // One benchmark after another in this process: start from nothing open.
    corecut_gui::bridge().close();
    let t0 = Instant::now();
    let mut app = linux_app();
    app.wait_for_within("id:empty", Duration::from_secs(60))
        .unwrap();
    r.row(
        "launch to the welcome page",
        t0.elapsed(),
        Some(app.work_counts().unwrap()),
    );
    // The app runs first: opening the snapshot is work it follows.
    let (d, open) = measure(&mut app, |app| {
        assert_eq!(
            wait(corecut_gui::bridge().open(arc)),
            corecut_gui::bridge::Outcome::Applied
        );
        app.wait_for_within("id:telemetry", Duration::from_secs(120))
            .unwrap();
    });
    r.row("open the snapshot (to the Summary page)", d, Some(open));
    // Idle: nothing runs, so the app does no work at all (no polling).
    let (_, idle) = measure(&mut app, |_| {
        std::thread::sleep(Duration::from_millis(1500))
    });
    r.row("idle for 1.5 s", Duration::ZERO, Some(idle));
    (app, open, idle)
}

fn hit_rate(hits: u64, misses: u64) -> f64 {
    hits as f64 / (hits + misses).max(1) as f64
}

#[test]
#[ignore = "a benchmark: cargo test --release -p corecut-gui --test scale_bench -- --ignored"]
fn scale_bench() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    let wide = parquet_gen::wide_file(120, 200);
    let mut files = Vec::new();
    for p in 0..400 {
        for k in 0..5 {
            files.push(GenFile::new(
                &format!("dt={p:04}/part-{k}.parquet"),
                wide.clone(),
            ));
        }
    }
    write_dir(&data, &files);
    let mut r = Report::new("2,000 files × 120 columns × 400 partitions");
    let t0 = Instant::now();
    let arc = archive_of(&data, &t.path().join("big.corecut"));
    r.row(
        "scan 2,000 files and write the snapshot",
        t0.elapsed(),
        None,
    );
    let (mut app, open, idle) = launch_and_open(&mut r, arc);

    let (d, w) = measure(&mut app, |app| app.press("id:sidebar-toggle").unwrap());
    r.row("driver floor (sidebar toggle)", d, Some(w));
    app.press("id:sidebar-toggle").unwrap();
    let mut pages = Vec::new();
    for (nav, id, name) in [
        ("id:nav-findings", "id:page-findings", "Findings page"),
        ("id:nav-columns", "id:columns-table", "Columns page"),
        (
            "id:nav-partitions",
            "id:partitions-table",
            "Partitions page",
        ),
        ("id:nav-skyline", "id:page-skyline", "Zone Maps page"),
        ("id:nav-forensics", "id:forensics", "Writers & History page"),
        ("id:nav-simulator", "id:page-simulator", "Fix Plan page"),
        ("id:nav-overview", "id:telemetry", "Summary page"),
    ] {
        let (d, w) = measure(&mut app, |app| {
            app.press(nav).unwrap();
            app.wait_for_within(id, Duration::from_secs(60)).unwrap();
        });
        r.row(name, d, Some(w));
        pages.push((name, w));
    }
    // A page seen before, again: its texts come from the caches.
    let (d, columns_again) = measure(&mut app, |app| {
        app.press("id:nav-columns").unwrap();
        app.wait_for_within("id:columns-table", Duration::from_secs(60))
            .unwrap();
    });
    r.row("Columns page again", d, Some(columns_again));
    app.press("id:nav-overview").unwrap();
    let (d, scope_menu) = measure(&mut app, |app| {
        app.press("id:scope").unwrap();
        app.wait_for("id:scope-filter").unwrap();
    });
    r.row("open the scope menu", d, Some(scope_menu));
    let (d, partition) = measure(&mut app, |app| {
        app.press("id:partition-dt=0007").unwrap();
        app.wait_for_within("id:scope-reset", Duration::from_secs(60))
            .unwrap();
    });
    r.row("scope to one partition", d, Some(partition));
    app.press("id:nav-simulator").unwrap();
    app.press("id:order-columns").unwrap();
    let (d, w) = measure(&mut app, |app| {
        app.press("id:order-pick-a_rather_long_column_name_number_00003")
            .unwrap();
        app.wait_for_within("id:cmp-files", Duration::from_secs(60))
            .unwrap();
    });
    r.row("change the plan", d, Some(w));
    let (d, history) = measure(&mut app, |app| {
        app.press("id:nav-history").unwrap();
        app.wait_for_within("id:page-history", Duration::from_secs(60))
            .unwrap();
    });
    r.row("History page", d, Some(history));
    r.publish();

    // Budgets: what the app's core does, not wall time (machines differ).
    let mut budgets = vec![
        ("idle layouts", idle.layouts, 0),
        ("idle text measures", idle.text_measures, 0),
        ("idle mounted items", idle.mount_items, 0),
        // 13,698 in 3.2, every partition mounted at once.
        ("scope menu mounted items", scope_menu.mount_items, 2000),
        (
            "open the snapshot: mounted items",
            open.mount_items,
            OPEN_MOUNTS,
        ),
        (
            "open the snapshot: text measures",
            open.text_measures,
            OPEN_TEXTS,
        ),
        (
            "one partition: mounted items",
            partition.mount_items,
            PARTITION_MOUNTS,
        ),
        (
            "one partition: layouts",
            partition.layouts,
            PARTITION_LAYOUTS,
        ),
        (
            "History page: mounted items",
            history.mount_items,
            HISTORY_MOUNTS,
        ),
        ("History page: layouts", history.layouts, HISTORY_LAYOUTS),
    ];
    for (name, w) in &pages {
        budgets.push((name, w.mount_items, PAGE_MOUNTS));
    }
    for (what, got, max) in budgets {
        assert!(got <= max, "{what}: {got} > budget {max}");
    }
    // Lower bounds: much of the layout and text work comes from the caches
    // (a table's rows are the same objects across revisions; a page seen
    // before keeps its texts' layouts).
    for (what, hits, misses, min) in [
        (
            "layout cache, one partition",
            partition.layout_cache_hits,
            partition.layouts,
            MIN_LAYOUT_HIT,
        ),
        (
            "text cache, Columns page again",
            columns_again.text_cache_hits,
            columns_again.text_measures,
            MIN_TEXT_HIT,
        ),
        (
            "text cache, one partition",
            partition.text_cache_hits,
            partition.text_measures,
            MIN_TEXT_HIT,
        ),
    ] {
        let rate = hit_rate(hits, misses);
        assert!(
            rate >= min,
            "{what}: {hits} hits of {} ({rate:.2} < {min})",
            hits + misses
        );
    }
}

/// 10,000 columns in 200 files (2 million column chunks; 2,000 files, 20
/// million chunks, exhaust a 16 GB CI runner): the Columns page and the column picker
/// draw the rows in view, not every column.
#[test]
#[ignore = "a benchmark: cargo test --release -p corecut-gui --test scale_bench -- --ignored"]
fn scale_bench_wide() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    // Two rows a file: the footers (10,000 column chunks each) are the weight.
    let wide = parquet_gen::wide_file(10_000, 2);
    let files: Vec<GenFile> = (0..200)
        .map(|k| GenFile::new(&format!("part-{k:04}.parquet"), wide.clone()))
        .collect();
    write_dir(&data, &files);
    let mut r = Report::new("200 files × 10,000 columns");
    let t0 = Instant::now();
    let arc = archive_of(&data, &t.path().join("wide.corecut"));
    r.row("scan 200 files and write the snapshot", t0.elapsed(), None);
    drop(files);
    std::fs::remove_dir_all(&data).ok();
    let (mut app, open, idle) = launch_and_open(&mut r, arc);
    let (d, columns) = measure(&mut app, |app| {
        app.press("id:nav-columns").unwrap();
        app.wait_for_within("id:columns-table", Duration::from_secs(120))
            .unwrap();
    });
    r.row("Columns page", d, Some(columns));
    let (d, filter) = measure(&mut app, |app| {
        app.type_text("id:column-filter", "number_0999").unwrap();
        app.wait_for_within(
            "text:a_rather_long_column_name_number_09999",
            Duration::from_secs(60),
        )
        .unwrap();
    });
    r.row("filter the columns", d, Some(filter));
    let (d, sim) = measure(&mut app, |app| {
        app.press("id:nav-simulator").unwrap();
        app.wait_for_within("id:page-simulator", Duration::from_secs(120))
            .unwrap();
    });
    r.row("Fix Plan page", d, Some(sim));
    r.publish();
    for (what, got, max) in [
        ("idle layouts", idle.layouts, 0),
        ("idle text measures", idle.text_measures, 0),
        (
            "open the snapshot: mounted items",
            open.mount_items,
            OPEN_MOUNTS,
        ),
        (
            "Columns page: mounted items",
            columns.mount_items,
            PAGE_MOUNTS,
        ),
        ("filter: mounted items", filter.mount_items, PAGE_MOUNTS),
        ("Fix Plan page: mounted items", sim.mount_items, PAGE_MOUNTS),
    ] {
        assert!(got <= max, "{what}: {got} > budget {max}");
    }
}
