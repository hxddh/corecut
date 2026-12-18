//! How the workbench responds on a large table: 2,000 files of 120 columns
//! in 400 partitions, and 2,000 files of 10,000 columns. Benchmarks
//! (`--ignored`): CI runs them in release, reports the timings in the job
//! summary and holds the work the app does, and the wide table's time and
//! memory, to budgets.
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
) -> (nsh_testing::Headless, Duration, WorkCounts, WorkCounts) {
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
        // What the app does once the page shows (it remembers the dataset
        // among the recent ones) belongs to the opening, not to the idle
        // spell after it.
        app.settle();
    });
    r.row("open the snapshot (to the Summary page)", d, Some(open));
    // What comes due a little later by design (a tooltip shows after
    // 600 ms) is let through first; a faster opening left it to the idle
    // spell, which is there to catch what keeps running.
    app.idle(Duration::from_secs(1)).unwrap();
    // Idle: nothing runs, so the app does no work at all (no polling).
    let (_, idle) = measure(&mut app, |_| {
        std::thread::sleep(Duration::from_millis(1500))
    });
    r.row("idle for 1.5 s", Duration::ZERO, Some(idle));
    (app, d, open, idle)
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
    let (mut app, _, open, idle) = launch_and_open(&mut r, arc);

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

/// Shape of the wide benchmark: 10,000 columns of `i64`, two rows a file
/// (`CORECUT_BENCH_WIDE_FILES` sets another number of files).
const WIDE_FILES: usize = 2_000;
const WIDE_COLS: usize = 10_000;

// Budgets of the wide benchmark. 6.0 on a 4-core Linux box, 2,000 files:
// the app opened the snapshot in 15-18 s and peaked at 4.4-5.2 GiB (with
// the pages after it), the snapshot alone took 4-5 s and 3.2 GiB, the scan
// peaked at 5.1-5.5 GiB. 5.0.1 needed 12 s and
// 1.9 GiB for a tenth of it (200 files), and could not open all of it on a
// 16 GB machine. Peaks are checked on Linux, where they are measured;
// times leave room for slower runners.
const WIDE_OPEN_SECS: u64 = 90;
const WIDE_OPEN_PEAK: u64 = 7 << 30;
const WIDE_CORE_OPEN_PEAK: u64 = 5 << 30;
const WIDE_SCAN_PEAK: u64 = 9 << 30;

fn wide_files() -> usize {
    std::env::var("CORECUT_BENCH_WIDE_FILES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(WIDE_FILES)
}

/// Peak resident memory of this process so far (`VmHWM`), on Linux.
fn peak_rss() -> Option<u64> {
    let s = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = s.lines().find(|l| l.starts_with("VmHWM:"))?;
    let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb * 1024)
}

fn mib(b: Option<u64>) -> String {
    b.map_or_else(|| "–".into(), |b| format!("{} MiB", b >> 20))
}

type Results = std::collections::BTreeMap<String, u64>;

/// Runs one phase of the wide benchmark in a fresh process (this test
/// binary, the child test below), so each phase's peak memory is its own.
/// Returns the child's `key=value` results.
fn child(mode: &str, data: &std::path::Path, arc: &std::path::Path) -> Results {
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "scale_bench_wide_child",
            "--exact",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("CORECUT_BENCH_CHILD", mode)
        .env("CORECUT_BENCH_DATA", data)
        .env("CORECUT_BENCH_ARCHIVE", arc)
        .stderr(std::process::Stdio::inherit())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{mode} phase failed:\n{stdout}");
    stdout
        .lines()
        // The harness may print the test's name on the same line.
        .filter_map(|l| l.split_once("CORECUT-BENCH ").map(|(_, kv)| kv))
        .filter_map(|kv| kv.split_once('='))
        .filter_map(|(k, v)| Some((k.to_string(), v.parse().ok()?)))
        .collect()
}

/// 10,000 columns in 2,000 files (20 million column chunks; two rows a
/// file: the footers are the weight): the Columns page and the column
/// picker draw the rows in view, not every column. The scan, the opening
/// of the snapshot and the app each run in a process of their own, their
/// peak memory measured (Linux) and held to budgets.
#[test]
#[ignore = "a benchmark: cargo test --release -p corecut-gui --test scale_bench -- --ignored"]
fn scale_bench_wide() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    {
        let wide = parquet_gen::wide_file(WIDE_COLS, 2);
        for k in 0..wide_files() {
            std::fs::write(data.join(format!("part-{k:04}.parquet")), &wide).unwrap();
        }
    }
    let arc = t.path().join("wide.corecut");
    let scan = child("scan", &data, &arc);
    std::fs::remove_dir_all(&data).ok();
    let size = std::fs::metadata(&arc).unwrap().len();
    let core = child("core", &data, &arc);
    let app = child("app", &data, &arc);
    let title = format!(
        "{} files × {WIDE_COLS} columns: time and memory",
        wide_files()
    );
    let mut out = String::from("| Phase | Time | Peak memory |\n|---|---:|---:|\n");
    for (name, r) in [
        ("scan and write the snapshot", &scan),
        ("open the snapshot (core)", &core),
        ("open the snapshot in the app", &app),
    ] {
        let (ms, peak) = (r["ms"], r.get("peak_bytes").copied());
        let _ = writeln!(out, "| {name} | {ms} ms | {} |", mib(peak));
        eprintln!("{name}: {ms} ms, peak {}", mib(peak));
    }
    let _ = writeln!(out, "\nSnapshot: {} MiB ({size} bytes).", size >> 20);
    let _ = writeln!(
        out,
        "Opening in the app, in ms: snapshot {}, scope choices {}, forensics {}, fragment matrix {}, projection {}.",
        core["ms"], core["choices_ms"], core["forensics_ms"], core["matrix_ms"], core["project_ms"]
    );
    eprint!("{out}");
    if let Some(path) = std::env::var_os("GITHUB_STEP_SUMMARY") {
        let text = format!("### Scale benchmark: {title}\n\n{out}\n");
        let _ = std::fs::OpenOptions::new()
            .append(true)
            .open(path)
            .and_then(|mut f| std::io::Write::write_all(&mut f, text.as_bytes()));
    }
    // Budgets for the benchmark's own size (another size only reports).
    if wide_files() != WIDE_FILES {
        return;
    }
    assert!(
        app["ms"] <= WIDE_OPEN_SECS * 1000,
        "opening in the app: {} ms > budget {} s",
        app["ms"],
        WIDE_OPEN_SECS
    );
    for (what, r, max) in [
        ("opening in the app", &app, WIDE_OPEN_PEAK),
        ("opening the snapshot", &core, WIDE_CORE_OPEN_PEAK),
        ("the scan", &scan, WIDE_SCAN_PEAK),
    ] {
        if let Some(&peak) = r.get("peak_bytes") {
            assert!(
                peak <= max,
                "{what}: peak {} MiB > budget {} MiB",
                peak >> 20,
                max >> 20
            );
        }
    }
}

/// One phase of [`scale_bench_wide`], in a process of its own: a no-op
/// unless that benchmark started it.
#[test]
#[ignore = "a benchmark: cargo test --release -p corecut-gui --test scale_bench -- --ignored"]
fn scale_bench_wide_child() {
    let (Some(mode), Some(data), Some(arc)) = (
        std::env::var("CORECUT_BENCH_CHILD").ok(),
        std::env::var_os("CORECUT_BENCH_DATA"),
        std::env::var_os("CORECUT_BENCH_ARCHIVE"),
    ) else {
        return;
    };
    let (data, arc) = (
        std::path::PathBuf::from(data),
        std::path::PathBuf::from(arc),
    );
    let report = |k: &str, v: u64| println!("CORECUT-BENCH {k}={v}");
    let peak = || {
        if let Some(p) = peak_rss() {
            report("peak_bytes", p);
        }
    };
    match mode.as_str() {
        "scan" => {
            let t0 = Instant::now();
            archive_of(&data, &arc);
            report("ms", t0.elapsed().as_millis() as u64);
            peak();
        }
        "core" => {
            use corecut_core::{archive, forensics, report as rep, scope, sim};
            let t0 = Instant::now();
            let a = archive::open(&arc, archive::DEFAULT_MEM_BUDGET).unwrap();
            report("ms", t0.elapsed().as_millis() as u64);
            peak();
            // What the app derives on opening, step by step.
            let s = &a.snapshot;
            let time = |k: &str, f: &dyn Fn()| {
                let t0 = Instant::now();
                f();
                report(k, t0.elapsed().as_millis() as u64);
            };
            time("overview_ms", &|| drop(rep::overview(s, None)));
            time("choices_ms", &|| drop(scope::choices(s)));
            time("forensics_ms", &|| drop(forensics::forensics(s)));
            time("matrix_ms", &|| drop(forensics::fragment_matrix(s)));
            time("project_ms", &|| {
                drop(sim::project(s, &sim::SimPlan::default(), None))
            });
        }
        "app" => {
            let mut r = Report::new("wide table in the app");
            let (mut app, d, open, idle) = launch_and_open(&mut r, arc);
            report("ms", d.as_millis() as u64);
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
            peak();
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
        other => panic!("unknown phase {other}"),
    }
}
