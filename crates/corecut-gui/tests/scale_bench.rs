//! How the workbench responds on a large table: 2,000 files of 120 columns
//! in 400 partitions. Not a pass/fail test (`--ignored`): CI runs it in
//! release and reports the timings in the job summary.
//!
//! The headless driver settles about 100 ms after every press whatever the
//! app does (a pure UI toggle measures that floor); what a step costs the
//! app is its time above that floor.

mod support;

use std::fmt::Write as _;
use std::time::{Duration, Instant};

use corecut_testkit::{GenFile, parquet_gen, write_dir};
use support::*;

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
    let mut out = String::from("| Step | Time |\n|---|---:|\n");
    let mut row = |name: &str, d: Duration| {
        let _ = writeln!(out, "| {name} | {:.0} ms |", d.as_secs_f64() * 1000.0);
        eprintln!("{name}: {d:?}");
    };
    let t0 = Instant::now();
    let arc = archive_of(&data, &t.path().join("big.corecut"));
    row("scan 2,000 files and write the snapshot", t0.elapsed());
    let t0 = Instant::now();
    assert_eq!(
        wait(corecut_gui::bridge().open(arc)),
        corecut_gui::bridge::Outcome::Applied
    );
    row("open the snapshot", t0.elapsed());
    let mut app = linux_app();
    app.wait_for_within("id:telemetry", Duration::from_secs(60))
        .unwrap();

    let t0 = Instant::now();
    app.press("id:sidebar-toggle").unwrap();
    row("driver floor (sidebar toggle)", t0.elapsed());
    app.press("id:sidebar-toggle").unwrap();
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
        let t0 = Instant::now();
        app.press(nav).unwrap();
        app.wait_for_within(id, Duration::from_secs(60)).unwrap();
        row(name, t0.elapsed());
    }
    let t0 = Instant::now();
    app.press("id:scope").unwrap();
    app.wait_for("id:scope-filter").unwrap();
    row("open the scope menu", t0.elapsed());
    let t0 = Instant::now();
    app.press("id:partition-dt=0007").unwrap();
    app.wait_for_within("id:scope-reset", Duration::from_secs(60))
        .unwrap();
    row("scope to one partition", t0.elapsed());
    app.press("id:nav-simulator").unwrap();
    app.press("id:order-columns").unwrap();
    let t0 = Instant::now();
    app.press("id:order-pick-a_rather_long_column_name_number_00003")
        .unwrap();
    app.wait_for_within("id:cmp-files", Duration::from_secs(60))
        .unwrap();
    row("change the plan", t0.elapsed());

    if let Some(path) = std::env::var_os("GITHUB_STEP_SUMMARY") {
        let text = format!(
            "### Scale benchmark: 2,000 files × 120 columns × 400 partitions\n\n{out}\nThe headless driver adds about 100 ms to every press (its floor is the sidebar toggle).\n"
        );
        let _ = std::fs::OpenOptions::new()
            .append(true)
            .open(path)
            .and_then(|mut f| std::io::Write::write_all(&mut f, text.as_bytes()));
    }
}
