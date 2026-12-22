//! A partitioned table: EBSF inside partitions next to the global one, the
//! columns a finding names, page-index coverage, a pick that does not
//! outlive its column; the options panel closes from outside; a Lance
//! dataset's simulator offers only what Lance can do.

mod support;

use std::time::Duration;

use corecut_testkit::{GenFile, lance_gen, parquet_gen, write_dir};
use support::*;

/// Four Hive partitions, rows shuffled across the row groups of each.
fn partitioned(dir: &std::path::Path) {
    let groups = 6usize;
    let v: Vec<i64> = (0..groups * 100)
        .map(|i| ((i % 100) * groups + i / 100) as i64)
        .collect();
    let files: Vec<GenFile> = (0..4)
        .map(|p| {
            GenFile::new(
                &format!("dt=2026-01-0{}/part-0.parquet", p + 1),
                parquet_gen::int_file(&v, 4, 100),
            )
        })
        .collect();
    write_dir(dir, &files);
}

#[test]
fn partitions_findings_picks_options_and_lance() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    partitioned(&data);
    let arc = archive_of(&data, &t.path().join("p.corecut"));
    assert_eq!(
        wait(corecut_gui::bridge().open(arc)),
        corecut_gui::bridge::Outcome::Applied
    );
    let mut app = linux_app();

    app.wait_for("id:telemetry").unwrap();
    app.wait_for("id:finding-R3").unwrap();
    // Columns: overlap across the table and inside partitions.
    app.press("id:nav-columns").unwrap();
    app.wait_for("text:Lookup (table)").unwrap();
    app.wait_for("text:Lookup (partition)").unwrap();
    // The finding names its column.
    app.press("id:nav-findings").unwrap();
    app.wait_for("id:finding-columns-R3").unwrap();
    app.wait_until("R3 names id", Duration::from_secs(5), |s| {
        s.texts().contains(&"id")
    })
    .unwrap();

    // Zone maps of id: overlap inside partitions, page index and Bloom
    // coverage; a picked span belongs to its column.
    app.press("id:nav-skyline").unwrap();
    app.press("id:zone-column").unwrap();
    app.press("role:option[id]").unwrap();
    app.wait_for("id:skyline-intra").unwrap();
    app.wait_for("id:skyline-page-index").unwrap();
    app.wait_for("id:skyline-bloom").unwrap();
    // The strip is one chart: the span under the pointer shows.
    app.hover("id:zone-strip").unwrap();
    app.wait_for("id:picked").unwrap();
    app.press("id:zone-column").unwrap();
    app.press("role:option[tag]").unwrap();
    app.wait_for_gone("id:picked", Duration::from_secs(5))
        .unwrap();
    app.press("id:zone-column").unwrap();
    app.press("role:option[id]").unwrap();
    app.wait_for("text:Press a span, or use ↑ and ↓, to see its file.")
        .unwrap();

    // Settings › Scanning: skip the orphan listing.
    app.press_key("mod+,").unwrap();
    app.wait_for("id:settings").unwrap();
    app.press("id:settings-scanning").unwrap();
    app.press("id:opt-skip-orphans").unwrap();
    close_settings(&mut app);

    // Lance opens on its fragments; its plan has no codec or sampling.
    let lance = t.path().join("lance");
    let (files, _) = lance_gen::reference_dataset(lance_gen::DatasetOpts::default());
    write_dir(&lance, &files);
    let arc = archive_of(&lance, &t.path().join("l.corecut"));
    assert_eq!(
        wait(corecut_gui::bridge().open(arc)),
        corecut_gui::bridge::Outcome::Applied
    );
    app.press("id:nav-skyline").unwrap();
    app.wait_for("id:matrix").unwrap();
    app.wait_for("id:mx-fragments").unwrap();
    assert_eq!(app.screen().count("id:mx-no-index"), Ok(0));
    // One fragment is in no index, which the page says; no zone maps.
    app.wait_for("text:BTREE").unwrap();
    app.wait_for("id:mx-not-indexed").unwrap();
    assert_eq!(app.screen().count("id:mode-zones"), Ok(0));
    app.press("id:nav-simulator").unwrap();
    app.wait_for("id:lance-note").unwrap();
    assert_eq!(app.screen().count("id:codec"), Ok(0));
    assert_eq!(app.screen().count("id:sample"), Ok(0));
    assert_finite_layout(&app);
}
