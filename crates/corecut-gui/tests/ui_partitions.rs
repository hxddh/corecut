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
    let mut app = app();

    // Overview: both EBSF columns; R3 names its column.
    app.wait_for("id:telemetry").unwrap();
    app.wait_for("text:global EBSF").unwrap();
    app.wait_for("text:in partition").unwrap();
    app.wait_for("id:intra-id").unwrap();
    app.wait_for("id:finding-R3").unwrap();
    app.wait_for("id:finding-columns-R3").unwrap();
    app.wait_until("R3 names id", Duration::from_secs(5), |s| {
        s.texts().contains(&"id")
    })
    .unwrap();

    // Skyline: the partition line and page-index coverage.
    app.press_key("mod+2").unwrap();
    app.press("id:pick-id").unwrap();
    app.wait_for("id:skyline-intra").unwrap();
    app.wait_for("id:skyline-page-index").unwrap();
    app.wait_for("id:skyline-bloom").unwrap();
    // A pick belongs to its column.
    app.press("id:span-0-0").unwrap();
    app.wait_for("id:picked").unwrap();
    app.press("id:pick-tag").unwrap();
    app.wait_for_gone("id:picked", Duration::from_secs(5))
        .unwrap();
    app.press("id:pick-id").unwrap();
    app.wait_for("text:Press a span to see its file.").unwrap();

    // The options panel scrolls and closes from outside it.
    app.press_key("mod+,").unwrap();
    app.wait_for("id:scan-options").unwrap();
    app.wait_for("id:options-scroll").unwrap();
    app.wait_for("id:opt-skip-orphans").unwrap();
    app.press("id:opt-skip-orphans").unwrap();
    app.press("id:options-backdrop").unwrap();
    app.wait_for_gone("id:scan-options", Duration::from_secs(5))
        .unwrap();

    // Lance: no codec, Bloom or sampling in the simulator.
    let lance = t.path().join("lance");
    let (files, _) = lance_gen::reference_dataset(lance_gen::DatasetOpts::default());
    write_dir(&lance, &files);
    let arc = archive_of(&lance, &t.path().join("l.corecut"));
    assert_eq!(
        wait(corecut_gui::bridge().open(arc)),
        corecut_gui::bridge::Outcome::Applied
    );
    // View 2 opens on the fragment matrix for Lance, with its index.
    app.press_key("mod+2").unwrap();
    app.wait_for("id:matrix").unwrap();
    app.wait_for("id:mx-fragments").unwrap();
    assert_eq!(app.screen().count("id:mx-no-index"), Ok(0));
    app.press_key("mod+3").unwrap();
    app.wait_for("id:lance-note").unwrap();
    assert_eq!(app.screen().count("id:codec-keep"), Ok(0));
    assert_eq!(app.screen().count("id:sample"), Ok(0));
    assert_finite_layout(&app);
}
