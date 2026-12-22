//! The scope bar's partition picker on a table of many partitions: every
//! partition listed (clean ones too), a filter, one press to scope.

mod support;

use std::time::Duration;

use corecut_core::scope::Scope;
use corecut_testkit::{GenFile, parquet_gen, write_dir};
use support::*;

#[test]
fn the_picker_reaches_every_partition() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    // Twelve sorted (clean) partitions and one shuffled.
    let sorted: Vec<i64> = (0..400).collect();
    let shuffled: Vec<i64> = (0..400).map(|i| ((i % 100) * 4 + i / 100) as i64).collect();
    let mut files: Vec<GenFile> = (1..=12)
        .map(|p| {
            GenFile::new(
                &format!("p={p:02}/part-0.parquet"),
                parquet_gen::int_file(&sorted, 4, 100),
            )
        })
        .collect();
    // Two files of four row groups, each spanning the range: out of order
    // by R3's thresholds inside the partition.
    for k in 0..2 {
        files.push(GenFile::new(
            &format!("p=hot/part-{k}.parquet"),
            parquet_gen::int_file(&shuffled, 4, 100),
        ));
    }
    write_dir(&data, &files);
    let arc = archive_of(&data, &t.path().join("m.corecut"));
    assert_eq!(
        wait(corecut_gui::bridge().open(arc)),
        corecut_gui::bridge::Outcome::Applied
    );
    let bridge = corecut_gui::bridge;
    let mut app = app();
    app.wait_for("id:scope").unwrap();
    // The shuffled partition, from the Partitions page: its rule fires inside
    // it only.
    app.press("id:nav-partitions").unwrap();
    app.press("id:partitions-table >> text:p=hot").unwrap();
    app.press("id:part-scope").unwrap();
    app.wait_until("hot partition", Duration::from_secs(5), |_| {
        bridge().state().scope == Scope::Partition(r#"{"p":"hot"}"#.into())
    })
    .unwrap();
    app.press("id:nav-overview").unwrap();
    app.wait_for("id:finding-R3").unwrap();
    app.wait_for("id:scope-reset").unwrap();
    app.press("id:scope-reset").unwrap();
    app.wait_for_gone("id:scope-reset", Duration::from_secs(5))
        .unwrap();
    app.press("id:scope").unwrap();
    app.wait_for("text:Partitions · 13").unwrap();
    app.wait_for("id:scope-filter").unwrap();
    // Clean partitions are listed, the dirty one first.
    app.wait_for("id:partition-p=hot").unwrap();
    app.wait_for("id:partition-p=01").unwrap();
    app.type_text("id:scope-filter", "11").unwrap();
    app.wait_for_gone("id:partition-p=01", Duration::from_secs(5))
        .unwrap();
    app.press("id:partition-p=11").unwrap();
    app.wait_until("partition 11", Duration::from_secs(5), |_| {
        bridge().state().scope == Scope::Partition(r#"{"p":"11"}"#.into())
    })
    .unwrap();
    // Not a quick chip: the picker shows it.
    app.wait_for("text:p=11").unwrap();
    app.wait_for_gone("id:scope-filter", Duration::from_secs(5))
        .unwrap();

    // Fragments name their partition in the matrix.
    app.press("id:nav-skyline").unwrap();
    app.press("id:mode-matrix").unwrap();
    app.wait_for("id:matrix").unwrap();
    app.wait_for("text:p=11").unwrap();
    assert_finite_layout(&app);
}
