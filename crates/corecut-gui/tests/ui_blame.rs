//! Who made it worse: the Compare page blames the writer and partition of
//! the small files added, and the History page names a writer whose small
//! files keep growing; either one, pressed, scopes the dataset in view.

mod support;

use std::time::Duration;

use corecut_core::scope::Scope;
use corecut_gui::bridge::Outcome;
use corecut_testkit::{GenFile, parquet_gen, write_dir};
use support::*;

const BATCH: &str = "spark-batch";
const STREAM: &str = "flink-stream";

/// Sorted files by the batch writer: two in `dt=1`, two in `dt=2`.
fn base() -> Vec<GenFile> {
    (0..4i64)
        .map(|i| {
            GenFile::new(
                &format!("dt={}/batch-{i}.parquet", i / 2 + 1),
                parquet_gen::int_file_by(
                    &(i * 10_000..(i + 1) * 10_000).collect::<Vec<_>>(),
                    4,
                    10_000,
                    BATCH,
                ),
            )
        })
        .collect()
}

/// Small files the streaming writer drops into `dt=2`, `from..to`.
fn trickle(from: usize, to: usize) -> Vec<GenFile> {
    (from..to)
        .map(|j| {
            let vals: Vec<i64> = (0..1000).map(|r| 20_000 + r * 20 + j as i64).collect();
            GenFile::new(
                &format!("dt=2/stream-{j}.parquet"),
                parquet_gen::int_file_by(&vals, 2, 1000, STREAM),
            )
        })
        .collect()
}

#[test]
fn attribution_and_growing_writers() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    let hist = t.path().join("history");
    std::fs::create_dir_all(&hist).unwrap();
    // One table, snapshotted as the stream adds 0, 2, 4 then 6 small files.
    write_dir(&data, &base());
    let mut snaps = Vec::new();
    for (i, (from, to)) in [(0, 0), (0, 2), (2, 4), (4, 6)].into_iter().enumerate() {
        write_dir(&data, &trickle(from, to));
        snaps.push(archive_of(&data, &hist.join(format!("t-{i}.corecut"))));
        // Snapshot times are whole milliseconds: keep them apart.
        std::thread::sleep(Duration::from_millis(20));
    }
    let b = corecut_gui::bridge();
    assert_eq!(wait(b.open(snaps[3].clone())), Outcome::Applied);
    assert_eq!(
        wait(b.load_diff(snaps[0].clone(), snaps[3].clone())),
        Outcome::Applied
    );

    let mut app = linux_app();
    // Compare: the small files added are the stream's, in dt=2.
    app.wait_for("id:attribution").unwrap();
    app.wait_for("id:cause-small_files").unwrap();
    app.wait_until("blamed on the stream", Duration::from_secs(5), |s| {
        s.texts()
            .iter()
            .any(|t| t.starts_with(&format!("{STREAM} · 100")))
    })
    .unwrap();
    app.wait_for("id:cause-small_files-partition-0").unwrap();
    app.wait_until("added files", Duration::from_secs(5), |s| {
        s.texts().iter().any(|t| t.starts_with("6 files added"))
    })
    .unwrap();
    // Pressed: the dataset in view is scoped to that writer.
    app.press("id:cause-small_files-writer-0").unwrap();
    app.wait_until("writer scope", Duration::from_secs(10), |_| {
        b.state().scope == Scope::Writer(STREAM.into())
    })
    .unwrap();
    b.set_scope(Scope::All).unwrap();

    // History: the stream's small files grew in every snapshot.
    app.press("id:nav-history").unwrap();
    app.wait_for("id:history-off").unwrap();
    app.on_open_dialog(vec![hist.clone()]).unwrap();
    app.press("id:history-choose").unwrap();
    app.wait_for("id:history-table").unwrap();
    app.wait_for("id:history-growing").unwrap();
    app.wait_for(&format!("id:growing-{STREAM}")).unwrap();
    app.wait_for("text:2 → 4 → 6 small files").unwrap();
    assert_eq!(
        app.screen().count(&format!("id:growing-{BATCH}")),
        Ok(0),
        "the batch writer's small files do not grow"
    );
    app.press(&format!("id:growing-{STREAM}")).unwrap();
    app.wait_until("writer scope", Duration::from_secs(10), |_| {
        b.state().scope == Scope::Writer(STREAM.into())
    })
    .unwrap();
    assert_finite_layout(&app);
}
