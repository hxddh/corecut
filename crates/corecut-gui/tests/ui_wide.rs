//! 2.2 workbench craft (wide tables): preferences and recent sources kept in the app's
//! storage, the quick switcher (mod+K), "Simulate fix" on a finding, the
//! one-bar drawer, segmented controls, the wide-table column list, native
//! context menus and Rescan & Compare.

mod support;

use std::time::Duration;

use corecut_gui::bridge::Outcome;
use corecut_testkit::{GenFile, parquet_gen, write_dir};
use support::*;

#[test]
fn wide_tables_list_their_columns() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    write_dir(
        &data,
        &[GenFile::new("w.parquet", parquet_gen::wide_file(40, 400))],
    );
    let arc = archive_of(&data, &t.path().join("w.corecut"));
    assert_eq!(wait(corecut_gui::bridge().open(arc)), Outcome::Applied);
    let bridge = corecut_gui::bridge;
    let mut app = linux_app();
    app.wait_for("id:telemetry").unwrap();
    let cols = bridge().state().sortable_columns;
    assert!(cols.len() > 10, "{cols:?}");
    app.press("id:nav-simulator").unwrap();
    app.wait_for("id:order-columns").unwrap();
    // At most the six likeliest as chips; the rest from the list.
    let chips = cols
        .iter()
        .filter(|c| app.screen().count(&format!("id:order-{c}")) == Ok(1))
        .count();
    assert!(chips <= 6, "{chips}");
    let last = cols.last().unwrap().clone();
    app.press("id:order-columns").unwrap();
    app.type_text("id:order-filter", &last).unwrap();
    app.press(&format!("id:order-pick-{last}")).unwrap();
    app.wait_until("sorted by the last column", Duration::from_secs(5), |_| {
        bridge().state().plan.order_by == [last.clone()]
    })
    .unwrap();
    app.press_key("escape").unwrap();
    // Zone maps: a searchable list of the columns.
    app.press("id:nav-skyline").unwrap();
    app.press("id:zone-column").unwrap();
    app.wait_for("id:zone-column-search").unwrap();
    app.type_text("id:zone-column-search", &last).unwrap();
    app.press(&format!("text:{last}")).unwrap();
    app.wait_until(
        "zone maps of the last column",
        Duration::from_secs(5),
        |_| bridge().state().column.as_deref() == Some(last.as_str()),
    )
    .unwrap();
}
