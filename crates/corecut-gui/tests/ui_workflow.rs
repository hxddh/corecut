//! A session from the menus (Linux idiom): a dropped folder is scanned with
//! the panel's options, Re-scan keeps them, Close returns to the empty view;
//! and the whole window in Simplified Chinese.

mod support;

use std::time::Duration;

use support::*;

#[test]
fn drop_rescan_close_and_chinese() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data, 2000, 1000);

    let mut app = linux_app();
    app.wait_for("id:empty").unwrap();

    // A budget in the panel, then a dropped folder: the scan uses it.
    app.press("id:options").unwrap();
    app.press("id:settings-scanning").unwrap();
    app.type_text("id:opt-max-requests", "5000").unwrap();
    close_settings(&mut app);
    app.drop_files("id:workbench", vec![format!("file://{}", data.display())])
        .unwrap();
    app.wait_for("id:telemetry").unwrap();
    // Declare the column queries filter on: the layout alone names none (7.0).
    app.press("id:nav-columns").unwrap();
    app.press("id:columns-table >> text:id").unwrap();
    app.press("id:col-key").unwrap();
    app.press("id:nav-findings").unwrap();
    app.wait_for("id:finding-R3").unwrap();
    app.wait_for("text:Out-of-order data: overlapping zone maps")
        .unwrap();
    let opts = corecut_gui::bridge().state().scan_options;
    assert_eq!(opts.max_requests, Some(5000));

    // File > Rescan reads the folder again with the same options.
    let before = corecut_gui::bridge().state().revision;
    app.press("text:File").unwrap();
    app.press("text:Rescan").unwrap();
    app.wait_until("re-scanned", Duration::from_secs(20), |_| {
        let s = corecut_gui::bridge().state();
        s.revision > before && s.busy.is_empty() && s.dataset.is_some()
    })
    .unwrap();
    assert_eq!(
        corecut_gui::bridge().state().scan_options.max_requests,
        Some(5000)
    );

    // Still judged by that key: the finding never goes away.
    let snap = corecut_gui::bridge().current().unwrap();
    assert_eq!(snap.snapshot.assessment.config.keys, ["id"]);
    app.wait_for("text:Out-of-order data: overlapping zone maps")
        .unwrap();
    app.press("id:nav-overview").unwrap();

    for label in [
        "Your queries, one per line",
        "Fix this first",
        "Health score",
    ] {
        app.wait_for(&format!("text:{label}")).unwrap();
    }
    // Settings › Language › 简体中文: menus, views and findings switch language.
    app.press_key("mod+,").unwrap();
    app.press("id:settings-general").unwrap();
    app.press("id:language").unwrap();
    app.press("text:简体中文").unwrap();
    close_settings(&mut app);
    app.wait_for("text:健康分").unwrap();
    app.wait_for("text:概要").unwrap();
    app.press("id:nav-findings").unwrap();
    app.wait_for("text:数据乱序：Zone Map 区间重叠").unwrap();
    app.wait_for("text:文件").unwrap(); // the File menu
    assert_finite_layout(&app);
    app.press("id:nav-simulator").unwrap();
    app.wait_for("text:计划").unwrap();
    app.wait_for("text:复制脚本").unwrap();

    // 文件 > 关闭数据集: back to the empty view, options kept, still in Chinese.
    app.press("text:文件").unwrap();
    app.press("text:关闭数据集").unwrap();
    app.wait_for("id:empty").unwrap();
    app.wait_for("text:打开数据集").unwrap();
    assert!(corecut_gui::bridge().state().dataset.is_none());
    assert_eq!(
        corecut_gui::bridge().state().scan_options.max_requests,
        Some(5000)
    );

    // A warning says what it means in Chinese alone.
    let ice = t.path().join("ice");
    // As engines write it: `file:///C:/…` on Windows.
    let path = ice.display().to_string().replace('\\', "/");
    let root = format!("file:///{}", path.trim_start_matches('/'));
    let (files, _) = corecut_testkit::iceberg_gen::reference_table_v2(&root);
    corecut_testkit::write_dir(&ice, &files);
    std::fs::remove_file(ice.join("metadata/version-hint.text")).unwrap();
    let file = archive_of(&ice, &t.path().join("ice.corecut"));
    let b = corecut_gui::bridge();
    assert_eq!(wait(b.open(file)), corecut_gui::bridge::Outcome::Applied);
    let view = b.state().dataset.unwrap();
    assert!(!view.warnings.is_empty());
    app.wait_for("id:warnings").unwrap();
    app.wait_until("no English warning", Duration::from_secs(5), |s| {
        !view.warnings.iter().any(|w| s.shows(&w.message))
            && s.texts()
                .iter()
                .any(|t| t.contains("元数据文件当作当前版本"))
    })
    .unwrap();
    app.press("text:文件").unwrap();
    app.press("text:关闭数据集").unwrap();
    app.wait_for("id:empty").unwrap();

    // Settings › Language › English.
    app.press_key("mod+,").unwrap();
    app.press("id:language").unwrap();
    app.press("text:English").unwrap();
    close_settings(&mut app);
    app.wait_for("text:Open a dataset").unwrap();
}
