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
    app.type_text("id:opt-max-requests", "5000").unwrap();
    app.press("id:options-close").unwrap();
    app.drop_files("id:workbench", vec![format!("file://{}", data.display())])
        .unwrap();
    app.wait_for("id:telemetry").unwrap();
    let opts = corecut_gui::bridge().state().scan_options;
    assert_eq!(opts.max_requests, Some(5000));

    // File > Re-scan reads the folder again with the same options.
    let before = corecut_gui::bridge().state().revision;
    app.press("text:File").unwrap();
    app.press("text:Re-scan").unwrap();
    app.wait_until("re-scanned", Duration::from_secs(20), |_| {
        let s = corecut_gui::bridge().state();
        s.revision > before && s.busy.is_empty() && s.dataset.is_some()
    })
    .unwrap();
    assert_eq!(
        corecut_gui::bridge().state().scan_options.max_requests,
        Some(5000)
    );

    for label in ["Health", "Findings", "EBSF"] {
        app.wait_for(&format!("text:{label}")).unwrap();
    }
    // View > Language > 简体中文: menus, views and findings switch language.
    app.press("text:View").unwrap();
    app.press("text:Language").unwrap();
    app.press("text:简体中文").unwrap();
    app.wait_for("text:健康度").unwrap();
    app.wait_for("text:总览").unwrap();
    app.wait_for("text:数据乱序：Zone Map 区间重叠").unwrap();
    app.wait_for("text:文件").unwrap(); // the File menu
    assert_finite_layout(&app);
    app.press_key("mod+3").unwrap();
    app.wait_for("text:方案").unwrap();
    app.wait_for("text:复制脚本").unwrap();

    // 文件 > 关闭快照: back to the empty view, options kept, still in Chinese.
    app.press("text:文件").unwrap();
    app.press("text:关闭快照").unwrap();
    app.wait_for("id:empty").unwrap();
    app.wait_for("text:拖入数据集或 .corecut 快照").unwrap();
    assert!(corecut_gui::bridge().state().dataset.is_none());
    assert_eq!(
        corecut_gui::bridge().state().scan_options.max_requests,
        Some(5000)
    );

    // 显示 > 语言 > English.
    app.press("text:显示").unwrap();
    app.press("text:语言").unwrap();
    app.press("text:English").unwrap();
    app.wait_for("text:Drop a dataset or a .corecut snapshot")
        .unwrap();
}
