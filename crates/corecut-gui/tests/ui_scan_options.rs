//! The scan options panel: dry run, budget (partial snapshots), AWS
//! profiles and a redaction salt shared by two exports.

mod support;

use std::time::Duration;

use support::*;

const CHILD: &str = "CORECUT_UI_CHILD";

/// The AWS shared files are named by environment variables, which a test
/// cannot set in its own process without `unsafe` (forbidden here): it runs
/// itself again as a child with them set.
#[test]
fn estimate_budget_profiles_and_salt() {
    if std::env::var_os(CHILD).is_some() {
        return body();
    }
    let aws = tempfile::tempdir().unwrap();
    std::fs::write(
        aws.path().join("credentials"),
        "[work]\naws_access_key_id = A\naws_secret_access_key = B\n",
    )
    .unwrap();
    std::fs::write(
        aws.path().join("config"),
        "[profile staging]\nregion = eu-west-1\n",
    )
    .unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "estimate_budget_profiles_and_salt",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD, "1")
        .env(
            "AWS_SHARED_CREDENTIALS_FILE",
            aws.path().join("credentials"),
        )
        .env("AWS_CONFIG_FILE", aws.path().join("config"))
        .status()
        .unwrap();
    assert!(status.success(), "the child run failed: {status}");
}

fn body() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data, 2000, 1000); // 8 files

    let mut app = linux_app();
    app.wait_for("id:empty").unwrap();

    // Estimate: listings only, the workbench stays empty.
    app.type_text("id:uri", &data.display().to_string())
        .unwrap();
    app.press("id:estimate-uri").unwrap();
    app.wait_for("id:dry-run").unwrap();
    app.wait_until("estimate counts 8 files", Duration::from_secs(10), |s| {
        s.texts().iter().any(|t| t.starts_with("8 files to probe"))
    })
    .unwrap();
    assert!(corecut_gui::bridge().state().dataset.is_none());

    // Scan now: a full snapshot, not partial.
    app.press("id:dry-run-scan").unwrap();
    app.wait_for("id:telemetry").unwrap();
    assert!(!corecut_gui::bridge().state().partial);

    // The panel lists both profiles; a budget of 3 requests gives a partial snapshot.
    app.press_key("mod+,").unwrap();
    app.wait_for("id:settings").unwrap();
    app.press("id:settings-connections").unwrap();
    app.press("id:opt-credentials").unwrap();
    app.wait_for("text:work").unwrap();
    app.wait_for("text:staging").unwrap();
    app.press("text:staging").unwrap();
    app.wait_until("profile", Duration::from_secs(5), |_| {
        corecut_gui::bridge().state().scan_options.profile.is_none()
    })
    .ok();
    app.press("id:settings-scanning").unwrap();
    app.type_text("id:opt-max-requests", "3").unwrap();
    app.press("id:settings-done").unwrap();
    app.wait_for_gone("id:settings", Duration::from_secs(2))
        .unwrap();
    app.on_pick_paths(vec![data.clone()]).unwrap();
    app.press("text:File").unwrap();
    app.press("text:Scan Folder…").unwrap();
    app.wait_for("id:partial").unwrap();
    let st = corecut_gui::bridge().state();
    assert!(st.partial);
    assert_eq!(st.scan_options.max_requests, Some(3));

    // Two redacted exports with one salt file carry the same fingerprint.
    let salt = t.path().join("salt.bin");
    std::fs::write(&salt, b"a shared salt for comparable exports").unwrap();
    app.press_key("mod+,").unwrap();
    app.press("id:settings-privacy").unwrap();
    app.on_pick_paths(vec![salt.clone()]).unwrap();
    app.press("id:opt-salt").unwrap();
    app.wait_until("salt chosen", Duration::from_secs(5), |s| {
        s.texts().iter().any(|t| t.ends_with("salt.bin"))
    })
    .unwrap();
    app.press("id:settings-done").unwrap();
    let mut fingerprints = Vec::new();
    for name in ["r1.corecut", "r2.corecut"] {
        let out = t.path().join(name);
        app.on_pick_save_path(Some(out.clone())).unwrap();
        app.press("text:File").unwrap();
        app.press("text:Export Redacted Snapshot…").unwrap();
        app.wait_until("export written", Duration::from_secs(20), |_| out.exists())
            .unwrap();
        std::thread::sleep(Duration::from_millis(300));
        let a = corecut_core::archive::open(&out, 1 << 30).unwrap();
        assert_eq!(a.manifest.redaction, "redacted");
        fingerprints.push(a.manifest.salt_fingerprint.clone().unwrap());
    }
    assert_eq!(fingerprints[0], fingerprints[1]);
    assert_finite_layout(&app);
}
