//! A remote table opens from its metadata tree first; its full listing
//! (orphans) follows in the background, and cancelling it keeps the first
//! results.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use corecut_gui::bridge::{AppBridge, JobKind, Outcome, ScanRequest};
use corecut_testkit::mock_s3::MockS3;
use corecut_testkit::{iceberg_gen, upload};

fn wait(rx: futures::channel::oneshot::Receiver<Outcome>) -> Outcome {
    futures::executor::block_on(rx).unwrap()
}

fn until(b: &AppBridge, what: &str, f: impl Fn(&corecut_gui::bridge::StateView) -> bool) {
    let start = Instant::now();
    while !f(&b.state()) {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "timed out: {what}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn skipped(s: &corecut_gui::bridge::StateView) -> bool {
    s.dataset.as_ref().is_some_and(|d| {
        d.warnings
            .iter()
            .any(|w| w.message.contains("orphan listing skipped"))
    })
}

#[test]
fn metadata_first_then_orphans() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let s3 = rt.block_on(MockS3::start());
    let (files, truth) = iceberg_gen::reference_table_v2("s3://bkt/wh/tbl");
    upload(&s3, "bkt", "wh/tbl", &files);
    assert!(!truth.orphans.is_empty());
    let req = ScanRequest {
        endpoint: Some(s3.endpoint()),
        path_style: true,
        anonymous: true,
        region: Some("us-east-1".into()),
        ..ScanRequest::default()
    };
    let b = AppBridge::new();
    let c = s3.counters();
    let (get0, list0) = (
        c.get_object.load(Ordering::SeqCst),
        c.list.load(Ordering::SeqCst),
    );

    // Slow listings: the first phase is on screen while the second (one
    // listing, no object read) runs.
    s3.modes().list_delay_ms.store(400, Ordering::SeqCst);
    let rx = b.scan("s3://bkt/wh/tbl".into(), req.clone());
    until(&b, "first phase", |s| s.reconciling);
    let s = b.state();
    assert!(skipped(&s), "the first phase skips orphans");
    assert!(s.scope_choices.is_some());
    assert!(
        s.busy
            .iter()
            .any(|x| x.phase.as_deref() == Some("reconcile"))
    );
    // The views work on the first phase: a scope, the forensics.
    b.set_scope(corecut_core::scope::Scope::Dirty).ok();
    assert!(b.forensics().is_some());
    b.set_scope(corecut_core::scope::Scope::All).unwrap();

    s3.modes().list_delay_ms.store(0, Ordering::SeqCst);
    assert_eq!(wait(rx), Outcome::Applied);
    let s = b.state();
    assert!(!s.reconciling);
    assert!(!skipped(&s), "the second phase lists orphans");
    let d = s.dataset.as_ref().unwrap();
    assert!(d.reclaimable.orphan_bytes > 0);
    // metadata/ once, the table root once.
    assert_eq!(c.list.load(Ordering::SeqCst) - list0, 2);
    let two_phase_gets = c.get_object.load(Ordering::SeqCst) - get0;
    let two_phase = s.dataset.clone().unwrap();

    // A single full scan reads exactly as many objects: the second phase
    // read none again.
    let get1 = c.get_object.load(Ordering::SeqCst);
    let single = rt
        .block_on(corecut_core::scan::scan(
            &corecut_core::Location::parse("s3://bkt/wh/tbl").unwrap(),
            &corecut_core::scan::ScanOptions {
                store: corecut_core::probe::StoreOptions {
                    endpoint: Some(s3.endpoint()),
                    path_style: true,
                    anonymous: true,
                    region: Some("us-east-1".into()),
                    profile: None,
                    vended: None,
                },
                ..Default::default()
            },
            tokio_util::sync::CancellationToken::new(),
        ))
        .unwrap();
    assert_eq!(c.get_object.load(Ordering::SeqCst) - get1, two_phase_gets);
    assert_eq!(
        single.dataset.meta.orphan_analysis,
        corecut_core::model::OrphanAnalysis::Enabled
    );
    // The same findings and reclaimable bytes as the single scan.
    let one = corecut_core::report::overview(
        &corecut_core::report::snapshot(single.dataset, &Default::default(), None),
        None,
    );
    let rules =
        |o: &corecut_core::report::Overview| o.findings.iter().map(|f| f.rule).collect::<Vec<_>>();
    assert_eq!(rules(&two_phase), rules(&one));
    assert_eq!(two_phase.reclaimable, one.reclaimable);

    // Rescan & compare: metadata first, then the orphan listing; the
    // comparison ends on the complete scan.
    s3.modes().list_delay_ms.store(400, Ordering::SeqCst);
    let rx = b.rescan_and_diff(req.clone()).unwrap();
    until(&b, "rescan first phase", |s| {
        s.reconciling && s.diff.is_some()
    });
    s3.modes().list_delay_ms.store(0, Ordering::SeqCst);
    assert_eq!(wait(rx), Outcome::Applied);
    let s = b.state();
    assert!(!s.reconciling && !skipped(&s));
    assert_eq!(s.diff.as_ref().unwrap().delta.orphan_bytes, 0);
    assert_eq!(s.view, corecut_gui::bridge::View::Diff);

    // Esc during the second phase keeps the first phase's dataset.
    s3.modes().list_delay_ms.store(1000, Ordering::SeqCst);
    let rx = b.scan("s3://bkt/wh/tbl".into(), req.clone());
    until(&b, "first phase again", |s| s.reconciling);
    b.cancel(Some(JobKind::Load));
    assert_eq!(wait(rx), Outcome::Cancelled);
    let s = b.state();
    assert!(s.dataset.is_some() && skipped(&s) && !s.reconciling);

    // Skip orphans asked for: one phase only.
    s3.modes().list_delay_ms.store(0, Ordering::SeqCst);
    let quick = ScanRequest {
        skip_orphans: true,
        ..req
    };
    assert_eq!(
        wait(b.scan("s3://bkt/wh/tbl".into(), quick)),
        Outcome::Applied
    );
    assert!(skipped(&b.state()));
}
