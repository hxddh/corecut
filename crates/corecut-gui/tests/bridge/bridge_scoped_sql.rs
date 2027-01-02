//! Evidence SQL runs on the scope in view: a partition's query counts the
//! partition's files, not the table's.

use crate::support;

use corecut_core::scope::Scope;
use corecut_gui::bridge::{AppBridge, Outcome, ScanRequest};
use corecut_testkit::{GenFile, parquet_gen, write_dir};
use support::wait;

fn count(b: &AppBridge, sql: &str) -> String {
    assert_eq!(
        wait(b.evidence(None, Some(sql.into())).unwrap()),
        Outcome::Applied
    );
    let r = b.state().drawer.unwrap().result.unwrap();
    r.rows[0][0].to_string()
}

#[test]
fn evidence_sql_follows_the_scope() {
    let t = tempfile::tempdir().unwrap();
    let files: Vec<GenFile> = (0..4)
        .map(|p| {
            let v: Vec<i64> = (0..400).map(|i| ((i % 100) * 4 + i / 100) as i64).collect();
            GenFile::new(
                &format!("dt=2026-01-0{}/part-0.parquet", p + 1),
                parquet_gen::int_file(&v, 4, 100),
            )
        })
        .collect();
    write_dir(t.path(), &files);
    let b = AppBridge::new();
    assert_eq!(
        wait(
            b.open_paths(vec![t.path().to_path_buf()], ScanRequest::default())
                .unwrap()
        ),
        Outcome::Applied
    );
    let q = "SELECT COUNT(*) FROM files WHERE kind = 'data'";
    assert_eq!(count(&b, q), "4");
    b.set_scope(Scope::Partition(r#"{"dt":"2026-01-02"}"#.into()))
        .unwrap();
    assert_eq!(count(&b, q), "1");
    // A stored evidence query resolves against the scope's assessment.
    let id = b
        .state()
        .dataset
        .unwrap()
        .findings
        .first()
        .map(|f| f.evidence_sql_id.clone());
    if let Some(id) = id {
        assert_eq!(wait(b.evidence(Some(id), None).unwrap()), Outcome::Applied);
        assert!(b.state().drawer.unwrap().error.is_none());
    }
    b.set_scope(Scope::All).unwrap();
    assert_eq!(count(&b, q), "4");
}
