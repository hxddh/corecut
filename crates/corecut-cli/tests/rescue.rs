//! `corecut check` and `corecut rescue` end to end: exit codes, what is
//! written and where, and the same over S3 and MCP. Whether engines read the
//! rescued tables is `tests/closed_loop/rescue.py`'s to prove.

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};

use corecut_testkit::{iceberg_gen, mock_s3::MockS3, upload, write_dir};
use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_corecut");

fn run(args: &[&str]) -> (i32, Value) {
    let o = Command::new(BIN)
        .args(args)
        .arg("--json")
        .output()
        .expect("spawn corecut");
    let v = serde_json::from_slice(&o.stdout)
        .unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&o.stderr)));
    (o.status.code().unwrap_or(-1), v)
}

fn p(path: &Path) -> &str {
    path.to_str().unwrap()
}

fn tree(d: &Path) -> Vec<(String, Vec<u8>)> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(d).unwrap() {
        let path = e.unwrap().path();
        if path.is_dir() {
            out.extend(tree(&path));
        } else {
            out.push((p(&path).to_string(), std::fs::read(&path).unwrap()));
        }
    }
    out.sort();
    out
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let at = to.join(e.file_name());
        if e.path().is_dir() {
            copy(&e.path(), &at);
        } else {
            std::fs::copy(e.path(), at).unwrap();
        }
    }
}

fn fixture(name: &str) -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../corecut-core/tests/fixtures")
        .join(name)
}

/// The reference Iceberg table: 200 rows in two files, 3 of them deleted.
fn iceberg(root: &Path) {
    let base = format!("file://{}", p(root));
    write_dir(root, &iceberg_gen::reference_table_v2(&base).0);
}

#[test]
#[cfg(unix)]
fn a_missing_file_is_found_and_the_table_left_alone() {
    let t = tempfile::tempdir().unwrap();
    let (table, out) = (t.path().join("t"), t.path().join("out"));
    iceberg(&table);
    let (code, v) = run(&["check", p(&table)]);
    assert_eq!((code, &v["data"]["state"]), (0, &json!("intact")), "{v}");
    assert_eq!(v["data"]["rows"], 200);

    std::fs::remove_file(table.join("data/c.parquet")).unwrap();
    let before = tree(&table);
    let (code, v) = run(&["check", p(&table)]);
    assert_eq!((code, &v["data"]["state"]), (6, &json!("rows_lost")), "{v}");
    assert_eq!(v["data"]["problems"][0]["kind"], "data_file");
    assert_eq!(v["data"]["lost_rows"], 100);

    let (code, v) = run(&["rescue", p(&table)]);
    assert_eq!((code, &v["data"]["written"]), (3, &json!([])), "{v}");
    let (code, v) = run(&["rescue", p(&table), "-o", p(&out)]);
    assert_eq!((code, &v["partial"]), (3, &json!(true)), "{v}");
    assert_eq!(tree(&table), before);
    let written = v["data"]["written"].as_array().unwrap();
    assert_eq!(written.len(), tree(&out).len());

    // What was written is a table that checks out.
    let md = written
        .iter()
        .filter_map(Value::as_str)
        .find(|n| n.ends_with(".metadata.json"))
        .unwrap();
    let (code, v) = run(&["check", p(&out), "--metadata", p(&out.join(md))]);
    assert_eq!((code, &v["data"]["rows"]), (0, &json!(100)), "{v}");
    let new: Value = serde_json::from_slice(&std::fs::read(out.join(md)).unwrap()).unwrap();
    assert_eq!(new["properties"]["gc.enabled"], "false");
    assert_ne!(new["table-uuid"], "9c12d441-03fe-4693-9a96-a0705ddf69c1");
}

#[test]
#[cfg(unix)]
fn a_rescue_only_writes_to_a_new_directory_outside_the_table() {
    let t = tempfile::tempdir().unwrap();
    let table = t.path().join("t");
    iceberg(&table);
    std::fs::remove_file(table.join("data/c.parquet")).unwrap();
    let before = tree(&table);
    let link = t.path().join("link");
    std::os::unix::fs::symlink(&table, &link).unwrap();
    for out in [table.join("new"), link.join("a/b"), table.clone()] {
        let (code, v) = run(&["rescue", p(&table), "-o", p(&out)]);
        assert_eq!((code, &v["ok"]), (2, &json!(false)), "{v}");
    }
    assert_eq!(tree(&table), before);
}

#[test]
#[cfg(unix)]
fn deleted_rows_do_not_come_back_unasked() {
    let t = tempfile::tempdir().unwrap();
    let (table, out) = (t.path().join("t"), t.path().join("out"));
    iceberg(&table);
    std::fs::remove_file(table.join("data/del-1.parquet")).unwrap();
    let (code, v) = run(&["rescue", p(&table), "-o", p(&out)]);
    assert_eq!((code, &v["data"]["state"]), (6, &json!("undecided")), "{v}");
    assert!(!out.exists());
    let (code, v) = run(&["rescue", p(&table), "-o", p(&out), "--accept-undeleted"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["data"]["deleted_rows"], 0);
}

/// This writer's manifest list counts no files: what a lost manifest held is
/// not known, and nothing may pretend it was empty.
#[test]
#[cfg(unix)]
fn a_lost_manifest_nobody_counted_is_not_taken_for_empty() {
    let t = tempfile::tempdir().unwrap();
    let table = t.path().join("t");
    iceberg(&table);
    std::fs::remove_file(table.join("metadata/m2.avro")).unwrap();
    let (code, v) = run(&["check", p(&table)]);
    assert_eq!((code, &v["data"]["state"]), (6, &json!("undecided")), "{v}");
}

#[test]
#[cfg(unix)]
fn a_scan_says_when_the_last_commit_is_lost() {
    let t = tempfile::tempdir().unwrap();
    let table = t.path().join("t");
    iceberg(&table);
    let scan = || {
        let (code, v) = run(&["scan", p(&table)]);
        let lost = v["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "W_NEWEST_VERSION_LOST");
        (code, lost, v["partial"] == true)
    };
    assert_eq!(scan(), (0, false, false));
    // The hint names the lost file; without it the later manifest list does.
    std::fs::remove_file(table.join("metadata/v2.metadata.json")).unwrap();
    assert_eq!(scan(), (3, true, true));
    std::fs::remove_file(table.join("metadata/version-hint.text")).unwrap();
    assert_eq!(scan(), (3, true, true));
    let (code, v) = run(&["check", p(&table)]);
    assert_eq!((code, &v["data"]["state"]), (6, &json!("undecided")), "{v}");
}

#[test]
fn a_moved_iceberg_table_is_named_as_such() {
    let t = tempfile::tempdir().unwrap();
    let table = t.path().join("t");
    copy(&fixture("iceberg_v2"), &table);
    let (code, v) = run(&["check", p(&table)]);
    assert_eq!((code, &v["data"]["state"]), (6, &json!("undecided")), "{v}");
    let why = v["data"]["blocked"][0].as_str().unwrap();
    assert!(why.contains("--rewrite-prefix"), "{why}");
}

#[test]
fn a_lost_lance_manifest_is_redone() {
    for name in ["lance_v2_0", "lance_v2_1"] {
        let t = tempfile::tempdir().unwrap();
        let (table, out) = (t.path().join("t"), t.path().join("out"));
        copy(&fixture(name), &table);
        let (code, whole) = run(&["check", p(&table)]);
        assert_eq!(code, 0, "{whole}");
        let newest = tree(&table.join("_versions"))
            .into_iter()
            .map(|(k, _)| k)
            .find(|k| k.ends_with(".manifest"))
            .unwrap();
        std::fs::remove_file(newest).unwrap();
        let v = whole["data"]["version"].as_i64().unwrap().to_string();
        let (code, r) = run(&["rescue", p(&table), "-o", p(&out), "--version-id", &v]);
        assert_eq!(code, 0, "{r}");
        for k in ["files", "rows", "deleted_rows"] {
            assert_eq!(r["data"][k], whole["data"][k], "{name}: {k}");
        }
        assert_eq!(run(&["check", p(&out)]).0, 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn over_s3_the_new_metadata_is_for_its_later_home() {
    let s3 = MockS3::start().await;
    upload(
        &s3,
        "b",
        "db/t",
        &iceberg_gen::reference_table_v2("s3a://b/db/t")
            .0
            .into_iter()
            .filter(|f| f.rel != "data/c.parquet" && f.rel != "data/orphan-old.parquet")
            .collect::<Vec<_>>(),
    );
    let t = tempfile::tempdir().unwrap();
    let out = t.path().join("out");
    let (endpoint, o) = (s3.endpoint(), p(&out).to_string());
    let (code, v) = tokio::task::spawn_blocking(move || {
        run(&[
            "rescue",
            "s3a://b/db/t",
            "-o",
            &o,
            "--location",
            "s3a://b/db/t_rescued",
            "--endpoint",
            &endpoint,
            "--path-style",
            "--no-sign",
            "--region",
            "us-east-1",
        ])
    })
    .await
    .unwrap();
    assert_eq!(code, 3, "{v}");
    let md = tree(&out)
        .into_iter()
        .find(|(k, _)| k.ends_with(".metadata.json"))
        .unwrap();
    let new: Value = serde_json::from_slice(&md.1).unwrap();
    assert_eq!(new["location"], "s3a://b/db/t_rescued");
    let list = new["snapshots"].as_array().unwrap().last().unwrap()["manifest-list"]
        .as_str()
        .unwrap();
    assert!(list.starts_with("s3a://b/db/t_rescued/metadata/"), "{list}");
}

#[test]
#[cfg(unix)]
fn an_agent_can_check_a_table() {
    let t = tempfile::tempdir().unwrap();
    let table = t.path().join("t");
    iceberg(&table);
    std::fs::remove_file(table.join("data/c.parquet")).unwrap();
    let mut child = Command::new(BIN)
        .args(["mcp", "--allow-root", p(&table)])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut ask = |id: u32, method: &str, params: Value| -> Value {
        writeln!(
            stdin,
            "{}",
            json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
        )
        .unwrap();
        serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap()
    };
    let init = ask(
        1,
        "initialize",
        json!({"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}}),
    );
    let instr = init["result"]["instructions"].as_str().unwrap_or("");
    for want in ["Delta Lake", "check_table", "find_deleted_files"] {
        assert!(
            instr.contains(want),
            "missing `{want}` in MCP instructions: {instr}"
        );
    }
    let r = ask(
        2,
        "tools/call",
        json!({"name": "check_table", "arguments": {"uri": p(&table)}}),
    );
    let s = &r["result"]["structuredContent"];
    assert_eq!(s["state"], "rows_lost", "{r}");
    assert_eq!(
        (&s["lost_rows"], &s["problem_count"]),
        (&json!(100), &json!(1))
    );
    let r = ask(
        3,
        "tools/call",
        json!({"name": "check_table", "arguments": {"uri": p(t.path())}}),
    );
    assert_eq!(
        r["result"]["isError"], true,
        "outside the allowed root: {r}"
    );
    // The server ends with its input.
    drop(stdin);
    let _ = child.wait();
}

#[test]
#[cfg(unix)]
fn a_directory_of_tables_is_checked_whole() {
    let t = tempfile::tempdir().unwrap();
    let wh = t.path().join("wh");
    iceberg(&wh.join("a/whole"));
    iceberg(&wh.join("b/one row's gone"));
    std::fs::create_dir_all(wh.join("plain")).unwrap();
    std::fs::write(wh.join("plain/x.parquet"), b"PAR1").unwrap();
    let (code, v) = run(&["check", p(&wh)]);
    assert_eq!(
        (code, v["data"]["tables"].as_array().unwrap().len()),
        (0, 2)
    );
    assert_eq!(v["data"]["other_files"], 1);

    let broken = wh.join("b/one row's gone");
    std::fs::remove_file(broken.join("data/c.parquet")).unwrap();
    let before = tree(&wh);
    let (code, v) = run(&["check", p(&wh)]);
    let (whole, lost) = (&v["data"]["tables"][0], &v["data"]["tables"][1]);
    assert_eq!((code, &whole["state"]), (6, &json!("intact")), "{v}");
    assert_eq!(whole["report"], Value::Null);
    assert_eq!(
        (&lost["state"], &lost["uri"]),
        (&json!("rows_lost"), &json!(p(&broken)))
    );
    assert_eq!(lost["report"]["lost_rows"], 100);
    let o = Command::new(BIN).args(["check", p(&wh)]).output().unwrap();
    let text = String::from_utf8(o.stdout).unwrap();
    assert!(
        text.contains("2 table(s), 1 intact, 1 broken, 0 not checked"),
        "{text}"
    );
    let quoted = p(&broken).replace('\'', r"'\''");
    assert!(
        text.contains(&format!("next: corecut rescue '{quoted}' -o ./rescued-")),
        "{text}"
    );
    assert_eq!(tree(&wh), before);

    // The same options do not make one table's file many tables'.
    let (code, v) = run(&["check", "https://h/v1/namespaces", "--metadata", "x"]);
    assert_eq!((code, &v["ok"]), (2, &json!(false)), "{v}");
}
