//! End-to-end tests of the `corecut` binary: JSON contract, exit codes,
//! lock-free concurrent readers, and an MCP stdio session.

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use corecut_testkit::{GenFile, iceberg_gen, parquet_gen, write_dir};
use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_corecut");

fn run(args: &[&str]) -> Output {
    Command::new(BIN)
        .args(args)
        .output()
        .expect("spawn corecut")
}

fn json_of(o: &Output) -> Value {
    serde_json::from_slice(&o.stdout).unwrap_or_else(|e| {
        panic!(
            "not JSON ({e}): {}\nstderr: {}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        )
    })
}

fn p(path: &Path) -> String {
    path.display().to_string()
}

/// Shuffled ids in 8 files: triggers R3.
fn shuffled(dir: &Path) {
    let files: Vec<GenFile> = (0..8i64)
        .map(|i| {
            let vals: Vec<i64> = (0..1000).map(|r| r * 8 + i).collect();
            GenFile::new(
                &format!("p{i}.parquet"),
                parquet_gen::int_file(&vals, 4, 1000),
            )
        })
        .collect();
    write_dir(dir, &files);
}

fn scan_to(dir: &Path, out: &Path, extra: &[&str]) -> Output {
    let (d, o) = (p(dir), p(out));
    // `id` is what these tables' queries filter on.
    let mut args = vec![
        "scan",
        d.as_str(),
        "-o",
        o.as_str(),
        "--json",
        "--key",
        "id",
    ];
    args.extend_from_slice(extra);
    run(&args)
}

#[test]
fn scan_inspect_sql_contract() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data);
    let arc = t.path().join("a.corecut");
    let o = scan_to(&data, &arc, &[]);
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    let env = json_of(&o);
    assert_eq!(env["schema"], "corecut.report/v1");
    assert_eq!(env["command"], "scan");
    assert_eq!(env["ok"], true);
    assert_eq!(env["probe_telemetry"]["head"], 0);
    assert_eq!(env["probe_telemetry"]["get"], 8);
    let findings = env["data"]["findings"].as_array().unwrap();
    let r3 = findings.iter().find(|f| f["rule"] == "R3").expect("R3");
    assert!(r3["ratio"].is_string(), "ratios are fixed-point strings");
    assert_eq!(
        r3["ratio"]
            .as_str()
            .unwrap()
            .split('.')
            .nth(1)
            .unwrap()
            .len(),
        6
    );
    assert!(arc.exists());
    // Findings name their columns.
    assert_eq!(r3["columns"], serde_json::json!(["id"]));
    let o = run(&["inspect", &p(&arc)]);
    let text = String::from_utf8_lossy(&o.stdout);
    assert!(text.contains("           on id"), "{text}");

    // --curve takes every spelling the app's command may print.
    for curve in ["zorder", "z_order", "z-order"] {
        let o = run(&[
            "sim",
            &p(&arc),
            "--order-by",
            "id,tag",
            "--curve",
            curve,
            "--json",
        ]);
        assert_eq!(o.status.code(), Some(0), "{curve}");
    }

    // Scopes, forensics, the fragment matrix.
    let o = run(&["inspect", &p(&arc), "--scopes", "--json"]);
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    let env = json_of(&o);
    assert!(!env["data"]["writers"].as_array().unwrap().is_empty());
    assert_eq!(env["data"]["dirty"]["scope"]["kind"], "dirty");
    let o = run(&["inspect", &p(&arc), "--forensics"]);
    assert_eq!(o.status.code(), Some(0));
    assert!(
        String::from_utf8_lossy(&o.stdout)
            .contains("Writer cohorts (read: what a lookup on id reads)")
    );
    let o = run(&["inspect", &p(&arc), "--matrix", "--json"]);
    assert_eq!(json_of(&o)["data"]["fragment_count"], 8);
    let o = run(&["inspect", &p(&arc), "--scope", "dirty"]);
    assert_eq!(o.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&o.stdout).starts_with("Scope dirty: 8 files"));
    let o = run(&["inspect", &p(&arc), "--scope", "partition=dt=x", "--json"]);
    assert_eq!(o.status.code(), Some(2), "a scope that matches nothing");
    // A surgical rewrite and the funnel of a range query.
    let o = run(&[
        "sim",
        &p(&arc),
        "--order-by",
        "id",
        "--rewrite",
        "dirty",
        "--query",
        "range:10",
        "--json",
    ]);
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    let env = json_of(&o);
    assert_eq!(env["data"]["projection"]["surgical"]["selected_files"], 8);
    assert_eq!(
        env["data"]["projection"]["funnel"]["stages"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    let o = run(&["sim", &p(&arc), "--order-by", "id", "--query", "range:10"]);
    assert!(String::from_utf8_lossy(&o.stdout).contains("bytes left for id in a 10% range"));

    // --no-orphans on a plain Parquet directory: the same data files.
    let quick = t.path().join("q.corecut");
    let o = scan_to(&data, &quick, &["--no-orphans"]);
    assert_eq!(o.status.code(), Some(0));
    let env = json_of(&o);
    assert_eq!(env["data"]["totals"]["active_data_files"], 8);
    // A plain Parquet directory is listed whole and has no orphans: the flag
    // changes nothing and warns about nothing (Iceberg: see the MCP test).
    assert!(
        !env["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "W_ORPHAN_ANALYSIS_DISABLED")
    );

    let o = run(&["inspect", &p(&arc), "--column", "id", "--json"]);
    assert_eq!(o.status.code(), Some(0));
    let env = json_of(&o);
    assert_eq!(
        env["data"]["skyline"]["buckets"].as_array().unwrap().len(),
        256
    );

    let o = run(&["sql", &p(&arc), "SELECT count(*) AS n FROM files", "--json"]);
    assert_eq!(o.status.code(), Some(0));
    assert_eq!(json_of(&o)["data"]["rows"][0][0], 8);

    let o = run(&[
        "sql",
        &p(&arc),
        "SELECT * FROM read_text('/etc/hosts')",
        "--json",
    ]);
    assert_eq!(o.status.code(), Some(5));
    let env = json_of(&o);
    assert_eq!(env["ok"], false);
    assert_eq!(env["error"]["code"], "E_SQL_FORBIDDEN");

    let o = run(&[
        "sim",
        &p(&arc),
        "--order-by",
        "id",
        "--codec",
        "zstd:3",
        "--bloom",
        "tag",
        "--sample-mb",
        "4",
        "--emit-sql",
        "duckdb",
        "--json",
    ]);
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    let env = json_of(&o);
    assert_eq!(env["data"]["projection"]["basis"], "measured");
    assert!(
        env["data"]["sample"]["sampled_row_groups"]
            .as_u64()
            .unwrap()
            >= 2
    );
    assert!(
        env["data"]["script"]
            .as_str()
            .unwrap()
            .contains("ORDER BY \"id\"")
    );
    let o = run(&["sim", &p(&arc), "--emit-sql", "trino", "--json"]);
    assert_eq!(
        o.status.code(),
        Some(2),
        "trino does not apply to plain Parquet"
    );

    let o = run(&["inspect", &p(&t.path().join("missing.corecut")), "--json"]);
    assert_eq!(o.status.code(), Some(1));
    assert_eq!(json_of(&o)["error"]["code"], "E_NOT_FOUND");

    let o = run(&["scan"]);
    assert_eq!(o.status.code(), Some(2), "usage error");
}

#[test]
fn budget_and_dry_run_exit_codes() {
    let t = tempfile::tempdir().unwrap();
    shuffled(t.path());
    // 1 LIST + 2 GETs.
    let o = run(&["scan", &p(t.path()), "--max-requests", "3", "--json"]);
    assert_eq!(o.status.code(), Some(3), "partial result");
    let env = json_of(&o);
    assert_eq!(env["partial"], true);
    assert!(
        env["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "W_PARTIAL_RESULT")
    );

    let o = run(&["scan", &p(t.path()), "--dry-run", "--json"]);
    assert_eq!(o.status.code(), Some(0));
    let env = json_of(&o);
    assert_eq!(env["data"]["files_to_probe"], 8);
    assert_eq!(env["probe_telemetry"]["get"], 0);
}

#[test]
fn diff_order_and_shared_salt_redaction() {
    let t = tempfile::tempdir().unwrap();
    let (before, after) = (t.path().join("before"), t.path().join("after"));
    shuffled(&before);
    let sorted: Vec<GenFile> = (0..2i64)
        .map(|i| {
            GenFile::new(
                &format!("p{i}.parquet"),
                parquet_gen::int_file(&(i * 4000..(i + 1) * 4000).collect::<Vec<_>>(), 4, 4000),
            )
        })
        .collect();
    write_dir(&after, &sorted);
    let salt = t.path().join("salt.bin");
    std::fs::write(&salt, b"shared-team-salt").unwrap();
    let (ba, aa) = (t.path().join("b.corecut"), t.path().join("a.corecut"));
    for (d, a) in [(&before, &ba), (&after, &aa)] {
        let o = scan_to(d, a, &["--redact", "--redact-salt-file", &p(&salt)]);
        assert_eq!(
            o.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&o.stderr)
        );
    }
    let o = run(&["diff", &p(&ba), &p(&aa), "--json"]);
    let env = json_of(&o);
    assert_eq!(env["data"]["delta"]["active_data_files"], -6);
    // Compaction sorted the key and merged the small files.
    assert_eq!(env["data"]["resolved"], json!(["R3", "R4"]));
    assert!(!env["data"]["columns"].as_array().unwrap().is_empty());
    let o = run(&["diff", &p(&aa), &p(&ba), "--json"]);
    let env = json_of(&o);
    assert_eq!(env["data"]["delta"]["active_data_files"], 6);
    assert_eq!(env["data"]["introduced"], json!(["R3", "R4"]));
    // Redacted archives contain no column names or paths.
    let o = run(&[
        "sql",
        &p(&ba),
        "SELECT name, path FROM fields UNION ALL SELECT path, writer FROM files",
        "--json",
    ]);
    let rows = json_of(&o)["data"]["rows"].clone();
    for r in rows.as_array().unwrap() {
        for v in r.as_array().unwrap() {
            let s = v.as_str().unwrap_or_default();
            assert!(
                !["id", "tag"].contains(&s)
                    && !s.contains("p0.parquet")
                    && !s.contains("parquet-rs"),
                "{s}"
            );
        }
    }
}

#[test]
fn concurrent_readers_never_block() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data);
    let arc = t.path().join("shared.corecut");
    assert_eq!(scan_to(&data, &arc, &[]).status.code(), Some(0));

    // Stand-in for the GUI bridge: keep the archive open and loaded.
    let _handle = std::fs::File::open(&arc).unwrap();
    let held =
        corecut_core::archive::open(&arc, corecut_core::archive::DEFAULT_MEM_BUDGET).unwrap();
    let _session = corecut_core::sql::SandboxSession::open(&held, Default::default()).unwrap();

    let a = p(&arc);
    let jobs: Vec<Vec<String>> = (0..12)
        .map(|i| match i % 4 {
            0 => vec![
                "sql".into(),
                a.clone(),
                "SELECT sum(compressed_bytes) FROM chunks".into(),
                "--json".into(),
            ],
            1 => vec!["inspect".into(), a.clone(), "--json".into()],
            2 => vec!["diff".into(), a.clone(), a.clone(), "--json".into()],
            _ => vec![
                "inspect".into(),
                a.clone(),
                "--column".into(),
                "id".into(),
                "--json".into(),
            ],
        })
        .collect();
    let children: Vec<_> = jobs
        .iter()
        .map(|args| {
            Command::new(BIN)
                .args(args)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    // On Unix, also replace the archive while readers run: writes are atomic renames.
    #[cfg(unix)]
    let writer = Command::new(BIN)
        .args(["scan", &p(&data), "-o", &a, "--json"])
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    for c in children {
        let o = c.wait_with_output().unwrap();
        assert_eq!(
            o.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&o.stderr)
        );
        assert_eq!(json_of(&o)["ok"], true);
    }
    #[cfg(unix)]
    assert!(writer.wait_with_output().unwrap().status.success());
    assert!(corecut_core::archive::open(&arc, corecut_core::archive::DEFAULT_MEM_BUDGET).is_ok());
}

struct Mcp {
    child: std::process::Child,
    out: BufReader<std::process::ChildStdout>,
    next: u64,
    transcript: String,
}

impl Mcp {
    fn start(root: &Path) -> Self {
        Self::start_with(root, &[])
    }

    fn start_with(root: &Path, extra: &[&str]) -> Self {
        let mut child = Command::new(BIN)
            .args(["mcp", "--allow-root", &p(root)])
            .args(extra)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let out = BufReader::new(child.stdout.take().unwrap());
        Self {
            child,
            out,
            next: 0,
            transcript: String::new(),
        }
    }

    fn send(&mut self, msg: &Value) {
        let stdin = self.child.stdin.as_mut().unwrap();
        writeln!(stdin, "{msg}").unwrap();
        stdin.flush().unwrap();
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        self.next += 1;
        self.send(&json!({"jsonrpc": "2.0", "id": self.next, "method": method, "params": params}));
        let mut line = String::new();
        self.out.read_line(&mut line).unwrap();
        self.transcript.push_str(&line);
        let v: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["id"], self.next);
        v
    }

    fn tool(&mut self, name: &str, args: Value) -> Value {
        self.request("tools/call", json!({"name": name, "arguments": args}))["result"].clone()
    }
}

#[test]
fn mcp_session() {
    let t = tempfile::tempdir().unwrap();
    let root = t.path().join("root");
    let data = root.join("data");
    shuffled(&data);
    let (files, _) = iceberg_gen::reference_table_v2(&url_of(&root.join("ice")));
    write_dir(&root.join("ice"), &files);
    let outside = t.path().join("outside");
    shuffled(&outside);

    let mut m = Mcp::start(&root);
    let init = m.request("initialize", json!({"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "test", "version": "0"}}));
    assert_eq!(init["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(init["result"]["serverInfo"]["name"], "corecut");
    m.send(&json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
    let tools = m.request("tools/list", json!({}));
    let names: Vec<&str> = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    for n in [
        "scan_dataset",
        "get_overview_and_findings",
        "inspect_forensics",
        "inspect_column_physics",
        "diff_snapshots",
        "run_evidence_sql",
    ] {
        assert!(names.contains(&n), "{n}");
    }

    let out_path = root.join("snap.corecut");
    let r = m.tool(
        "scan_dataset",
        json!({"uri": p(&data), "output": p(&out_path), "keys": ["id"]}),
    );
    assert_eq!(r["isError"], false, "{r}");
    let handle = r["structuredContent"]["archive"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(out_path.exists());
    assert!(
        r["structuredContent"]["overview"]["findings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["rule"] == "R3")
    );

    let r = m.tool(
        "get_overview_and_findings",
        json!({"archive": p(&out_path)}),
    );
    assert_eq!(r["isError"], false);
    let r = m.tool(
        "inspect_column_physics",
        json!({"archive": handle, "column": "tag", "skyline_buckets": 64}),
    );
    assert_eq!(r["isError"], false, "{r}");
    assert_eq!(
        r["structuredContent"]["skyline"]["buckets"]
            .as_array()
            .unwrap()
            .len(),
        64
    );
    let r = m.tool(
        "run_evidence_sql",
        json!({"archive": handle, "evidence_id": "ev.r3"}),
    );
    assert_eq!(r["isError"], false, "{r}");
    assert!(
        !r["structuredContent"]["sql"]["rows"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let r = m.tool(
        "run_evidence_sql",
        json!({"archive": handle, "sql": "SELECT min_display FROM chunks"}),
    );
    assert_eq!(r["isError"], true, "raw values are not available to agents");
    let r = m.tool(
        "run_evidence_sql",
        json!({"archive": handle, "sql": "SELECT * FROM read_text('/etc/hosts')"}),
    );
    assert_eq!(r["isError"], true);
    assert_eq!(r["structuredContent"]["error"]["code"], "E_SQL_FORBIDDEN");

    let r = m.tool(
        "simulate_relayout",
        json!({"archive": handle, "order_by": ["id"], "sample_mb": 2, "emit_sql": "duckdb"}),
    );
    assert_eq!(r["isError"], false, "{r}");
    assert_eq!(r["structuredContent"]["projection"]["basis"], "measured");

    let r = m.tool("scan_dataset", json!({"uri": p(&root.join("ice"))}));
    assert_eq!(r["isError"], false, "{r}");
    let ice = r["structuredContent"]["archive"]
        .as_str()
        .unwrap()
        .to_string();
    // Forensics and scopes.
    let r = m.tool("inspect_forensics", json!({"archive": handle}));
    assert_eq!(r["isError"], false, "{r}");
    assert!(
        !r["structuredContent"]["forensics"]["cohorts"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let r = m.tool(
        "get_overview_and_findings",
        json!({"archive": handle, "scope": "dirty"}),
    );
    assert_eq!(r["isError"], false, "{r}");
    assert_eq!(r["structuredContent"]["scope"]["scope"]["kind"], "dirty");

    // skip_orphans and the z_order spelling.
    let r = m.tool(
        "scan_dataset",
        json!({"uri": p(&root.join("ice")), "skip_orphans": true}),
    );
    assert_eq!(r["isError"], false, "{r}");
    assert!(
        r["structuredContent"]["overview"]["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "W_ORPHAN_ANALYSIS_DISABLED"),
        "{r}"
    );
    let r = m.tool(
        "simulate_relayout",
        json!({"archive": handle, "order_by": ["id", "tag"], "curve": "z_order"}),
    );
    assert_eq!(r["isError"], false, "{r}");

    let r = m.tool("diff_snapshots", json!({"before": handle, "after": ice}));
    assert_eq!(r["isError"], false);
    assert!(
        r["structuredContent"]["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "W_DIFF_FORMAT_CHANGED")
    );

    // Sandbox: nothing outside the allowed roots.
    for args in [
        json!({"uri": p(&outside)}),
        json!({"uri": p(&data), "output": p(&outside.join("x.corecut"))}),
        json!({"uri": format!("{}/../outside", p(&root))}),
    ] {
        let r = m.tool("scan_dataset", args.clone());
        assert_eq!(r["isError"], true, "{args}");
        assert_eq!(
            r["structuredContent"]["error"]["code"], "E_ACCESS_DENIED",
            "{args}"
        );
    }
    let r = m.tool(
        "get_overview_and_findings",
        json!({"archive": "/etc/hosts"}),
    );
    assert_eq!(r["isError"], true);

    let bad = m.request("no/such/method", json!({}));
    assert_eq!(bad["error"]["code"], -32601);

    // No statistic values anywhere in the session.
    assert!(
        !m.transcript.contains("tag-0"),
        "display values leaked over MCP"
    );
    drop(m.child.stdin.take());
    assert!(m.child.wait().unwrap().success());
}

fn url_of(p: &Path) -> String {
    let p: PathBuf = std::path::absolute(p).unwrap();
    let mut s = String::from("file://");
    if !p.to_string_lossy().starts_with('/') {
        s.push('/');
    }
    s.push_str(&p.to_string_lossy().replace('\\', "/"));
    s
}

#[test]
fn profile_and_no_sign_exclude_each_other() {
    let o = run(&["scan", "s3://bucket/t", "--profile", "work", "--no-sign"]);
    assert_eq!(o.status.code(), Some(2), "usage error");
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(
        err.contains("--profile") || err.contains("--no-sign"),
        "{err}"
    );
}

#[test]
fn a_missing_profile_fails_instead_of_falling_back() {
    let aws = tempfile::tempdir().unwrap();
    std::fs::write(
        aws.path().join("credentials"),
        "[work]\naws_access_key_id = A\naws_secret_access_key = B\n",
    )
    .unwrap();
    // A local endpoint that refuses connections: the profile is checked
    // before any request is signed.
    let o = Command::new(BIN)
        .args([
            "scan",
            "s3://bucket/t",
            "--profile",
            "nope",
            "--endpoint",
            "http://127.0.0.1:9",
            "--json",
        ])
        .env(
            "AWS_SHARED_CREDENTIALS_FILE",
            aws.path().join("credentials"),
        )
        .env("AWS_CONFIG_FILE", aws.path().join("missing-config"))
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .output()
        .unwrap();
    let env = json_of(&o);
    assert_eq!(env["ok"], false);
    assert_eq!(env["error"]["code"], "E_INVALID_ARGUMENT", "{env}");
    assert!(env["error"]["message"].as_str().unwrap().contains("nope"));
}

#[test]
fn mcp_reads_s3_with_the_connection_it_is_given() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let s3 = rt.block_on(corecut_testkit::mock_s3::MockS3::start());
    let t = tempfile::tempdir().unwrap();
    let local = t.path().join("data");
    shuffled(&local);
    let files: Vec<GenFile> = std::fs::read_dir(&local)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            GenFile::new(
                e.file_name().to_str().unwrap(),
                std::fs::read(e.path()).unwrap(),
            )
        })
        .collect();
    corecut_testkit::upload(&s3, "bkt", "tbl", &files);

    // The mock store is on this machine: refused unless the operator allows it.
    let mut m = Mcp::start(t.path());
    let r = m.tool(
        "scan_dataset",
        json!({"uri": "s3://bkt/tbl", "endpoint": s3.endpoint(), "path_style": true, "anonymous": true}),
    );
    assert_eq!(r["isError"], true, "{r}");
    drop(m);
    let mut m = Mcp::start_with(t.path(), &["--allow-internal-hosts"]);
    m.request("initialize", json!({"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "test", "version": "0"}}));
    let tools = m.request("tools/list", json!({}));
    for name in ["scan_dataset", "simulate_relayout"] {
        let tool = tools["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == name)
            .unwrap();
        for k in ["profile", "endpoint", "region", "path_style", "anonymous"] {
            assert!(
                tool["inputSchema"]["properties"][k].is_object(),
                "{name}.{k}"
            );
        }
    }
    let conn = json!({"endpoint": s3.endpoint(), "path_style": true, "anonymous": true, "region": "us-east-1"});
    let with = |mut v: Value| {
        v.as_object_mut()
            .unwrap()
            .extend(conn.as_object().unwrap().clone());
        v
    };
    let r = m.tool("scan_dataset", with(json!({"uri": "s3://bkt/tbl"})));
    assert_eq!(r["isError"], false, "{r}");
    let handle = r["structuredContent"]["archive"]
        .as_str()
        .unwrap()
        .to_string();
    // Stage 2 reads the same bucket through the same connection.
    let r = m.tool(
        "simulate_relayout",
        with(json!({"archive": handle, "order_by": ["id"], "sample_mb": 2})),
    );
    assert_eq!(r["isError"], false, "{r}");
    assert_eq!(r["structuredContent"]["projection"]["basis"], "measured");
    // Contradictory options are refused.
    let r = m.tool(
        "scan_dataset",
        json!({"uri": "s3://bkt/tbl", "anonymous": true, "profile": "work"}),
    );
    assert_eq!(r["isError"], true);
    assert_eq!(
        r["structuredContent"]["error"]["code"],
        "E_INVALID_ARGUMENT"
    );
    drop(rt);
}

/// Four partitions; the first `shuffled` of them out of order inside.
fn partitioned(dir: &Path, shuffled: usize) {
    let files: Vec<GenFile> = (0..4)
        .map(|p| {
            let v: Vec<i64> = (0..800)
                .map(|i| {
                    let (g, j) = (i / 100, i % 100);
                    (if p < shuffled { j * 8 + g } else { g * 100 + j }) as i64
                })
                .collect();
            GenFile::new(
                &format!("dt=2026-01-0{}/part-0.parquet", p + 1),
                parquet_gen::int_file(&v, 4, 100),
            )
        })
        .collect();
    write_dir(dir, &files);
}

#[test]
fn sql_scopes_and_diff_inside_partitions() {
    let t = tempfile::tempdir().unwrap();
    let (before, after) = (t.path().join("before"), t.path().join("after"));
    partitioned(&before, 2);
    partitioned(&after, 1);
    let (a, b) = (t.path().join("a.corecut"), t.path().join("b.corecut"));
    assert_eq!(scan_to(&before, &a, &[]).status.code(), Some(0));
    assert_eq!(scan_to(&after, &b, &[]).status.code(), Some(0));

    let q = "SELECT count(*) AS n FROM files WHERE kind = 'data'";
    let o = run(&["sql", &p(&a), q, "--json"]);
    assert_eq!(json_of(&o)["data"]["rows"][0][0], 4);
    let o = run(&[
        "sql",
        &p(&a),
        q,
        "--scope",
        "partition=dt=2026-01-02",
        "--json",
    ]);
    assert_eq!(o.status.code(), Some(0));
    assert_eq!(json_of(&o)["data"]["rows"][0][0], 1);
    let o = run(&["sql", &p(&a), q, "--scope", "dirty", "--json"]);
    assert_eq!(json_of(&o)["data"]["rows"][0][0], 2);
    let o = run(&[
        "sql",
        &p(&a),
        q,
        "--scope",
        "partition=dt=2030-01-01",
        "--json",
    ]);
    assert_ne!(o.status.code(), Some(0));

    // One partition sorted: EBSF inside partitions drops.
    let o = run(&["diff", &p(&a), &p(&b), "--json"]);
    assert_eq!(o.status.code(), Some(0));
    let env = json_of(&o);
    let id = env["data"]["columns"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["path"] == "id")
        .unwrap()
        .clone();
    let delta: f64 = id["intra_ebsf_delta"].as_str().unwrap().parse().unwrap();
    assert!(delta < 0.0, "{id}");
    let o = run(&["diff", &p(&a), &p(&b)]);
    assert!(
        String::from_utf8_lossy(&o.stdout).contains("inside a partition"),
        "{}",
        String::from_utf8_lossy(&o.stdout)
    );
}

#[test]
fn ci_gate_and_report() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data);
    let arc = t.path().join("s.corecut");
    // R3 is out of order but the table is tiny: Low. The gate closes at
    // low and stays open above it.
    let o = scan_to(
        &data,
        &arc,
        &["--fail-on", "low", "--annotations", "github"],
    );
    assert_eq!(
        o.status.code(),
        Some(6),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    json_of(&o); // stdout stays the JSON envelope
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(err.contains("::notice title=Corecut R3 (Low)::"), "{err}");
    let o = run(&["inspect", &p(&arc), "--fail-on", "medium"]);
    assert_eq!(o.status.code(), Some(0));
    let o = run(&["inspect", &p(&arc), "--fail-on", "low"]);
    assert_eq!(o.status.code(), Some(6));
    let o = run(&["inspect", &p(&arc)]);
    assert_eq!(o.status.code(), Some(0));
    // A bad severity is a usage error, before any request.
    let o = run(&["scan", &p(&data), "--fail-on", "urgent"]);
    assert_eq!(o.status.code(), Some(2));

    // The report: Markdown on stdout, HTML by extension.
    let o = run(&["report", &p(&arc)]);
    assert_eq!(o.status.code(), Some(0));
    let md = String::from_utf8_lossy(&o.stdout);
    assert!(
        md.starts_with("# Corecut report · s.corecut") || md.starts_with("# Corecut report"),
        "{md}"
    );
    assert!(
        md.contains("Out-of-order data: overlapping zone maps (R3)"),
        "{md}"
    );
    assert!(md.contains("#### How to fix it"), "{md}");
    let html = t.path().join("r.html");
    let o = run(&["report", &p(&arc), "-o", &p(&html), "--fail-on", "low"]);
    assert_eq!(o.status.code(), Some(6));
    let page = std::fs::read_to_string(&html).unwrap();
    assert!(page.starts_with("<!doctype html>"));
    assert!(page.contains("class=\"finding low\""));
    assert!(!page.contains("<script"), "self-contained, no scripts");
}

#[test]
fn keep_history_names_each_scan() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("orders");
    shuffled(&data);
    let hist = t.path().join("history");
    let o = run(&["scan", &p(&data), "--keep-history", &p(&hist)]);
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    assert!(String::from_utf8_lossy(&o.stdout).contains("kept "));
    let kept: Vec<String> = std::fs::read_dir(&hist)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(kept.len(), 1, "{kept:?}");
    // orders-YYYYmmdd-HHMMSSmmm-<dataset id>.corecut, an archive inspect opens.
    assert!(
        kept[0].starts_with("orders-")
            && kept[0].ends_with(".corecut")
            && kept[0].len() == 7 + 18 + 9 + 8,
        "{kept:?}"
    );
    let o = run(&["inspect", &p(&hist.join(&kept[0]))]);
    assert_eq!(o.status.code(), Some(0));
}

/// A plan held against the snapshot taken after the rewrite ran.
#[test]
fn sim_checks_a_prediction_against_the_snapshot_after() {
    let t = tempfile::tempdir().unwrap();
    let (before, after) = (t.path().join("before"), t.path().join("after"));
    shuffled(&before);
    // What the rewrite left: one file, sorted by id.
    write_dir(
        &after,
        &[GenFile::new(
            "p0.parquet",
            parquet_gen::int_file(&(0..8000).collect::<Vec<_>>(), 4, 1000),
        )],
    );
    let (ba, aa) = (t.path().join("b.corecut"), t.path().join("a.corecut"));
    assert_eq!(scan_to(&before, &ba, &[]).status.code(), Some(0));
    assert_eq!(scan_to(&after, &aa, &[]).status.code(), Some(0));
    let o = run(&[
        "sim",
        &p(&ba),
        "--order-by",
        "id",
        "--check",
        &p(&aa),
        "--json",
    ]);
    let env = json_of(&o);
    let c = &env["data"]["check"];
    assert_eq!(c["files"]["predicted"], 1.0, "{c}");
    assert_eq!(c["files"]["actual"], 1.0, "{c}");
    assert_eq!(c["key"], "id");
    assert!(c["key_read"]["actual"].as_f64().unwrap() < 0.2, "{c}");
    let o = run(&["sim", &p(&ba), "--order-by", "id", "--check", &p(&aa)]);
    let text = String::from_utf8_lossy(&o.stdout);
    assert!(text.contains("Prediction vs the snapshot after"), "{text}");
    assert!(text.contains("a lookup on id reads"), "{text}");
}

#[test]
fn rank_command_sorts_dedups_and_gates() {
    let t = tempfile::tempdir().unwrap();
    let hist = t.path().join("history");
    let clean = t.path().join("clean_orders");
    let dirty = t.path().join("dirty_events");
    write_dir(
        &clean,
        &[GenFile::new(
            "p0.parquet",
            parquet_gen::int_file(&(0..800).collect::<Vec<_>>(), 4, 200),
        )],
    );
    shuffled(&dirty);

    // Keep two snapshots of clean_orders and one of dirty_events.
    assert_eq!(
        run(&[
            "scan",
            &p(&clean),
            "--key",
            "id",
            "--keep-history",
            &p(&hist)
        ])
        .status
        .code(),
        Some(0)
    );
    assert_eq!(
        run(&[
            "scan",
            &p(&dirty),
            "--key",
            "id",
            "--keep-history",
            &p(&hist)
        ])
        .status
        .code(),
        Some(0)
    );

    let all = run(&["rank", &p(&hist), "--json", "--sort", "waste"]);
    assert_eq!(all.status.code(), Some(0));
    let all_env = json_of(&all);
    assert_eq!(
        all_env["data"]["datasets"].as_array().unwrap().len(),
        2,
        "{all_env}"
    );

    let o = run(&["rank", &p(&hist), "--json", "--sort", "waste", "--top", "1"]);
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    let env = json_of(&o);
    assert_eq!(env["ok"], true);
    let rows = env["data"]["datasets"].as_array().unwrap();
    assert_eq!(rows.len(), 1, "{env}");
    assert!(
        rows[0]["label"].as_str().unwrap().contains("dirty_events"),
        "{env}"
    );

    // --fail-on + --annotations github
    let o = run(&[
        "rank",
        &p(&hist),
        "--fail-on",
        "low",
        "--annotations",
        "github",
    ]);
    assert_eq!(o.status.code(), Some(6));
    let out = String::from_utf8_lossy(&o.stdout);
    let err = String::from_utf8_lossy(&o.stderr);
    assert!(out.contains("dirty_events"), "{out}");
    assert!(err.contains("::notice title=Corecut"), "{err}");
}

#[test]
fn invalid_annotations_fails_before_json_and_redacted_history_hides_dir_name() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("super_secret_customer_db");
    shuffled(&data);
    let arc = t.path().join("s.corecut");
    assert_eq!(scan_to(&data, &arc, &[]).status.code(), Some(0));

    // Invalid --annotations must fail cleanly with a single JSON error envelope.
    let o = run(&["inspect", &p(&arc), "--json", "--annotations", "bogus"]);
    assert_eq!(o.status.code(), Some(2));
    let env = json_of(&o);
    assert_eq!(env["ok"], false);
    assert_eq!(env["error"]["code"], "E_INVALID_ARGUMENT");

    // Redacted --keep-history must not leak raw directory name into the filename.
    let hist = t.path().join("redacted_hist");
    let o = run(&["scan", &p(&data), "--redact", "--keep-history", &p(&hist)]);
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    let names: Vec<String> = std::fs::read_dir(&hist)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names.len(), 1);
    assert!(
        !names[0].contains("super_secret_customer_db"),
        "raw directory name leaked into redacted history filename: {names:?}"
    );
}

#[test]
fn mcp_blocks_signed_custom_endpoint_and_symlink_escape() {
    let t = tempfile::tempdir().unwrap();
    let root = t.path().join("allowed");
    let outside = t.path().join("outside");
    std::fs::create_dir_all(&root).unwrap();
    shuffled(&outside);
    let mut m = Mcp::start(&root);
    m.request(
        "initialize",
        json!({"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "test", "version": "0"}}),
    );

    // Signed custom endpoint is refused (SSRF / credential exfiltration protection).
    let r = m.tool(
        "scan_dataset",
        json!({"uri": "s3://bkt/tbl", "endpoint": "http://127.0.0.1:9"}),
    );
    assert_eq!(r["isError"], true, "{r}");
    assert_eq!(r["structuredContent"]["error"]["code"], "E_ACCESS_DENIED");

    // Local metadata path outside --allow-root is refused.
    let r = m.tool(
        "scan_dataset",
        json!({"uri": p(&root), "metadata": p(&outside.join("p0.parquet"))}),
    );
    assert_eq!(r["isError"], true, "{r}");
    assert_eq!(r["structuredContent"]["error"]["code"], "E_ACCESS_DENIED");

    // Symlink inside --allow-root pointing outside cannot be read.
    #[cfg(unix)]
    {
        let link = root.join("escape");
        std::os::unix::fs::symlink(&outside, &link).unwrap();
        let r = m.tool("scan_dataset", json!({"uri": p(&link)}));
        assert_eq!(r["isError"], true, "{r}");
        assert_eq!(r["structuredContent"]["error"]["code"], "E_ACCESS_DENIED");
    }

    drop(m.child.stdin.take());
    assert!(m.child.wait().unwrap().success());
}

/// What a prompt-injected agent must not be able to do over MCP.
#[test]
fn mcp_refuses_what_an_agent_should_not_do() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("data");
    shuffled(&data);
    let mut m = Mcp::start(t.path());
    let victim = data.join("p0.parquet");
    let before = std::fs::read(&victim).unwrap();
    // Overwrite a data file with an archive.
    let r = m.tool(
        "scan_dataset",
        json!({"uri": p(&data), "output": p(&victim)}),
    );
    assert_eq!(r["isError"], true, "{r}");
    assert_eq!(std::fs::read(&victim).unwrap(), before);
    // Read a cloud metadata service.
    let r = m.tool(
        "scan_dataset",
        json!({"uri": "http://169.254.169.254/latest/meta-data/x.parquet"}),
    );
    assert_eq!(r["isError"], true, "{r}");
    // ... through an endpoint, or a name spelled with a trailing dot.
    let r = m.tool(
        "scan_dataset",
        json!({"uri": "s3://latest/meta-data", "endpoint": "http://169.254.169.254", "anonymous": true}),
    );
    assert_eq!(r["isError"], true, "{r}");
    assert!(r.to_string().contains("public"), "{r}");
    let r = m.tool(
        "scan_dataset",
        json!({"uri": "http://localhost./t/x.parquet"}),
    );
    assert_eq!(r["isError"], true, "{r}");
    // Send signed requests to another host through the region.
    let r = m.tool(
        "scan_dataset",
        json!({"uri": "s3://bucket/t", "region": "evil.example/"}),
    );
    assert_eq!(r["isError"], true, "{r}");
    // Crash the server with an absurd plan.
    let out = t.path().join("s.corecut");
    let r = m.tool(
        "scan_dataset",
        json!({"uri": p(&data), "output": p(&out), "keys": ["id"]}),
    );
    assert_eq!(r["isError"], false, "{r}");
    let r = m.tool(
        "simulate_relayout",
        json!({"archive": p(&out), "order_by": ["id"], "target_file_mb": 17592186044416u64, "rewrite": "dirty"}),
    );
    assert_eq!(r["isError"], true, "{r}");
    // The server is still there.
    let r = m.tool("get_overview_and_findings", json!({"archive": p(&out)}));
    assert_eq!(r["isError"], false, "{r}");
    // Rank a history folder the agent may read.
    let hist = t.path().join("hist");
    std::fs::create_dir_all(&hist).unwrap();
    std::fs::copy(&out, hist.join("s.corecut")).unwrap();
    let r = m.tool("rank_datasets", json!({"dir": p(&hist)}));
    assert_eq!(r["isError"], false, "{r}");
    assert_eq!(
        r["structuredContent"]["datasets"].as_array().unwrap().len(),
        1,
        "{r}"
    );
    let r = m.tool("rank_datasets", json!({"dir": "/etc"}));
    assert_eq!(r["isError"], true, "{r}");
    // The axis carries no statistic span.
    let r = m.tool(
        "inspect_column_physics",
        json!({"archive": p(&out), "column": "id"}),
    );
    let sky = &r["structuredContent"]["skyline"];
    assert_eq!(
        (sky["x_min"].as_f64(), sky["x_max"].as_f64()),
        (Some(0.0), Some(1.0)),
        "{sky}"
    );
}

/// A directory with a `_delta_log/` is read as Delta (removed files do not
/// count); `--as-parquet` reads every Parquet file, as before 5.0.
#[test]
fn delta_logs_are_replayed_unless_as_parquet() {
    let t = tempfile::tempdir().unwrap();
    let data = t.path().join("tbl");
    let file = |from: i64| parquet_gen::int_file(&(from..from + 100).collect::<Vec<_>>(), 4, 100);
    let schema = json!({"type": "struct", "fields": [
        {"name": "id", "type": "long", "nullable": true, "metadata": {}},
        {"name": "tag", "type": "string", "nullable": true, "metadata": {}}]})
    .to_string();
    let add = |p: &str| json!({"add": {"path": p, "partitionValues": {}, "size": 1, "modificationTime": 0, "dataChange": true}});
    let lines = |v: &[Value]| {
        v.iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            .into_bytes()
    };
    write_dir(
        &data,
        &[
            GenFile::new(
                "_delta_log/00000000000000000000.json",
                lines(&[
                    json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}),
                    json!({"metaData": {"id": "t", "schemaString": schema, "partitionColumns": [], "configuration": {}}}),
                    add("a.parquet"),
                    add("b.parquet"),
                    add("c.parquet"),
                ]),
            ),
            GenFile::new(
                "_delta_log/00000000000000000001.json",
                lines(&[
                    json!({"remove": {"path": "a.parquet", "deletionTimestamp": 0, "dataChange": true}}),
                ]),
            ),
            GenFile::new("a.parquet", file(0)),
            GenFile::new("b.parquet", file(100)),
            GenFile::new("c.parquet", file(200)),
        ],
    );
    let arc = t.path().join("d.corecut");
    let o = scan_to(&data, &arc, &[]);
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    assert_eq!(json_of(&o)["data"]["totals"]["active_data_files"], 2);
    let o = scan_to(&data, &arc, &["--as-parquet"]);
    assert_eq!(
        o.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    let env = json_of(&o);
    assert_eq!(env["data"]["totals"]["active_data_files"], 3);
    assert!(
        env["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "W_FOREIGN_TABLE_FORMAT")
    );
}
