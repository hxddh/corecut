//! 7.0 hardening of the binary: what an agent, or a dataset with hostile
//! names, can do through it.
#![cfg(unix)]

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, ChildStdout, Command, Output, Stdio};
use std::time::{Duration, Instant};

use corecut_testkit::{GenFile, parquet_gen, write_dir};
use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_corecut");

fn run(args: &[&str]) -> Output {
    Command::new(BIN)
        .args(args)
        .output()
        .expect("spawn corecut")
}

fn p(path: &Path) -> String {
    path.display().to_string()
}

struct Mcp {
    child: Child,
    out: BufReader<ChildStdout>,
    next: u64,
}

impl Mcp {
    /// The server (and all it starts) under a memory limit, so a bound that
    /// fails takes down this test and nothing else.
    fn start(root: &Path) -> Self {
        let mut child = Command::new("/bin/sh")
            .args(["-c", "ulimit -c 0; ulimit -v 6000000; exec \"$@\"", "sh"])
            .args([BIN, "mcp", "--allow-root", &p(root)])
            .env("AWS_SECRET_ACCESS_KEY", "HUSH")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let out = BufReader::new(child.stdout.take().unwrap());
        Self {
            child,
            out,
            next: 0,
        }
    }

    fn send(&mut self, method: &str, params: Value) -> u64 {
        self.next += 1;
        let m = json!({"jsonrpc": "2.0", "id": self.next, "method": method, "params": params});
        writeln!(self.child.stdin.as_mut().unwrap(), "{m}").unwrap();
        self.next
    }

    fn call(&mut self, name: &str, args: Value) -> u64 {
        self.send("tools/call", json!({"name": name, "arguments": args}))
    }

    fn read(&mut self) -> Value {
        let mut l = String::new();
        assert!(self.out.read_line(&mut l).unwrap() > 0, "the server died");
        serde_json::from_str(&l).unwrap()
    }

    fn tool(&mut self, name: &str, args: Value) -> Value {
        let id = self.call(name, args);
        let v = self.read();
        assert_eq!(v["id"], id);
        v["result"]["structuredContent"].clone()
    }

    fn sql(&mut self, archive: &str, sql: &str) -> Value {
        self.tool("run_evidence_sql", json!({"archive": archive, "sql": sql}))
    }

    /// Processes the server has started that still run.
    fn workers(&self) -> usize {
        let me = self.child.id().to_string();
        let o = Command::new("ps").args(["-eo", "ppid=,stat="]).output();
        String::from_utf8_lossy(&o.unwrap().stdout)
            .lines()
            .filter(|l| {
                let mut w = l.split_whitespace();
                w.next() == Some(&me) && !w.next().unwrap_or("Z").starts_with('Z')
            })
            .count()
    }
}

impl Drop for Mcp {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn table(dir: &Path) {
    let files: Vec<GenFile> = (0..4i64)
        .map(|i| {
            let v: Vec<i64> = (0..1000).map(|r| r * 4 + i).collect();
            GenFile::new(
                &format!("dt=2026-01-0{i}/p{i}.parquet"),
                parquet_gen::int_file(&v, 4, 1000),
            )
        })
        .collect();
    write_dir(dir, &files);
}

fn code(v: &Value) -> &str {
    v["error"]["code"].as_str().unwrap_or("ok")
}

#[cfg(target_os = "linux")]
#[test]
fn agent_sql_cannot_exhaust_memory_or_outlive_its_time() {
    let t = tempfile::tempdir().unwrap();
    table(&t.path().join("data"));
    let mut m = Mcp::start(t.path());
    let out = t.path().join("s.corecut");
    let r = m.tool(
        "scan_dataset",
        json!({"uri": p(&t.path().join("data")), "output": p(&out), "keys": ["id"]}),
    );
    let mem = r["archive"].as_str().unwrap().to_string();

    // Both forms of an archive, evidence and scopes work in the worker.
    for a in [mem.clone(), p(&out)] {
        let r = m.sql(&a, "SELECT count(*), 0.1::DOUBLE FROM files");
        assert_eq!(r["sql"]["rows"], json!([[4, 0.1]]), "{r}");
        let r = m.tool(
            "run_evidence_sql",
            json!({"archive": a, "sql": "SELECT path FROM files", "scope": "partition=dt=2026-01-02"}),
        );
        assert_eq!(r["sql"]["rows"].as_array().unwrap().len(), 1, "{r}");
        let r = m.tool(
            "run_evidence_sql",
            json!({"archive": a, "evidence_id": "ev.r3"}),
        );
        assert_eq!(code(&r), "ok", "{r}");
        assert_eq!(code(&m.sql(&a, "SELECT min_display FROM chunks")), "E_SQL");
        assert_eq!(code(&m.sql(&a, "DROP TABLE files")), "E_SQL_FORBIDDEN");
        let r = m.tool("run_evidence_sql", json!({"archive": a}));
        assert_eq!(code(&r), "E_INVALID_ARGUMENT", "{r}");
    }
    assert_eq!(
        code(&m.sql(&p(&t.path().join("no.corecut")), "SELECT 1")),
        "E_NOT_FOUND"
    );

    // Memory DuckDB does not count: the worker dies, the server does not.
    for q in [
        "SELECT length(repeat('x', 4000000000))",
        "SELECT repeat('x', 2000000000)",
        "SELECT list_sum(range(3000000000))",
    ] {
        let r = m.sql(&mem, q);
        assert!(code(&r).starts_with("E_SQL"), "{q}: {r}");
        assert_eq!(m.workers(), 0, "{q}");
    }
    // One long call that never looks at the interrupt.
    let at = Instant::now();
    let r = m.sql(
        &mem,
        "SELECT levenshtein(repeat('a', 2000000), repeat('b', 2000000))",
    );
    assert_eq!(code(&r), "E_SQL_TIMEOUT", "{r}");
    assert!(at.elapsed() < Duration::from_secs(20), "{:?}", at.elapsed());
    assert_eq!(m.workers(), 0);

    // Three at once: two run, and cancelling ends their processes.
    let ids: Vec<u64> = (0..3)
        .map(|_| {
            m.call(
                "run_evidence_sql",
                json!({"archive": mem, "sql": "SELECT count(*) FROM range(1000000000000)"}),
            )
        })
        .collect();
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(m.workers(), 2);
    for id in ids {
        let c = json!({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": id}});
        writeln!(m.child.stdin.as_mut().unwrap(), "{c}").unwrap();
    }
    let at = Instant::now();
    while m.workers() > 0 {
        assert!(at.elapsed() < Duration::from_secs(3), "still running");
        std::thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(code(&m.sql(&mem, "SELECT 1")), "ok");
}

#[test]
fn agent_requests_stay_public_and_inside_the_roots() {
    let t = tempfile::tempdir().unwrap();
    let root = t.path().join("root");
    table(&root.join("data"));
    // A store on this machine that must hear nothing.
    let trap = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    trap.set_nonblocking(true).unwrap();
    let port = trap.local_addr().unwrap().port();
    let mut m = Mcp::start(&root);
    for endpoint in [
        format!("http:127.0.0.1:{port}"),
        format!("http:/127.0.0.1:{port}"),
        format!("HTTP:\\\\127.0.0.1:{port}"),
        format!("http://[::ffff:127.0.0.1]:{port}"),
        format!("http://[64:ff9b::7f00:1]:{port}"),
        format!("http://2130706433:{port}"),
        format!("127.0.0.1:{port}"),
    ] {
        let r = m.tool(
            "scan_dataset",
            json!({"uri": "s3://b/k", "endpoint": endpoint, "anonymous": true, "max_requests": 1}),
        );
        assert!(
            matches!(code(&r), "E_ACCESS_DENIED" | "E_INVALID_URI"),
            "{endpoint}: {r}"
        );
    }
    let r = m.tool(
        "scan_dataset",
        json!({"uri": format!("s3://127%2E0%2E0%2E1:{port}x/k"), "max_requests": 1}),
    );
    assert_eq!(code(&r), "E_INVALID_URI", "{r}");
    // Internal REST catalog URLs must be rejected before any HTTP request is sent.
    for tool in ["scan_dataset", "check_table"] {
        let r = m.tool(
            tool,
            json!({"uri": format!("http://127.0.0.1:{port}/api/catalog/v1/wh/namespaces/sales/tables/orders")}),
        );
        assert_eq!(code(&r), "E_ACCESS_DENIED", "{tool}: {r}");
    }
    assert!(trap.accept().is_err(), "a request reached this machine");

    // Paths outside: the same answer whether or not they exist.
    std::fs::write(t.path().join("there"), b"x").unwrap();
    std::os::unix::fs::symlink(t.path().join("gone"), root.join("gone")).unwrap();
    std::os::unix::fs::symlink(t.path().join("there"), root.join("there")).unwrap();
    for u in [
        t.path().join("there"),
        t.path().join("missing"),
        root.join("gone"),
        root.join("there"),
        root.join("gone/x"),
    ] {
        let r = m.tool("scan_dataset", json!({"uri": p(&u)}));
        assert_eq!(code(&r), "E_ACCESS_DENIED", "{r}");
        let r = m.tool("get_overview_and_findings", json!({"archive": p(&u)}));
        assert_eq!(code(&r), "E_ACCESS_DENIED", "{r}");
    }

    // A history folder with a link out of the roots.
    let secret = t.path().join("secret.corecut");
    let o = run(&["scan", &p(&root.join("data")), "-o", &p(&secret)]);
    assert!(o.status.success());
    let hist = root.join("hist");
    std::fs::create_dir_all(&hist).unwrap();
    std::os::unix::fs::symlink(&secret, hist.join("x.corecut")).unwrap();
    let r = m.tool("rank_datasets", json!({"dir": p(&hist)}));
    assert_eq!(r["datasets"], json!([]), "{r}");

    // 2^44 MB is not 0 bytes.
    let r = m.tool(
        "scan_dataset",
        json!({"uri": p(&root.join("data")), "max_transfer_mb": 1u64 << 44}),
    );
    assert_eq!(code(&r), "E_INVALID_ARGUMENT", "{r}");
}

#[test]
fn an_overflowing_transfer_budget_is_a_usage_error() {
    let t = tempfile::tempdir().unwrap();
    table(t.path());
    let mb = (1u64 << 44).to_string();
    let o = run(&["scan", &p(t.path()), "--max-transfer-mb", &mb]);
    assert_eq!(o.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&o.stderr).contains("--max-transfer-mb"));
}

/// Names a dataset's writer chose cannot start a line of the output, so
/// cannot be a CI workflow command.
#[test]
fn names_cannot_write_workflow_commands() {
    let t = tempfile::tempdir().unwrap();
    let evil = "x\n::error::pwned\r##[error]pwned\u{1b}[2J";
    let data = t.path().join(format!("table{evil}"));
    let ids: Vec<i64> = (0..4000).map(|i| (i * 7919) % 4000).collect();
    let col: corecut_testkit::arrow_array::ArrayRef =
        std::sync::Arc::new(corecut_testkit::arrow_array::Int64Array::from(ids));
    let files: Vec<GenFile> = (0..40)
        .map(|i| {
            GenFile::new(
                &format!("dt={evil}/p{i}{evil}.parquet"),
                parquet_gen::column_file(evil, col.clone(), 1000),
            )
        })
        .collect();
    write_dir(&data, &files);
    let hist = t.path().join("hist");
    let arc = p(&t.path().join(format!("a{evil}.corecut")));
    let (d, h) = (p(&data), p(&hist));
    let gh = ["--annotations", "github"];
    let mut outs = vec![run(&[
        "scan",
        &d,
        "-o",
        &arc,
        "--keep-history",
        &h,
        "--key",
        evil,
        gh[0],
        gh[1],
    ])];
    for args in [
        vec!["inspect", &arc, gh[0], gh[1]],
        vec!["inspect", &arc, "--file-id", "1", "--pages"],
        vec!["inspect", &arc, "--column", evil],
        vec!["inspect", &arc, "--forensics"],
        vec!["inspect", &arc, "--scopes"],
        vec!["inspect", &arc, "--matrix"],
        vec!["report", &arc],
        vec!["sim", &arc, "--order-by", evil],
        vec!["sim", &arc, "--auto", "--emit-sql", "duckdb"],
        vec!["diff", &arc, &arc, gh[0], gh[1]],
        vec![
            "sql",
            &arc,
            "SELECT path AS \"a\n::error::b\", path FROM files",
        ],
        vec!["sql", &arc, "SELECT error('\n::error::pwned')"],
        vec!["rank", &h, gh[0], gh[1]],
        vec!["scan", "/no/such\n::error::pwned"],
    ] {
        outs.push(run(&args));
    }
    for (i, o) in outs.iter().enumerate() {
        let (out, err) = (
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr),
        );
        assert!(!(out.is_empty() && err.is_empty()), "#{i} printed nothing");
        for text in [&out, &err] {
            assert!(!text.contains("##["), "#{i}: {text}");
            assert!(!text.contains(['\r', '\u{1b}']), "#{i}: {text}");
            for l in text.lines().map(str::trim_start) {
                assert!(
                    !l.starts_with("::") || l.contains(" title=Corecut"),
                    "#{i}: {l}"
                );
            }
        }
    }
}
