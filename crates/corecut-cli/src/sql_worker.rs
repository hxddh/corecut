//! SQL from an agent, in a process of its own.
//!
//! A query can ask for more memory or time than DuckDB's own limits stop
//! (`repeat('x', 4e9)`, `list_sum(range(3e9))`), and an interrupt is only
//! heard between batches. So the MCP server runs each query by starting
//! this binary again: it opens the archive, answers one query on stdout and
//! ends. It gets no environment (so no credentials), and is killed when the
//! call is cancelled or late.
//!
//! What bounds it where:
//! - everywhere: the time limit (the worker ends itself, and the server
//!   kills it), the size of the answer, DuckDB's memory limit, and the
//!   number running at once;
//! - Linux: address space, by `ulimit -v`;
//! - macOS: resident memory, looked at a few times a second (its kernel
//!   does not enforce `ulimit -v`), so a burst can pass the cap briefly;
//! - Windows: no cap beyond DuckDB's own.

use std::io::{BufRead, Read, Write};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use corecut_core::archive::{self, DEFAULT_MEM_BUDGET};
use corecut_core::error::{CoreError, ErrorInfo, Result};
use corecut_core::scope::{self, Scope};
use corecut_core::sql::{Exposure, QueryResult, SandboxOptions, SandboxSession};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// The hidden first argument that makes the binary a worker.
pub const ARG: &str = "__sql-worker";
/// Time to open the archive and load its tables.
const LOAD: Duration = Duration::from_secs(120);
/// Time after the query's own limit for its interrupt to be heard.
const GRACE: Duration = Duration::from_secs(2);
/// The largest answer read (rows are cut at 16 MiB before that).
const MAX_ANSWER: u64 = 64 << 20;

/// What the server asks: one JSON line, then the archive's bytes when no
/// `path` is given.
#[derive(Debug, Serialize, Deserialize)]
pub struct Request {
    /// An archive under an allowed root, already checked.
    pub path: Option<PathBuf>,
    pub scope: String,
    pub evidence_id: Option<String>,
    pub sql: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Answer {
    Ok(QueryResult),
    Err(ErrorInfo),
}

/// Memory for one worker: DuckDB and the process, plus the archive's rows
/// (many times its compressed size).
fn memory_cap(archive_bytes: u64) -> u64 {
    archive_bytes
        .saturating_mul(40)
        .saturating_add(2 << 30)
        .min(8 << 30)
}

/// Write the one answer; false when another thread already has.
fn answer(a: &Answer) -> bool {
    static DONE: AtomicBool = AtomicBool::new(false);
    if DONE.swap(true, Ordering::SeqCst) {
        return false;
    }
    let mut out = std::io::stdout().lock();
    let _ = serde_json::to_writer(&mut out, a);
    let _ = out.flush();
    true
}

/// The worker's whole life. Its only input is stdin.
pub fn worker() {
    let deadline = Arc::new(Mutex::new(Instant::now() + LOAD));
    let limit = SandboxOptions::default().timeout;
    let d = Arc::clone(&deadline);
    std::thread::spawn(move || {
        loop {
            let at = *d.lock().unwrap_or_else(|e| e.into_inner());
            let Some(left) = at.checked_duration_since(Instant::now()) else {
                break;
            };
            std::thread::sleep(left.min(Duration::from_millis(100)));
        }
        let late = CoreError::SqlTimeout(limit.as_millis() as u64);
        if answer(&Answer::Err(late.to_info())) {
            // Not `exit`: that waits for DuckDB's threads.
            std::process::abort();
        }
    });
    let r = run(&deadline);
    answer(&match r {
        Ok(q) => Answer::Ok(q),
        Err(e) => Answer::Err(e.to_info()),
    });
}

fn run(deadline: &Mutex<Instant>) -> Result<QueryResult> {
    let io = |e: std::io::Error| CoreError::Io(e.to_string());
    let mut input = std::io::BufReader::new(std::io::stdin().lock());
    let mut line = String::new();
    input.read_line(&mut line).map_err(io)?;
    let req: Request = serde_json::from_str(&line).map_err(|e| CoreError::Io(e.to_string()))?;
    let a = match &req.path {
        Some(p) => archive::open(p, DEFAULT_MEM_BUDGET)?,
        None => {
            let mut b = Vec::new();
            input.read_to_end(&mut b).map_err(io)?;
            archive::read(Bytes::from(b))?
        }
    };
    let sc: Scope = req.scope.parse()?;
    let snap = scope::slice(&a.snapshot, &sc)?;
    let sql = match (&req.evidence_id, req.sql) {
        // Evidence of the scope's own assessment.
        (Some(id), _) => snap
            .assessment
            .evidence
            .iter()
            .find(|e| e.id == *id)
            .map(|e| e.sql.clone())
            .ok_or_else(|| CoreError::InvalidArgument(format!("unknown evidence id `{id}`")))?,
        (None, Some(q)) => q,
        (None, None) => {
            return Err(CoreError::InvalidArgument(
                "pass `evidence_id` or `sql`".into(),
            ));
        }
    };
    let opts = SandboxOptions {
        exposure: Exposure::Agent,
        ..SandboxOptions::default()
    };
    let limit = opts.timeout;
    let session = SandboxSession::from_snapshot(&snap, opts)?;
    *deadline.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now() + limit + GRACE;
    session.query(&sql)
}

/// This binary, to start again.
fn this_binary() -> Result<PathBuf> {
    let exe = std::env::current_exe().map_err(|e| CoreError::Io(e.to_string()))?;
    // Replaced by an upgrade while the server runs: Linux still has it.
    if cfg!(target_os = "linux") && !exe.exists() {
        return Ok(format!("/proc/{}/exe", std::process::id()).into());
    }
    Ok(exe)
}

fn command(cap: u64) -> Result<tokio::process::Command> {
    let exe = this_binary()?;
    let mut c = if cfg!(target_os = "linux") {
        let mut c = tokio::process::Command::new("/bin/sh");
        // A lower limit already in force stays; without any limit nothing
        // runs. No core file: it would hold the archive.
        c.arg("-c")
            .arg(
                "ulimit -c 0; ulimit -v \"$1\" 2>/dev/null || [ \"$(ulimit -v)\" != unlimited ] || exit 97; exec \"$0\" \"$2\"",
            )
            .arg(exe)
            .arg((cap / 1024).to_string())
            .arg(ARG);
        c
    } else {
        let mut c = tokio::process::Command::new(exe);
        c.arg(ARG);
        c
    };
    // No credentials, proxies or loader settings.
    c.env_clear();
    if let Some(root) = std::env::var_os("SystemRoot") {
        c.env("SystemRoot", root);
    }
    c.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    Ok(c)
}

/// Resolves once process `pid` holds more than `cap` bytes of memory.
#[cfg_attr(not(target_os = "macos"), allow(dead_code))]
async fn outgrows(pid: u32, cap: u64) {
    loop {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let out = tokio::process::Command::new("/bin/ps")
            .args(["-o", "rss=", "-p", &pid.to_string()])
            .output()
            .await;
        let kib = out.ok().and_then(|o| {
            String::from_utf8_lossy(&o.stdout)
                .trim()
                .parse::<u64>()
                .ok()
        });
        if kib.is_some_and(|k| k.saturating_mul(1024) > cap) {
            return;
        }
    }
}

/// Run one query in a worker. `bytes` is the archive unless `req.path` names
/// it; `size` is its size. Dropping the future kills the worker.
pub async fn query(req: &Request, bytes: Option<Bytes>, size: u64) -> Result<QueryResult> {
    let limit = SandboxOptions::default().timeout;
    let cap = memory_cap(size);
    let fail = |e: std::io::Error| CoreError::Sql(format!("cannot run the query's process: {e}"));
    let mut child = command(cap)?.spawn().map_err(fail)?;
    let (Some(mut stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        return Err(CoreError::Sql("the query's process has no pipes".into()));
    };
    let mut head = serde_json::to_vec(req).map_err(|e| CoreError::Io(e.to_string()))?;
    head.push(b'\n');
    let feed = async {
        // A worker that is gone tells why (or not) by its answer.
        let _ = stdin.write_all(&head).await;
        if let Some(b) = bytes {
            let _ = stdin.write_all(&b).await;
        }
        drop(stdin);
    };
    let read = async {
        let mut out = Vec::new();
        stdout.take(MAX_ANSWER + 1).read_to_end(&mut out).await?;
        Ok::<_, std::io::Error>(out)
    };
    let outgrown = async {
        #[cfg(target_os = "macos")]
        if let Some(pid) = child.id() {
            outgrows(pid, cap).await;
            return;
        }
        std::future::pending::<()>().await
    };
    let no_memory = || {
        CoreError::Sql(format!(
            "the query's process ended without an answer: it needs more than {} MiB of memory, or crashed",
            cap >> 20
        ))
    };
    let out = tokio::select! {
        (_, out) = async { tokio::join!(feed, read) } => out.map_err(fail)?,
        _ = outgrown => return Err(no_memory()),
        // The worker ends itself before this, unless it cannot run at all.
        _ = tokio::time::sleep(LOAD + limit + 2 * GRACE) => {
            return Err(CoreError::SqlTimeout(limit.as_millis() as u64));
        }
    };
    if out.len() as u64 > MAX_ANSWER {
        return Err(CoreError::Sql(format!(
            "the result is larger than {} MiB",
            MAX_ANSWER >> 20
        )));
    }
    match serde_json::from_slice(&out) {
        Ok(Answer::Ok(q)) => Ok(q),
        Ok(Answer::Err(e)) => Err(error(e, limit)),
        Err(_) => Err(no_memory()),
    }
}

/// The worker's error, with its code.
fn error(e: ErrorInfo, limit: Duration) -> CoreError {
    // `Display` puts the kind before the first `: `; the variant adds it back.
    let m = e
        .message
        .split_once(": ")
        .map_or(e.message.as_str(), |(_, m)| m)
        .to_string();
    match e.code.as_str() {
        "E_SQL_TIMEOUT" => CoreError::SqlTimeout(limit.as_millis() as u64),
        "E_SQL_FORBIDDEN" => CoreError::SqlForbidden(m),
        "E_SQL" => CoreError::Sql(m),
        "E_INVALID_ARGUMENT" => CoreError::InvalidArgument(m),
        "E_ARCHIVE_CORRUPT" => CoreError::ArchiveCorrupt(m),
        "E_NOT_FOUND" => CoreError::NotFound(m),
        "E_ACCESS_DENIED" => CoreError::AccessDenied(m),
        _ => CoreError::Sql(e.message),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_process_over_its_cap_is_seen() {
        if !std::path::Path::new("/bin/ps").exists() {
            return;
        }
        let over = outgrows(std::process::id(), 1024);
        assert!(
            tokio::time::timeout(Duration::from_secs(20), over)
                .await
                .is_ok()
        );
        let under = outgrows(std::process::id(), 1 << 50);
        assert!(
            tokio::time::timeout(Duration::from_millis(700), under)
                .await
                .is_err()
        );
    }
}
