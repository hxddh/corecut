//! Model Context Protocol server over stdio (newline-delimited JSON-RPC 2.0).
//!
//! Sandboxing:
//! - local scans and archive files must lie under an `--allow-root`;
//!   without any, only remote locations and in-session archives are usable;
//! - SQL runs in a process of its own ([`crate::sql_worker`]) as an agent
//!   session: no raw statistic values and no `partition` column; every other
//!   view drops display values too. Partition values do appear where the
//!   dataset itself writes them: in file paths and partition labels.
//!
//! Concurrency: the reader answers `initialize`, `ping`, `tools/list` and
//! `server/discover` itself, in order; each `tools/call` runs in its own task
//! with its own cancellation token, so `ping` and `notifications/cancelled`
//! are heard during a long scan. One writer task owns stdout; responses may
//! arrive out of order.
//!
//! Protocol eras: a client that opens with `initialize` gets the negotiated
//! legacy revision (2025-11-25 and earlier) for the whole process. A request
//! whose `_meta` names `io.modelcontextprotocol/protocolVersion` 2026-07-28
//! is served statelessly by that revision: no handshake, `resultType` on
//! every result, `server/discover`, no `ping`.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use corecut_core::archive::{self, Archive, DEFAULT_MEM_BUDGET, Snapshot};
use corecut_core::error::{CoreError, Result};
use corecut_core::probe::local::ConfinedLocalReader;
use corecut_core::probe::{Budget, ProbeCx, RangeReader, StoreOptions, Telemetry, reader_for};
use corecut_core::report;
use corecut_core::rescue::undelete::undelete;
use corecut_core::rescue::{RescueOptions, diagnose_with};
use corecut_core::rules::RuleConfig;
use corecut_core::scan::{ScanOptions, scan_with};
use corecut_core::scope::{self, Scope};
use corecut_core::sim::{self, SimPlan};
use corecut_core::workload::Query;
use corecut_core::{Location, redact::Redactor};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Every revision served, newest first. The first one has no `initialize`
/// handshake ([`MODERN`]); the others are negotiated by `initialize`.
pub const PROTOCOL_VERSIONS: &[&str] = &[
    "2026-07-28",
    "2025-11-25",
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
];
/// The first revision without an `initialize` handshake: per-request `_meta`.
const MODERN: &str = "2026-07-28";
const META_PROTOCOL_VERSION: &str = "io.modelcontextprotocol/protocolVersion";
const META_CLIENT_CAPABILITIES: &str = "io.modelcontextprotocol/clientCapabilities";
const META_SERVER_INFO: &str = "io.modelcontextprotocol/serverInfo";
/// JSON-RPC error codes.
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;
const INVALID_PARAMS: i64 = -32602;
const PARSE_ERROR: i64 = -32700;
/// 2026-07-28 `UnsupportedProtocolVersionError`.
const UNSUPPORTED_PROTOCOL_VERSION: i64 = -32022;
/// How long a 2026-07-28 client may cache `tools/list` and `server/discover`:
/// both are fixed for the life of the binary.
const LIST_TTL_MS: u64 = 3_600_000;
/// Approximate bytes of in-session archives kept before the least recently
/// used ones are dropped.
const ARCHIVE_CACHE_BYTES: u64 = 2 << 30;
/// Queries running at once: each is a process with its own memory.
const SQL_AT_ONCE: usize = 2;
/// Minimum spacing of progress notifications (at most 5 per second).
const PROGRESS_INTERVAL: Duration = Duration::from_millis(200);
const MAX_SAMPLE_MB: u64 = 512;
const MAX_LINE_BYTES: usize = 4 << 20;
const INSTRUCTIONS: &str = "Corecut inspects the physical layout of Parquet, Iceberg, Delta Lake and Lance datasets without reading row data. Statistic values are never returned; partition values appear as part of file paths and partition labels, and the reads reported for `queries` reveal whether a file may hold the value asked about. Scan a dataset, then read findings and run evidence SQL by evidence_id; use check_table and find_deleted_files to check table integrity or locate recoverable deleted files.";

fn server_info() -> Value {
    json!({"name": "corecut", "version": env!("CARGO_PKG_VERSION")})
}

/// Values kept by approximate byte size, least recently used dropped first.
/// The newest entry always stays, whatever its size.
struct ByteLru<T> {
    budget: u64,
    used: u64,
    order: VecDeque<String>,
    map: HashMap<String, (T, u64)>,
}

impl<T: Clone> ByteLru<T> {
    fn new(budget: u64) -> Self {
        Self {
            budget,
            used: 0,
            order: VecDeque::new(),
            map: HashMap::new(),
        }
    }

    fn insert(&mut self, key: String, value: T, bytes: u64) {
        if let Some((_, old)) = self.map.remove(&key) {
            self.used = self.used.saturating_sub(old);
            self.order.retain(|k| k != &key);
        }
        self.used = self.used.saturating_add(bytes);
        self.order.push_back(key.clone());
        self.map.insert(key, (value, bytes));
        while self.used > self.budget && self.order.len() > 1 {
            if let Some(old) = self.order.pop_front()
                && let Some((_, b)) = self.map.remove(&old)
            {
                self.used = self.used.saturating_sub(b);
            }
        }
    }

    /// The value, now the most recently used.
    fn get(&mut self, key: &str) -> Option<T> {
        let v = self.map.get(key)?.0.clone();
        if let Some(i) = self.order.iter().position(|k| k == key) {
            self.order.remove(i);
        }
        self.order.push_back(key.to_string());
        Some(v)
    }
}

/// Rough memory an in-session archive holds: its dataset's rows plus its
/// file size for the assessment. Grows with the dataset, which is all the
/// cache needs.
fn archive_bytes(a: &Archive) -> u64 {
    a.snapshot.dataset.approx_bytes().saturating_add(a.size)
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Lines to stdout, in the order they are queued.
type Out = mpsc::UnboundedSender<Value>;

/// `notifications/progress` for one request that asked for it.
struct Progress {
    token: Value,
    out: Out,
    last: Mutex<Option<f64>>,
}

impl Progress {
    /// Send `progress` if it moved forward (the spec wants it increasing).
    fn send(&self, progress: f64, message: String) {
        let mut last = lock(&self.last);
        if last.is_some_and(|l| progress <= l) {
            return;
        }
        *last = Some(progress);
        let _ = self.out.send(json!({
            "jsonrpc": "2.0",
            "method": "notifications/progress",
            "params": {"progressToken": self.token, "progress": progress, "message": message}
        }));
    }
}

/// What one tool call runs with.
struct CallCx {
    cancel: CancellationToken,
    progress: Option<Progress>,
}

impl CallCx {
    fn probe(&self, budget: Budget) -> ProbeCx {
        ProbeCx::new(budget, self.cancel.clone())
    }

    /// Run `fut`, reporting the requests `tel` counts at most every
    /// [`PROGRESS_INTERVAL`] when the caller asked for progress.
    async fn tracked<F: Future>(&self, what: &str, tel: &Telemetry, fut: F) -> F::Output {
        let Some(p) = &self.progress else {
            return fut.await;
        };
        let reqs = || {
            let s = tel.snapshot();
            (s.get + s.head + s.list, s.wire_bytes)
        };
        let report = |(n, bytes): (u64, u64)| {
            p.send(
                n as f64,
                format!(
                    "{what}: {n} requests, {:.1} MiB",
                    bytes as f64 / (1u64 << 20) as f64
                ),
            )
        };
        report(reqs());
        tokio::pin!(fut);
        let mut tick = tokio::time::interval(PROGRESS_INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tick.tick().await;
        loop {
            tokio::select! {
                out = &mut fut => return out,
                _ = tick.tick() => report(reqs()),
            }
        }
    }
}

struct Server {
    roots: Vec<PathBuf>,
    /// In-session archives, each with its file form (what SQL runs on).
    archives: Mutex<ByteLru<(Arc<Archive>, bytes::Bytes)>>,
    sql: tokio::sync::Semaphore,
    next: AtomicU64,
    cancel: CancellationToken,
}

/// A JSON array of strings argument (empty when absent).
fn str_list(args: &Value, name: &str) -> Vec<String> {
    args.get(name)
        .and_then(Value::as_array)
        .map(|v| {
            v.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn tools() -> Value {
    let archive = json!({"type": "string", "description": "Archive handle returned by scan_dataset (mem:N) or a .corecut path under an allowed root"});
    // S3 connection, shared by every tool that reads the dataset.
    let s3 = json!({
        "profile": {"type": "string", "description": "AWS profile (wins over AWS_ACCESS_KEY_ID and AWS_PROFILE)"},
        "endpoint": {"type": "string", "description": "S3-compatible endpoint URL (requires anonymous: true over MCP)"},
        "region": {"type": "string"},
        "path_style": {"type": "boolean"},
        "anonymous": {"type": "boolean", "description": "Unsigned requests (public buckets); excludes profile"}
    });
    let with_s3 = |mut props: Value| {
        if let (Some(p), Some(extra)) = (props.as_object_mut(), s3.as_object()) {
            p.extend(extra.clone());
        }
        props
    };
    let scope = json!({"type": "string", "description": "Part of the dataset: all, dirty, partition=k=v[/k=v], writer=<created_by>, recent=24h"});
    let queries = json!({"type": "array", "items": {"type": "string"}, "description": "Queries the table serves, each its conditions joined with AND, e.g. \"user_id = 42 AND ts >= '2026-01-01'\" (=, <, <=, >, >=, BETWEEN a AND b, IN (…); on Lance also vector(col, k)). Results show ? for every value"});
    let mut list = json!([
        {
            "name": "scan_dataset",
            "description": "Probe a Parquet/Iceberg/Delta/Lance dataset (footers and metadata only, read-only) and return an archive handle with the overview and findings.",
            "inputSchema": {"type": "object", "properties": with_s3(json!({
                "uri": {"type": "string", "description": "s3://, gs://, abfss://, https:// (including an Iceberg REST catalog table URL), or a local path under an allowed root"},
                "output": {"type": "string", "description": "Optional .corecut path under an allowed root"},
                "metadata": {"type": "string", "description": "Explicit Iceberg metadata file"},
                "max_requests": {"type": "integer", "minimum": 1},
                "max_transfer_mb": {"type": "integer", "minimum": 1},
                "skip_orphans": {"type": "boolean", "description": "Skip orphan analysis; Iceberg and Lance tables are listed by their metadata directories only (much faster on large tables)"},
                "keys": {"type": "array", "items": {"type": "string"}, "description": "Columns queries filter on: order is judged on these only (default: the table's sort order, else the column it is visibly written by)"},
                "as_parquet": {"type": "boolean", "description": "Read a directory with a _delta_log/ as plain Parquet files (every file, removed ones included), as before Delta support"},
                "full_footers": {"type": "boolean", "description": "Read every data file's footer; by default a large table is modelled from its metadata with the footers of a sample"},
                "redact": {"type": "boolean"}
            })), "required": ["uri"]}
        },
        {
            "name": "check_table",
            "description": "Is every file an Iceberg, Delta or Lance table references there? Says what is missing (metadata, manifests, commits, data and delete files), whether rows are lost and how many. `state`: intact, unchecked (nothing is known to be missing, but `unchecked` files could not be looked at), recoverable (broken, no row lost), rows_lost, or undecided (see `blocked`). Read-only; `corecut rescue` on the command line writes the repaired table.",
            "inputSchema": {"type": "object", "properties": with_s3(json!({
                "uri": {"type": "string", "description": "The table's directory (s3://, gs://, abfss:// or a local path under an allowed root) or an Iceberg REST catalog table URL"},
                "metadata": {"type": "string", "description": "The Iceberg metadata file the catalog names, whether it exists or not"}
            })), "required": ["uri"]}
        },
        {
            "name": "find_deleted_files",
            "description": "For an Iceberg, Delta or Lance table on S3, Google Cloud or Azure that misses files (see check_table): which of them the storage still keeps after deletion (S3 versioning, soft delete), and until when. `outcome`: nothing_missing, restorable (everything comes back), metadata_first (restore these, then ask again), partly, lost, or undecided (see `table.blocked`). Read-only: it restores nothing; `corecut undelete -o DIR` on the command line writes the script that does.",
            "inputSchema": {"type": "object", "properties": with_s3(json!({
                "uri": {"type": "string", "description": "The table's directory (s3://, gs:// or abfss://) or an Iceberg REST catalog table URL"},
                "metadata": {"type": "string", "description": "The Iceberg metadata file the catalog names, whether it exists or not"}
            })), "required": ["uri"]}
        },
        {
            "name": "get_overview_and_findings",
            "description": "Health score, totals, findings with evidence SQL ids, and per-column physics summary of an archive. With `queries`, also what each one reads now and which of its columns skip nothing.",
            "inputSchema": {"type": "object", "properties": {"archive": archive, "scope": scope, "queries": queries}, "required": ["archive"]}
        },
        {
            "name": "inspect_forensics",
            "description": "Writer cohorts (files, bytes, codecs, page-index coverage, overlap per writer), commit timeline, refs pinning old snapshots, the fragment/index matrix and the scopes the dataset offers.",
            "inputSchema": {"type": "object", "properties": {"archive": archive, "scope": scope}, "required": ["archive"]}
        },
        {
            "name": "inspect_column_physics",
            "description": "Zone-map intervals (as ranks), overlap metrics and the overlap skyline of one column.",
            "inputSchema": {"type": "object", "properties": {
                "archive": archive,
                "column": {"type": "string"},
                "skyline_buckets": {"type": "integer", "minimum": 16, "maximum": 4096},
                "scope": scope
            }, "required": ["archive", "column"]}
        },
        {
            "name": "diff_snapshots",
            "description": "Compare two archives; every delta is after minus before. When small files, a query key's overlap, the delete ratio or wasted bytes got worse, `attribution` blames the files the after snapshot added (matched by path) and names the responsible writers and partitions with their share.",
            "inputSchema": {"type": "object", "properties": {"before": archive, "after": archive}, "required": ["before", "after"]}
        },
        {
            "name": "prove_rewrite",
            "description": "Did a rewrite deliver? For each query: the bytes it read before, what the plan predicted (when order_by etc. repeat it) and the bytes it reads after, with a verdict; and whether live rows and columns are all still there. Bytes, not time; metadata, not contents. Works whoever ran the rewrite.",
            "inputSchema": {"type": "object", "properties": {
                "before": archive,
                "after": archive,
                "queries": queries,
                "order_by": {"type": "array", "items": {"type": "string"}},
                "curve": {"type": "string", "enum": ["none", "zorder", "z-order", "z_order", "hilbert"]},
                "codec": {"type": "string", "description": "e.g. zstd:3"},
                "bloom": {"type": "array", "items": {"type": "string"}},
                "target_file_mb": {"type": "integer", "minimum": 1},
                "rewrite": {"type": "string", "enum": ["full", "dirty"]},
                "shuffle": {"type": "boolean", "description": "`after` is a shuffled copy, read in order"}
            }, "required": ["before", "after", "queries"]}
        },
        {
            "name": "rank_datasets",
            "description": "Rank every dataset of a history folder (snapshots kept with --keep-history) by waste or health, using each dataset's latest snapshot: which tables to maintain first.",
            "inputSchema": {"type": "object", "properties": {
                "dir": {"type": "string", "description": "A folder of .corecut snapshots under an allowed root"},
                "sort": {"type": "string", "enum": ["waste", "health"]},
                "top": {"type": "integer", "minimum": 1}
            }, "required": ["dir"]}
        },
        {
            "name": "simulate_relayout",
            "description": "Project the effect of a rewrite (sort/curve, codec, Bloom filters, file size, cleanup). Stage 1 reads nothing; pass sample_mb to calibrate on sampled row groups (Parquet/Iceberg). Optionally emit a maintenance script. With auto: true the plan is chosen instead: the query keys sorted alone or on a curve, a Bloom filter or not, a full or surgical rewrite, ranked by the queries the rewrite takes to pay back for `query`; the result adds `auto` (the top three plans, the keys, the assumptions) and the chosen plan's projection and script.",
            "inputSchema": {"type": "object", "properties": with_s3(json!({
                "archive": archive,
                "order_by": {"type": "array", "items": {"type": "string"}},
                "curve": {"type": "string", "enum": ["none", "zorder", "z-order", "z_order", "hilbert"]},
                "codec": {"type": "string", "description": "e.g. zstd:3"},
                "bloom": {"type": "array", "items": {"type": "string"}},
                "target_file_mb": {"type": "integer", "minimum": 1},
                "scope": scope,
                "rewrite": {"type": "string", "enum": ["full", "dirty"], "description": "dirty: rewrite only the partitions (files) a finding points at, best return first"},
                "queries": queries,
                "query": {"type": "string", "description": "Query shape for the pruning funnel: point or range:<percent> on the key column, or predicates on named columns combined with AND (point:user_id,range:ts:5); optionally +partition"},
                "auto": {"type": "boolean", "description": "Choose the plan for `query` (with target_file_mb, scope, emit_sql, table); not with order_by, curve, codec, bloom, rewrite or sample_mb"},
                "shuffle": {"type": "boolean", "description": "A shuffled copy for training batches (Lance, Parquet); not with order_by, curve, codec, bloom, rewrite or auto"},
                "sample_mb": {"type": "integer", "minimum": 1, "maximum": MAX_SAMPLE_MB},
                "emit_sql": {"type": "string", "enum": ["duckdb", "spark", "iceberg", "lance-maintenance", "training"], "description": "duckdb for Parquet, iceberg for Iceberg, spark for Delta (or Iceberg), lance-maintenance for Lance; training writes a shuffled copy of a Lance or Parquet table for take(n) queries"},
                "table": {"type": "string", "description": "catalog.namespace.table for iceberg scripts"}
            })), "required": ["archive"]}
        },
        {
            "name": "run_evidence_sql",
            "description": "Run a stored evidence query (evidence_id) or one read-only SELECT over the archive tables (dataset_meta, snapshots, fields, fragments, files, chunks, table_indices), restricted to a scope when given. Statistic values are not available; partition values appear only inside `path`. At most two queries run at once, each stopped after 10 seconds.",
            "inputSchema": {"type": "object", "properties": {
                "archive": archive,
                "evidence_id": {"type": "string"},
                "sql": {"type": "string"},
                "scope": scope
            }, "required": ["archive"]}
        }
    ]);
    if let Some(list) = list.as_array_mut() {
        for t in list {
            let name = t["name"].as_str().unwrap_or_default().to_string();
            let (title, read_only, open_world) = tool_traits(&name);
            let mut ann = json!({
                "title": title,
                "readOnlyHint": read_only,
                "destructiveHint": false,
                "openWorldHint": open_world
            });
            // Reading the same thing twice changes nothing; a scan mints a
            // new handle (and may write `output`) every time.
            if read_only {
                ann["idempotentHint"] = json!(true);
            }
            t["title"] = json!(title);
            t["annotations"] = ann;
            t["outputSchema"] = output_schema(&name);
        }
    }
    list
}

/// `(title, read-only, open world)` of a tool. Open world: it may read
/// remote storage (a scan, or a simulation that samples).
fn tool_traits(name: &str) -> (&'static str, bool, bool) {
    match name {
        "scan_dataset" => ("Scan dataset", false, true),
        "check_table" => ("Check a table's files", true, true),
        "find_deleted_files" => ("Find a table's deleted files", true, true),
        "get_overview_and_findings" => ("Overview and findings", true, false),
        "inspect_forensics" => ("Writer forensics", true, false),
        "inspect_column_physics" => ("Column physics", true, false),
        "diff_snapshots" => ("Compare snapshots", true, false),
        "prove_rewrite" => ("Prove a rewrite", true, false),
        "rank_datasets" => ("Rank datasets", true, false),
        "simulate_relayout" => ("Simulate relayout", true, true),
        "run_evidence_sql" => ("Run evidence SQL", true, false),
        _ => ("", true, false),
    }
}

fn obj(props: Value, required: &[&str]) -> Value {
    json!({"type": "object", "properties": props, "required": required})
}

fn arr(items: Value) -> Value {
    json!({"type": "array", "items": items})
}

/// JSON Schema (2020-12) of a tool's `structuredContent` on success. Open
/// objects: fields may be added, never removed.
fn output_schema(name: &str) -> Value {
    let int = json!({"type": "integer"});
    let string = json!({"type": "string"});
    let boolean = json!({"type": "boolean"});
    let object = json!({"type": "object"});
    let nullable = |t: &str| json!({"type": [t, "null"]});
    // Ratios are fixed-point decimal strings.
    let ratio = json!({"type": "string", "description": "decimal, 6 places"});
    let warnings = arr(obj(
        json!({"code": string, "message": string}),
        &["code", "message"],
    ));
    let dataset = obj(
        json!({
            "dataset_id": string,
            "format": string,
            "format_version": string,
            "location": string,
            "current_snapshot_id": nullable("integer"),
            "snapshots": int,
            "redaction": string,
            "partial": boolean
        }),
        &["dataset_id", "format", "location", "partial"],
    );
    let totals = obj(
        json!({
            "active_data_files": int,
            "active_data_bytes": int,
            "rows": int,
            "delete_files": int,
            "delete_bytes": int,
            "historical_bytes": int,
            "orphan_bytes": int,
            "dead_column_bytes": int,
            "probe_ratio": ratio
        }),
        &["active_data_files", "active_data_bytes", "rows"],
    );
    let finding = obj(
        json!({
            "rule": string,
            "title": string,
            "severity": string,
            "affected_bytes": int,
            "base_bytes": int,
            "ratio": ratio,
            "reclaimable_bytes": nullable("integer"),
            "field_ids": arr(int.clone()),
            "columns": arr(string.clone()),
            "file_count": int,
            "sample_file_ids": arr(int.clone())
        }),
        &["rule", "title", "severity", "affected_bytes"],
    );
    let reads = json!({"type": ["object", "null"], "properties": {
        "files": int, "units": int, "bytes": int, "total_bytes": int,
        "delete_bytes": int, "unpruned": arr(string.clone()), "basis": string
    }});
    let views = arr(obj(
        json!({"text": string, "reads": reads, "predicted": reads, "reason": string}),
        &["text"],
    ));
    let overview = obj(
        json!({
            "dataset": dataset,
            "health_score": {"type": "integer", "minimum": 0, "maximum": 100, "description": "0 and meaningless when assessed is false"},
            "assessed": {"type": "boolean", "description": "false when there is no health score: see unscored"},
            "unscored": {"type": "string", "description": "why there is no health score: unread (nothing could be read), partial (part was not read) or no_queries (no query is known: declare keys)"},
            "totals": totals,
            "findings": arr(finding),
            "columns": arr(object.clone()),
            "reclaimable": obj(
                json!({"orphan_bytes": int, "historical_bytes": int, "dead_column_bytes": int, "total_bytes": int}),
                &["total_bytes"],
            ),
            "cost": {"type": ["object", "null"]},
            "warnings": warnings,
            "hotspots": arr(object.clone()),
            "keys": object,
            "file_sizes": arr(obj(
                json!({"lo": int, "hi": int, "files": int, "bytes": int}),
                &["lo", "hi", "files", "bytes"],
            )),
            "scope": object,
            "queries": views
        }),
        &[
            "dataset",
            "health_score",
            "totals",
            "findings",
            "columns",
            "warnings",
        ],
    );
    let scope_summary = obj(
        json!({
            "scope": object,
            "files": int,
            "bytes": int,
            "rows": int,
            "share": ratio,
            "dirty_files": int,
            "dirty_bytes": int
        }),
        &["scope", "files", "bytes"],
    );
    match name {
        "find_deleted_files" => obj(
            json!({
                "outcome": {"type": "string", "enum": ["nothing_missing", "restorable", "metadata_first", "partly", "lost", "undecided"]},
                "store_keeps_deleted": boolean,
                "restore": arr(obj(
                    json!({
                        "path": string,
                        "size": int,
                        "deleted_ms": nullable("integer"),
                        "expires_ms": nullable("integer")
                    }),
                    &["path", "size"],
                )),
                "restore_count": int,
                "restore_bytes": int,
                "metadata": nullable("string"),
                "table": object,
                "probe_telemetry": object
            }),
            &[
                "outcome",
                "restore",
                "restore_count",
                "restore_bytes",
                "table",
            ],
        ),
        "check_table" => obj(
            json!({
                "format": string,
                "location": string,
                "state": {"type": "string", "enum": ["intact", "unchecked", "recoverable", "rows_lost", "undecided"]},
                "version": nullable("integer"),
                "problems": arr(obj(
                    json!({"kind": string, "path": string, "detail": string}),
                    &["kind", "path", "detail"],
                )),
                "problem_count": int,
                "files": int,
                "rows": nullable("integer"),
                "deleted_rows": int,
                "lost_files": int,
                "lost_rows": nullable("integer"),
                "checks": arr(object.clone()),
                "blocked": arr(string.clone()),
                "fallback_version": nullable("integer"),
                "notes": arr(string.clone()),
                "unchecked": int,
                "elsewhere": arr(string.clone()),
                "probe_telemetry": object
            }),
            &[
                "format",
                "location",
                "state",
                "problems",
                "problem_count",
                "files",
            ],
        ),
        "scan_dataset" => obj(
            json!({
                "archive": {"type": "string", "description": "Handle for the other tools (mem:N)"},
                "written_to": nullable("string"),
                "partial": boolean,
                "probe_telemetry": obj(
                    json!({"get": int, "head": int, "list": int, "wire_bytes": int}),
                    &["get", "list", "wire_bytes"],
                ),
                "overview": overview
            }),
            &[
                "archive",
                "written_to",
                "partial",
                "probe_telemetry",
                "overview",
            ],
        ),
        "get_overview_and_findings" => overview,
        "inspect_forensics" => obj(
            json!({
                "scope": scope_summary,
                "forensics": obj(
                    json!({
                        "key_column": nullable("string"),
                        "cohorts": arr(object.clone()),
                        "commits": {"type": ["object", "null"]},
                        "timeline": arr(object.clone()),
                        "timeline_basis": string,
                        "pinned": arr(object.clone()),
                        "historical_bytes": int
                    }),
                    &["cohorts", "timeline", "pinned"],
                ),
                "matrix": obj(
                    json!({
                        "fragments": arr(object.clone()),
                        "fragment_count": int,
                        "indices": arr(object.clone()),
                        "deleted_rows": int,
                        "rows": int,
                        "tombstoned_bytes": int
                    }),
                    &["fragments", "indices"],
                ),
                "heat": {
                    "type": ["object", "null"],
                    "description": "Small files per partition per time bucket (partitions with the most small files); null with fewer than two such partitions",
                    "properties": {
                        "small_bytes": int,
                        "buckets": arr(int.clone()),
                        "bucket_ms": int,
                        "partitions": arr(object.clone()),
                        "partition_count": int,
                        "cells": arr(object.clone())
                    }
                },
                "scopes": obj(
                    json!({
                        "dirty": {"type": ["object", "null"]},
                        "partitions": arr(object.clone()),
                        "partition_count": int,
                        "writers": arr(object.clone()),
                        "recent": arr(object.clone())
                    }),
                    &["partitions", "writers", "recent"],
                )
            }),
            &["scope", "forensics", "matrix", "scopes"],
        ),
        "inspect_column_physics" => obj(
            json!({
                "column": object,
                "overlap": obj(
                    json!({
                        "intervals": int,
                        "distinct_endpoints": int,
                        "unknown_bytes": int,
                        "total_bytes": int
                    }),
                    &["intervals", "total_bytes"],
                ),
                "skyline": obj(
                    json!({"buckets": arr(json!({"type": "number"})), "empty": boolean, "degenerate": boolean}),
                    &["buckets"],
                ),
                "chunks": arr(object.clone()),
                "widest": arr(object.clone()),
                "page_index_ratio": nullable("string"),
                "bloom_ratio": nullable("string")
            }),
            &["column", "overlap", "skyline", "chunks", "widest"],
        ),
        "diff_snapshots" => {
            let side = obj(
                json!({"dataset": dataset, "health_score": int, "assessed": boolean, "totals": totals}),
                &["dataset", "health_score", "totals"],
            );
            let rules = arr(string.clone());
            let share = arr(obj(
                json!({"name": string, "files": int, "bytes": int, "share": ratio}),
                &["name", "files", "bytes", "share"],
            ));
            let cause = obj(
                json!({
                    "metric": {"type": "string", "description": "small_files, key_overlap, delete_ratio or wasted_bytes"},
                    "column": string,
                    "before": ratio,
                    "after": ratio,
                    "files": int,
                    "bytes": int,
                    "writers": share,
                    "partitions": share
                }),
                &[
                    "metric",
                    "before",
                    "after",
                    "files",
                    "bytes",
                    "writers",
                    "partitions",
                ],
            );
            let attribution = obj(
                json!({
                    "added_files": int,
                    "added_bytes": int,
                    "removed_files": int,
                    "removed_bytes": int,
                    "added_delete_files": int,
                    "added_delete_bytes": int,
                    "causes": arr(cause),
                    "sampled": boolean,
                    "note": string
                }),
                &[
                    "added_files",
                    "added_bytes",
                    "removed_files",
                    "removed_bytes",
                    "added_delete_files",
                    "added_delete_bytes",
                    "causes",
                ],
            );
            obj(
                json!({
                    "before": side,
                    "after": side,
                    "delta": obj(json!({"health_score": int, "active_data_bytes": int, "rows": int}), &["health_score"]),
                    "columns": arr(object.clone()),
                    "resolved": rules,
                    "introduced": rules,
                    "persisting": rules,
                    "warnings": warnings,
                    "attribution": attribution
                }),
                &[
                    "before",
                    "after",
                    "delta",
                    "columns",
                    "resolved",
                    "introduced",
                    "persisting",
                    "warnings",
                ],
            )
        }
        "prove_rewrite" => {
            let side = obj(
                json!({"location": string, "format": string, "scanned_at_ms": int, "files": int, "units": int, "data_bytes": int}),
                &["location", "format"],
            );
            let query = obj(
                json!({
                    "text": string,
                    "before_bytes": nullable("integer"),
                    "predicted_bytes": nullable("integer"),
                    "after_bytes": nullable("integer"),
                    "times_less": nullable("number"),
                    "verdict": {"type": "string", "enum": [
                        "delivered", "partly", "not_delivered", "unchanged", "worse", "less", "more", "unknown"
                    ]},
                    "measured": boolean,
                    "before": reads,
                    "predicted": reads,
                    "after": reads,
                    "reason": string
                }),
                &["text", "verdict"],
            );
            let names = arr(string.clone());
            obj(
                json!({
                    "before": side,
                    "after": side,
                    "queries": arr(query),
                    "integrity": obj(
                        json!({
                            "rows_before": nullable("integer"),
                            "rows_after": nullable("integer"),
                            "rows_match": nullable("boolean"),
                            "columns_missing": names,
                            "columns_added": names,
                            "columns_retyped": names,
                            "note": string
                        }),
                        &["rows_match", "columns_missing"],
                    ),
                    "prediction_ok": nullable("boolean"),
                    "passed": boolean,
                    "basis_notes": arr(obj(json!({"code": string, "text": string}), &["code", "text"]))
                }),
                &["queries", "integrity", "passed", "basis_notes"],
            )
        }
        "rank_datasets" => obj(
            json!({"datasets": arr(obj(
                json!({
                    "dataset_id": string,
                    "label": string,
                    "path": string,
                    "snapshots": int,
                    "health_score": int,
                    "assessed": boolean,
                    "partial": boolean,
                    "reclaimable_bytes": int
                }),
                &["dataset_id", "path", "health_score"],
            ))}),
            &["datasets"],
        ),
        "simulate_relayout" => {
            // Null only for an automatic plan that found nothing to do.
            let projection = {
                let mut p = obj(
                    json!({
                        "plan": object,
                        "basis": string,
                        "before": object,
                        "after": object,
                        "freed": object,
                        "columns": arr(object.clone()),
                        "rewrite_bytes": int,
                        "notes": arr(string.clone())
                    }),
                    &[
                        "plan",
                        "basis",
                        "before",
                        "after",
                        "columns",
                        "rewrite_bytes",
                    ],
                );
                p["type"] = json!(["object", "null"]);
                p
            };
            obj(
                json!({
                    "auto": obj(
                        json!({
                            "query": object,
                            "keys": arr(object.clone()),
                            "dialect": string,
                            "plan": {"type": ["object", "null"]},
                            "top": arr(obj(
                                json!({
                                    "plan": object,
                                    "summary": string,
                                    "read_before": int,
                                    "read_after": int,
                                    "rewrite_bytes": int,
                                    "payback_queries": nullable("integer")
                                }),
                                &["plan", "summary", "read_before", "read_after", "rewrite_bytes"],
                            )),
                            "evaluated": int,
                            "reason": string,
                            "assumptions": arr(string.clone())
                        }),
                        &["query", "keys", "plan", "top", "assumptions"],
                    ),
                    "projection": projection,
                    "sample": {"type": ["object", "null"], "properties": {
                        "sampled_files": int,
                        "sampled_row_groups": int,
                        "sample_rows": int,
                        "sample_wire_bytes": int
                    }},
                    "script": nullable("string"),
                    "queries": views
                }),
                &["projection", "sample", "script"],
            )
        }
        "run_evidence_sql" => obj(
            json!({
                "sql": obj(
                    json!({
                        "columns": arr(string.clone()),
                        "types": arr(string.clone()),
                        "rows": arr(json!({"type": "array"})),
                        "truncated": boolean,
                        "elapsed_ms": int
                    }),
                    &["columns", "types", "rows", "truncated"],
                ),
                "scope": string
            }),
            &["sql", "scope"],
        ),
        _ => object,
    }
}

/// S3 connection options from a tool call.
/// Requests an agent's scan may make when it names no budget.
const AGENT_MAX_REQUESTS: u64 = 200_000;
/// Bytes an agent's scan may transfer when it names no budget (4 GiB).
const AGENT_MAX_TRANSFER_BYTES: u64 = 4 << 30;
/// How many problems `check_table` lists; `problem_count` has them all.
const MAX_PROBLEMS: usize = 200;

/// An agent may write archives only: a `.corecut` path that is new or
/// already an archive (never a data file under an allowed root).
fn archive_output(p: &Path) -> Result<()> {
    let shown = p.display().to_string();
    if p.extension().and_then(|e| e.to_str()) != Some("corecut") {
        return Err(CoreError::InvalidArgument(format!(
            "{shown}: `output` must be a .corecut file"
        )));
    }
    if p.exists() && archive::peek(p).is_err() {
        return Err(CoreError::AccessDenied(format!(
            "{shown} exists and is not a Corecut archive; refusing to replace it"
        )));
    }
    Ok(())
}

/// http(s) locations an agent names must be public: not this machine, a
/// private network or a cloud metadata service. Takes the parsed URL that
/// is then read, so what is checked is what is used.
fn refuse_internal_host(u: &corecut_core::location::Url) -> Result<()> {
    if corecut_core::location::public_only() && corecut_core::location::is_internal_http(u) {
        return Err(CoreError::AccessDenied(format!(
            "{}: an agent may only read public http(s) locations",
            corecut_core::redact::scrub(u.as_str())
        )));
    }
    Ok(())
}

fn store_opts(args: &Value) -> Result<StoreOptions> {
    let text = |k: &str| {
        str_arg(args, k)
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_string)
    };
    let flag = |k: &str| args.get(k).and_then(Value::as_bool).unwrap_or(false);
    let o = StoreOptions {
        endpoint: text("endpoint")
            .map(|e| -> Result<String> {
                // An endpoint is where requests go: the same rule as for a
                // uri, and the reader gets the URL that was checked.
                let u = corecut_core::location::parse_endpoint(&e)?;
                refuse_internal_host(&u)?;
                Ok(u.to_string())
            })
            .transpose()?,
        region: text("region"),
        path_style: flag("path_style"),
        anonymous: flag("anonymous"),
        profile: text("profile"),
        vended: None,
    };
    if o.anonymous && o.profile.is_some() {
        return Err(CoreError::InvalidArgument(
            "`anonymous` and `profile` are mutually exclusive".into(),
        ));
    }
    if o.endpoint.is_some() && !o.anonymous {
        return Err(CoreError::AccessDenied(
            "custom `endpoint` over MCP requires `anonymous: true` so AWS credentials cannot be sent to untrusted hosts".into(),
        ));
    }
    Ok(o)
}

/// The snapshot of the call's `scope` argument (the whole one without).
fn scoped(s: &Snapshot, args: &Value) -> Result<(Snapshot, Scope)> {
    let sc: Scope = str_arg(args, "scope").unwrap_or("all").parse()?;
    Ok((scope::slice(s, &sc)?, sc))
}

fn str_arg<'a>(args: &'a Value, k: &str) -> Option<&'a str> {
    args.get(k).and_then(Value::as_str)
}

fn need<'a>(args: &'a Value, k: &str) -> Result<&'a str> {
    str_arg(args, k).ok_or_else(|| CoreError::InvalidArgument(format!("missing argument `{k}`")))
}

/// The queries an emitted script measures: the Lance one does, the others are
/// compared by their scans.
pub fn script_queries(dialect: Option<&str>, queries: &[Query]) -> Vec<String> {
    match dialect.and_then(|d| d.parse().ok()) {
        Some(sim::scripts::Dialect::LanceMaintenance | sim::scripts::Dialect::Training) => {
            queries.iter().map(|q| q.text(true)).collect()
        }
        _ => Vec::new(),
    }
}

/// The `queries` argument.
fn queries_arg(args: &Value) -> Result<Vec<Query>> {
    str_list(args, "queries")
        .iter()
        .map(|q| Query::parse(q))
        .collect()
}

/// A plan from the tool's arguments; the funnel follows `query`, else the
/// first of `queries`.
fn plan_arg(args: &Value, queries: &[Query]) -> Result<SimPlan> {
    Ok(SimPlan {
        order_by: str_list(args, "order_by"),
        curve: str_arg(args, "curve").unwrap_or("none").parse()?,
        codec: str_arg(args, "codec").map(str::parse).transpose()?,
        bloom: str_list(args, "bloom"),
        target_file_mb: args
            .get("target_file_mb")
            .and_then(Value::as_u64)
            .unwrap_or(512),
        rewrite: str_arg(args, "rewrite").unwrap_or("full").parse()?,
        query: match str_arg(args, "query") {
            Some(q) => q.parse()?,
            None => queries.iter().find_map(Query::shape).unwrap_or_default(),
        },
        shuffle: args.get("shuffle").and_then(Value::as_bool) == Some(true)
            || str_arg(args, "emit_sql") == Some("training"),
    })
}

/// What each query reads, its values left out: they never leave here.
fn views(
    s: &Snapshot,
    queries: &[Query],
    plan: Option<&SimPlan>,
    measured: Option<&sim::Measured>,
) -> Result<Value> {
    if queries.is_empty() {
        return Ok(json!([]));
    }
    let v = corecut_core::workload::view(s, queries, plan.map(|p| (p, measured)), false)?;
    Ok(serde_json::to_value(v).unwrap_or_default())
}

impl Server {
    fn allowed(&self, p: &Path) -> Result<PathBuf> {
        let outside = || {
            CoreError::AccessDenied(format!(
                "{} is outside the allowed roots",
                corecut_core::redact::scrub(&p.display().to_string())
            ))
        };
        let abs = std::path::absolute(p).map_err(|_| outside())?;
        // Canonicalize the deepest existing ancestor so `..` and symlinks cannot escape.
        let mut probe = abs.clone();
        let mut tail = Vec::new();
        let canon = loop {
            match probe.canonicalize() {
                Ok(c) => break c,
                // A link that leads nowhere is judged as one that leads out:
                // whether its target exists is not the agent's to learn.
                Err(_) if probe.is_symlink() => return Err(outside()),
                Err(_) => {
                    let Some(name) = probe.file_name().map(|n| n.to_os_string()) else {
                        return Err(CoreError::access_denied(&abs.display().to_string()));
                    };
                    tail.push(name);
                    if !probe.pop() {
                        return Err(CoreError::access_denied(&abs.display().to_string()));
                    }
                }
            }
        };
        let full = tail.into_iter().rev().fold(canon, |acc, n| acc.join(n));
        let ok = self
            .roots
            .iter()
            .filter_map(|r| r.canonicalize().ok())
            .any(|r| full.starts_with(&r));
        if ok
            && !full
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            Ok(full)
        } else {
            Err(outside())
        }
    }

    fn remember_archive(&self, handle: String, archive: Arc<Archive>, file: bytes::Bytes) {
        let bytes = archive_bytes(&archive);
        lock(&self.archives).insert(handle, (archive, file), bytes);
    }

    /// An archive of this session, or the allowed path `handle` names.
    fn find(
        &self,
        handle: &str,
    ) -> Result<std::result::Result<(Arc<Archive>, bytes::Bytes), PathBuf>> {
        if let Some(a) = lock(&self.archives).get(handle) {
            return Ok(Ok(a));
        }
        if handle.starts_with("mem:") {
            return Err(CoreError::InvalidArgument(format!(
                "archive `{handle}` is not in this session (evicted or never created); scan again or pass a .corecut path"
            )));
        }
        Ok(Err(self.allowed(Path::new(handle))?))
    }

    async fn archive(&self, handle: &str) -> Result<Arc<Archive>> {
        match self.find(handle)? {
            Ok((a, _)) => Ok(a),
            Err(p) => {
                let a = tokio::task::spawn_blocking(move || archive::open(&p, DEFAULT_MEM_BUDGET))
                    .await
                    .map_err(|e| CoreError::Io(e.to_string()))??;
                Ok(Arc::new(a))
            }
        }
    }

    /// The table a call names and its Iceberg metadata file, where this
    /// server may read them. Resolves Iceberg REST catalog table URLs while
    /// enforcing public-only HTTP and allowed-root confinement before and
    /// after resolution.
    async fn table_arg(&self, args: &Value, opts: &mut ScanOptions) -> Result<Location> {
        let uri = need(args, "uri")?;
        opts.metadata = str_arg(args, "metadata").map(str::to_string);
        let loc = if corecut_core::catalog::is_table_url(uri) {
            if let Location::Https(u) = Location::parse(uri)? {
                refuse_internal_host(&u)?;
            }
            // Do not send ambient CORECUT_CATALOG_TOKEN to agent-chosen hosts
            // over MCP (same policy as custom S3 endpoints).
            corecut_core::catalog::locate(uri, None, opts).await?
        } else {
            Location::parse(uri)?
        };
        match &loc {
            Location::Local(p) => {
                self.allowed(p)?;
            }
            Location::Https(u) => refuse_internal_host(u)?,
            Location::S3 { .. }
            | Location::Gcs { .. }
            | Location::Azure { .. }
            | Location::Hf { .. } => {}
        }
        if let Some(meta) = &opts.metadata {
            if meta.contains("://") {
                match Location::parse(meta) {
                    Ok(Location::Local(mp)) => {
                        self.allowed(&mp)?;
                    }
                    Ok(Location::Https(mu)) => refuse_internal_host(&mu)?,
                    _ => {}
                }
            } else if Path::new(meta).is_absolute() {
                self.allowed(Path::new(meta))?;
            } else if let Location::Local(p) = &loc {
                self.allowed(&p.join(meta))?;
            }
        }
        Ok(loc)
    }

    async fn call(&self, name: &str, args: &Value, cx: &CallCx) -> Result<Value> {
        match name {
            "check_table" => {
                let mut opts = ScanOptions {
                    max_requests: Some(AGENT_MAX_REQUESTS),
                    max_transfer_bytes: Some(AGENT_MAX_TRANSFER_BYTES),
                    store: store_opts(args)?,
                    ..ScanOptions::default()
                };
                let loc = self.table_arg(args, &mut opts).await?;
                let reader: Arc<dyn RangeReader> = match &loc {
                    Location::Local(_) => Arc::new(ConfinedLocalReader::new(&self.roots)),
                    _ => reader_for(&loc, &opts.store)?,
                };
                let pcx = cx.probe(Budget::new(opts.max_requests, opts.max_transfer_bytes));
                let rescue = RescueOptions {
                    verdict_only: true,
                    ..RescueOptions::default()
                };
                let mut r = cx
                    .tracked(
                        "check",
                        &pcx.telemetry,
                        diagnose_with(&loc, reader.as_ref(), &rescue, &opts, &pcx),
                    )
                    .await?;
                let problems = r.problems.len();
                r.problems.truncate(MAX_PROBLEMS);
                let mut v = serde_json::to_value(&r).unwrap_or_default();
                v["problem_count"] = json!(problems);
                v["probe_telemetry"] = json!(r.telemetry);
                Ok(v)
            }
            "find_deleted_files" => {
                let mut opts = ScanOptions {
                    max_requests: Some(AGENT_MAX_REQUESTS),
                    max_transfer_bytes: Some(AGENT_MAX_TRANSFER_BYTES),
                    store: store_opts(args)?,
                    ..ScanOptions::default()
                };
                let loc = self.table_arg(args, &mut opts).await?;
                let reader: Arc<dyn RangeReader> = match &loc {
                    Location::Local(_) => Arc::new(ConfinedLocalReader::new(&self.roots)),
                    _ => reader_for(&loc, &opts.store)?,
                };
                let pcx = cx.probe(Budget::new(opts.max_requests, opts.max_transfer_bytes));
                let rescue = RescueOptions::default();
                let mut u = cx
                    .tracked(
                        "undelete",
                        &pcx.telemetry,
                        undelete(&loc, reader.as_ref(), &rescue, &opts, &pcx),
                    )
                    .await?;
                let count = u.restore.len();
                u.restore.truncate(MAX_PROBLEMS);
                u.table.problems.truncate(MAX_PROBLEMS);
                let mut v = serde_json::to_value(&u).unwrap_or_default();
                v["restore_count"] = json!(count);
                v["probe_telemetry"] = json!(pcx.telemetry.snapshot());
                Ok(v)
            }
            "scan_dataset" => {
                let output = str_arg(args, "output")
                    .map(|o| self.allowed(Path::new(o)))
                    .transpose()?;
                if let Some(o) = &output {
                    archive_output(o)?;
                }
                let max_transfer_bytes = args
                    .get("max_transfer_mb")
                    .and_then(Value::as_u64)
                    .map(|m| {
                        m.checked_mul(1 << 20).ok_or_else(|| {
                            CoreError::InvalidArgument("`max_transfer_mb` is too large".into())
                        })
                    })
                    .transpose()?;
                // An agent's scan is bounded unless it asks for more.
                let mut opts = ScanOptions {
                    max_requests: Some(
                        args.get("max_requests")
                            .and_then(Value::as_u64)
                            .unwrap_or(AGENT_MAX_REQUESTS),
                    ),
                    max_transfer_bytes: Some(
                        max_transfer_bytes.unwrap_or(AGENT_MAX_TRANSFER_BYTES),
                    ),
                    store: store_opts(args)?,
                    skip_orphans: args.get("skip_orphans").and_then(Value::as_bool) == Some(true),
                    keys: str_list(args, "keys"),
                    as_parquet: args.get("as_parquet").and_then(Value::as_bool) == Some(true),
                    full_footers: args.get("full_footers").and_then(Value::as_bool) == Some(true),
                    ..ScanOptions::default()
                };
                let loc = self.table_arg(args, &mut opts).await?;
                let reader: Arc<dyn RangeReader> = match &loc {
                    Location::Local(_) => Arc::new(ConfinedLocalReader::new(&self.roots)),
                    _ => reader_for(&loc, &opts.store)?,
                };
                let pcx = cx.probe(Budget::new(opts.max_requests, opts.max_transfer_bytes));
                let out = cx
                    .tracked("scan", &pcx.telemetry, scan_with(&loc, reader, &opts, &pcx))
                    .await?;
                let redactor = if args.get("redact").and_then(Value::as_bool) == Some(true) {
                    Some(Redactor::new(&Redactor::random_salt()?))
                } else {
                    None
                };
                let cfg = RuleConfig {
                    keys: str_list(args, "keys"),
                    ..RuleConfig::default()
                };
                // Assessing and encoding is CPU work: off the async workers.
                let dataset = out.dataset;
                let out_path = output.clone();
                let (a, file) = tokio::task::spawn_blocking(move || -> Result<_> {
                    let snap = report::snapshot(dataset, &cfg, redactor.as_ref());
                    let bytes =
                        archive::write(&snap, redactor.as_ref().map(Redactor::fingerprint))?;
                    if let Some(p) = &out_path {
                        archive::write_file(p, &bytes)?;
                    }
                    let file = bytes::Bytes::from(bytes);
                    Ok((archive::read(file.clone())?, file))
                })
                .await
                .map_err(|e| CoreError::Io(e.to_string()))??;
                let a = Arc::new(a);
                let handle = format!("mem:{}", self.next.fetch_add(1, Ordering::SeqCst) + 1);
                self.remember_archive(handle.clone(), Arc::clone(&a), file);
                Ok(json!({
                    "archive": handle,
                    "written_to": output.map(|p| p.display().to_string()),
                    "partial": out.partial,
                    "probe_telemetry": out.telemetry,
                    "overview": report::overview(&a.snapshot, None),
                }))
            }
            "get_overview_and_findings" => {
                let a = self.archive(need(args, "archive")?).await?;
                let (s, sc) = scoped(&a.snapshot, args)?;
                let mut v = serde_json::to_value(report::overview(&s, None)).unwrap_or_default();
                if sc != Scope::All {
                    v["scope"] =
                        serde_json::to_value(scope::summary(&a.snapshot, &sc)?).unwrap_or_default();
                }
                let queries = queries_arg(args)?;
                if !queries.is_empty() {
                    v["queries"] = views(&s, &queries, None, None)?;
                }
                Ok(v)
            }
            "inspect_forensics" => {
                let a = self.archive(need(args, "archive")?).await?;
                let (s, sc) = scoped(&a.snapshot, args)?;
                Ok(json!({
                    "scope": scope::summary(&a.snapshot, &sc)?,
                    "forensics": corecut_core::forensics::forensics(&s),
                    "matrix": corecut_core::forensics::fragment_matrix(&s),
                    "heat": corecut_core::forensics::partition_heat(&s),
                    "scopes": scope::choices(&a.snapshot),
                }))
            }
            "inspect_column_physics" => {
                let a = self.archive(need(args, "archive")?).await?;
                let buckets = args
                    .get("skyline_buckets")
                    .and_then(Value::as_u64)
                    .unwrap_or(256)
                    .clamp(16, 4096) as usize;
                let (s, _) = scoped(&a.snapshot, args)?;
                let p = report::column_physics(&s, need(args, "column")?, buckets, false)?;
                Ok(serde_json::to_value(p).unwrap_or_default())
            }
            "rank_datasets" => {
                let dir = self.allowed(Path::new(need(args, "dir")?))?;
                let sort: archive::RankSort = str_arg(args, "sort").unwrap_or("waste").parse()?;
                let mut rows = archive::rank_dir_where(&dir, sort, &|p| {
                    // A link in the folder may lead out of the roots.
                    self.allowed(p).is_ok()
                })?;
                if let Some(n) = args.get("top").and_then(Value::as_u64) {
                    rows.truncate(n as usize);
                }
                Ok(json!({ "datasets": rows }))
            }
            "diff_snapshots" => {
                let b = self.archive(need(args, "before")?).await?;
                let a = self.archive(need(args, "after")?).await?;
                Ok(serde_json::to_value(report::diff(&b, &a)).unwrap_or_default())
            }
            "simulate_relayout" => {
                let a = self.archive(need(args, "archive")?).await?;
                let (snap, sc) = scoped(&a.snapshot, args)?;
                let queries = queries_arg(args)?;
                let plan = plan_arg(args, &queries)?;
                let script_opts = sim::scripts::ScriptOptions {
                    table: str_arg(args, "table").map(str::to_string),
                    partitions: match &sc {
                        Scope::Partition(p) => vec![p.clone()],
                        _ => Vec::new(),
                    },
                    queries: script_queries(str_arg(args, "emit_sql"), &queries),
                    ..Default::default()
                };
                if args.get("auto").and_then(Value::as_bool) == Some(true) {
                    if let Some(k) = [
                        "order_by",
                        "curve",
                        "codec",
                        "bloom",
                        "rewrite",
                        "shuffle",
                        "sample_mb",
                    ]
                    .into_iter()
                    .find(|k| args.get(*k).is_some_and(|v| !v.is_null()))
                    {
                        return Err(CoreError::InvalidArgument(format!(
                            "`{k}` is chosen by `auto`: leave it out"
                        )));
                    }
                    let dialect = str_arg(args, "emit_sql").map(str::parse).transpose()?;
                    let a = sim::auto_plan(&snap, &plan, dialect, &script_opts)?;
                    let mut data = crate::commands::auto_data(&a);
                    data["queries"] = views(&snap, &queries, a.plan.as_ref(), None)?;
                    return Ok(data);
                }
                let (projection, sample) = match args.get("sample_mb").and_then(Value::as_u64) {
                    None => (sim::project(&snap, &plan, None)?, None),
                    Some(mb) => {
                        if mb == 0 || mb > MAX_SAMPLE_MB {
                            return Err(CoreError::InvalidArgument(format!(
                                "`sample_mb` must be between 1 and {MAX_SAMPLE_MB}"
                            )));
                        }
                        let loc = Location::parse(&a.snapshot.dataset.meta.location)?;
                        let reader: Arc<dyn RangeReader> = match &loc {
                            Location::Local(p) => {
                                self.allowed(p)?;
                                Arc::new(ConfinedLocalReader::new(&self.roots))
                            }
                            _ => {
                                if let Location::Https(u) = &loc {
                                    refuse_internal_host(u)?;
                                }
                                reader_for(&loc, &store_opts(args)?)?
                            }
                        };
                        let budget = Budget::new(
                            Some(2048),
                            Some(mb.saturating_add(64).saturating_mul(1 << 20)),
                        );
                        let pcx = cx.probe(budget);
                        let opts = sim::sample::SampleOptions {
                            sample_mb: mb,
                            source: None,
                        };
                        let (p, r) = cx
                            .tracked(
                                "sample",
                                &pcx.telemetry,
                                sim::sample::run(&snap, &plan, &opts, reader.as_ref(), &pcx),
                            )
                            .await?;
                        (p, Some(r))
                    }
                };
                let script = str_arg(args, "emit_sql")
                    .map(|d| -> Result<String> {
                        sim::scripts::emit(d.parse()?, &snap, &plan, &projection, &script_opts)
                    })
                    .transpose()?;
                let queries = views(
                    &snap,
                    &queries,
                    Some(&plan),
                    sample.as_ref().map(|r| &r.measured),
                )?;
                Ok(
                    json!({ "projection": projection, "sample": sample, "script": script, "queries": queries }),
                )
            }
            "prove_rewrite" => {
                let b = self.archive(need(args, "before")?).await?;
                let a = self.archive(need(args, "after")?).await?;
                let queries = queries_arg(args)?;
                let planned = [
                    "order_by",
                    "curve",
                    "codec",
                    "bloom",
                    "target_file_mb",
                    "rewrite",
                    "shuffle",
                ]
                .iter()
                .any(|k| args.get(*k).is_some_and(|v| !v.is_null()));
                let plan = planned.then(|| plan_arg(args, &queries)).transpose()?;
                let p = corecut_core::prove::prove(
                    &b.snapshot,
                    &a.snapshot,
                    &queries,
                    plan.as_ref(),
                    None,
                    false,
                )?;
                Ok(serde_json::to_value(p).unwrap_or_default())
            }
            "run_evidence_sql" => {
                let found = self.find(need(args, "archive")?)?;
                let sc: Scope = str_arg(args, "scope").unwrap_or("all").parse()?;
                let text = |k: &str| str_arg(args, k).map(str::to_string);
                let mut req = crate::sql_worker::Request {
                    path: None,
                    scope: str_arg(args, "scope").unwrap_or("all").to_string(),
                    evidence_id: text("evidence_id"),
                    sql: text("sql"),
                };
                let (file, size) = match found {
                    Ok((a, file)) => (Some(file), a.size),
                    Err(p) => {
                        let size = std::fs::metadata(&p).map_or(0, |m| m.len());
                        req.path = Some(p);
                        (None, size)
                    }
                };
                let _turn = self.sql.acquire().await.map_err(|_| CoreError::Cancelled)?;
                let r = crate::sql_worker::query(&req, file, size).await?;
                Ok(json!({ "sql": r, "scope": sc.to_string() }))
            }
            other => Err(CoreError::InvalidArgument(format!(
                "unknown tool `{other}`"
            ))),
        }
    }
}

/// Which revision a request is served by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Era {
    /// The `initialize` session (or a client that never said).
    Legacy,
    /// 2026-07-28: stateless, per-request `_meta`.
    Modern,
}

fn ok(id: &Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn err(id: &Value, code: i64, message: impl Into<String>, data: Option<Value>) -> Value {
    let mut e = json!({"code": code, "message": message.into()});
    if let Some(d) = data {
        e["data"] = d;
    }
    json!({"jsonrpc": "2.0", "id": id, "error": e})
}

/// The era of a request other than `initialize`, from its `_meta`; an error
/// response when that `_meta` names a revision this server does not serve
/// or misses what 2026-07-28 requires.
fn era_of(method: &str, params: &Value) -> std::result::Result<Era, (i64, String, Option<Value>)> {
    let meta = params.get("_meta");
    let version = meta.and_then(|m| m.get(META_PROTOCOL_VERSION));
    let discover = method == "server/discover";
    let Some(version) = version else {
        if discover {
            return Err((
                INVALID_PARAMS,
                format!(
                    "request _meta is missing or has malformed required fields: {META_PROTOCOL_VERSION}"
                ),
                None,
            ));
        }
        return Ok(Era::Legacy);
    };
    let Some(v) = version.as_str() else {
        return Err((
            INVALID_PARAMS,
            format!(
                "request _meta is missing or has malformed required fields: {META_PROTOCOL_VERSION}"
            ),
            None,
        ));
    };
    if !PROTOCOL_VERSIONS.contains(&v) {
        return Err((
            UNSUPPORTED_PROTOCOL_VERSION,
            "Unsupported protocol version".into(),
            Some(json!({"supported": PROTOCOL_VERSIONS, "requested": v})),
        ));
    }
    // ISO dates order lexically.
    if v < MODERN && !discover {
        return Ok(Era::Legacy);
    }
    if !meta
        .and_then(|m| m.get(META_CLIENT_CAPABILITIES))
        .is_some_and(Value::is_object)
    {
        return Err((
            INVALID_PARAMS,
            format!(
                "request _meta is missing or has malformed required fields: {META_CLIENT_CAPABILITIES}"
            ),
            None,
        ));
    }
    Ok(Era::Modern)
}

/// A result in the shape of its era: 2026-07-28 wants `resultType` on every
/// result and the server's identity in `_meta`.
fn shaped(era: Era, mut result: Value) -> Value {
    if era == Era::Modern
        && let Some(o) = result.as_object_mut()
    {
        o.insert("resultType".into(), json!("complete"));
        let meta = o.entry("_meta").or_insert_with(|| json!({}));
        if let Some(m) = meta.as_object_mut() {
            m.insert(META_SERVER_INFO.into(), server_info());
        }
    }
    result
}

/// The `initialize` result. 2026-07-28 has no handshake, so a client asking
/// for it (or anything unknown) gets the newest revision that has one.
fn initialize(params: &Value) -> Value {
    let asked = params
        .get("protocolVersion")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let newest_legacy = PROTOCOL_VERSIONS
        .iter()
        .copied()
        .find(|v| *v < MODERN)
        .unwrap_or("2025-11-25");
    let version = if asked < MODERN && PROTOCOL_VERSIONS.contains(&asked) {
        asked
    } else {
        newest_legacy
    };
    json!({
        "protocolVersion": version,
        "capabilities": {"tools": {"listChanged": false}},
        "serverInfo": server_info(),
        "instructions": INSTRUCTIONS
    })
}

fn discover() -> Value {
    json!({
        "supportedVersions": PROTOCOL_VERSIONS,
        "capabilities": {"tools": {}},
        "instructions": INSTRUCTIONS,
        "ttlMs": LIST_TTL_MS,
        "cacheScope": "public"
    })
}

fn tool_result(r: Result<Value>) -> Value {
    match r {
        Ok(v) => json!({
            "content": [{"type": "text", "text": serde_json::to_string(&v).unwrap_or_default()}],
            "structuredContent": v,
            "isError": false
        }),
        Err(e) => json!({
            "content": [{"type": "text", "text": format!("{} ({})", e, e.code())}],
            "structuredContent": {"error": e.to_info()},
            "isError": true
        }),
    }
}

/// Requests in flight by their id (as JSON text, so `1` and `"1"` differ).
type Inflight = Arc<Mutex<HashMap<String, CancellationToken>>>;

/// Routes each message: answers the quick methods at once, starts a task
/// per tool call.
struct Dispatcher {
    server: Arc<Server>,
    out: Out,
    inflight: Inflight,
    tasks: tokio::task::JoinSet<()>,
}

impl Dispatcher {
    fn send(&self, v: Value) {
        let _ = self.out.send(v);
    }

    fn dispatch(&mut self, msg: Value) {
        let method = msg
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let params = msg.get("params").cloned().unwrap_or(Value::Null);
        let Some(id) = msg.get("id").cloned() else {
            // A notification: no response, whatever it is.
            if method == "notifications/cancelled"
                && let Some(rid) = params.get("requestId")
                && let Some(t) = lock(&self.inflight).get(&rid.to_string())
            {
                t.cancel();
            }
            return;
        };
        if method == "initialize" {
            // Answered before the next line is read: a session's later
            // requests always find it done.
            self.send(ok(&id, initialize(&params)));
            return;
        }
        let era = match era_of(&method, &params) {
            Ok(e) => e,
            Err((code, message, data)) => return self.send(err(&id, code, message, data)),
        };
        match method.as_str() {
            "ping" if era == Era::Legacy => self.send(ok(&id, json!({}))),
            "server/discover" => self.send(ok(&id, shaped(era, discover()))),
            "tools/list" => {
                let mut r = json!({ "tools": tools() });
                if era == Era::Modern {
                    r["ttlMs"] = json!(LIST_TTL_MS);
                    r["cacheScope"] = json!("public");
                }
                self.send(ok(&id, shaped(era, r)));
            }
            "tools/call" => self.spawn_call(id, era, params),
            _ => self.send(err(
                &id,
                METHOD_NOT_FOUND,
                format!("method not found: {method}"),
                None,
            )),
        }
    }

    fn spawn_call(&mut self, id: Value, era: Era, params: Value) {
        let key = id.to_string();
        let cancel = self.server.cancel.child_token();
        {
            let mut inflight = lock(&self.inflight);
            if inflight.contains_key(&key) {
                drop(inflight);
                return self.send(err(
                    &id,
                    INVALID_REQUEST,
                    format!("request id {key} is already in progress"),
                    None,
                ));
            }
            inflight.insert(key.clone(), cancel.clone());
        }
        let progress = params
            .get("_meta")
            .and_then(|m| m.get("progressToken"))
            .filter(|t| t.is_string() || t.is_i64() || t.is_u64())
            .map(|t| Progress {
                token: t.clone(),
                out: self.out.clone(),
                last: Mutex::new(None),
            });
        let cx = CallCx {
            cancel: cancel.clone(),
            progress,
        };
        let server = Arc::clone(&self.server);
        let out = self.out.clone();
        let inflight = Arc::clone(&self.inflight);
        self.tasks.spawn(async move {
            let name = params
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let args = params.get("arguments").cloned().unwrap_or(json!({}));
            let r = tokio::select! {
                r = server.call(name, &args, &cx) => Some(r),
                _ = cancel.cancelled() => None,
            };
            lock(&inflight).remove(&key);
            // A cancelled request gets no response (and none after shutdown).
            if let Some(r) = r
                && !cancel.is_cancelled()
            {
                let _ = out.send(ok(&id, shaped(era, tool_result(r))));
            }
        });
        // Reap finished calls so the set does not grow with the session.
        while self.tasks.try_join_next().is_some() {}
    }
}

async fn read_bounded_line<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> std::io::Result<Option<std::result::Result<String, usize>>> {
    let mut buf = Vec::new();
    let mut limited = reader.take((max_bytes + 1) as u64);
    let n = limited.read_until(b'\n', &mut buf).await?;
    if n == 0 {
        return Ok(None);
    }
    if buf.len() > max_bytes && buf.last() != Some(&b'\n') {
        // Drain the rest of the oversized line so the stream stays framed.
        let mut discard = Vec::new();
        loop {
            discard.clear();
            let got = reader.read_until(b'\n', &mut discard).await?;
            if got == 0 || discard.ends_with(b"\n") {
                break;
            }
        }
        return Ok(Some(Err(max_bytes)));
    }
    Ok(Some(Ok(String::from_utf8_lossy(&buf).into_owned())))
}

/// Serve until stdin closes or the token is cancelled.
pub async fn serve(
    roots: Vec<PathBuf>,
    allow_internal_hosts: bool,
    cancel: CancellationToken,
) -> Result<()> {
    // An agent is not trusted with this machine's network: every connection
    // resolves names itself and refuses addresses inside, unless whoever
    // started the server allowed them (a local MinIO, say).
    if !allow_internal_hosts {
        corecut_core::location::set_public_only();
    }
    for r in &roots {
        if !r.is_dir() {
            return Err(CoreError::InvalidArgument(format!(
                "--allow-root {} is not a directory",
                r.display()
            )));
        }
    }
    let server = Arc::new(Server {
        roots,
        archives: Mutex::new(ByteLru::new(ARCHIVE_CACHE_BYTES)),
        sql: tokio::sync::Semaphore::new(SQL_AT_ONCE),
        next: AtomicU64::new(0),
        cancel: cancel.clone(),
    });
    let (tx, mut rx) = mpsc::unbounded_channel::<Value>();
    // The writer: the only owner of stdout, one JSON value per line. A
    // failed write ends the session.
    let broken = CancellationToken::new();
    let writer = {
        let broken = broken.clone();
        tokio::spawn(async move {
            let mut out = tokio::io::stdout();
            while let Some(v) = rx.recv().await {
                let mut s = serde_json::to_string(&v).unwrap_or_default();
                s.push('\n');
                let r = async {
                    out.write_all(s.as_bytes()).await?;
                    out.flush().await
                }
                .await;
                if let Err(e) = r {
                    broken.cancel();
                    return Err(CoreError::Io(e.to_string()));
                }
            }
            Ok(())
        })
    };
    let mut d = Dispatcher {
        server,
        out: tx,
        inflight: Arc::default(),
        tasks: tokio::task::JoinSet::new(),
    };
    let mut reader = BufReader::new(tokio::io::stdin());
    loop {
        let next = tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            _ = broken.cancelled() => break,
            l = read_bounded_line(&mut reader, MAX_LINE_BYTES) => l.map_err(|e| CoreError::Io(e.to_string()))?,
        };
        let Some(next) = next else { break };
        match next {
            Err(limit) => d.send(err(
                &Value::Null,
                INVALID_REQUEST,
                format!("request exceeds {limit} byte limit"),
                None,
            )),
            Ok(line) => {
                if line.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<Value>(&line) {
                    Ok(msg) => d.dispatch(msg),
                    Err(e) => d.send(err(
                        &Value::Null,
                        PARSE_ERROR,
                        format!("parse error: {e}"),
                        None,
                    )),
                }
            }
        }
    }
    // stdin closed: finish the calls in flight, then the queued lines.
    let Dispatcher { out, mut tasks, .. } = d;
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            n = tasks.join_next() => if n.is_none() { break },
        }
    }
    drop(out);
    writer.await.map_err(|e| CoreError::Io(e.to_string()))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_drops_least_recently_used_by_bytes() {
        let mut c = ByteLru::new(100);
        c.insert("a".into(), 1, 40);
        c.insert("b".into(), 2, 40);
        // `a` used again: `b` is now the oldest.
        assert_eq!(c.get("a"), Some(1));
        c.insert("c".into(), 3, 40);
        assert_eq!(c.get("b"), None);
        assert_eq!(c.get("a"), Some(1));
        assert_eq!(c.get("c"), Some(3));
        assert_eq!(c.used, 80);
        // Many small entries fit where a count cap of 64 would not.
        let mut c = ByteLru::new(1000);
        for i in 0..200 {
            c.insert(format!("m{i}"), i, 1);
        }
        assert_eq!(c.map.len(), 200);
        // One entry larger than the budget still stays: it is the newest.
        c.insert("big".into(), 0, 5000);
        assert_eq!(c.map.len(), 1);
        assert_eq!(c.get("big"), Some(0));
    }

    #[test]
    fn initialize_never_names_the_handshake_free_revision() {
        let v =
            |asked: &str| initialize(&json!({"protocolVersion": asked}))["protocolVersion"].clone();
        assert_eq!(v("2025-06-18"), "2025-06-18");
        assert_eq!(v(MODERN), "2025-11-25");
        assert_eq!(v("1999-01-01"), "2025-11-25");
        assert_eq!(PROTOCOL_VERSIONS[0], MODERN);
    }

    #[test]
    fn era_follows_request_meta() {
        let caps = json!({META_PROTOCOL_VERSION: MODERN, META_CLIENT_CAPABILITIES: {}});
        assert_eq!(era_of("tools/list", &json!({})), Ok(Era::Legacy));
        assert_eq!(
            era_of("tools/list", &json!({"_meta": caps})),
            Ok(Era::Modern)
        );
        assert_eq!(
            era_of(
                "tools/list",
                &json!({"_meta": {META_PROTOCOL_VERSION: "2025-06-18"}})
            ),
            Ok(Era::Legacy)
        );
        let e = era_of(
            "tools/list",
            &json!({"_meta": {META_PROTOCOL_VERSION: MODERN}}),
        )
        .unwrap_err();
        assert_eq!(e.0, INVALID_PARAMS);
        let e = era_of(
            "tools/list",
            &json!({"_meta": {META_PROTOCOL_VERSION: "2030-01-01"}}),
        )
        .unwrap_err();
        assert_eq!(e.0, UNSUPPORTED_PROTOCOL_VERSION);
        assert_eq!(e.2.unwrap()["requested"], "2030-01-01");
        assert_eq!(
            era_of("server/discover", &json!({})).unwrap_err().0,
            INVALID_PARAMS
        );
    }

    #[test]
    fn every_tool_has_metadata() {
        for t in tools().as_array().unwrap() {
            let name = t["name"].as_str().unwrap();
            assert!(!t["title"].as_str().unwrap().is_empty(), "{name}");
            assert_eq!(t["annotations"]["destructiveHint"], false, "{name}");
            assert_eq!(t["outputSchema"]["type"], "object", "{name}");
        }
    }
}
