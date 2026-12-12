//! Model Context Protocol server over stdio (newline-delimited JSON-RPC 2.0).
//!
//! Sandboxing:
//! - local scans and archive files must lie under an `--allow-root`;
//!   without any, only remote locations and in-session archives are usable;
//! - SQL runs in an [`Exposure::Agent`] session: no raw statistic values and
//!   no partition values; every other view drops display values too.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use corecut_core::archive::{self, Archive, DEFAULT_MEM_BUDGET, Snapshot};
use corecut_core::error::{CoreError, Result};
use corecut_core::probe::local::ConfinedLocalReader;
use corecut_core::probe::{Budget, RangeReader, StoreOptions, reader_for};
use corecut_core::report;
use corecut_core::rules::RuleConfig;
use corecut_core::scan::{ScanOptions, scan, scan_with};
use corecut_core::scope::{self, Scope};
use corecut_core::sim::{self, SimPlan};
use corecut_core::sql::{Exposure, SandboxOptions, SandboxSession};
use corecut_core::{Location, redact::Redactor};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio_util::sync::CancellationToken;

pub const PROTOCOL_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];
const MAX_ARCHIVES: usize = 64;
const MAX_SAMPLE_MB: u64 = 512;
const MAX_LINE_BYTES: usize = 4 << 20;

struct Server {
    roots: Vec<PathBuf>,
    archives: BTreeMap<String, Arc<Archive>>,
    archive_order: VecDeque<String>,
    next: u64,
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
    json!([
        {
            "name": "scan_dataset",
            "description": "Probe a Parquet/Iceberg/Lance dataset (footers and metadata only, read-only) and return an archive handle with the overview and findings.",
            "inputSchema": {"type": "object", "properties": with_s3(json!({
                "uri": {"type": "string", "description": "s3://, https:// or a local path under an allowed root"},
                "output": {"type": "string", "description": "Optional .corecut path under an allowed root"},
                "metadata": {"type": "string", "description": "Explicit Iceberg metadata file"},
                "max_requests": {"type": "integer", "minimum": 1},
                "max_transfer_mb": {"type": "integer", "minimum": 1},
                "skip_orphans": {"type": "boolean", "description": "Skip orphan analysis; Iceberg and Lance tables are listed by their metadata directories only (much faster on large tables)"},
                "keys": {"type": "array", "items": {"type": "string"}, "description": "Columns queries filter on: order is judged on these only (default: the table's sort order, else the column it is visibly written by)"},
                "redact": {"type": "boolean"}
            })), "required": ["uri"]}
        },
        {
            "name": "get_overview_and_findings",
            "description": "Health score, totals, findings with evidence SQL ids, and per-column physics summary of an archive.",
            "inputSchema": {"type": "object", "properties": {"archive": archive, "scope": scope}, "required": ["archive"]}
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
            "description": "Compare two archives; every delta is after minus before.",
            "inputSchema": {"type": "object", "properties": {"before": archive, "after": archive}, "required": ["before", "after"]}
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
            "description": "Project the effect of a rewrite (sort/curve, codec, Bloom filters, file size, cleanup). Stage 1 reads nothing; pass sample_mb to calibrate on sampled row groups (Parquet/Iceberg). Optionally emit a maintenance script.",
            "inputSchema": {"type": "object", "properties": with_s3(json!({
                "archive": archive,
                "order_by": {"type": "array", "items": {"type": "string"}},
                "curve": {"type": "string", "enum": ["none", "zorder", "z-order", "z_order", "hilbert"]},
                "codec": {"type": "string", "description": "e.g. zstd:3"},
                "bloom": {"type": "array", "items": {"type": "string"}},
                "target_file_mb": {"type": "integer", "minimum": 1},
                "scope": scope,
                "rewrite": {"type": "string", "enum": ["full", "dirty"], "description": "dirty: rewrite only the partitions (files) a finding points at, best return first"},
                "query": {"type": "string", "description": "Query shape for the pruning funnel: point, range:<percent>, optionally +partition"},
                "sample_mb": {"type": "integer", "minimum": 1, "maximum": MAX_SAMPLE_MB},
                "emit_sql": {"type": "string", "enum": ["duckdb", "spark", "iceberg", "trino", "lance-maintenance"]},
                "table": {"type": "string", "description": "catalog.namespace.table for iceberg/trino scripts"}
            })), "required": ["archive"]}
        },
        {
            "name": "run_evidence_sql",
            "description": "Run a stored evidence query (evidence_id) or one read-only SELECT over the archive tables (dataset_meta, snapshots, fields, fragments, files, chunks, table_indices), restricted to a scope when given. Statistic values are not available.",
            "inputSchema": {"type": "object", "properties": {
                "archive": archive,
                "evidence_id": {"type": "string"},
                "sql": {"type": "string"},
                "scope": scope
            }, "required": ["archive"]}
        }
    ])
}

/// S3 connection options from a tool call.
/// Requests an agent's scan may make when it names no budget.
const AGENT_MAX_REQUESTS: u64 = 200_000;
/// Bytes an agent's scan may transfer when it names no budget (4 GiB).
const AGENT_MAX_TRANSFER_BYTES: u64 = 4 << 30;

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
/// private network or a cloud metadata service.
fn refuse_internal_host(uri: &str) -> Result<()> {
    if corecut_core::location::public_only() && corecut_core::location::is_internal_http(uri) {
        return Err(CoreError::AccessDenied(format!(
            "{}: an agent may only read public http(s) locations",
            corecut_core::redact::scrub(uri)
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
        endpoint: text("endpoint"),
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
    if let Some(e) = &o.endpoint {
        // An endpoint is where requests go: the same rule as for a uri.
        let e = if e.contains("://") {
            e.clone()
        } else {
            format!("https://{e}")
        };
        refuse_internal_host(&e)?;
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

impl Server {
    fn allowed(&self, p: &Path) -> Result<PathBuf> {
        let abs = std::path::absolute(p).map_err(|e| CoreError::io(&p.display().to_string(), e))?;
        // Canonicalize the deepest existing ancestor so `..` and symlinks cannot escape.
        let mut probe = abs.clone();
        let mut tail = Vec::new();
        let canon = loop {
            match probe.canonicalize() {
                Ok(c) => break c,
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
            Err(CoreError::AccessDenied(format!(
                "{} is outside the allowed roots",
                corecut_core::redact::scrub(&p.display().to_string())
            )))
        }
    }

    fn remember_archive(&mut self, handle: String, archive: Arc<Archive>) {
        while self.archive_order.len() >= MAX_ARCHIVES {
            if let Some(old) = self.archive_order.pop_front() {
                self.archives.remove(&old);
            }
        }
        self.archive_order.push_back(handle.clone());
        self.archives.insert(handle, archive);
    }

    fn archive(&self, handle: &str) -> Result<Arc<Archive>> {
        if let Some(a) = self.archives.get(handle) {
            return Ok(Arc::clone(a));
        }
        let p = self.allowed(Path::new(handle))?;
        Ok(Arc::new(archive::open(&p, DEFAULT_MEM_BUDGET)?))
    }

    async fn call(&mut self, name: &str, args: &Value) -> Result<Value> {
        match name {
            "scan_dataset" => {
                let uri = need(args, "uri")?;
                let loc = Location::parse(uri)?;
                if let Location::Local(p) = &loc {
                    self.allowed(p)?;
                }
                refuse_internal_host(uri)?;
                let metadata = str_arg(args, "metadata").map(str::to_string);
                if let Some(meta) = &metadata {
                    if meta.contains("://") {
                        if let Ok(Location::Local(mp)) = Location::parse(meta) {
                            self.allowed(&mp)?;
                        }
                    } else if Path::new(meta).is_absolute() {
                        self.allowed(Path::new(meta))?;
                    } else if let Location::Local(p) = &loc {
                        self.allowed(&p.join(meta))?;
                    }
                }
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
                        m.checked_shl(20).ok_or_else(|| {
                            CoreError::InvalidArgument("`max_transfer_mb` is too large".into())
                        })
                    })
                    .transpose()?;
                // An agent's scan is bounded unless it asks for more.
                let opts = ScanOptions {
                    max_requests: Some(
                        args.get("max_requests")
                            .and_then(Value::as_u64)
                            .unwrap_or(AGENT_MAX_REQUESTS),
                    ),
                    max_transfer_bytes: Some(
                        max_transfer_bytes.unwrap_or(AGENT_MAX_TRANSFER_BYTES),
                    ),
                    metadata,
                    store: store_opts(args)?,
                    skip_orphans: args.get("skip_orphans").and_then(Value::as_bool) == Some(true),
                    keys: str_list(args, "keys"),
                    ..ScanOptions::default()
                };
                let out = match &loc {
                    Location::Local(_) => {
                        let reader: Arc<dyn RangeReader> =
                            Arc::new(ConfinedLocalReader::new(&self.roots));
                        let cx = corecut_core::probe::ProbeCx::new(
                            Budget::new(opts.max_requests, opts.max_transfer_bytes),
                            self.cancel.child_token(),
                        );
                        scan_with(&loc, reader, &opts, &cx).await?
                    }
                    _ => scan(&loc, &opts, self.cancel.child_token()).await?,
                };
                let redactor = if args.get("redact").and_then(Value::as_bool) == Some(true) {
                    Some(Redactor::new(&Redactor::random_salt()?))
                } else {
                    None
                };
                let cfg = RuleConfig {
                    keys: str_list(args, "keys"),
                    ..RuleConfig::default()
                };
                let snap = report::snapshot(out.dataset, &cfg, redactor.as_ref());
                let bytes = archive::write(&snap, redactor.as_ref().map(Redactor::fingerprint))?;
                if let Some(p) = &output {
                    archive::write_file(p, &bytes)?;
                }
                let a = Arc::new(archive::read(bytes::Bytes::from(bytes))?);
                self.next += 1;
                let handle = format!("mem:{}", self.next);
                self.remember_archive(handle.clone(), Arc::clone(&a));
                Ok(json!({
                    "archive": handle,
                    "written_to": output.map(|p| p.display().to_string()),
                    "partial": out.partial,
                    "probe_telemetry": out.telemetry,
                    "overview": report::overview(&a.snapshot, None),
                }))
            }
            "get_overview_and_findings" => {
                let a = self.archive(need(args, "archive")?)?;
                let (s, sc) = scoped(&a.snapshot, args)?;
                let mut v = serde_json::to_value(report::overview(&s, None)).unwrap_or_default();
                if sc != Scope::All {
                    v["scope"] =
                        serde_json::to_value(scope::summary(&a.snapshot, &sc)?).unwrap_or_default();
                }
                Ok(v)
            }
            "inspect_forensics" => {
                let a = self.archive(need(args, "archive")?)?;
                let (s, sc) = scoped(&a.snapshot, args)?;
                Ok(json!({
                    "scope": scope::summary(&a.snapshot, &sc)?,
                    "forensics": corecut_core::forensics::forensics(&s),
                    "matrix": corecut_core::forensics::fragment_matrix(&s),
                    "scopes": scope::choices(&a.snapshot),
                }))
            }
            "inspect_column_physics" => {
                let a = self.archive(need(args, "archive")?)?;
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
                let mut rows = archive::rank_dir(&dir, sort)?;
                if let Some(n) = args.get("top").and_then(Value::as_u64) {
                    rows.truncate(n as usize);
                }
                Ok(json!({ "datasets": rows }))
            }
            "diff_snapshots" => {
                let b = self.archive(need(args, "before")?)?;
                let a = self.archive(need(args, "after")?)?;
                Ok(serde_json::to_value(report::diff(&b, &a)).unwrap_or_default())
            }
            "simulate_relayout" => {
                let a = self.archive(need(args, "archive")?)?;
                let (snap, sc) = scoped(&a.snapshot, args)?;
                let strings = |k: &str| -> Vec<String> {
                    args.get(k)
                        .and_then(Value::as_array)
                        .map(|v| {
                            v.iter()
                                .filter_map(|x| x.as_str().map(str::to_string))
                                .collect()
                        })
                        .unwrap_or_default()
                };
                let plan = SimPlan {
                    order_by: strings("order_by"),
                    curve: str_arg(args, "curve").unwrap_or("none").parse()?,
                    codec: str_arg(args, "codec").map(str::parse).transpose()?,
                    bloom: strings("bloom"),
                    target_file_mb: args
                        .get("target_file_mb")
                        .and_then(Value::as_u64)
                        .unwrap_or(512),
                    rewrite: str_arg(args, "rewrite").unwrap_or("full").parse()?,
                    query: str_arg(args, "query").unwrap_or("point").parse()?,
                };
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
                                refuse_internal_host(&a.snapshot.dataset.meta.location)?;
                                reader_for(&loc, &store_opts(args)?)?
                            }
                        };
                        let budget = Budget::new(
                            Some(2048),
                            Some(mb.saturating_add(64).saturating_mul(1 << 20)),
                        );
                        let cx =
                            corecut_core::probe::ProbeCx::new(budget, self.cancel.child_token());
                        let (p, r) = sim::sample::run(
                            &snap,
                            &plan,
                            &sim::sample::SampleOptions {
                                sample_mb: mb,
                                source: None,
                            },
                            reader.as_ref(),
                            &cx,
                        )
                        .await?;
                        (p, Some(r))
                    }
                };
                let script = str_arg(args, "emit_sql")
                    .map(|d| -> Result<String> {
                        sim::scripts::emit(
                            d.parse()?,
                            &snap,
                            &plan,
                            &projection,
                            &sim::scripts::ScriptOptions {
                                table: str_arg(args, "table").map(str::to_string),
                                partitions: match &sc {
                                    Scope::Partition(p) => vec![p.clone()],
                                    _ => Vec::new(),
                                },
                                ..Default::default()
                            },
                        )
                    })
                    .transpose()?;
                Ok(json!({ "projection": projection, "sample": sample, "script": script }))
            }
            "run_evidence_sql" => {
                let a = self.archive(need(args, "archive")?)?;
                let sc: Scope = str_arg(args, "scope").unwrap_or("all").parse()?;
                // Evidence of the scope's own assessment.
                let snap = (sc != Scope::All)
                    .then(|| scope::slice(&a.snapshot, &sc))
                    .transpose()?;
                let evidence = &snap.as_ref().unwrap_or(&a.snapshot).assessment.evidence;
                let sql = match (str_arg(args, "evidence_id"), str_arg(args, "sql")) {
                    (Some(id), _) => evidence
                        .iter()
                        .find(|e| e.id == id)
                        .map(|e| e.sql.clone())
                        .ok_or_else(|| {
                            CoreError::InvalidArgument(format!("unknown evidence id `{id}`"))
                        })?,
                    (None, Some(q)) => q.to_string(),
                    (None, None) => {
                        return Err(CoreError::InvalidArgument(
                            "pass `evidence_id` or `sql`".into(),
                        ));
                    }
                };
                let r = tokio::task::spawn_blocking(move || {
                    let opts = SandboxOptions {
                        exposure: Exposure::Agent,
                        ..SandboxOptions::default()
                    };
                    let s = match &snap {
                        Some(sn) => SandboxSession::from_snapshot(sn, opts)?,
                        None => SandboxSession::open(&a, opts)?,
                    };
                    s.query(&sql)
                })
                .await
                .map_err(|e| CoreError::Sql(e.to_string()))??;
                Ok(json!({ "sql": r, "scope": sc.to_string() }))
            }
            other => Err(CoreError::InvalidArgument(format!(
                "unknown tool `{other}`"
            ))),
        }
    }

    async fn handle(&mut self, msg: Value) -> Option<Value> {
        let id = msg.get("id").cloned();
        let method = msg
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let params = msg.get("params").cloned().unwrap_or(Value::Null);
        // Notifications get no response.
        let id = id?;
        let result: std::result::Result<Value, (i64, String)> = match method.as_str() {
            "initialize" => {
                let asked = params
                    .get("protocolVersion")
                    .and_then(Value::as_str)
                    .unwrap_or(PROTOCOL_VERSIONS[0]);
                let version = if PROTOCOL_VERSIONS.contains(&asked) {
                    asked
                } else {
                    PROTOCOL_VERSIONS[0]
                };
                Ok(json!({
                    "protocolVersion": version,
                    "capabilities": {"tools": {"listChanged": false}},
                    "serverInfo": {"name": "corecut", "version": env!("CARGO_PKG_VERSION")},
                    "instructions": "Corecut inspects the physical layout of Parquet, Iceberg and Lance datasets without reading row data. Scan a dataset, then read findings and run evidence SQL by evidence_id."
                }))
            }
            "ping" => Ok(json!({})),
            "tools/list" => Ok(json!({ "tools": tools() })),
            "tools/call" => {
                let name = params
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let args = params.get("arguments").cloned().unwrap_or(json!({}));
                Ok(match self.call(&name, &args).await {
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
                })
            }
            m if m.starts_with("notifications/") => return None,
            _ => Err((-32601, format!("method not found: {method}"))),
        };
        Some(match result {
            Ok(r) => json!({"jsonrpc": "2.0", "id": id, "result": r}),
            Err((code, message)) => {
                json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
            }
        })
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
    let mut server = Server {
        roots,
        archives: BTreeMap::new(),
        archive_order: VecDeque::new(),
        next: 0,
        cancel: cancel.clone(),
    };
    let mut reader = BufReader::new(tokio::io::stdin());
    let mut out = tokio::io::stdout();
    loop {
        let next = tokio::select! {
            _ = cancel.cancelled() => return Ok(()),
            l = read_bounded_line(&mut reader, MAX_LINE_BYTES) => l.map_err(|e| CoreError::Io(e.to_string()))?,
        };
        let Some(next) = next else { return Ok(()) };
        let reply = match next {
            Err(limit) => Some(
                json!({"jsonrpc": "2.0", "id": null, "error": {"code": -32600, "message": format!("request exceeds {limit} byte limit")}}),
            ),
            Ok(line) => {
                if line.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<Value>(&line) {
                    Ok(msg) => server.handle(msg).await,
                    Err(e) => Some(
                        json!({"jsonrpc": "2.0", "id": null, "error": {"code": -32700, "message": format!("parse error: {e}")}}),
                    ),
                }
            }
        };
        if let Some(r) = reply {
            let mut s = serde_json::to_string(&r).unwrap_or_default();
            s.push('\n');
            out.write_all(s.as_bytes())
                .await
                .map_err(|e| CoreError::Io(e.to_string()))?;
            out.flush()
                .await
                .map_err(|e| CoreError::Io(e.to_string()))?;
        }
    }
}
