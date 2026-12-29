//! Subcommand implementations.

use std::path::Path;
use std::time::Duration;

use corecut_core::archive::{self, DEFAULT_MEM_BUDGET};
use corecut_core::error::{CoreError, Result};
use corecut_core::location::join_key;
use corecut_core::probe::tail::{FetchOpts, WindowCalibrator, fetch_tail};
use corecut_core::probe::{ProbeCx, StoreOptions, reader_for};
use corecut_core::redact::Redactor;
use corecut_core::report::{self, Envelope, PriceProfile};
use corecut_core::rules::RuleConfig;
use corecut_core::scan::ScanOptions;
use corecut_core::scope::{self as scope_mod, Scope};
use corecut_core::sim::{
    self, QueryShape, SimPlan,
    scripts::{Dialect, ScriptOptions},
};
use corecut_core::sql::{SandboxOptions, SandboxSession};
use corecut_core::workload::{self, Query, QueryView};
use corecut_core::{Location, formats};
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use crate::{Cli, Command, PlanArgs, QueryArgs, StoreArgs, exit, human, rescue};

impl StoreArgs {
    pub fn options(&self) -> StoreOptions {
        StoreOptions {
            endpoint: self.endpoint.clone(),
            path_style: self.path_style,
            region: self.region.clone(),
            anonymous: self.no_sign,
            profile: self.profile.clone(),
            vended: None,
        }
    }
}

/// Whether a `--query` is a shape (`point:user_id`) rather than conditions.
fn is_shape(q: &str) -> bool {
    let t = q.trim();
    ["point", "range"].iter().any(|k| {
        t.strip_prefix(k)
            .is_some_and(|r| r.is_empty() || r.starts_with([':', '+', ',']))
    })
}

impl QueryArgs {
    /// The queries of `--query` and `--queries`.
    fn load(&self) -> Result<Vec<Query>> {
        let mut out = self
            .query
            .iter()
            .map(|q| Query::parse(q))
            .collect::<Result<Vec<_>>>()?;
        if let Some(p) = &self.queries {
            let text = std::fs::read_to_string(p)
                .map_err(|e| CoreError::io(&p.display().to_string(), e))?;
            out.extend(workload::parse_file(&text)?);
        }
        Ok(out)
    }

    /// The same with `--query` also taking one shape, as `sim` does.
    fn with_shape(mut self) -> Result<(Vec<Query>, Option<QueryShape>)> {
        let (shapes, query): (Vec<_>, Vec<_>) = self.query.into_iter().partition(|q| is_shape(q));
        self.query = query;
        if shapes.len() > 1 {
            return Err(CoreError::InvalidArgument(
                "give one query shape; real queries (user_id = 42) may be many".into(),
            ));
        }
        let queries = self.load()?;
        let shape = match shapes.first() {
            Some(s) => Some(s.parse()?),
            None => queries.iter().find_map(Query::shape),
        };
        Ok((queries, shape))
    }
}

impl PlanArgs {
    fn given(&self) -> bool {
        self.auto
            || !self.order_by.is_empty()
            || self.curve.is_some()
            || self.codec.is_some()
            || !self.bloom.is_empty()
            || self.target_file_mb.is_some()
            || self.rewrite.is_some()
            || self.shuffle
    }

    fn plan(self, query: Option<QueryShape>) -> Result<SimPlan> {
        Ok(SimPlan {
            order_by: self.order_by,
            curve: self.curve.as_deref().unwrap_or("none").parse()?,
            codec: self.codec.map(|c| c.parse()).transpose()?,
            bloom: self.bloom,
            target_file_mb: self.target_file_mb.unwrap_or(512),
            rewrite: self.rewrite.as_deref().unwrap_or("full").parse()?,
            query: query.unwrap_or_default(),
            shuffle: self.shuffle,
        })
    }
}

/// This command line for a script's header: a script is kept and shared,
/// so its queries' values stay out.
fn repro() -> String {
    let safe = |q: &str| match Query::parse(q) {
        Ok(p) => format!("\"{}\"", p.text(false)),
        Err(_) => q.to_string(),
    };
    let mut out = Vec::new();
    let mut value = false;
    for a in std::env::args() {
        out.push(match a.strip_prefix("--query=") {
            _ if value => safe(&a),
            Some(q) => format!("--query={}", safe(q)),
            None => a.clone(),
        });
        value = a == "--query";
    }
    out.join(" ")
}

/// Parse `72h`, `3d`, `90m`, `500ms`, `10s` or a bare number of `unit_default`.
pub fn parse_duration(s: &str, default_unit_secs: u64) -> Result<Duration> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (num, unit) = s.split_at(split);
    let n: u64 = num
        .parse()
        .map_err(|_| CoreError::InvalidArgument(format!("invalid duration `{s}`")))?;
    let mul = |factor: u64| {
        n.checked_mul(factor)
            .ok_or_else(|| CoreError::InvalidArgument(format!("duration `{s}` is too large")))
    };
    Ok(match unit {
        "" => Duration::from_secs(mul(default_unit_secs)?),
        "ms" => Duration::from_millis(n),
        "s" => Duration::from_secs(n),
        "m" => Duration::from_secs(mul(60)?),
        "h" => Duration::from_secs(mul(3600)?),
        "d" => Duration::from_secs(mul(86_400)?),
        _ => {
            return Err(CoreError::InvalidArgument(format!(
                "invalid duration unit in `{s}`"
            )));
        }
    })
}

fn parse_mb_bytes(mb: u64, flag: &str) -> Result<u64> {
    mb.checked_mul(1 << 20)
        .ok_or_else(|| CoreError::InvalidArgument(format!("{flag}: value `{mb}` is too large")))
}

pub fn parse_rewrites(v: &[String]) -> Result<Vec<(String, String)>> {
    v.iter()
        .map(|r| {
            r.split_once('=')
                .map(|(a, b)| (a.to_string(), b.to_string()))
                .ok_or_else(|| {
                    CoreError::InvalidArgument(format!(
                        "--rewrite-prefix expects FROM=TO, got `{r}`"
                    ))
                })
        })
        .collect()
}

fn load_prices(p: Option<&Path>) -> Result<Option<PriceProfile>> {
    p.map(|p| {
        let text =
            std::fs::read_to_string(p).map_err(|e| CoreError::io(&p.display().to_string(), e))?;
        PriceProfile::parse(&text)
    })
    .transpose()
}

fn exit_code_for(e: &CoreError) -> u8 {
    match e {
        CoreError::Cancelled => exit::CANCELLED,
        CoreError::BudgetExceeded(_) => exit::PARTIAL,
        CoreError::SqlForbidden(_) => exit::SQL_DENIED,
        CoreError::InvalidArgument(_) => exit::USAGE,
        _ => exit::ERROR,
    }
}

fn parse_severity(s: &str) -> Result<corecut_core::rules::Severity> {
    use corecut_core::rules::Severity;
    match s.to_ascii_lowercase().as_str() {
        "low" => Ok(Severity::Low),
        "medium" => Ok(Severity::Medium),
        "high" => Ok(Severity::High),
        "critical" => Ok(Severity::Critical),
        other => Err(CoreError::InvalidArgument(format!(
            "--fail-on: unknown severity `{other}` (low, medium, high or critical)"
        ))),
    }
}

fn validate_gate(
    fail_on: Option<&str>,
    annotations: Option<&str>,
) -> Result<(Option<corecut_core::rules::Severity>, bool)> {
    let threshold = fail_on.map(parse_severity).transpose()?;
    let gh = match annotations {
        None => false,
        Some("github") => true,
        Some(other) => {
            return Err(CoreError::InvalidArgument(format!(
                "--annotations: unknown format `{other}` (github)"
            )));
        }
    };
    Ok((threshold, gh))
}

/// `##[`, which starts an old-style workflow command anywhere on a line.
const BROKEN_V1: &str = "#\\u{23}[";

fn gh_escape_prop(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '%' => out.push_str("%25"),
            '\r' => out.push_str("%0D"),
            '\n' => out.push_str("%0A"),
            ':' => out.push_str("%3A"),
            ',' => out.push_str("%2C"),
            c if c.is_control() => out.extend(c.escape_unicode()),
            _ => out.push(ch),
        }
    }
    out
}

fn gh_escape_data(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '%' => out.push_str("%25"),
            '\r' => out.push_str("%0D"),
            '\n' => out.push_str("%0A"),
            c if c.is_control() => out.extend(c.escape_unicode()),
            _ => out.push(ch),
        }
    }
    out.replace("##[", BROKEN_V1)
}

/// The gate's verdict on `ov`: `Some(exit::FINDINGS)` when a finding is at
/// least `--fail-on`'s severity, else `Some(exit::PARTIAL)` when the table
/// was not all read (what was not read cannot pass a gate); annotations
/// printed first when asked.
fn gate(args: &crate::GateArgs, ov: &report::Overview) -> Result<Option<u8>> {
    use corecut_core::rules::Severity;
    let findings = &ov.findings;
    let (threshold, gh) = validate_gate(args.fail_on.as_deref(), args.annotations.as_deref())?;
    if gh {
        for f in findings {
            let level = match f.severity {
                Severity::Critical | Severity::High => "error",
                Severity::Medium => "warning",
                Severity::Low => "notice",
            };
            let cols = if f.columns.is_empty() {
                String::new()
            } else {
                format!(" Columns: {}.", f.columns.join(", "))
            };
            let title = gh_escape_prop(&format!("Corecut {:?} ({:?})", f.rule, f.severity));
            let msg = gh_escape_data(&format!(
                "{} — {} of {} affected ({:.0}%) in {} file{}.{cols}",
                f.title,
                corecut_core::document::bytes(f.affected_bytes),
                corecut_core::document::bytes(f.base_bytes),
                f.ratio * 100.0,
                f.file_count,
                if f.file_count == 1 { "" } else { "s" }
            ));
            eprintln!("::{level} title={title}::{msg}");
        }
    }
    Ok(threshold.and_then(|t| {
        if findings.iter().any(|f| f.severity >= t) {
            Some(exit::FINDINGS)
        } else {
            (ov.dataset.partial || ov.unscored == Some(corecut_core::rules::Unscored::Unread))
                .then_some(exit::PARTIAL)
        }
    }))
}

fn emit(json: bool, env: &Envelope, text: impl FnOnce() -> String) {
    if json {
        println!("{}", serde_json::to_string_pretty(env).unwrap_or_default());
    } else if env.ok {
        print!("{}", terminal_safe(&text()));
    }
    if !env.ok
        && !json
        && let Some(e) = &env.error
    {
        eprintln!("error [{}]: {}", e.code, terminal_safe(&e.message));
    }
}

/// Text for a terminal or a CI log: control characters (escape sequences in
/// object names) are shown as `\u{…}`; newlines and tabs stay. Names are
/// kept on their line where they are printed ([`human::one_line`]); in the
/// text that has lines of its own (scripts, reports, database errors) a line
/// that would be a workflow command (`::error::…`, `##[error]…`) is broken.
pub fn terminal_safe(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for line in s.split_inclusive('\n') {
        let command = line.trim_start().starts_with("::");
        let mut colon = command;
        for c in line.chars() {
            if (c.is_control() && c != '\n' && c != '\t') || (colon && c == ':') {
                colon = colon && c != ':';
                out.extend(c.escape_unicode());
            } else {
                out.push(c);
            }
        }
    }
    out.replace("##[", BROKEN_V1)
}

fn fail(command: &str, json: bool, e: &CoreError) -> u8 {
    emit(json, &Envelope::err(command, e), String::new);
    exit_code_for(e)
}

fn finish(command: &str, json: bool, r: Result<rescue::Outcome>) -> u8 {
    match r {
        Ok(o) => {
            emit(json, &o.env, || o.text);
            o.code
        }
        Err(e) => fail(command, json, &e),
    }
}

/// The `sim` data of an automatic plan: the chosen plan's projection and
/// script where a manual plan has them, and the choice under `auto`.
pub fn auto_data(a: &corecut_core::sim::AutoPlan) -> serde_json::Value {
    let mut choice = serde_json::to_value(a).unwrap_or_default();
    if let Some(m) = choice.as_object_mut() {
        m.remove("projection");
        m.remove("script");
    }
    serde_json::json!({
        "projection": a.projection,
        "sample": null,
        "script": a.script,
        "auto": choice,
    })
}

/// What each query reads now and after `plan`.
fn views(
    s: &archive::Snapshot,
    queries: &[Query],
    plan: Option<&SimPlan>,
    measured: Option<&sim::Measured>,
    show_values: bool,
) -> Result<Vec<QueryView>> {
    if queries.is_empty() {
        return Ok(Vec::new());
    }
    workload::view(s, queries, plan.map(|p| (p, measured)), show_values)
}

/// The plan a proof is held to: the flags', or the one `--auto` chooses
/// again from the snapshot before.
fn proven_plan(before: &archive::Snapshot, args: PlanArgs, queries: &[Query]) -> Result<SimPlan> {
    let auto = args.auto;
    let plan = args.plan(queries.iter().find_map(Query::shape))?;
    if !auto {
        return Ok(plan);
    }
    let a = sim::auto_plan(before, &plan, None, &ScriptOptions::default())?;
    a.plan.ok_or_else(|| {
        CoreError::InvalidArgument(format!(
            "--auto finds no plan on the snapshot before{}: leave it out to compare without a prediction",
            a.reason.map_or(String::new(), |r| format!(" ({r})"))
        ))
    })
}

fn ok<T: Serialize>(command: &str, data: &T) -> Envelope {
    Envelope::ok(command, data)
}

pub async fn run(cli: Cli) -> u8 {
    let cancel = CancellationToken::new();
    let c2 = cancel.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            c2.cancel();
        }
    });
    match cli.command {
        Command::Check {
            table,
            rewrite_prefix,
            store,
            json,
        } => {
            let r = rescue::check(&table, &rewrite_prefix, &store, cancel).await;
            finish("check", json, r)
        }
        Command::Undelete { args, store, json } => finish(
            "undelete",
            json,
            rescue::undelete(&args, &store, cancel).await,
        ),
        Command::Rescue { args, store, json } => {
            finish("rescue", json, rescue::run(&args, &store, cancel).await)
        }
        Command::Scan {
            uri,
            output,
            keep_history,
            metadata,
            max_requests,
            max_transfer_mb,
            dry_run,
            redact,
            redact_salt_file,
            orphan_grace,
            rewrite_prefix,
            no_orphans,
            full_footers,
            as_parquet,
            price_profile,
            store,
            gate: gate_args,
            json,
        } => {
            let r: Result<u8> = async {
                // Validate gate flags before making any network request or writing stdout.
                validate_gate(
                    gate_args.fail_on.as_deref(),
                    gate_args.annotations.as_deref(),
                )?;
                let grace = parse_duration(&orphan_grace, 3600)?;
                let max_transfer_bytes = max_transfer_mb
                    .map(|m| parse_mb_bytes(m, "--max-transfer-mb"))
                    .transpose()?;
                let mut opts = ScanOptions {
                    max_requests,
                    max_transfer_bytes,
                    dry_run,
                    orphan_grace_hours: grace.as_secs() / 3600,
                    metadata,
                    store: store.options(),
                    rewrite_prefixes: parse_rewrites(&rewrite_prefix)?,
                    skip_orphans: no_orphans,
                    full_footers,
                    as_parquet,
                    keys: gate_args.keys.clone(),
                    ..ScanOptions::default()
                };
                let prices = load_prices(price_profile.as_deref())?;
                // A REST catalog's table URL names the table's location
                // and current metadata file.
                let token = corecut_core::catalog::token_from_env();
                let loc = corecut_core::catalog::locate(&uri, token.as_deref(), &mut opts).await?;
                let reader = corecut_core::probe::reader_for(&loc, &opts.store)?;
                let cx = ProbeCx::new(
                    corecut_core::probe::Budget::new(opts.max_requests, opts.max_transfer_bytes),
                    cancel.clone(),
                );
                let out = crate::progress::watched(
                    &cx.telemetry,
                    corecut_core::scan::scan_with(&loc, reader, &opts, &cx),
                )
                .await?;
                if let Some(est) = &out.dry_run {
                    let mut env = ok("scan", est);
                    env.probe_telemetry = Some(out.telemetry.clone());
                    env.warnings = out.dataset.meta.warnings.clone();
                    emit(json, &env, || human::dry_run(est));
                    return Ok(exit::OK);
                }
                let redactor = if redact {
                    let salt = match &redact_salt_file {
                        Some(p) => std::fs::read(p)
                            .map_err(|e| CoreError::io(&p.display().to_string(), e))?,
                        None => Redactor::random_salt()?,
                    };
                    Some(Redactor::new(&salt))
                } else {
                    None
                };
                let cfg = RuleConfig {
                    keys: gate_args.keys.clone(),
                    ..RuleConfig::default()
                };
                let snap = report::snapshot(out.dataset, &cfg, redactor.as_ref());
                let mut kept = None;
                if output.is_some() || keep_history.is_some() {
                    let bytes =
                        archive::write(&snap, redactor.as_ref().map(Redactor::fingerprint))?;
                    if let Some(path) = &output {
                        archive::write_file(path, &bytes)?;
                    }
                    if let Some(dir) = &keep_history {
                        let at = snap.dataset.meta.scanned_at_ms;
                        let name_src = if redact {
                            snap.dataset.meta.location.as_str()
                        } else {
                            uri.as_str()
                        };
                        kept = Some(archive::keep_in_history(
                            dir,
                            name_src,
                            &snap.dataset.meta.dataset_id,
                            at,
                            &bytes,
                        )?);
                    }
                }
                let ov = report::overview(&snap, prices.as_ref());
                let mut env = ok("scan", &ov);
                env.partial = out.partial;
                env.probe_telemetry = Some(out.telemetry);
                env.warnings = ov.warnings.clone();
                emit(json, &env, || {
                    let mut s = human::overview(&ov, output.as_deref());
                    if let Some(p) = &output {
                        s.push_str(&format!(
                            "\nwrote {}\n",
                            human::one_line(&p.display().to_string())
                        ));
                    }
                    if let Some(p) = &kept {
                        s.push_str(&format!(
                            "kept {}\n",
                            human::one_line(&p.display().to_string())
                        ));
                    }
                    s
                });
                if let Some(code) = gate(&gate_args, &ov)? {
                    return Ok(code);
                }
                Ok(if out.partial { exit::PARTIAL } else { exit::OK })
            }
            .await;
            r.unwrap_or_else(|e| fail("scan", json, &e))
        }
        Command::Inspect {
            archive: path,
            column,
            file_id,
            pages,
            skyline_buckets,
            scope,
            forensics,
            matrix,
            scopes,
            workload: queries,
            price_profile,
            store,
            gate: gate_args,
            json,
        } => {
            let r: Result<u8> = async {
                validate_gate(
                    gate_args.fail_on.as_deref(),
                    gate_args.annotations.as_deref(),
                )?;
                let mut a = archive::open(&path, DEFAULT_MEM_BUDGET)?;
                a.snapshot.with_keys(&gate_args.keys);
                let sc: Scope = scope.as_deref().unwrap_or("all").parse()?;
                let sliced = scope_mod::slice(&a.snapshot, &sc)?;
                let s = &sliced;
                let show_values = queries.show_values;
                let queries = queries.load()?;
                if !queries.is_empty() {
                    let v = workload::view(s, &queries, None, show_values)?;
                    let data = serde_json::json!({ "queries": v });
                    emit(json, &ok("inspect", &data), || human::queries(&v));
                } else if scopes {
                    let c = scope_mod::choices(s);
                    emit(json, &ok("inspect", &c), || human::scopes(&c));
                } else if forensics {
                    let f = corecut_core::forensics::forensics(s);
                    let heat = corecut_core::forensics::partition_heat(s);
                    // The forensics object, with the partition × time heat
                    // map of small files added (`null` without one).
                    let mut data = serde_json::to_value(&f).unwrap_or_default();
                    if let Some(m) = data.as_object_mut() {
                        m.insert(
                            "heat".into(),
                            serde_json::to_value(&heat).unwrap_or_default(),
                        );
                    }
                    emit(json, &ok("inspect", &data), || {
                        human::forensics(&f) + &human::heat(heat.as_ref())
                    });
                } else if matrix {
                    let m = corecut_core::forensics::fragment_matrix(s);
                    emit(json, &ok("inspect", &m), || human::matrix(&m));
                } else if let Some(c) = column {
                    let p = report::column_physics(s, &c, skyline_buckets, true)?;
                    emit(json, &ok("inspect", &p), || human::column(&p));
                } else if let Some(id) = file_id {
                    let d = report::file_detail(s, id, true)?;
                    if pages {
                        let detail = page_index(s, id, &store.options(), cancel.clone()).await?;
                        let data = serde_json::json!({ "file": d, "pages": detail });
                        emit(json, &ok("inspect", &data), || {
                            let mut t = human::file(&d);
                            for p in &detail {
                                t.push_str(&format!(
                                    "  rg {:>3} col {:>4} {:<28} pages {:>4}  column index {}\n",
                                    p.row_group,
                                    p.column,
                                    human::one_line(&p.path),
                                    p.pages,
                                    p.has_column_index
                                ));
                            }
                            t
                        });
                    } else {
                        emit(json, &ok("inspect", &d), || human::file(&d));
                    }
                } else {
                    let prices = load_prices(price_profile.as_deref())?;
                    let ov = report::overview(s, prices.as_ref());
                    let summary = scope_mod::summary(&a.snapshot, &sc)?;
                    let mut env = ok("inspect", &ov);
                    env.warnings = ov.warnings.clone();
                    emit(json, &env, || {
                        let mut t = String::new();
                        if sc != Scope::All {
                            t.push_str(&human::scope_line(&summary));
                        }
                        t.push_str(&human::overview(&ov, Some(&path)));
                        t
                    });
                }
                // Whatever view was asked for, the gate judges the scope.
                Ok(gate(&gate_args, &report::overview(s, None))?.unwrap_or(exit::OK))
            }
            .await;
            r.unwrap_or_else(|e| fail("inspect", json, &e))
        }
        Command::Report {
            archive: path,
            format,
            output,
            scope,
            gate: gate_args,
        } => {
            let r: Result<u8> = async {
                use corecut_core::document::{self, DocFormat, DocInput};
                validate_gate(
                    gate_args.fail_on.as_deref(),
                    gate_args.annotations.as_deref(),
                )?;
                let fmt: DocFormat = match (&format, &output) {
                    (Some(f), _) => f.parse()?,
                    (None, Some(p)) => p
                        .extension()
                        .and_then(|e| e.to_str())
                        .map(str::parse)
                        .transpose()
                        .ok()
                        .flatten()
                        .unwrap_or(DocFormat::Markdown),
                    (None, None) => DocFormat::Markdown,
                };
                let mut a = archive::open(&path, DEFAULT_MEM_BUDGET)?;
                a.snapshot.with_keys(&gate_args.keys);
                let sc: Scope = scope.as_deref().unwrap_or("all").parse()?;
                let s = scope_mod::slice(&a.snapshot, &sc)?;
                let ov = report::overview(&s, None);
                let input = DocInput {
                    scanned_at_ms: Some(a.manifest.created_at_ms),
                    scope: (sc != Scope::All).then(|| scope.clone().unwrap_or_default()),
                    ..DocInput::default()
                };
                let doc = document::render(&ov, &input, fmt);
                match &output {
                    Some(p) => {
                        std::fs::write(p, doc.as_bytes())
                            .map_err(|e| CoreError::io(&p.display().to_string(), e))?;
                        eprintln!("wrote {}", human::one_line(&p.display().to_string()));
                    }
                    None => print!("{}", terminal_safe(&doc)),
                }
                Ok(gate(&gate_args, &ov)?.unwrap_or(exit::OK))
            }
            .await;
            r.unwrap_or_else(|e| fail("report", false, &e))
        }
        Command::Sim {
            archive: path,
            keys,
            plan,
            scope,
            workload: queries,
            sample_mb,
            source,
            emit_sql,
            table,
            retention_hours,
            store,
            json,
        } => {
            let r: Result<u8> = async {
                let mut a = archive::open(&path, DEFAULT_MEM_BUDGET)?;
                a.snapshot.with_keys(&keys);
                let sc: Scope = scope.as_deref().unwrap_or("all").parse()?;
                a.snapshot = scope_mod::slice(&a.snapshot, &sc)?;
                let auto = plan.auto;
                let show_values = queries.show_values;
                let (queries, shape) = queries.with_shape()?;
                let mut plan = plan.plan(shape)?;
                let dialect: Option<Dialect> = emit_sql.as_deref().map(str::parse).transpose()?;
                if dialect == Some(Dialect::Training) {
                    plan.shuffle = true;
                    if sample_mb.is_some() || auto {
                        return Err(CoreError::InvalidArgument(
                            "a shuffled copy needs no --sample-mb or --auto: leave them out".into(),
                        ));
                    }
                }
                let script_opts = ScriptOptions {
                    table: table.clone(),
                    retention_hours: Some(retention_hours),
                    repro: Some(repro()),
                    partitions: match &sc {
                        Scope::Partition(p) => vec![p.clone()],
                        _ => Vec::new(),
                    },
                    queries: crate::mcp::script_queries(emit_sql.as_deref(), &queries),
                };
                if auto {
                    let snap = &a.snapshot;
                    let a = sim::auto_plan(snap, &plan, dialect, &script_opts)?;
                    let views = views(snap, &queries, a.plan.as_ref(), None, show_values)?;
                    let mut data = auto_data(&a);
                    data["queries"] = serde_json::to_value(&views).unwrap_or_default();
                    emit(json, &ok("sim", &data), || {
                        let mut t = human::auto_plan(&a);
                        if !views.is_empty() {
                            t.push('\n');
                            t.push_str(&human::queries(&views));
                        }
                        if let Some(p) = &a.projection {
                            t.push('\n');
                            t.push_str(&human::projection(p, None));
                        }
                        if let Some(sc) = &a.script {
                            t.push('\n');
                            t.push_str(sc);
                        }
                        t
                    });
                    return Ok(exit::OK);
                }
                let (projection, sample) = match sample_mb {
                    None => (sim::project(&a.snapshot, &plan, None)?, None),
                    Some(mb) => {
                        let src = source.as_deref().map(Location::parse).transpose()?;
                        let loc = match &src {
                            Some(l) => l.clone(),
                            None => Location::parse(&a.snapshot.dataset.meta.location)?,
                        };
                        let reader = reader_for(&loc, &store.options())?;
                        let cx = ProbeCx::new(corecut_core::probe::Budget::unlimited(), cancel.clone());
                        let (p, rep) = sim::sample::run(
                            &a.snapshot,
                            &plan,
                            &sim::sample::SampleOptions { sample_mb: mb, source: src },
                            reader.as_ref(),
                            &cx,
                        )
                        .await?;
                        (p, Some(rep))
                    }
                };
                let script = dialect
                    .map(|d| {
                        sim::scripts::emit(
                            d,
                            &a.snapshot,
                            &plan,
                            &projection,
                            &script_opts,
                        )
                    })
                    .transpose()?;
                let views = views(
                    &a.snapshot,
                    &queries,
                    Some(&plan),
                    sample.as_ref().map(|r| &r.measured),
                    show_values,
                )?;
                let data = serde_json::json!({ "projection": projection, "sample": sample, "script": script, "queries": views });
                emit(json, &ok("sim", &data), || {
                    let mut t = human::projection(&projection, sample.as_ref());
                    if !views.is_empty() {
                        t.push('\n');
                        t.push_str(&human::queries(&views));
                    }
                    if let Some(sc) = &script {
                        t.push('\n');
                        t.push_str(sc);
                    }
                    t
                });
                Ok(exit::OK)
            }
            .await;
            r.unwrap_or_else(|e| fail("sim", json, &e))
        }
        Command::Prove {
            before,
            after,
            workload: queries,
            keys,
            plan,
            measured,
            output,
            fail_on_undelivered,
            json,
        } => {
            let r: Result<u8> = (|| {
                use corecut_core::document::{self, DocFormat};
                use corecut_core::prove::{LanceMeasured, prove};
                // Before any work: a name the proof cannot be written as.
                let doc = output
                    .map(|p| {
                        let f: Option<DocFormat> = p
                            .extension()
                            .and_then(|e| e.to_str())
                            .and_then(|e| e.parse().ok());
                        f.map(|f| (p, f)).ok_or_else(|| {
                            CoreError::InvalidArgument(
                                "a proof is written as .html or .md: name the output so".into(),
                            )
                        })
                    })
                    .transpose()?;
                let mut b = archive::open(&before, DEFAULT_MEM_BUDGET)?.snapshot;
                b.with_keys(&keys);
                let a = archive::open(&after, DEFAULT_MEM_BUDGET)?.snapshot;
                let measured = measured
                    .map(|p| -> Result<_> {
                        let text = std::fs::read_to_string(&p)
                            .map_err(|e| CoreError::io(&p.display().to_string(), e))?;
                        LanceMeasured::parse(&text)
                    })
                    .transpose()?;
                let show_values = queries.show_values;
                let mut queries = queries.load()?;
                if queries.is_empty() {
                    queries = measured
                        .iter()
                        .flat_map(|m| &m.queries)
                        .map(|q| Query::parse(&q.text))
                        .collect::<Result<_>>()?;
                }
                // Without a query, one lookup on each column named.
                if queries.is_empty() {
                    queries = keys
                        .iter()
                        .chain(plan.order_by.first())
                        .collect::<std::collections::BTreeSet<_>>()
                        .into_iter()
                        .filter_map(|c| Query::lookup_in(&b, c))
                        .collect();
                }
                let plan = plan
                    .given()
                    .then(|| proven_plan(&b, plan, &queries))
                    .transpose()?;
                let p = prove(
                    &b,
                    &a,
                    &queries,
                    plan.as_ref(),
                    measured.as_ref(),
                    show_values,
                )?;
                if let Some((path, f)) = &doc {
                    let text = document::render_proof(&p, &Default::default(), *f);
                    std::fs::write(path, text)
                        .map_err(|e| CoreError::io(&path.display().to_string(), e))?;
                }
                emit(json, &ok("prove", &p), || {
                    let mut t = human::proof(&p);
                    if let Some((path, _)) = &doc {
                        t.push_str(&format!("\nwrote {}\n", path.display()));
                    }
                    t
                });
                Ok(if fail_on_undelivered && !p.passed {
                    exit::FINDINGS
                } else {
                    exit::OK
                })
            })();
            r.unwrap_or_else(|e| fail("prove", json, &e))
        }
        Command::Diff {
            before,
            after,
            annotations,
            json,
        } => {
            let r: Result<u8> = (|| {
                let (_, gh) = validate_gate(None, annotations.as_deref())?;
                let b = archive::open(&before, DEFAULT_MEM_BUDGET)?;
                let a = archive::open(&after, DEFAULT_MEM_BUDGET)?;
                let d = report::diff(&b, &a);
                let mut env = ok("diff", &d);
                env.warnings = d.warnings.clone();
                emit(json, &env, || human::diff(&d));
                if gh && let Some(at) = &d.attribution {
                    for c in &at.causes {
                        let title = gh_escape_prop(&format!(
                            "Corecut diff: {} got worse",
                            c.metric.label()
                        ));
                        eprintln!("::warning title={title}::{}", gh_escape_data(&c.sentence()));
                    }
                }
                Ok(exit::OK)
            })();
            r.unwrap_or_else(|e| fail("diff", json, &e))
        }
        Command::Sql {
            archive: path,
            query,
            timeout,
            scope,
            json,
        } => {
            let r: Result<u8> = (|| {
                let a = archive::open(&path, DEFAULT_MEM_BUDGET)?;
                let sc: corecut_core::scope::Scope = scope.as_deref().unwrap_or("all").parse()?;
                let session = SandboxSession::open_scoped(
                    &a,
                    &sc,
                    SandboxOptions {
                        timeout: parse_duration(&timeout, 1)?,
                        ..SandboxOptions::default()
                    },
                )?;
                let q = session.query(&query)?;
                emit(json, &ok("sql", &q), || human::query(&q));
                Ok(exit::OK)
            })();
            r.unwrap_or_else(|e| fail("sql", json, &e))
        }
        Command::Rank {
            dir,
            top,
            sort,
            fail_on,
            annotations,
            json,
        } => {
            let r: Result<u8> = (|| {
                use corecut_core::rules::Severity;
                let (threshold, gh) = validate_gate(fail_on.as_deref(), annotations.as_deref())?;
                let sort: archive::RankSort = sort.parse()?;
                let mut rows = archive::rank_dir(&dir, sort)?;
                // The gate looks at every dataset, listed or not.
                let verdict = match threshold {
                    Some(t)
                        if rows
                            .iter()
                            .any(|r| r.peek.max_severity.is_some_and(|s| s >= t)) =>
                    {
                        exit::FINDINGS
                    }
                    Some(_)
                        if rows.iter().any(|r| {
                            r.peek.partial
                                || r.peek.unscored == Some(corecut_core::rules::Unscored::Unread)
                        }) =>
                    {
                        exit::PARTIAL
                    }
                    _ => exit::OK,
                };
                if let Some(n) = top {
                    rows.truncate(n);
                }
                let data = serde_json::json!({
                    "dir": dir.display().to_string(),
                    "sort": sort,
                    "datasets": rows,
                });
                emit(json, &ok("rank", &data), || human::rank(&rows, &dir));
                if gh {
                    for r in &rows {
                        let Some(sev) = r.peek.max_severity else {
                            continue;
                        };
                        let level = match sev {
                            Severity::Critical | Severity::High => "error",
                            Severity::Medium => "warning",
                            Severity::Low => "notice",
                        };
                        let title = gh_escape_prop(&format!("Corecut rank ({:?})", sev));
                        let top_msg = r
                            .peek
                            .top_title
                            .as_deref()
                            .map(|t| format!(" · {t}"))
                            .unwrap_or_default();
                        let msg = gh_escape_data(&format!(
                            "{}: health {}, reclaimable {}, affected {}{top_msg}",
                            r.label,
                            human::health(r.peek.assessed, r.peek.health_score),
                            corecut_core::document::bytes(r.peek.reclaimable_bytes),
                            corecut_core::document::bytes(r.peek.affected_bytes),
                        ));
                        eprintln!("::{level} title={title}::{msg}");
                    }
                }
                Ok(verdict)
            })();
            r.unwrap_or_else(|e| fail("rank", json, &e))
        }
        Command::Mcp {
            allow_root,
            allow_internal_hosts,
        } => match crate::mcp::serve(allow_root, allow_internal_hosts, cancel).await {
            Ok(()) => exit::OK,
            Err(e) => {
                eprintln!("error [{}]: {}", e.code(), terminal_safe(&e.to_string()));
                exit_code_for(&e)
            }
        },
    }
}

/// Read one Parquet file's page index from the original source.
async fn page_index(
    s: &archive::Snapshot,
    file_id: u64,
    store: &StoreOptions,
    cancel: CancellationToken,
) -> Result<Vec<formats::parquet::PageDetail>> {
    let ds = &s.dataset;
    if ds.meta.redaction == "redacted" {
        return Err(CoreError::InvalidArgument(
            "redacted archives do not record the source location".into(),
        ));
    }
    let f = ds
        .file(file_id)
        .ok_or_else(|| CoreError::InvalidArgument(format!("unknown file id {file_id}")))?;
    let loc = Location::parse(&ds.meta.location)?;
    let root = loc.root_key();
    let key = if root.ends_with(&f.path) {
        root
    } else {
        join_key(&root, &f.path)
    };
    let reader = reader_for(&loc, store)?;
    let cx = ProbeCx::new(corecut_core::probe::Budget::unlimited(), cancel);
    let tail = fetch_tail(
        reader.as_ref(),
        &key,
        FetchOpts {
            known_size: Some(f.size_bytes).filter(|s| *s > 0),
            ..FetchOpts::default()
        },
        &WindowCalibrator::default(),
        &cx,
        formats::parquet::need,
    )
    .await?
    .ok_or_else(|| CoreError::InvalidArgument("zero-byte file".into()))?;
    let footer = formats::parquet::parse_footer(&tail, &key)?;
    let md = footer
        .metadata
        .ok_or_else(|| CoreError::Unsupported("encrypted footer".into()))?;
    formats::parquet::read_page_index(reader.as_ref(), &key, tail.total_size, md, &cx).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(
            parse_duration("72h", 3600).unwrap(),
            Duration::from_secs(72 * 3600)
        );
        assert_eq!(
            parse_duration("3d", 3600).unwrap(),
            Duration::from_secs(3 * 86_400)
        );
        assert_eq!(
            parse_duration("500ms", 1).unwrap(),
            Duration::from_millis(500)
        );
        assert_eq!(
            parse_duration("12", 3600).unwrap(),
            Duration::from_secs(12 * 3600)
        );
        assert!(parse_duration("x", 1).is_err());
        assert!(parse_duration("5y", 1).is_err());
        assert_eq!(
            parse_rewrites(&["a=b=c".into()]).unwrap(),
            vec![("a".into(), "b=c".into())]
        );
    }
}
