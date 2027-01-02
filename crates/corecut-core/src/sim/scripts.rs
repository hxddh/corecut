//! Maintenance scripts (spec §7.3). Every identifier and literal is escaped
//! for its dialect; locations pass through [`crate::redact::scrub`].

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::{Curve, Projection, SimPlan};
use crate::archive::Snapshot;
use crate::error::{CoreError, Result};
use crate::model::Format;
use crate::redact::scrub;

/// Target engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Dialect {
    Duckdb,
    Spark,
    Iceberg,
    LanceMaintenance,
    /// A shuffled copy for training (Lance, Parquet): see [`super::shuffle`].
    Training,
}

impl std::str::FromStr for Dialect {
    type Err = CoreError;
    fn from_str(s: &str) -> Result<Self> {
        match s.to_ascii_lowercase().as_str() {
            "duckdb" => Ok(Self::Duckdb),
            "spark" | "pyspark" => Ok(Self::Spark),
            "iceberg" => Ok(Self::Iceberg),
            "trino" => Err(CoreError::InvalidArgument(
                "the trino dialect was removed in 7.0: use iceberg for Iceberg tables and spark for Delta tables (both run on Spark)".into(),
            )),
            "lance" | "lance-maintenance" => Ok(Self::LanceMaintenance),
            "training" => Ok(Self::Training),
            _ => Err(CoreError::InvalidArgument(format!(
                "unknown dialect `{s}` (duckdb|spark|iceberg|lance-maintenance|training)"
            ))),
        }
    }
}

/// Extra inputs for scripts.
#[derive(Debug, Clone, Default)]
pub struct ScriptOptions {
    /// Catalog identifier, e.g. `prod.db.events` (Iceberg, Delta).
    pub table: Option<String>,
    /// Snapshot retention for expiry, in hours (default 168).
    pub retention_hours: Option<u64>,
    /// The CLI command that reproduces this script (scrubbed again here).
    pub repro: Option<String>,
    /// Partitions (JSON) the statements are limited to when the plan is not
    /// surgical: the partition a scope selects.
    pub partitions: Vec<String>,
    /// Queries the Lance script measures before and after: filters
    /// (`id = 42`) and `vector(col, k)`, a nearest-neighbour search with an
    /// existing row's vector. Empty: one per indexed column, with a value
    /// the script samples.
    pub queries: Vec<String>,
}

/// The dialect a format's scripts are written in unless one is asked for.
pub fn default_dialect(format: Format) -> Dialect {
    match format {
        Format::Parquet => Dialect::Duckdb,
        Format::Iceberg => Dialect::Iceberg,
        Format::Delta => Dialect::Spark,
        Format::Lance => Dialect::LanceMaintenance,
    }
}

/// What a dialect's script carries out on a format, as [`emit`] writes
/// it: a plan asking for more is written with a comment saying what
/// stands in for it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Capabilities {
    /// The script sorts (or clusters) by the plan's columns.
    pub sorts: bool,
    /// Lexicographic `ORDER BY` on two or more columns.
    pub multi_column_order: bool,
    /// The space-filling curves it applies.
    pub curves: Vec<Curve>,
    /// It writes Bloom filters.
    pub bloom: bool,
}

/// What `dialect` carries out on `s` (nothing when it has no script for
/// the format).
pub fn capabilities(dialect: Dialect, s: &Snapshot) -> Capabilities {
    let c = |sorts, multi_column_order, curves: &[Curve], bloom| Capabilities {
        sorts,
        multi_column_order,
        curves: curves.to_vec(),
        bloom,
    };
    match (dialect, s.dataset.meta.format) {
        (Dialect::Duckdb, Format::Parquet) => c(true, true, &[], false),
        (Dialect::Iceberg | Dialect::Spark, Format::Iceberg) => {
            c(true, true, &[Curve::ZOrder], true)
        }
        // Liquid clustering orders by a Hilbert curve; otherwise
        // OPTIMIZE … ZORDER BY stands in for any order.
        (Dialect::Spark, Format::Delta) if !delta_clustering(s).is_empty() => {
            c(true, false, &[Curve::Hilbert], false)
        }
        (Dialect::Spark, Format::Delta) => c(true, false, &[Curve::ZOrder], false),
        _ => Capabilities::default(),
    }
}

/// `'…'` with quotes doubled (ANSI: DuckDB).
pub fn sql_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// A Spark SQL string literal (Spark and Iceberg procedures): backslash is
/// the escape character there and `''` is two adjacent literals, not an
/// escaped quote, so both are escaped with a backslash.
pub fn spark_str(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// `"…"` with quotes doubled (DuckDB).
pub fn ident_dq(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

/// `` `…` `` with backticks doubled (Spark SQL).
pub fn ident_bt(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}

/// A Python string literal (JSON strings are valid Python literals).
pub fn py_str(s: &str) -> String {
    serde_json::to_string(s).unwrap_or_else(|_| "\"\"".into())
}

fn dotted(table: &str, quote: fn(&str) -> String) -> String {
    table.split('.').map(quote).collect::<Vec<_>>().join(".")
}

fn iso(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|d| d.format("%Y-%m-%d %H:%M:%S").to_string())
        .unwrap_or_else(|| "1970-01-01 00:00:00".into())
}

fn location(s: &Snapshot) -> Result<String> {
    if s.dataset.meta.redaction == "redacted" {
        return Err(CoreError::InvalidArgument(
            "redacted archives do not record the location".into(),
        ));
    }
    Ok(scrub(s.dataset.meta.location.trim_end_matches('/')))
}

/// Strip control line-breaks from untrusted text placed inside a SQL or
/// Python line comment so it can never break out into executable statements.
fn comment_line(s: &str) -> String {
    s.chars()
        .map(|ch| if ch == '\r' || ch == '\n' { ' ' } else { ch })
        .collect()
}

/// The segments of column path `c`: a top-level column whose name has a
/// dot stays whole; anything else is a nested path.
fn segments(s: &Snapshot, c: &str) -> Vec<String> {
    if s.dataset.fields.iter().any(|f| f.path == c && f.name == c) {
        vec![c.to_string()]
    } else {
        c.split('.').map(str::to_string).collect()
    }
}

/// Column path `c`, each segment quoted.
fn quote_path(s: &Snapshot, c: &str, quote: fn(&str) -> String) -> String {
    segments(s, c)
        .iter()
        .map(|x| quote(x))
        .collect::<Vec<_>>()
        .join(".")
}

/// `x` as Spark parses it inside a procedure's string argument: bare when
/// it is a plain identifier, else in backticks.
fn bare_or_bt(x: &str) -> String {
    let plain = x.chars().all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        && x.starts_with(|ch: char| ch.is_ascii_alphabetic() || ch == '_');
    if plain { x.to_string() } else { ident_bt(x) }
}

/// An Iceberg `sort_order` term.
fn iceberg_sort_ident(s: &Snapshot, c: &str) -> String {
    quote_path(s, c, bare_or_bt)
}

/// Dialect-valid codec name.
fn dialect_codec(dialect: Dialect, name: &str) -> String {
    match dialect {
        Dialect::Iceberg | Dialect::Spark => match name {
            "LZ4_RAW" => "lz4".into(),
            other => other.to_ascii_lowercase(),
        },
        Dialect::Duckdb => name.to_ascii_lowercase(),
        Dialect::LanceMaintenance | Dialect::Training => name.to_ascii_lowercase(),
    }
}

/// Normalize a Parquet codec name from archive metadata, rejecting unknown or
/// hostile strings before they can reach SQL/script templates.
fn canonical_codec(name: &str) -> Option<&'static str> {
    match name {
        "LZ4" | "LZO" | "LZ4_RAW" => Some("LZ4_RAW"),
        "UNCOMPRESSED" => Some("UNCOMPRESSED"),
        "SNAPPY" => Some("SNAPPY"),
        "GZIP" => Some("GZIP"),
        "BROTLI" => Some("BROTLI"),
        "ZSTD" => Some("ZSTD"),
        _ => None,
    }
}

/// The canonical codec most logical (uncompressed) chunk bytes are in, if any
/// chunk names one. Weighing by uncompressed bytes prevents a small share of
/// bloated `UNCOMPRESSED` partitions from outweighing compressed ones.
pub(crate) fn table_codec(s: &Snapshot) -> Option<&'static str> {
    let mut by: BTreeMap<&str, u64> = BTreeMap::new();
    for c in &s.dataset.chunks {
        if let Some(name) = c.codec.as_deref() {
            let weight = c.uncompressed_bytes.get().unwrap_or(c.compressed_bytes);
            *by.entry(name).or_default() += weight;
        }
    }
    let (name, _) = by.into_iter().max_by_key(|(_, bytes)| *bytes)?;
    canonical_codec(name)
}

/// The codec most bytes are in. A plan that names none is projected in it, so
/// that is what its script writes.
fn written_codec(s: &Snapshot) -> Option<super::CodecSpec> {
    let name = table_codec(s)?;
    Some(super::CodecSpec {
        name: name.to_string(),
        level: None,
    })
}

/// The Hive directories of a Parquet dataset (`""` for files in none), as
/// they are spelled, with the partition each holds and its bytes.
fn hive_dirs(s: &Snapshot, loc: &str) -> BTreeMap<String, (String, u64)> {
    let parts = crate::rules::file_partitions(&s.dataset);
    let mut out: BTreeMap<String, (String, u64)> = BTreeMap::new();
    for f in s.dataset.files.iter().filter(|f| f.is_live_data()) {
        let rel = f.path.strip_prefix(loc).unwrap_or(&f.path);
        let segs: Vec<&str> = rel.trim_start_matches('/').split('/').collect();
        let dirs = &segs[..segs.len() - 1];
        let depth = dirs
            .iter()
            .rposition(|d| d.contains('='))
            .map_or(0, |i| i + 1);
        let part = parts.get(&f.file_id).cloned().unwrap_or_default();
        out.entry(dirs[..depth].join("/")).or_insert((part, 0)).1 += f.size_bytes;
    }
    out
}

/// `path` with DuckDB's glob characters matched literally.
fn no_glob(path: &str) -> String {
    path.chars()
        .map(|c| match c {
            '*' | '?' | '[' => format!("[{c}]"),
            c => c.to_string(),
        })
        .collect()
}

/// Why no statement may remove unreferenced files, when the scan does not
/// know for certain which those are.
fn orphans_uncertain(s: &Snapshot) -> Option<&'static str> {
    use crate::error::warn;
    let m = &s.dataset.meta;
    if m.orphan_analysis != crate::model::OrphanAnalysis::Enabled {
        return Some("orphan analysis was not enabled or complete during this scan");
    }
    let uncertain = [
        warn::PARTIAL_RESULT,
        warn::METADATA_HEURISTIC,
        warn::FILE_PROBE_FAILED,
        warn::FOREIGN_TABLE_FORMAT,
        warn::DELTA_RECOGNIZED_ONLY,
        warn::DELTA_CHECKPOINT_FALLBACK,
    ];
    (m.partial
        || m.warnings
            .iter()
            .any(|w| uncertain.contains(&w.code.as_str())))
    .then_some(
        "this scan is partial or read uncertain metadata, so what is unreferenced is not known",
    )
}

/// Safety pre-flight warnings emitted before destructive maintenance steps.
fn safety_preflight(c: &str, s: &Snapshot, retention_hours: u64) -> String {
    use crate::model::ProbeStatus;
    let mut out = String::new();
    let t = &s.assessment.totals;
    // Lance cleanup has no orphan step to omit.
    if s.dataset.meta.format != Format::Lance
        && let Some(why) = orphans_uncertain(s)
    {
        let step = if s.dataset.meta.format == Format::Delta {
            "VACUUM"
        } else {
            "remove_orphan_files"
        };
        out.push_str(&format!(
            "{c} SAFETY: {why}; {step} is omitted.\n\
             {c}         Re-scan with orphan listing enabled, to the end, before removing files.\n"
        ));
    }
    if t.recent_unreferenced_bytes > 0 {
        out.push_str(&format!(
            "{c} SAFETY: {} bytes of recent unreferenced files are within the {}h grace window (possible in-flight writers).\n",
            t.recent_unreferenced_bytes, s.dataset.meta.orphan_grace_hours
        ));
    }
    if retention_hours < s.dataset.meta.orphan_grace_hours {
        out.push_str(&format!(
            "{c} SAFETY: retention_hours ({retention_hours}h) is shorter than orphan_grace_hours ({}h); confirm no long-running jobs depend on recent snapshots.\n",
            s.dataset.meta.orphan_grace_hours
        ));
    }
    if s.dataset.meta.format == Format::Iceberg
        && s.dataset.files.iter().any(
            |f| matches!(&f.probe, ProbeStatus::Skipped(r) if r == crate::model::PINNED_BY_REF),
        )
    {
        out.push_str(&format!(
            "{c} SAFETY: non-main Iceberg branches/tags pin additional files; expire_snapshots retains ref-pinned snapshots until those refs expire.\n"
        ));
    }
    if s.dataset
        .meta
        .warnings
        .iter()
        .any(|w| w.code == crate::error::warn::ROW_LINEAGE)
    {
        out.push_str(&format!(
            "{c} NOTE: this v3 table tracks row lineage; rewrites keep _row_id only on engines that copy it with _last_updated_sequence_number; others assign new row ids.\n"
        ));
    }
    out
}

fn header(c: &str, s: &Snapshot, proj: &Projection, opts: &ScriptOptions) -> String {
    let m = &s.dataset.meta;
    let mut h = format!(
        "{c} Generated by corecut {} for dataset {} ({:?} {}), scanned {} UTC\n",
        env!("CARGO_PKG_VERSION"),
        comment_line(&m.dataset_id),
        m.format,
        comment_line(&m.format_version),
        iso(m.scanned_at_ms)
    );
    if let Some(r) = &opts.repro {
        h.push_str(&format!("{c} Reproduce: {}\n", comment_line(&scrub(r))));
    }
    h.push_str(&format!(
        "{c} Projection ({:?}): {} -> {} files, {} -> {} data bytes",
        proj.basis,
        proj.before.files,
        proj.after.files,
        proj.before.data_bytes,
        proj.after.data_bytes
    ));
    if let Some(q) = proj.payback_queries {
        h.push_str(&format!(", pays back after ~{q} queries"));
    }
    h.push('\n');
    h.push_str(&format!(
        "{c} Review before running: these statements rewrite data and delete files.\n"
    ));
    h
}

fn need_table(opts: &ScriptOptions) -> Result<&str> {
    opts.table
        .as_deref()
        .filter(|t| t.split('.').count() >= 2 && t.split('.').all(|p| !p.is_empty()))
        .ok_or_else(|| {
            CoreError::InvalidArgument("pass --table <catalog>.<namespace>.<table>".into())
        })
}

/// The partitions a surgical rewrite names in a `WHERE` clause.
enum Selection {
    /// Full rewrite.
    All,
    /// Each selected partition as `(column, value)` pairs.
    Partitions {
        /// `(column, literal)`; a `None` literal is `IS NULL`.
        rows: Vec<Vec<(String, Option<Lit>)>>,
    },
    /// The selection exists but no predicate can name it: dirty files of an
    /// unpartitioned table, or partitions on transformed values.
    Unnamed(String),
}

/// A partition value in a predicate: a string, quoted by the dialect, or a
/// literal written the same way in every dialect (numbers, `DATE '…'`).
#[derive(Debug, Clone)]
enum Lit {
    Str(String),
    Raw(String),
    /// `[from, to)`: the rows of a time transform's partition.
    Within(String, String),
}

/// Why the script of a surgical plan could not be limited to its
/// selection (`None` when it can).
pub(super) fn unnameable(s: &Snapshot, sg: &super::Surgical) -> Option<String> {
    match named(s, Some(sg), &[]) {
        Selection::Unnamed(why) => Some(why),
        _ => None,
    }
}

/// The half-open range of source values a time transform's partition holds,
/// as literals for a column of type `ty`. The value is the transform's
/// integer (since 1970) or its date form (`2026-01-02`).
fn time_range(transform: &str, v: &serde_json::Value, ty: &str) -> Option<Lit> {
    use chrono::{Datelike, Duration, NaiveDate};
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)?;
    let digits: Vec<i32> = v
        .as_str()
        .unwrap_or("")
        .split(|c: char| !c.is_ascii_digit())
        .filter_map(|x| x.parse().ok())
        .collect();
    let part = |i: usize| digits.get(i).copied();
    let n = v
        .as_i64()
        .or_else(|| (transform != "year").then(|| v.as_str()?.parse().ok())?);
    let month = |m: i64| {
        NaiveDate::from_ymd_opt(
            i32::try_from(1970 + m.div_euclid(12)).ok()?,
            m.rem_euclid(12) as u32 + 1,
            1,
        )
    };
    let day = || NaiveDate::from_ymd_opt(part(0)?, part(1)? as u32, part(2)? as u32);
    let midnight = |d: NaiveDate| d.and_hms_opt(0, 0, 0);
    let (from, to) = match transform {
        "year" => {
            let y = match n {
                Some(n) => i32::try_from(1970 + n).ok()?,
                None => part(0)?,
            };
            (
                midnight(NaiveDate::from_ymd_opt(y, 1, 1)?)?,
                midnight(NaiveDate::from_ymd_opt(y + 1, 1, 1)?)?,
            )
        }
        "month" => {
            let m = match n {
                Some(n) => n,
                None => i64::from(part(0)? - 1970) * 12 + i64::from(part(1)?) - 1,
            };
            (midnight(month(m)?)?, midnight(month(m + 1)?)?)
        }
        "day" => {
            let d = match n {
                Some(n) => epoch.checked_add_signed(Duration::try_days(n)?)?,
                None => day()?,
            };
            (midnight(d)?, midnight(d.succ_opt()?)?)
        }
        "hour" => {
            let h = match n {
                Some(n) => midnight(epoch)?.checked_add_signed(Duration::try_hours(n)?)?,
                None => day()?.and_hms_opt(part(3)? as u32, 0, 0)?,
            };
            (h, h.checked_add_signed(Duration::hours(1))?)
        }
        _ => return None,
    };
    // Spark literals have four-digit years.
    if !(1..=9998).contains(&from.year()) {
        return None;
    }
    let lit = |t: chrono::NaiveDateTime| match ty {
        "date" => Some(format!("DATE '{}'", t.format("%Y-%m-%d"))),
        "timestamp" => Some(format!("TIMESTAMP_NTZ '{}'", t.format("%Y-%m-%d %H:%M:%S"))),
        "timestamptz" => Some(format!("TIMESTAMP '{} UTC'", t.format("%Y-%m-%d %H:%M:%S"))),
        _ => None,
    };
    Some(Lit::Within(lit(from)?, lit(to)?))
}

fn selection(s: &Snapshot, proj: &Projection, opts: &ScriptOptions) -> Selection {
    named(s, proj.surgical.as_ref(), &opts.partitions)
}

fn named(s: &Snapshot, surgical: Option<&super::Surgical>, partitions: &[String]) -> Selection {
    let chosen: Vec<String> = match surgical {
        Some(sg) if !sg.partitioned => {
            return Selection::Unnamed(format!(
                "the {} dirty files are not partition-aligned, so no WHERE clause names them",
                sg.selected_files
            ));
        }
        Some(sg) => sg.selected.iter().map(|r| r.partition.clone()).collect(),
        None if partitions.iter().any(|p| !p.is_empty()) => partitions.to_vec(),
        None => return Selection::All,
    };
    let labels = chosen
        .iter()
        .map(|p| crate::scope::partition_label(p))
        .collect::<Vec<_>>()
        .join(", ");
    // Hive directories are partition columns; Iceberg partition fields
    // name a column only for identity transforms.
    let hive = s.dataset.meta.format == Format::Parquet;
    let mut rows = Vec::new();
    for p in &chosen {
        let Ok(serde_json::Value::Object(m)) = serde_json::from_str(p) else {
            return Selection::Unnamed(format!("partitions {labels}"));
        };
        let mut row = Vec::new();
        for (k, v) in m {
            // An Iceberg partition field is its source column's transform.
            let spec = s
                .dataset
                .meta
                .maintenance
                .partition_fields
                .iter()
                .find(|f| f.name == k);
            let field = match spec {
                Some(p) => s.dataset.fields.iter().find(|f| f.field_id == p.source_id),
                None => s.dataset.field_by_name(&k),
            };
            let unnamed = || {
                Selection::Unnamed(format!(
                    "partitions {labels} (field `{k}` is neither a column nor a time transform of one)"
                ))
            };
            if !(hive || field.is_some()) || v.is_array() || v.is_object() {
                return unnamed();
            }
            let logical = field
                .and_then(|f| f.logical_type.as_deref())
                .unwrap_or("")
                .to_ascii_lowercase();
            let column = match (spec, field) {
                (Some(_), Some(f)) => f.path.clone(),
                _ => k.clone(),
            };
            let transform = spec.map_or("identity", |p| {
                // Some writers spell them in the plural.
                p.transform.strip_suffix('s').unwrap_or(&p.transform)
            });
            let lit = match &v {
                serde_json::Value::Null => None,
                v if transform != "identity" => match time_range(transform, v, &logical) {
                    Some(l) => Some(l),
                    None => return unnamed(),
                },
                serde_json::Value::String(d)
                    if !hive
                        && logical.contains("date")
                        && chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").is_ok() =>
                {
                    Some(Lit::Raw(format!("DATE '{d}'")))
                }
                // Iceberg stores identity dates as days since the epoch.
                serde_json::Value::Number(n) if !hive && logical.contains("date") => {
                    let d = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).and_then(|e| {
                        e.checked_add_signed(chrono::Duration::days(n.as_i64().unwrap_or(0)))
                    });
                    match d {
                        Some(d) => Some(Lit::Raw(format!("DATE '{}'", d.format("%Y-%m-%d")))),
                        None => return unnamed(),
                    }
                }
                serde_json::Value::Number(_) if !hive && logical.contains("timestamp") => {
                    return unnamed();
                }
                other => Some(literal(other)),
            };
            row.push((column, lit));
        }
        rows.push(row);
    }
    Selection::Partitions { rows }
}

fn literal(v: &serde_json::Value) -> Lit {
    match v {
        serde_json::Value::String(s) => Lit::Str(s.clone()),
        serde_json::Value::Bool(b) => Lit::Raw(if *b { "TRUE" } else { "FALSE" }.into()),
        other => Lit::Raw(other.to_string()),
    }
}

/// `(k = v AND …) OR (…)` with identifiers quoted by `quote` and strings
/// by `string`.
///
/// Partition columns are top-level; a nested source column's path is
/// quoted by `quote`.
fn predicate(
    rows: &[Vec<(String, Option<Lit>)>],
    quote: impl Fn(&str) -> String,
    string: fn(&str) -> String,
) -> String {
    rows.iter()
        .map(|row| {
            let terms = row
                .iter()
                .map(|(k, v)| match v {
                    None => format!("{} IS NULL", quote(k)),
                    Some(Lit::Str(l)) => format!("{} = {}", quote(k), string(l)),
                    Some(Lit::Raw(l)) => format!("{} = {l}", quote(k)),
                    Some(Lit::Within(a, b)) => {
                        format!("{} >= {a} AND {} < {b}", quote(k), quote(k))
                    }
                })
                .collect::<Vec<_>>()
                .join(" AND ");
            format!("({terms})")
        })
        .collect::<Vec<_>>()
        .join(" OR ")
}

fn surgical_note(c: &str, proj: &Projection, sel: &Selection) -> String {
    let Some(sg) = &proj.surgical else {
        return match sel {
            Selection::Partitions { rows } => {
                format!("{c} Limited to {} partition(s) of the scope.\n", rows.len())
            }
            _ => String::new(),
        };
    };
    let mut h = format!(
        "{c} Surgical rewrite: {} of {} {} ({} files, {:.1}% of the bytes), best return first:\n",
        sg.selected.len(),
        sg.partitions,
        if sg.partitioned {
            "partitions"
        } else {
            "groups"
        },
        sg.selected_files,
        sg.share * 100.0
    );
    for r in sg.selected.iter().take(20) {
        h.push_str(&format!(
            "{c}   {}  {} bytes, return {:.3}\n",
            comment_line(&scrub(&r.label)),
            r.bytes,
            r.roi
        ));
    }
    if sg.selected.len() > 20 {
        h.push_str(&format!("{c}   … and {} more\n", sg.selected.len() - 20));
    }
    h
}

/// Render the script.
pub fn emit(
    dialect: Dialect,
    s: &Snapshot,
    plan: &SimPlan,
    proj: &Projection,
    opts: &ScriptOptions,
) -> Result<String> {
    // The projection's plan: what it was projected with, including a sort
    // by the query key a plan without one gets.
    let plan = &super::effective_plan(
        if plan.order_by.is_empty() {
            &proj.plan
        } else {
            plan
        },
        proj.surgical.as_ref(),
    );
    let fmt = s.dataset.meta.format;
    if plan.shuffle != (dialect == Dialect::Training) {
        return Err(CoreError::InvalidArgument(
            "a shuffled copy (--shuffle) is what the training script writes, and nothing else"
                .into(),
        ));
    }
    if dialect == Dialect::Training {
        if !opts.partitions.is_empty() {
            return Err(CoreError::InvalidArgument(
                "a shuffled copy holds the whole table: leave the scope out".into(),
            ));
        }
        let codec = written_codec(s).map(|c| match c.name.as_str() {
            "UNCOMPRESSED" => "none".to_string(),
            "LZ4_RAW" => "lz4".to_string(),
            n => n.to_ascii_lowercase(),
        });
        let mut out = header("#", s, proj, opts).replace(
            "these statements rewrite data and delete files.",
            "it writes a new copy.",
        );
        out.push_str(&super::shuffle::script(
            s,
            plan,
            &location(s)?,
            &opts.queries,
            codec.as_deref(),
        )?);
        return Ok(out);
    }
    if !opts.queries.is_empty() && dialect != Dialect::LanceMaintenance {
        return Err(CoreError::InvalidArgument(
            "only the Lance script measures queries: `corecut prove` compares the scans before and after the others".into(),
        ));
    }
    let target = plan.target_file_mb.max(1) << 20;
    let retention = opts.retention_hours.unwrap_or(168);
    let scanned = s.dataset.meta.scanned_at_ms;
    let grace_ms = (s.dataset.meta.orphan_grace_hours as i64).saturating_mul(3_600_000);
    let codec = plan.codec.clone().or_else(|| written_codec(s));
    let mut out = String::new();
    let sel = selection(s, proj, opts);
    let part_rows = match &sel {
        Selection::Partitions { rows } => rows.clone(),
        Selection::All => Vec::new(),
        // Never a statement that does more than what was projected.
        Selection::Unnamed(why) => {
            return Err(CoreError::InvalidArgument(format!(
                "no statement can be limited to what this plan rewrites: {why}. Plan a full rewrite of the table instead"
            )));
        }
    };
    match (dialect, fmt) {
        (Dialect::Duckdb, Format::Parquet) => {
            out.push_str(&duckdb_parquet(s, plan, proj, opts, &sel, codec.as_ref())?);
        }
        (Dialect::Iceberg | Dialect::Spark, Format::Iceberg) => {
            let table = need_table(opts)?;
            let parts: Vec<&str> = table.split('.').collect();
            let (catalog, ident) = if parts.len() >= 3 {
                (parts[0], parts[1..].join("."))
            } else {
                ("spark_catalog", table.to_string())
            };
            let tq = dotted(table, ident_bt);
            out.push_str(&header("--", s, proj, opts));
            out.push_str(&surgical_note("--", proj, &sel));
            out.push_str(&safety_preflight("--", s, retention));
            let mut props = vec![(
                "write.target-file-size-bytes".to_string(),
                target.to_string(),
            )];
            // Otherwise the table's own setting stands.
            if let Some(c) = &plan.codec {
                props.push((
                    "write.parquet.compression-codec".into(),
                    dialect_codec(Dialect::Iceberg, &c.name),
                ));
                if let Some(l) = c.level {
                    props.push(("write.parquet.compression-level".into(), l.to_string()));
                }
            }
            for b in &plan.bloom {
                props.push((
                    format!("write.parquet.bloom-filter-enabled.column.{b}"),
                    "true".into(),
                ));
            }
            out.push_str(&format!(
                "ALTER TABLE {tq} SET TBLPROPERTIES (\n{}\n);\n\n",
                props
                    .iter()
                    .map(|(k, v)| format!("  {} = {}", spark_str(k), spark_str(v)))
                    .collect::<Vec<_>>()
                    .join(",\n")
            ));
            let cat = ident_bt(catalog);
            let ident = dotted(&ident, bare_or_bt);
            let mut args = vec![format!("table => {}", spark_str(&ident))];
            if plan.order_by.is_empty() {
                args.push("strategy => 'binpack'".into());
            } else {
                args.push("strategy => 'sort'".into());
                let order = match plan.curve {
                    Curve::None => plan
                        .order_by
                        .iter()
                        .map(|c| format!("{} ASC NULLS LAST", iceberg_sort_ident(s, c)))
                        .collect::<Vec<_>>()
                        .join(", "),
                    _ => format!(
                        "zorder({})",
                        plan.order_by
                            .iter()
                            .map(|c| iceberg_sort_ident(s, c))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                };
                if plan.curve == Curve::Hilbert {
                    out.push_str("-- Iceberg supports Z-order, not Hilbert: using zorder().\n");
                }
                args.push(format!("sort_order => {}", spark_str(&order)));
            }
            if !part_rows.is_empty() {
                args.push(format!(
                    "where => {}",
                    spark_str(&predicate(
                        &part_rows,
                        |c| quote_path(s, c, ident_bt),
                        spark_str
                    ))
                ));
            }
            if largest_partition(s) > GROUP_LIMIT {
                out.push_str(
                    "-- Spark sorts at most 100 GB at a time (max-file-group-size-bytes): a larger partition is\n\
                     -- sorted in several runs, and a lookup opens a row group in each.\n",
                );
            }
            args.push(format!(
                "options => map('target-file-size-bytes', {}, 'rewrite-all', 'true')",
                spark_str(&target.to_string())
            ));
            out.push_str(&format!(
                "CALL {cat}.system.rewrite_data_files(\n  {}\n);\n",
                args.join(",\n  ")
            ));
            if s.assessment.totals.delete_files > 0 {
                out.push_str(&format!(
                    "\nCALL {cat}.system.rewrite_position_delete_files(table => {});\n",
                    spark_str(&ident)
                ));
            }
            // The table's own retention wins over a shorter one asked for.
            let m = &s.dataset.meta.maintenance;
            let keep_ms = m
                .snapshot_max_age_ms
                .unwrap_or(0)
                .max(retention.saturating_mul(3_600_000));
            out.push_str(&format!(
                "\nCALL {cat}.system.expire_snapshots(\n  table => {},\n  older_than => TIMESTAMP {},\n  retain_last => {}\n);\n",
                spark_str(&ident),
                spark_str(&format!(
                    "{} UTC",
                    iso(scanned.saturating_sub(i64::try_from(keep_ms).unwrap_or(i64::MAX)))
                )),
                m.min_snapshots.unwrap_or(1).max(1)
            ));
            if orphans_uncertain(s).is_none() && s.assessment.totals.orphan_bytes > 0 {
                // Spark refuses an interval under a day.
                let grace_ms = grace_ms.max(24 * 3_600_000);
                out.push_str(&format!(
                    "\nCALL {cat}.system.remove_orphan_files(\n  table => {},\n  older_than => TIMESTAMP {}\n);\n",
                    spark_str(&ident),
                    spark_str(&format!("{} UTC", iso(scanned.saturating_sub(grace_ms))))
                ));
            }
        }
        (Dialect::Spark, Format::Delta) => {
            out.push_str(&delta_spark(
                s, plan, proj, opts, &sel, &part_rows, retention,
            )?);
        }
        (Dialect::Duckdb, Format::Delta) => {
            let loc = location(s)?;
            out.push_str(&header("--", s, proj, opts));
            out.push_str(&surgical_note("--", proj, &sel));
            out.push_str(
                "-- DuckDB cannot rewrite a Delta table: these read-only queries verify the table\n\
                 -- before and after running the Spark script.\n",
            );
            let src = format!("delta_scan({})", sql_str(&loc));
            let filter = if part_rows.is_empty() {
                String::new()
            } else {
                format!(" WHERE {}", predicate(&part_rows, ident_dq, sql_str))
            };
            out.push_str("INSTALL delta;\nLOAD delta;\n");
            out.push_str(&format!(
                "SELECT count(*) AS live_rows FROM {src}{filter};\n"
            ));
            if let Some(k) = plan.order_by.first() {
                let col = quote_path(s, k, ident_dq);
                out.push_str(&format!(
                    "SELECT min({col}) AS min_key, max({col}) AS max_key, count(DISTINCT {col}) AS distinct_keys FROM {src}{filter};\n"
                ));
            }
        }
        (Dialect::LanceMaintenance, Format::Lance) => {
            out.push_str(&lance_python(s, plan, proj, opts, retention)?);
        }
        (Dialect::Spark, Format::Parquet) => {
            return Err(CoreError::InvalidArgument(
                "Spark scripts for plain Parquet were removed in 7.0: use duckdb, which sorts and splits each partition directory itself".into(),
            ));
        }
        (d, f) => {
            return Err(CoreError::InvalidArgument(format!(
                "the {d:?} dialect does not apply to {f:?} datasets (Parquet: duckdb; Iceberg: iceberg, spark; Delta: spark, duckdb; Lance: lance-maintenance)"
            )));
        }
    }
    Ok(out)
}

/// VACUUM's retention in hours: the plan's, never below the table's file
/// retention or the 7 days Spark enforces by default.
fn delta_vacuum_hours(s: &Snapshot, retention: u64) -> u64 {
    retention.max(s.dataset.meta.orphan_grace_hours).max(168)
}

/// The table's liquid clustering columns, by path.
fn delta_clustering(s: &Snapshot) -> Vec<String> {
    s.dataset
        .meta
        .table_keys
        .iter()
        .filter(|k| k.source == crate::keys::KeySource::Clustering)
        .filter_map(|k| {
            s.dataset
                .fields
                .iter()
                .find(|f| f.field_id == k.field_id)
                .map(|f| f.path.clone())
        })
        .collect()
}

/// Spark SQL for a Delta table: `OPTIMIZE` (with `ZORDER BY`, or
/// `CLUSTER BY` on a clustered table), `REORG … APPLY (PURGE)` for
/// deletion vectors, and `VACUUM`.
fn delta_spark(
    s: &Snapshot,
    plan: &SimPlan,
    proj: &Projection,
    opts: &ScriptOptions,
    sel: &Selection,
    part_rows: &[Vec<(String, Option<Lit>)>],
    retention: u64,
) -> Result<String> {
    // A catalog name when given, else the table by its path.
    let tq = match opts.table.as_deref().filter(|t| !t.trim().is_empty()) {
        Some(t) => dotted(t, ident_bt),
        None => format!("delta.{}", ident_bt(&location(s)?)),
    };
    let mut out = header("--", s, proj, opts);
    out.push_str(&surgical_note("--", proj, sel));
    out.push_str(&safety_preflight("--", s, retention));
    let codec = plan.codec.clone().or_else(|| written_codec(s));
    if let Some(c) = codec {
        out.push_str(&format!(
            "SET spark.sql.parquet.compression.codec = {};\n",
            dialect_codec(Dialect::Spark, &c.name)
        ));
    }
    out.push_str(&format!(
        "SET spark.databricks.delta.optimize.maxFileSize = {};\n\n",
        (plan.target_file_mb.max(1)) << 20
    ));
    let filter = if part_rows.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", predicate(part_rows, ident_bt, spark_str))
    };
    let cols = |c: &[String]| {
        c.iter()
            .map(|x| quote_path(s, x, ident_bt))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let clustering = delta_clustering(s);
    if !clustering.is_empty() {
        // Clustered tables take no partition predicate or ZORDER BY. Any
        // other order (a subset or reordering of the clustering included)
        // is a new clustering: OPTIMIZE alone keeps the old one.
        if !plan.order_by.is_empty() && plan.order_by != clustering {
            let dropped: Vec<&str> = clustering
                .iter()
                .filter(|c| !plan.order_by.iter().any(|p| p == *c))
                .map(String::as_str)
                .collect();
            if !dropped.is_empty() {
                out.push_str(&format!(
                    "-- Note: replaces existing clustering ({}); dropped: {}.\n",
                    clustering.join(", "),
                    dropped.join(", "),
                ));
            }
            out.push_str(&format!(
                "ALTER TABLE {tq} CLUSTER BY ({});\n",
                cols(&plan.order_by)
            ));
        }
        out.push_str(
            "-- FULL (Delta 3.3 or later) reclusters every file, as projected; without it OPTIMIZE\n\
             -- clusters new and changed files only.\n",
        );
        out.push_str(&format!("OPTIMIZE {tq} FULL;\n"));
    } else if plan.order_by.is_empty() {
        out.push_str(&format!("OPTIMIZE {tq}{filter};\n"));
    } else {
        if plan.curve != Curve::ZOrder {
            out.push_str("-- Delta orders data by Z-order only: ZORDER BY stands in for the planned order.\n");
        }
        out.push_str(&format!(
            "OPTIMIZE {tq}{filter} ZORDER BY ({});\n",
            cols(&plan.order_by)
        ));
    }
    let deleted: u64 = s.dataset.fragments.iter().map(|f| f.deleted_rows).sum();
    if deleted > 0 {
        out.push_str(&format!(
            "\n-- {deleted} rows are deleted through deletion vectors: rewrite the files that carry them.\nREORG TABLE {tq}{filter} APPLY (PURGE);\n"
        ));
    }
    if orphans_uncertain(s).is_none() {
        out.push_str(&format!(
            "\n-- Deletes only what the table let go of over {hours} hours ago: the files replaced\n-- above stay that long, and RESTORE TABLE … TO VERSION AS OF goes back to them.\nVACUUM {tq} RETAIN {hours} HOURS;\n",
            hours = delta_vacuum_hours(s, retention)
        ));
    }
    Ok(out)
}

/// What Spark rewrites (and sorts) at once by default.
const GROUP_LIMIT: u64 = 100 << 30;

fn largest_partition(s: &Snapshot) -> u64 {
    let parts = crate::rules::file_partitions(&s.dataset);
    let mut by: BTreeMap<&str, u64> = BTreeMap::new();
    for f in s.dataset.files.iter().filter(|f| f.is_live_data()) {
        *by.entry(parts.get(&f.file_id).map_or("", String::as_str))
            .or_default() += f.size_bytes;
    }
    by.into_values().max().unwrap_or(0)
}

/// DuckDB statements rewriting a Parquet directory tree beside itself: one
/// `COPY` per partition directory. `PARTITION_BY` would neither split files
/// nor keep rows sorted in them, and would respell the directories.
fn duckdb_parquet(
    s: &Snapshot,
    plan: &SimPlan,
    proj: &Projection,
    opts: &ScriptOptions,
    sel: &Selection,
    codec: Option<&super::CodecSpec>,
) -> Result<String> {
    let loc = location(s)?;
    let mut out = header("--", s, proj, opts);
    out.push_str(&surgical_note("--", proj, sel));
    out.push_str(
        "-- Needs DuckDB 2.0 or later: earlier versions do not keep rows sorted across the files of a COPY.\n\
         SELECT CASE WHEN version() < 'v2' THEN error('DuckDB 2.0 or later is needed') ELSE version() END AS duckdb;\n\n",
    );
    if plan.curve != Curve::None {
        out.push_str(
            "-- DuckDB has no Z-order/Hilbert function in core: ordering lexicographically.\n",
        );
    }
    let single = loc.to_ascii_lowercase().ends_with(".parquet");
    let dest = format!("{loc}_relayout");
    let mut dirs = if single {
        BTreeMap::from([(String::new(), (String::new(), 0))])
    } else {
        hive_dirs(s, &loc)
    };
    let nested = dirs.keys().any(|d| !d.is_empty());
    let chosen: Option<Vec<&String>> = match (&proj.surgical, sel) {
        (Some(sg), _) => Some(sg.selected.iter().map(|r| &r.partition).collect()),
        (None, Selection::Partitions { .. }) => Some(opts.partitions.iter().collect()),
        _ => None,
    };
    if let Some(c) = &chosen {
        dirs.retain(|_, (p, _)| c.contains(&&*p));
    }
    let glob = |root: &str, dir: &str| -> String {
        if root.to_ascii_lowercase().ends_with(".parquet") {
            sql_str(&no_glob(root))
        } else if dir.is_empty() {
            // Files beside the partition directories, or the whole tree.
            sql_str(&format!(
                "{}{}/*.parquet",
                no_glob(root),
                if nested { "" } else { "/**" }
            ))
        } else {
            sql_str(&format!(
                "{}/**/*.parquet",
                no_glob(&format!("{root}/{dir}"))
            ))
        }
    };
    // A partition column is constant in its directory, and may not be in
    // the files at all.
    let keys: Vec<String> = dirs
        .values()
        .filter_map(|(p, _)| serde_json::from_str::<serde_json::Value>(p).ok())
        .filter_map(|v| v.as_object().map(|m| m.keys().cloned().collect::<Vec<_>>()))
        .flatten()
        .collect();
    let order: Vec<String> = plan
        .order_by
        .iter()
        .filter(|c| !keys.contains(c))
        .map(|c| quote_path(s, c, ident_dq))
        .collect();
    let order = if order.is_empty() {
        String::new()
    } else {
        format!("\n  ORDER BY {}", order.join(", "))
    };
    let group_rows = super::row_group_rows(
        s,
        proj.after.data_bytes as f64,
        plan.target_file_mb.max(1) << 20,
    )
    .unwrap_or(super::DUCKDB_GROUP_ROWS);
    // COPY makes a directory, not the ones above it.
    if nested && !loc.contains("://") {
        let mut above = std::collections::BTreeSet::from([dest.clone()]);
        for d in dirs.keys() {
            for (i, _) in d.match_indices('/') {
                above.insert(format!("{dest}/{}", &d[..i]));
            }
        }
        out.push_str("-- The directories above the partitions, empty.\n");
        for d in above {
            out.push_str(&format!(
                "COPY (SELECT 1 WHERE false) TO {} (FORMAT parquet, FILE_SIZE_BYTES '1GiB', WRITE_EMPTY_FILE false, OVERWRITE_OR_IGNORE);\n",
                sql_str(&d)
            ));
        }
        out.push('\n');
    }
    for dir in dirs.keys() {
        let to = if dir.is_empty() {
            dest.clone()
        } else {
            format!("{dest}/{dir}")
        };
        out.push_str(&format!(
            "COPY (\n  SELECT * FROM read_parquet({}, union_by_name = true, hive_partitioning = false){order}\n) TO {} (FORMAT parquet, COMPRESSION {}{}, ROW_GROUP_SIZE {group_rows}, FILE_SIZE_BYTES '{}MiB'{});\n",
            glob(&loc, dir),
            sql_str(&to),
            codec.map_or("zstd".into(), |c| dialect_codec(Dialect::Duckdb, &c.name)),
            codec
                .and_then(|c| c.level)
                .map(|l| format!(", COMPRESSION_LEVEL {l}"))
                .unwrap_or_default(),
            plan.target_file_mb.max(1),
            // Files at the root are written after the directories above.
            if dir.is_empty() && nested { ", OVERWRITE_OR_IGNORE" } else { "" },
        ));
    }
    let read = |root: &str| {
        let files = if chosen.is_none() && !single {
            sql_str(&format!("{}/**/*.parquet", no_glob(root)))
        } else {
            format!(
                "[{}]",
                dirs.keys()
                    .map(|d| glob(root, d))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        format!("read_parquet({files}, union_by_name = true, hive_partitioning = false)")
    };
    let (before, after) = (
        read(&loc),
        if single {
            format!(
                "read_parquet({}, union_by_name = true, hive_partitioning = false)",
                sql_str(&format!("{}/*.parquet", no_glob(&dest)))
            )
        } else {
            read(&dest)
        },
    );
    out.push_str(&format!(
        "\n-- Check before replacing anything: the row counts are equal, and no column is listed below them.\n\
         SELECT\n  (SELECT count(*) FROM {before}) AS rows_before,\n  (SELECT count(*) FROM {after}) AS rows_after;\n\
         SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM {before})\n\
         EXCEPT\nSELECT column_name, column_type FROM (DESCRIBE SELECT * FROM {after});\n\n\
         -- Nothing is replaced by this script. When both checks pass: stop every writer, run them again,\n"
    ));
    out.push_str(&if chosen.is_some() {
        format!(
            "-- then for each partition directory above, move the original aside and the copy of {} in its\n\
             -- place, whole directory for whole directory (never file by file: both sets in one directory\n\
             -- duplicate every row). Delete the originals once readers are fine.\n",
            comment_line(&dest)
        )
    } else {
        format!(
            "-- then move the original aside and {} in its place as a whole (never file by file: both sets\n\
             -- in one directory duplicate every row). Delete the original once readers are fine.\n",
            comment_line(&dest)
        )
    });
    Ok(out)
}

/// Whether the Lance script can measure `query`.
pub fn measurable(ds: &crate::model::Dataset, query: &str) -> bool {
    lance_query(ds, query).is_ok()
}

/// A query of the user's as the Lance script runs it: `vector(col, k)` or a
/// filter.
fn lance_query(ds: &crate::model::Dataset, text: &str) -> Result<String> {
    let q = crate::workload::Query::parse(text)?;
    let known = |c: &str| {
        if ds.fields.iter().any(|f| f.path == c) {
            Ok(())
        } else {
            Err(CoreError::InvalidArgument(format!(
                "`{text}`: the table has no column `{c}`"
            )))
        }
    };
    let columns = match q.columns() {
        None => "None".to_string(),
        Some(v) => {
            v.iter().try_for_each(|c| known(c))?;
            format!(
                "[{}]",
                v.iter().map(|c| py_str(c)).collect::<Vec<_>>().join(", ")
            )
        }
    };
    let (kind, on, n) = if let Some(n) = q.takes() {
        // The run length takes the place of the filter.
        ("take", n.block.to_string(), n.rows.to_string())
    } else if let Some((c, k)) = q.nearest() {
        known(c)?;
        ("vector", py_str(c), k.to_string())
    } else if q.columns().is_some() {
        ("filter", py_str(&q.conditions(true)), "None".to_string())
    } else {
        ("filter", py_str(text), "None".to_string())
    };
    Ok(format!(
        "({}, \"{kind}\", {on}, {n}, {columns})",
        py_str(text)
    ))
}

/// The Python script that maintains a Lance dataset and proves it: it
/// measures the queries, runs `compact_files` and `optimize_indices`, and
/// measures again.
fn lance_python(
    s: &Snapshot,
    plan: &SimPlan,
    proj: &Projection,
    opts: &ScriptOptions,
    retention: u64,
) -> Result<String> {
    let loc = location(s)?;
    let target = super::lance::compaction(&s.dataset, plan.target_file_mb.max(1) << 20).target_rows;
    let path = |id: &i32| {
        s.dataset
            .fields
            .iter()
            .find(|f| f.field_id == *id)
            .map(|f| f.path.clone())
    };
    // One query per indexed column unless the user has some.
    let (mut values, mut vectors, mut other) = (Vec::new(), Vec::new(), Vec::new());
    if opts.queries.is_empty() {
        for i in &s.dataset.indices {
            let Some(col) = i.fields.first().and_then(path) else {
                continue;
            };
            let to = match super::funnel::scalar_index_type(&i.kind) {
                None => &mut vectors,
                Some("BTREE" | "BITMAP" | "ZONEMAP" | "BLOOMFILTER") => &mut values,
                Some(_) => &mut other,
            };
            if !to.contains(&col) {
                to.push(col);
            }
        }
    }
    // Embeddings no index holds: the script creates one for each.
    let missing: Vec<String> = crate::rules::unindexed_vectors(&s.dataset)
        .iter()
        .filter_map(|(id, _)| path(id))
        .collect();
    if opts.queries.is_empty() {
        for c in &missing {
            if !vectors.contains(c) {
                vectors.push(c.clone());
            }
        }
    }
    let list = |v: &[String]| v.iter().map(|c| py_str(c)).collect::<Vec<_>>().join(", ");
    let id: String = s
        .dataset
        .meta
        .dataset_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
        .collect();
    let mut out = header("#", s, proj, opts);
    out.push_str(&safety_preflight("#", s, retention));
    out.push_str(
        "# Needs pylance 15 or later. Pause writers: a commit in between makes the counts differ,\n\
         # and the cleanup below is then skipped.\n",
    );
    if !other.is_empty() {
        out.push_str(&format!(
            "# Not measured (no single value to look up): {}. Name a query with --query to measure them.\n",
            comment_line(&other.join(", "))
        ));
    }
    let queries = opts
        .queries
        .iter()
        .map(|q| Ok(format!("    {},\n", lance_query(&s.dataset, q)?)))
        .collect::<Result<String>>()?;
    out.push_str(&format!(
        "import json\nimport random\nimport sys\nfrom datetime import date, datetime, timedelta\n\nimport lance\n\n\
         URI = {}\n\
         DATASET_ID = {}\n\
         TARGET_ROWS = {target}\n\
         # (text, kind, filter, vector column or rows side by side, neighbours or rows, columns read)\n\
         QUERIES = [\n{queries}]\n\
         # Looked up by a value (or searched by a vector) taken from an existing row.\n\
         SAMPLE_VALUES = [{}]\n\
         SAMPLE_VECTORS = [{}]\n",
        py_str(&loc),
        py_str(&id),
        list(&values),
        list(&vectors),
    ));
    out.push_str(&format!(
        "# Vector columns without an index, which every search reads whole. Creating one reads\n\
         # the column once; take a column out if nobody searches it.\n\
         CREATE_INDEXES = [{}]\n\
         # The distance your searches use: L2, cosine or dot.\n\
         METRIC = \"L2\"\n",
        list(&missing)
    ));
    out.push_str(LANCE_BODY);
    out.push_str(&format!(
        "\n# Only now, and only versions older than the retention.\n\
         ds.cleanup_old_versions(\n    older_than=timedelta(hours={retention}), error_if_tagged_old_versions=False\n)\n"
    ));
    Ok(out)
}

const LANCE_BODY: &str = r#"

def existing(ds, column):
    """A value of `column` in the middle of the table, else any that is set."""
    rows = ds.count_rows()
    for at in (rows // 2, rows // 3, rows - 1, 0):
        value = ds.take([at], columns=[column]).column(0)[0].as_py()
        if value is not None:
            return value
    return None


def literal(value):
    """`value` in a Lance filter; None when it has no literal."""
    if isinstance(value, bool) or isinstance(value, int):
        return str(value).lower()
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, datetime):
        return "timestamp '" + value.isoformat(sep=" ") + "'"
    if isinstance(value, date):
        return "date '" + value.isoformat() + "'"
    return None


def quoted(column):
    return ".".join("`" + p + "`" for p in column.split("."))


def measure():
    """Bytes and requests of each query, on a dataset opened for it alone (no warm cache)."""
    out = []
    for text, kind, on, n, columns in QUERIES:
        ds = lance.dataset(URI)
        if kind == "take":
            rows = ds.count_rows()
            n = min(n, rows)
            block = min(on, n)
            starts = random.Random(0).sample(range(rows // block), n // block)
            ids = sorted(s * block + i for s in starts for i in range(block))
            ds.io_stats_incremental()
            ds.take(ids, columns=columns)
            s = ds.io_stats_incremental()
            out.append({"bytes_read": s.read_bytes, "iops": s.read_iops})
            continue
        stats = []
        kw = {"filter": on} if kind == "filter" else {
            "nearest": {"column": on, "q": VECTORS[on], "k": n}
        }
        ds.scanner(columns=columns, scan_stats_callback=stats.append, **kw).to_table()
        out.append({
            "bytes_read": sum(s.bytes_read for s in stats),
            "iops": sum(s.iops for s in stats),
        })
    return out


ds = lance.dataset(URI)
rows_before = ds.count_rows()
if rows_before == 0:
    sys.exit("the table has no rows: nothing to maintain")
for column in SAMPLE_VALUES:
    value = literal(existing(ds, column))
    if value is None:
        print("not measured:", column, "(no value to look up)")
    else:
        text = quoted(column) + " = " + value
        QUERIES.append((text, "filter", text, None, None))
for column in SAMPLE_VECTORS:
    QUERIES.append(("vector(" + column + ", 10)", "vector", column, 10, None))
VECTORS = {q[2]: existing(ds, q[2]) for q in QUERIES if q[1] == "vector"}
for c in [c for c, v in VECTORS.items() if v is None]:
    print("not measured:", c, "(no vector found)")
    QUERIES = [q for q in QUERIES if q[1] != "vector" or q[2] != c]

before = measure()

ds = lance.dataset(URI)
ds.optimize.compact_files(target_rows_per_fragment=TARGET_ROWS, materialize_deletions=True)
ds = lance.dataset(URI)
ds.optimize.optimize_indices()
for column in CREATE_INDEXES:
    ds = lance.dataset(URI)
    rows, dims = ds.count_rows(), len(existing(ds, column) or [])
    # A partition per 4,096 rows, and a byte per 16 dimensions (8 if short).
    # The codes need 256 rows to learn from: fewer are quicker to search whole.
    if rows < 256 or not dims:
        continue
    part = next(d for d in (16, 8, 4, 2, 1) if dims % d == 0 and dims // d >= 4)
    ds.create_index(
        column,
        "IVF_PQ",
        metric=METRIC,
        num_partitions=max(1, min(rows // 4096, 4096)),
        num_sub_vectors=dims // part,
    )

ds = lance.dataset(URI)
rows_after = ds.count_rows()
after = measure()

report = {
    "schema": "corecut.lance-measured/v1",
    "dataset_id": DATASET_ID,
    "queries": [
        {"text": q[0], "before": b, "after": a} for q, b, a in zip(QUERIES, before, after)
    ],
    "rows_before": rows_before,
    "rows_after": rows_after,
}
path = "corecut-measured-" + DATASET_ID + ".json"
with open(path, "w", encoding="utf-8") as f:
    json.dump(report, f, indent=2)

print(f"{'bytes before':>14} {'after':>14} {'iops before':>12} {'after':>8}  query")
for q in report["queries"]:
    b, a = q["before"], q["after"]
    print(f"{b['bytes_read']:>14} {a['bytes_read']:>14} {b['iops']:>12} {a['iops']:>8}  {q['text']}")
print("rows", rows_before, "->", rows_after, "| written to", path)
if rows_after != rows_before:
    sys.exit("the row count changed (another writer?): old versions are kept, check before cleaning up")
"#;

#[cfg(test)]
mod spark_quoting {
    use super::*;

    /// What Spark's lexer reads as the content of the literal starting at
    /// `s[0]`, and where it ends: backslash escapes the next character.
    fn spark_literal(s: &str) -> (String, usize) {
        let b: Vec<char> = s.chars().collect();
        assert_eq!(b[0], '\'');
        let (mut out, mut i) = (String::new(), 1);
        while i < b.len() {
            match b[i] {
                '\\' => {
                    out.push(b[i + 1]);
                    i += 2;
                }
                '\'' => return (out, i + 1),
                c => {
                    out.push(c);
                    i += 1;
                }
            }
        }
        panic!("unterminated literal in {s}")
    }

    #[test]
    fn hostile_partition_values_stay_inside_their_literal() {
        let evil = r"1) --\'); DROP TABLE prod.db.t; --";
        let rows = vec![vec![("customer".to_string(), Some(Lit::Str(evil.into())))]];
        let inner = predicate(&rows, ident_bt, spark_str);
        let outer = spark_str(&inner);
        // The outer literal ends where the line does: nothing after it.
        let (content, end) = spark_literal(&outer);
        assert_eq!(end, outer.chars().count(), "{outer}");
        assert_eq!(content, inner);
        // And the inner literal holds exactly the value.
        let at = inner.find('\'').unwrap();
        let (value, _) = spark_literal(&inner[at..]);
        assert_eq!(value, evil);
        let ob = spark_str("O'Brien");
        assert_eq!(spark_literal(&ob).0, "O'Brien");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escaping() {
        assert_eq!(sql_str("a'b"), "'a''b'");
        // Spark: backslash escapes; `''` is not an escaped quote there.
        assert_eq!(spark_str("a'b"), r"'a\'b'");
        assert_eq!(spark_str(r"x\'); DROP"), r"'x\\\'); DROP'");
        assert_eq!(ident_dq("a\"b"), "\"a\"\"b\"");
        assert_eq!(ident_bt("a`b"), "`a``b`");
        assert_eq!(py_str("a\"b\n"), "\"a\\\"b\\n\"");
        assert_eq!(dotted("c.d.t", ident_bt), "`c`.`d`.`t`");
        assert!("sql".parse::<Dialect>().is_err());
    }

    #[test]
    fn written_codec_rejects_unknown_or_hostile_names() {
        for bad in [
            "zstd; DROP TABLE x; --",
            "ZSTD'); SELECT 1; --",
            "zstd",
            "",
            "UNKNOWN",
        ] {
            assert_eq!(canonical_codec(bad), None, "{bad}");
        }
        assert_eq!(canonical_codec("LZ4"), Some("LZ4_RAW"));
        assert_eq!(canonical_codec("LZO"), Some("LZ4_RAW"));
        assert_eq!(canonical_codec("ZSTD"), Some("ZSTD"));
        assert_eq!(canonical_codec("SNAPPY"), Some("SNAPPY"));
        assert_eq!(canonical_codec("UNCOMPRESSED"), Some("UNCOMPRESSED"));
    }
}
