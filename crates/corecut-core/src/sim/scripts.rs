//! Maintenance scripts (spec §7.3). Every identifier and literal is escaped
//! for its dialect; locations pass through [`crate::redact::scrub`].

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
    Trino,
    LanceMaintenance,
}

impl std::str::FromStr for Dialect {
    type Err = CoreError;
    fn from_str(s: &str) -> Result<Self> {
        match s.to_ascii_lowercase().as_str() {
            "duckdb" => Ok(Self::Duckdb),
            "spark" | "pyspark" => Ok(Self::Spark),
            "iceberg" => Ok(Self::Iceberg),
            "trino" => Ok(Self::Trino),
            "lance" | "lance-maintenance" => Ok(Self::LanceMaintenance),
            _ => Err(CoreError::InvalidArgument(format!(
                "unknown dialect `{s}` (duckdb|spark|iceberg|trino|lance-maintenance)"
            ))),
        }
    }
}

/// Extra inputs for scripts.
#[derive(Debug, Clone, Default)]
pub struct ScriptOptions {
    /// Catalog identifier, e.g. `prod.db.events` (Iceberg/Trino).
    pub table: Option<String>,
    /// Snapshot retention for expiry, in hours (default 168).
    pub retention_hours: Option<u64>,
    /// The CLI command that reproduces this script (scrubbed again here).
    pub repro: Option<String>,
    /// Partitions (JSON) the statements are limited to when the plan is not
    /// surgical: the partition a scope selects.
    pub partitions: Vec<String>,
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
        (Dialect::Spark, Format::Parquet) => c(true, true, &[], true),
        (Dialect::Iceberg | Dialect::Spark, Format::Iceberg) => {
            c(true, true, &[Curve::ZOrder], true)
        }
        (Dialect::Trino, Format::Iceberg) => c(true, true, &[], false),
        // Liquid clustering orders by a Hilbert curve; otherwise
        // OPTIMIZE … ZORDER BY stands in for any order.
        (Dialect::Spark, Format::Delta) if !delta_clustering(s).is_empty() => {
            c(true, false, &[Curve::Hilbert], false)
        }
        (Dialect::Spark, Format::Delta) => c(true, false, &[Curve::ZOrder], false),
        (Dialect::LanceMaintenance, Format::Lance) => c(true, true, &[], false),
        _ => Capabilities::default(),
    }
}

/// `'…'` with quotes doubled (ANSI: DuckDB, Trino).
pub fn sql_str(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// A Spark SQL string literal (Spark and Iceberg procedures): backslash is
/// the escape character there and `''` is two adjacent literals, not an
/// escaped quote, so both are escaped with a backslash.
pub fn spark_str(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// `"…"` with quotes doubled (DuckDB, Trino).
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

/// An Iceberg `sort_order` term: each segment quoted only when it has
/// characters outside `[A-Za-z0-9_]`.
fn iceberg_sort_ident(s: &Snapshot, c: &str) -> String {
    segments(s, c)
        .iter()
        .map(|x| {
            if !x.is_empty() && x.chars().all(|ch| ch.is_ascii_alphanumeric() || ch == '_') {
                x.clone()
            } else {
                ident_bt(x)
            }
        })
        .collect::<Vec<_>>()
        .join(".")
}

/// Dialect-valid codec name.
fn dialect_codec(dialect: Dialect, name: &str) -> String {
    match dialect {
        Dialect::Trino => match name {
            "UNCOMPRESSED" => "NONE".into(),
            "LZ4_RAW" => "LZ4".into(),
            other => other.to_string(),
        },
        Dialect::Iceberg | Dialect::Spark => match name {
            "LZ4_RAW" => "lz4".into(),
            other => other.to_ascii_lowercase(),
        },
        Dialect::Duckdb => name.to_ascii_lowercase(),
        Dialect::LanceMaintenance => name.to_ascii_lowercase(),
    }
}

/// Hive partition columns present on a Parquet dataset (preserving full-table
/// partitioning when rewriting the whole table).
fn hive_partition_keys(s: &Snapshot) -> Vec<String> {
    if s.dataset.meta.format != Format::Parquet {
        return Vec::new();
    }
    let mut keys = Vec::new();
    for fr in &s.dataset.fragments {
        if let Some(p) = &fr.partition
            && let Ok(serde_json::Value::Object(m)) = serde_json::from_str::<serde_json::Value>(p)
        {
            for k in m.keys() {
                if !keys.contains(k) {
                    keys.push(k.clone());
                }
            }
        }
    }
    keys
}

/// Safety pre-flight warnings emitted before destructive maintenance steps.
fn safety_preflight(c: &str, s: &Snapshot, retention_hours: u64) -> String {
    use crate::model::{OrphanAnalysis, ProbeStatus};
    let mut out = String::new();
    let t = &s.assessment.totals;
    // Lance cleanup has no orphan step to omit.
    if s.dataset.meta.orphan_analysis != OrphanAnalysis::Enabled
        && s.dataset.meta.format == Format::Delta
    {
        out.push_str(&format!(
            "{c} SAFETY: orphan analysis was not enabled or complete during this scan; VACUUM is omitted.\n\
             {c}         Re-scan with orphan listing enabled before vacuuming.\n"
        ));
    } else if s.dataset.meta.orphan_analysis != OrphanAnalysis::Enabled
        && s.dataset.meta.format != crate::model::Format::Lance
    {
        out.push_str(&format!(
            "{c} SAFETY: orphan analysis was not enabled or complete during this scan; remove_orphan_files is omitted.\n\
             {c}         Re-scan with orphan listing enabled before removing orphan files.\n"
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
        keys: Vec<String>,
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
}

fn selection(s: &Snapshot, proj: &Projection, opts: &ScriptOptions) -> Selection {
    let chosen: Vec<String> = match &proj.surgical {
        Some(sg) if !sg.partitioned => {
            return Selection::Unnamed(format!(
                "the {} dirty files are not partition-aligned, so no WHERE clause names them",
                sg.selected_files
            ));
        }
        Some(sg) => sg.selected.iter().map(|r| r.partition.clone()).collect(),
        None if opts.partitions.iter().any(|p| !p.is_empty()) => opts.partitions.clone(),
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
    let mut keys: Vec<String> = Vec::new();
    let mut rows = Vec::new();
    for p in &chosen {
        let Ok(serde_json::Value::Object(m)) = serde_json::from_str(p) else {
            return Selection::Unnamed(format!("partitions {labels}"));
        };
        let mut row = Vec::new();
        for (k, v) in m {
            let field = s.dataset.field_by_name(&k);
            let unnamed = || {
                Selection::Unnamed(format!(
                    "partitions {labels} (field `{k}` is not an identity partition column)"
                ))
            };
            if !(hive || field.is_some()) || v.is_array() || v.is_object() {
                return unnamed();
            }
            let logical = field
                .and_then(|f| f.logical_type.as_deref())
                .unwrap_or("")
                .to_ascii_lowercase();
            let lit = match &v {
                serde_json::Value::Null => None,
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
            if !keys.contains(&k) {
                keys.push(k.clone());
            }
            row.push((k, lit));
        }
        rows.push(row);
    }
    Selection::Partitions { keys, rows }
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
fn predicate(
    rows: &[Vec<(String, Option<Lit>)>],
    quote: fn(&str) -> String,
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
            Selection::Partitions { rows, .. } => {
                format!("{c} Limited to {} partition(s) of the scope.\n", rows.len())
            }
            Selection::Unnamed(why) => {
                format!(
                    "{c} {}: the statements below rewrite the whole table.\n",
                    comment_line(why)
                )
            }
            Selection::All => String::new(),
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
    if let Selection::Unnamed(why) = sel {
        h.push_str(&format!(
            "{c} {}: the statements below rewrite the whole table.\n",
            comment_line(why)
        ));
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
    // Files the rewritten part ends up in.
    let files_after = proj
        .surgical
        .as_ref()
        .map_or(proj.after.files, |g| g.files_after.max(1));
    let fmt = s.dataset.meta.format;
    let target = plan.target_file_mb.max(1) << 20;
    let retention = opts.retention_hours.unwrap_or(168);
    let scanned = s.dataset.meta.scanned_at_ms;
    let grace_ms = (s.dataset.meta.orphan_grace_hours as i64).saturating_mul(3_600_000);
    let t = &s.assessment.totals;
    let codec = plan.codec.clone().unwrap_or(super::CodecSpec {
        name: "ZSTD".into(),
        level: Some(3),
    });
    let mut out = String::new();
    let sel = selection(s, proj, opts);
    let (mut part_keys, part_rows) = match &sel {
        Selection::Partitions { keys, rows } => (keys.clone(), rows.clone()),
        _ => (Vec::new(), Vec::new()),
    };
    if part_keys.is_empty() && fmt == Format::Parquet {
        part_keys = hive_partition_keys(s);
    }
    let orphans_safe = s.dataset.meta.orphan_analysis == crate::model::OrphanAnalysis::Enabled;
    match (dialect, fmt) {
        (Dialect::Duckdb, Format::Parquet) => {
            let loc = location(s)?;
            out.push_str(&header("--", s, proj, opts));
            out.push_str(&surgical_note("--", proj, &sel));
            if plan.curve != Curve::None {
                out.push_str("-- DuckDB has no Z-order/Hilbert function in core: ordering lexicographically.\n");
            }
            let order = if plan.order_by.is_empty() {
                String::new()
            } else {
                format!(
                    "\n  ORDER BY {}",
                    plan.order_by
                        .iter()
                        .map(|c| quote_path(s, c, ident_dq))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            };
            let filter = if part_rows.is_empty() {
                String::new()
            } else {
                format!("\n  WHERE {}", predicate(&part_rows, ident_dq, sql_str))
            };
            let partition_by = if part_keys.is_empty() {
                String::new()
            } else {
                format!(
                    "  PARTITION_BY ({}),\n",
                    part_keys
                        .iter()
                        .map(|k| ident_dq(k))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            };
            let src = if loc.to_ascii_lowercase().ends_with(".parquet") {
                loc.clone()
            } else {
                format!("{loc}/**/*.parquet")
            };
            out.push_str(&format!(
                "COPY (\n  SELECT * FROM read_parquet({}, hive_partitioning = true){filter}{order}\n) TO {} (\n  FORMAT parquet,\n{partition_by}  COMPRESSION {},\n{}  ROW_GROUP_SIZE 1048576,\n  FILE_SIZE_BYTES {}\n);\n",
                sql_str(&src),
                sql_str(&format!("{loc}_relayout")),
                dialect_codec(Dialect::Duckdb, &codec.name),
                codec.level.map(|l| format!("  COMPRESSION_LEVEL {l},\n")).unwrap_or_default(),
                sql_str(&format!("{}MB", plan.target_file_mb))
            ));
            if !part_rows.is_empty() {
                out.push_str(
                    "-- Then replace each listed partition directory with its rewritten copy.\n",
                );
            }
        }
        (Dialect::Spark, Format::Parquet) => {
            let loc = location(s)?;
            out.push_str(&header("#", s, proj, opts));
            out.push_str("from pyspark.sql import SparkSession, functions as F\n\nspark = SparkSession.builder.getOrCreate()\n");
            out.push_str(&surgical_note("#", proj, &sel));
            out.push_str(&format!("df = spark.read.parquet({})\n", py_str(&loc)));
            if !part_rows.is_empty() {
                out.push_str(&format!(
                    "df = df.where({})\n",
                    py_str(&predicate(&part_rows, ident_bt, spark_str))
                ));
            }
            if !plan.order_by.is_empty() {
                let cols = plan
                    .order_by
                    .iter()
                    .map(|c| format!("F.col({})", py_str(&quote_path(s, c, ident_bt))))
                    .collect::<Vec<_>>()
                    .join(", ");
                if plan.curve != Curve::None {
                    out.push_str("# Spark has no built-in space-filling curve: range-partitioning lexicographically.\n");
                }
                out.push_str(&format!(
                    "df = df.repartitionByRange({}, {cols}).sortWithinPartitions({cols})\n",
                    files_after.max(1)
                ));
            }
            out.push_str(&format!(
                "writer = df.write.option(\"compression\", {})\n",
                py_str(&dialect_codec(Dialect::Spark, &codec.name))
            ));
            for b in &plan.bloom {
                out.push_str(&format!(
                    "writer = writer.option({}, \"true\")\n",
                    py_str(&format!("parquet.bloom.filter.enabled#{b}"))
                ));
            }
            if !part_keys.is_empty() {
                out.push_str(&format!(
                    "writer = writer.partitionBy({})\n",
                    part_keys
                        .iter()
                        .map(|k| py_str(k))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            out.push_str(&format!(
                "writer.mode(\"errorifexists\").parquet({})\n",
                py_str(&format!("{loc}_relayout"))
            ));
            if !part_rows.is_empty() {
                out.push_str(
                    "# Then replace each listed partition directory with its rewritten copy.\n",
                );
            }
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
            let mut props = vec![
                (
                    "write.parquet.compression-codec".to_string(),
                    dialect_codec(Dialect::Iceberg, &codec.name),
                ),
                ("write.target-file-size-bytes".into(), target.to_string()),
            ];
            if let Some(l) = codec.level {
                props.push(("write.parquet.compression-level".into(), l.to_string()));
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
                    spark_str(&predicate(&part_rows, ident_bt, spark_str))
                ));
            }
            args.push(format!(
                "options => map('target-file-size-bytes', {}, 'rewrite-all', 'true')",
                spark_str(&target.to_string())
            ));
            out.push_str(&format!(
                "CALL {cat}.system.rewrite_data_files(\n  {}\n);\n",
                args.join(",\n  ")
            ));
            if t.delete_files > 0 {
                out.push_str(&format!(
                    "\nCALL {cat}.system.rewrite_position_delete_files(table => {});\n",
                    spark_str(&ident)
                ));
            }
            out.push_str(&format!(
                "\nCALL {cat}.system.expire_snapshots(\n  table => {},\n  older_than => TIMESTAMP {},\n  retain_last => 1\n);\n",
                spark_str(&ident),
                spark_str(&iso(scanned.saturating_sub((retention as i64).saturating_mul(3_600_000))))
            ));
            if orphans_safe {
                out.push_str(&format!(
                    "\nCALL {cat}.system.remove_orphan_files(\n  table => {},\n  older_than => TIMESTAMP {}\n);\n",
                    spark_str(&ident),
                    spark_str(&iso(scanned.saturating_sub(grace_ms)))
                ));
            }
        }
        (Dialect::Trino, Format::Iceberg) => {
            let table = need_table(opts)?;
            let tq = dotted(table, ident_dq);
            let catalog = table.split('.').next().unwrap_or_default();
            out.push_str(&header("--", s, proj, opts));
            out.push_str(&surgical_note("--", proj, &sel));
            out.push_str(&safety_preflight("--", s, retention));
            out.push_str(&format!(
                "SET SESSION {}.compression_codec = {};\n",
                ident_dq(catalog),
                sql_str(&dialect_codec(Dialect::Trino, &codec.name))
            ));
            if !plan.order_by.is_empty() {
                if plan.curve != Curve::None {
                    out.push_str(
                        "-- Trino sorts lexicographically (sorted_by); curves are not available.\n",
                    );
                }
                out.push_str(&format!(
                    "ALTER TABLE {tq} SET PROPERTIES sorted_by = ARRAY[{}];\n",
                    plan.order_by
                        .iter()
                        .map(|c| sql_str(c))
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            out.push_str(&format!(
                "SET SESSION {}.target_max_file_size = {};\n",
                ident_dq(catalog),
                sql_str(&format!("{}MB", plan.target_file_mb))
            ));
            // optimize rewrites only files *smaller* than the threshold: a
            // sort or codec change must reach every file, however large.
            let rewrite_all = !plan.order_by.is_empty() || plan.codec.is_some();
            let threshold_mb = if rewrite_all {
                let largest = s
                    .dataset
                    .files
                    .iter()
                    .filter(|f| f.is_live_data())
                    .map(|f| f.size_bytes)
                    .max()
                    .unwrap_or(0);
                (largest >> 20)
                    .saturating_add(1)
                    .max(plan.target_file_mb.saturating_mul(2))
            } else {
                plan.target_file_mb
            };
            out.push_str(&format!(
                "ALTER TABLE {tq} EXECUTE optimize(file_size_threshold => {}){};\n",
                sql_str(&format!("{threshold_mb}MB")),
                if part_rows.is_empty() {
                    String::new()
                } else {
                    format!("\n  WHERE {}", predicate(&part_rows, ident_dq, sql_str))
                }
            ));
            out.push_str(&format!(
                "ALTER TABLE {tq} EXECUTE expire_snapshots(retention_threshold => {});\n",
                sql_str(&format!("{retention}h"))
            ));
            if orphans_safe {
                out.push_str(&format!(
                    "ALTER TABLE {tq} EXECUTE remove_orphan_files(retention_threshold => {});\n",
                    // Trino refuses a threshold below its
                    // `iceberg.remove-orphan-files.min-retention` (7 days).
                    sql_str(&format!("{}h", s.dataset.meta.orphan_grace_hours.max(168)))
                ));
            }
        }
        (Dialect::Spark, Format::Delta) => {
            out.push_str(&delta_spark(
                s, plan, proj, opts, &sel, &part_rows, retention,
            )?);
        }
        (Dialect::Trino, Format::Delta) => {
            let table = need_table(opts)?;
            let tq = dotted(table, ident_dq);
            let parts: Vec<&str> = table.split('.').collect();
            if parts.len() < 3 {
                return Err(CoreError::InvalidArgument(
                    "pass --table <catalog>.<schema>.<table> for Trino".into(),
                ));
            }
            let catalog = parts[0];
            out.push_str(&header("--", s, proj, opts));
            out.push_str(&surgical_note("--", proj, &sel));
            out.push_str(&safety_preflight("--", s, retention));
            out.push_str(&format!(
                "SET SESSION {}.compression_codec = {};\n",
                ident_dq(catalog),
                sql_str(&dialect_codec(Dialect::Trino, &codec.name))
            ));
            if !plan.order_by.is_empty() {
                out.push_str("-- Trino's Delta connector cannot cluster or Z-order: optimize only compacts.\n");
            }
            out.push_str(&format!(
                "SET SESSION {}.target_max_file_size = {};\n",
                ident_dq(catalog),
                sql_str(&format!("{}MB", plan.target_file_mb))
            ));
            // optimize rewrites only files smaller than the threshold.
            let threshold_mb = if plan.codec.is_some() {
                let largest = s
                    .dataset
                    .files
                    .iter()
                    .filter(|f| f.is_live_data())
                    .map(|f| f.size_bytes)
                    .max()
                    .unwrap_or(0);
                (largest >> 20)
                    .saturating_add(1)
                    .max(plan.target_file_mb.saturating_mul(2))
            } else {
                plan.target_file_mb
            };
            out.push_str(&format!(
                "ALTER TABLE {tq} EXECUTE optimize(file_size_threshold => {}){};\n",
                sql_str(&format!("{threshold_mb}MB")),
                if part_rows.is_empty() {
                    String::new()
                } else {
                    format!("\n  WHERE {}", predicate(&part_rows, ident_dq, sql_str))
                }
            ));
            if orphans_safe {
                let schema = parts[1..parts.len() - 1].join(".");
                out.push_str(&format!(
                    "CALL {}.system.vacuum({}, {}, {});\n",
                    ident_dq(catalog),
                    sql_str(&schema),
                    sql_str(parts[parts.len() - 1]),
                    // Trino refuses less than `delta.vacuum.min-retention` (7 days).
                    sql_str(&format!("{}h", delta_vacuum_hours(s, retention)))
                ));
            }
        }
        (Dialect::Duckdb, Format::Delta) => {
            let loc = location(s)?;
            out.push_str(&header("--", s, proj, opts));
            out.push_str(&surgical_note("--", proj, &sel));
            out.push_str(
                "-- DuckDB cannot rewrite a Delta table: these read-only queries verify the table\n\
                 -- before and after running the Spark or Trino script.\n",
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
            let loc = location(s)?;
            out.push_str(&header("#", s, proj, opts));
            out.push_str(&surgical_note("#", proj, &sel));
            out.push_str(&safety_preflight("#", s, retention));
            let rows_per_fragment = (t.rows / proj.after.files.max(1)).max(1);
            out.push_str("from datetime import timedelta\n\nimport lance\n\n");
            out.push_str(&format!("ds = lance.dataset({})\n", py_str(&loc)));
            if plan.order_by.is_empty() {
                out.push_str(&format!(
                    "ds.optimize.compact_files(\n    target_rows_per_fragment={rows_per_fragment},\n    materialize_deletions=True,\n)\n"
                ));
                if !s.dataset.indices.is_empty() {
                    out.push_str("ds.optimize.optimize_indices()\n");
                }
            } else {
                // The sorted overwrite already rewrites every fragment at the
                // target size; compacting afterwards would rewrite it twice.
                out.push_str(&format!(
                    "# Lance compaction does not sort. Re-writing sorted loads the table into memory:\n\
                     table = ds.to_table().sort_by([{}])\n\
                     ds = lance.write_dataset(table, {}, mode=\"overwrite\", max_rows_per_file={rows_per_fragment})\n",
                    plan.order_by.iter().map(|c| format!("({}, \"ascending\")", py_str(c))).collect::<Vec<_>>().join(", "),
                    py_str(&loc)
                ));
                out.push_str(&lance_reindex(s));
            }
            out.push_str(&format!(
                "ds.cleanup_old_versions(older_than=timedelta(hours={retention}))\n"
            ));
        }
        (d, f) => {
            return Err(CoreError::InvalidArgument(format!(
                "the {d:?} dialect does not apply to {f:?} datasets (Parquet: duckdb, spark; Iceberg: iceberg, spark, trino; Delta: spark, trino, duckdb; Lance: lance-maintenance)"
            )));
        }
    }
    Ok(out)
}

/// VACUUM's retention in hours: the plan's, never below the table's file
/// retention or the 7 days Spark and Trino enforce by default.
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
    let codec = plan.codec.clone().unwrap_or(super::CodecSpec {
        name: "ZSTD".into(),
        level: Some(3),
    });
    out.push_str(&format!(
        "SET spark.sql.parquet.compression.codec = {};\n",
        dialect_codec(Dialect::Spark, &codec.name)
    ));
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
            out.push_str(&format!(
                "ALTER TABLE {tq} CLUSTER BY ({});\n",
                cols(&plan.order_by)
            ));
            out.push_str("-- OPTIMIZE clusters new and changed files; OPTIMIZE ... FULL (Delta 3.3+) reclusters every file.\n");
        }
        out.push_str(&format!("OPTIMIZE {tq};\n"));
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
    if s.dataset.meta.orphan_analysis == crate::model::OrphanAnalysis::Enabled {
        out.push_str(&format!(
            "\nVACUUM {tq} RETAIN {} HOURS;\n",
            delta_vacuum_hours(s, retention)
        ));
    }
    Ok(out)
}

/// Statements re-creating a Lance dataset's indexes after a sorted
/// overwrite, which does not carry them over: scalar indexes by type,
/// vector indexes (which need their training parameters) as a comment.
fn lance_reindex(s: &Snapshot) -> String {
    let mut out = String::new();
    let path = |id: &i32| {
        s.dataset
            .fields
            .iter()
            .find(|f| f.field_id == *id)
            .map(|f| f.path.clone())
    };
    let mut vector = 0;
    for i in &s.dataset.indices {
        let (Some(t), [f]) = (
            super::funnel::scalar_index_type(&i.kind),
            i.fields.as_slice(),
        ) else {
            vector += 1;
            continue;
        };
        let Some(col) = path(f) else {
            vector += 1;
            continue;
        };
        out.push_str(&format!(
            "ds.create_scalar_index({}, index_type={}, name={})\n",
            py_str(&col),
            py_str(t),
            py_str(&i.name)
        ));
    }
    if vector > 0 {
        out.push_str(&format!(
            "# The overwrite does not carry the {vector} other index(es) over (vector or\n\
             # multi-column): re-create them with ds.create_index and their parameters.\n"
        ));
    }
    out
}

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
}
