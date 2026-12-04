//! Read-only SQL over an archive in a private in-memory DuckDB (spec §8.2).
//!
//! Tables are loaded from the archive's decoded Arrow batches, then the
//! session is sealed: external access and extension loading are disabled,
//! resource limits are set and the configuration is locked. Each query runs
//! under a watchdog that interrupts it at the time limit.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use arrow_array::{Array, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::DataType;
use duckdb::Connection;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::archive::Archive;
use crate::archive::Snapshot;
use crate::archive::tables::{self, TableSpec};
use crate::error::{CoreError, Result};
use crate::scope::Scope;

/// Who the session serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exposure {
    /// CLI / GUI: every column.
    Full,
    /// MCP: no raw statistic values and no partition values.
    Agent,
}

/// Session limits.
#[derive(Debug, Clone)]
pub struct SandboxOptions {
    pub exposure: Exposure,
    pub memory_limit: String,
    pub threads: u32,
    pub timeout: Duration,
    pub max_rows: usize,
}

impl Default for SandboxOptions {
    fn default() -> Self {
        Self {
            exposure: Exposure::Full,
            memory_limit: "512MB".into(),
            threads: 2,
            timeout: Duration::from_secs(10),
            max_rows: 10_000,
        }
    }
}

/// A query result as JSON-ready rows.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub types: Vec<String>,
    pub rows: Vec<Vec<Value>>,
    pub truncated: bool,
    pub elapsed_ms: u64,
}

/// A sealed DuckDB session over one archive.
pub struct SandboxSession {
    conn: Connection,
    opts: SandboxOptions,
}

impl std::fmt::Debug for SandboxSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SandboxSession")
            .field("exposure", &self.opts.exposure)
            .finish()
    }
}

fn duck_type(t: &DataType) -> Result<String> {
    Ok(match t {
        DataType::Utf8 => "VARCHAR".into(),
        DataType::Int32 => "INTEGER".into(),
        DataType::UInt32 => "UINTEGER".into(),
        DataType::Int64 => "BIGINT".into(),
        DataType::UInt64 => "UBIGINT".into(),
        DataType::Float64 => "DOUBLE".into(),
        DataType::Boolean => "BOOLEAN".into(),
        DataType::Binary => "BLOB".into(),
        DataType::List(f) => format!("{}[]", duck_type(f.data_type())?),
        other => return Err(CoreError::Sql(format!("unsupported column type {other}"))),
    })
}

fn sql_err(e: duckdb::Error) -> CoreError {
    let msg = crate::redact::scrub(&e.to_string());
    let lower = msg.to_ascii_lowercase();
    if lower.contains("permission error")
        || lower.contains("disabled by configuration")
        || lower.contains("external access")
        || lower.contains("lock_configuration")
        || lower.contains("configuration has been locked")
        || lower.contains("extension")
    {
        CoreError::SqlForbidden(msg)
    } else {
        CoreError::Sql(msg)
    }
}

/// Drop raw-value columns and partition values for agent sessions.
fn expose(spec: &TableSpec, batch: &RecordBatch, exposure: Exposure) -> Result<RecordBatch> {
    if exposure == Exposure::Full {
        return Ok(batch.clone());
    }
    let schema = batch.schema();
    let mut fields = Vec::new();
    let mut cols = Vec::new();
    for (i, f) in schema.fields().iter().enumerate() {
        if spec.name == "chunks" && tables::RAW_VALUE_COLUMNS.contains(&f.name().as_str()) {
            continue;
        }
        if spec.name == "fragments" && f.name() == "partition" {
            fields.push(f.clone());
            cols.push(arrow_array::new_null_array(f.data_type(), batch.num_rows()));
            continue;
        }
        fields.push(f.clone());
        cols.push(batch.column(i).clone());
    }
    RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), cols)
        .map_err(|e| CoreError::Sql(e.to_string()))
}

/// First keyword of a statement, skipping comments and parentheses.
pub fn leading_keyword(sql: &str) -> String {
    let mut s = sql.trim_start();
    loop {
        if let Some(r) = s.strip_prefix("--") {
            s = r
                .split_once('\n')
                .map(|(_, rest)| rest)
                .unwrap_or("")
                .trim_start();
        } else if let Some(r) = s.strip_prefix("/*") {
            s = r
                .split_once("*/")
                .map(|(_, rest)| rest)
                .unwrap_or("")
                .trim_start();
        } else if let Some(r) = s.strip_prefix('(') {
            s = r.trim_start();
        } else {
            break;
        }
    }
    s.chars()
        .take_while(|c| c.is_ascii_alphabetic())
        .collect::<String>()
        .to_ascii_uppercase()
}

const ALLOWED: &[&str] = &[
    "SELECT",
    "WITH",
    "FROM",
    "VALUES",
    "TABLE",
    "DESCRIBE",
    "SHOW",
    "SUMMARIZE",
    "EXPLAIN",
    "PIVOT",
    "UNPIVOT",
];

/// Reject anything but a single read-only statement.
pub fn check_statement(sql: &str) -> Result<()> {
    let kw = leading_keyword(sql);
    if !ALLOWED.contains(&kw.as_str()) {
        return Err(CoreError::SqlForbidden(format!(
            "only read-only statements are allowed (got `{kw}`)"
        )));
    }
    let body = sql.trim().trim_end_matches(';');
    if body.contains(';') && statement_count(body) > 1 {
        return Err(CoreError::SqlForbidden("one statement per query".into()));
    }
    Ok(())
}

/// Count `;`-separated statements outside quotes and comments.
fn statement_count(sql: &str) -> usize {
    let (mut n, mut q, mut chars) = (1, None::<char>, sql.chars().peekable());
    while let Some(c) = chars.next() {
        match (q, c) {
            (None, '\'' | '"') => q = Some(c),
            (Some(open), c) if c == open => q = None,
            (None, '-') if chars.peek() == Some(&'-') => {
                for d in chars.by_ref() {
                    if d == '\n' {
                        break;
                    }
                }
            }
            (None, ';') => n += 1,
            _ => {}
        }
    }
    n
}

impl SandboxSession {
    /// Load the archive's tables and seal the session.
    pub fn open(archive: &Archive, opts: SandboxOptions) -> Result<Self> {
        let mut batches = Vec::new();
        for spec in tables::ALL {
            let batch = archive
                .tables
                .get(spec.name)
                .ok_or_else(|| CoreError::ArchiveCorrupt(format!("missing table {}", spec.name)))?;
            batches.push((spec, batch.clone()));
        }
        Self::load(batches, opts)
    }

    /// Load a snapshot's dataset — a scope's slice — with the same limits
    /// and redaction as [`open`](Self::open).
    pub fn from_snapshot(snap: &Snapshot, opts: SandboxOptions) -> Result<Self> {
        let mut ds = snap.dataset.clone();
        crate::archive::fill_ranks(&mut ds);
        Self::load(tables::dataset_batches(&ds)?, opts)
    }

    /// The archive's tables restricted to `scope` (the whole archive for
    /// [`Scope::All`]).
    pub fn open_scoped(archive: &Archive, scope: &Scope, opts: SandboxOptions) -> Result<Self> {
        if *scope == Scope::All {
            return Self::open(archive, opts);
        }
        Self::from_snapshot(&crate::scope::slice(&archive.snapshot, scope)?, opts)
    }

    fn load(batches: Vec<(TableSpec, RecordBatch)>, opts: SandboxOptions) -> Result<Self> {
        let conn = Connection::open_in_memory().map_err(sql_err)?;
        for (spec, batch) in &batches {
            let batch = expose(spec, batch, opts.exposure)?;
            let cols = batch
                .schema()
                .fields()
                .iter()
                .map(|f| Ok(format!("\"{}\" {}", f.name(), duck_type(f.data_type())?)))
                .collect::<Result<Vec<_>>>()?;
            conn.execute_batch(&format!(
                "CREATE TABLE {} ({});",
                spec.name,
                cols.join(", ")
            ))
            .map_err(sql_err)?;
            if batch.num_rows() > 0 {
                let mut app = conn.appender(spec.name).map_err(sql_err)?;
                app.append_record_batch(batch).map_err(sql_err)?;
                app.flush().map_err(sql_err)?;
            }
        }
        conn.execute_batch(&format!(
            "SET autoinstall_known_extensions = false;\n\
             SET autoload_known_extensions = false;\n\
             SET allow_community_extensions = false;\n\
             SET enable_external_access = false;\n\
             SET memory_limit = '{}';\n\
             SET threads = {};\n\
             SET max_temp_directory_size = '0B';\n\
             SET lock_configuration = true;",
            opts.memory_limit.replace('\'', ""),
            opts.threads.max(1)
        ))
        .map_err(sql_err)?;
        Ok(Self { conn, opts })
    }

    pub fn exposure(&self) -> Exposure {
        self.opts.exposure
    }

    /// Run one read-only query.
    pub fn query(&self, sql: &str) -> Result<QueryResult> {
        check_statement(sql)?;
        let started = Instant::now();
        let handle = self.conn.interrupt_handle();
        let fired = Arc::new(AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let timeout = self.opts.timeout;
        let f2 = Arc::clone(&fired);
        let watchdog = std::thread::spawn(move || {
            if rx.recv_timeout(timeout).is_err() {
                f2.store(true, Ordering::SeqCst);
                handle.interrupt();
            }
        });
        let result = self.run(sql);
        let _ = tx.send(());
        let _ = watchdog.join();
        let timed_out = fired.load(Ordering::SeqCst);
        match result {
            Err(_) if timed_out => Err(CoreError::SqlTimeout(timeout.as_millis() as u64)),
            Err(e) => Err(e),
            Ok(mut r) => {
                r.elapsed_ms = started.elapsed().as_millis() as u64;
                Ok(r)
            }
        }
    }

    fn run(&self, sql: &str) -> Result<QueryResult> {
        let mut stmt = self.conn.prepare(sql).map_err(sql_err)?;
        let arrow = stmt.query_arrow([]).map_err(sql_err)?;
        let schema = arrow.get_schema();
        let batches: Vec<RecordBatch> = arrow.collect();
        let mut rows = Vec::new();
        let mut truncated = false;
        'outer: for b in &batches {
            let fmts = b
                .columns()
                .iter()
                .map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()))
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|e| CoreError::Sql(e.to_string()))?;
            for i in 0..b.num_rows() {
                if rows.len() >= self.opts.max_rows {
                    truncated = true;
                    break 'outer;
                }
                let row = b
                    .columns()
                    .iter()
                    .zip(&fmts)
                    .map(|(c, f)| json_cell(c.as_ref(), i, f))
                    .collect();
                rows.push(row);
            }
        }
        Ok(QueryResult {
            columns: schema.fields().iter().map(|f| f.name().clone()).collect(),
            types: schema
                .fields()
                .iter()
                .map(|f| f.data_type().to_string())
                .collect(),
            rows,
            truncated,
            elapsed_ms: 0,
        })
    }
}

fn json_cell(a: &dyn Array, i: usize, f: &ArrayFormatter<'_>) -> Value {
    use arrow_array::cast::AsArray;
    use arrow_array::types::*;
    if a.is_null(i) {
        return Value::Null;
    }
    match a.data_type() {
        DataType::Boolean => Value::Bool(a.as_boolean().value(i)),
        DataType::Int8 => Value::from(a.as_primitive::<Int8Type>().value(i)),
        DataType::Int16 => Value::from(a.as_primitive::<Int16Type>().value(i)),
        DataType::Int32 => Value::from(a.as_primitive::<Int32Type>().value(i)),
        DataType::Int64 => Value::from(a.as_primitive::<Int64Type>().value(i)),
        DataType::UInt8 => Value::from(a.as_primitive::<UInt8Type>().value(i)),
        DataType::UInt16 => Value::from(a.as_primitive::<UInt16Type>().value(i)),
        DataType::UInt32 => Value::from(a.as_primitive::<UInt32Type>().value(i)),
        DataType::UInt64 => Value::from(a.as_primitive::<UInt64Type>().value(i)),
        DataType::Float32 | DataType::Float64 => {
            let v = if a.data_type() == &DataType::Float32 {
                f64::from(a.as_primitive::<Float32Type>().value(i))
            } else {
                a.as_primitive::<Float64Type>().value(i)
            };
            serde_json::Number::from_f64(v)
                .map(Value::Number)
                .unwrap_or_else(|| Value::String(v.to_string()))
        }
        DataType::Decimal128(_, 0) => {
            let v = a.as_primitive::<Decimal128Type>().value(i);
            if let Ok(x) = i64::try_from(v) {
                Value::from(x)
            } else if let Ok(x) = u64::try_from(v) {
                Value::from(x)
            } else {
                Value::String(v.to_string())
            }
        }
        DataType::Utf8 => Value::String(a.as_string::<i32>().value(i).to_string()),
        DataType::LargeUtf8 => Value::String(a.as_string::<i64>().value(i).to_string()),
        DataType::Utf8View => Value::String(a.as_string_view().value(i).to_string()),
        DataType::Binary => Value::String(hex::encode(a.as_binary::<i32>().value(i))),
        DataType::List(_) => {
            let l = a.as_list::<i32>().value(i);
            match ArrayFormatter::try_new(l.as_ref(), &FormatOptions::default()) {
                Ok(lf) => Value::Array(
                    (0..l.len())
                        .map(|j| json_cell(l.as_ref(), j, &lf))
                        .collect(),
                ),
                Err(_) => Value::String(f.value(i).to_string()),
            }
        }
        _ => Value::String(f.value(i).to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statement_allowlist() {
        assert!(check_statement("SELECT 1").is_ok());
        assert!(check_statement("  -- c\n (WITH x AS (SELECT 1) SELECT * FROM x)").is_ok());
        assert!(check_statement("select 'a;b' AS v;").is_ok());
        assert!(check_statement("SELECT 1; SELECT 2").is_err());
        assert!(check_statement("COPY t TO 'x'").is_err());
        assert!(check_statement("ATTACH 'x.db'").is_err());
        assert!(check_statement("/* x */ INSTALL httpfs").is_err());
        assert_eq!(leading_keyword("/*a*/ -- b\n ( select"), "SELECT");
    }
}
