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
    /// MCP: no raw statistic values (min/max, axis spans). Partition values
    /// appear only as the dataset names them in paths and labels.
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
        || lower.contains("autoinstall")
        || lower.contains("autoload")
        || lower.contains("community extension")
        || lower.contains("load extension")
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

/// What a statement is made of, as far as judging it needs.
#[derive(Debug, PartialEq, Eq)]
enum Tok {
    /// A bare word (never a quoted name or a string), in capitals.
    Word(String),
    Open,
    Close,
    Semi,
    Other,
}

/// Split `sql` as DuckDB's lexer does: comments dropped; strings (plain,
/// `E'…'` with backslash escapes, `$tag$…$tag$`) and quoted names opaque.
fn tokens(sql: &str) -> Result<Vec<Tok>> {
    let b = sql.as_bytes();
    let word_byte = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c >= 0x80;
    let mut out = Vec::new();
    let mut i = 0usize;
    // The end of a quoted run whose first quote is at `at`.
    let quoted = |at: usize, escapes: bool| {
        let q = b[at];
        let mut i = at + 1;
        while i < b.len() {
            if escapes && b[i] == b'\\' {
                i += 2;
            } else if b[i] != q {
                i += 1;
            } else if b.get(i + 1) == Some(&q) {
                i += 2;
            } else {
                return i + 1;
            }
        }
        b.len()
    };
    while i < b.len() {
        match b[i] {
            c if c.is_ascii_whitespace() || c == 0x0b => i += 1,
            b'\'' | b'"' => {
                i = quoted(i, false);
                out.push(Tok::Other);
            }
            b'-' if b.get(i + 1) == Some(&b'-') => {
                while i < b.len() && b[i] != b'\n' && b[i] != b'\r' {
                    i += 1;
                }
            }
            b'/' if b.get(i + 1) == Some(&b'*') => {
                let mut depth = 1usize;
                i += 2;
                while i < b.len() && depth > 0 {
                    if b[i..].starts_with(b"/*") {
                        depth += 1;
                        i += 2;
                    } else if b[i..].starts_with(b"*/") {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
            }
            b'$' => {
                let n = b[i + 1..].iter().take_while(|c| word_byte(**c)).count();
                let end = i + 1 + n;
                // `$1` is a parameter: a tag does not start with a digit.
                if b.get(end) == Some(&b'$') && !b[i + 1].is_ascii_digit() {
                    let tag = &b[i..=end];
                    i = end + 1;
                    while i < b.len() && !b[i..].starts_with(tag) {
                        i += 1;
                    }
                    i = (i + tag.len()).min(b.len());
                } else {
                    i = end;
                }
                out.push(Tok::Other);
            }
            c if word_byte(c) => {
                let start = i;
                while i < b.len() && (word_byte(b[i]) || b[i] == b'$') {
                    i += 1;
                }
                let w = String::from_utf8_lossy(&b[start..i]).to_ascii_uppercase();
                if b.get(i) == Some(&b'\'') {
                    if c.is_ascii_digit() {
                        // `1e'…'`: a number then a string, or not at all.
                        return Err(CoreError::SqlForbidden(
                            "a string must not follow a number directly".into(),
                        ));
                    }
                    if w == "E" {
                        i = quoted(i, true);
                        out.push(Tok::Other);
                        continue;
                    }
                }
                out.push(Tok::Word(w));
            }
            c => {
                out.push(match c {
                    b'(' => Tok::Open,
                    b')' => Tok::Close,
                    b';' => Tok::Semi,
                    _ => Tok::Other,
                });
                i += 1;
            }
        }
    }
    Ok(out)
}

fn first_word(t: &[Tok]) -> &str {
    match t.iter().find(|t| **t != Tok::Open) {
        Some(Tok::Word(w)) => w,
        _ => "",
    }
}

/// First keyword of a statement, skipping comments and parentheses.
pub fn leading_keyword(sql: &str) -> String {
    tokens(sql)
        .map(|t| first_word(&t).to_string())
        .unwrap_or_default()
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
    let mut t = tokens(sql)?;
    while t.last() == Some(&Tok::Semi) {
        t.pop();
    }
    if t.contains(&Tok::Semi) {
        return Err(CoreError::SqlForbidden("one statement per query".into()));
    }
    check_read_only(&t)
}

fn check_read_only(t: &[Tok]) -> Result<()> {
    let kw = first_word(t);
    if !ALLOWED.contains(&kw) {
        return Err(CoreError::SqlForbidden(format!(
            "only read-only statements are allowed (got `{kw}`)"
        )));
    }
    let start = t.iter().take_while(|t| **t == Tok::Open).count() + 1;
    let rest = &t[start..];
    // The tokens after the parenthesis group that starts at `i`.
    let after_group = |i: usize| {
        let mut depth = 0usize;
        for (j, x) in rest.iter().enumerate().skip(i) {
            match x {
                Tok::Open => depth += 1,
                Tok::Close if depth <= 1 => return j + 1,
                Tok::Close => depth -= 1,
                _ => {}
            }
        }
        rest.len()
    };
    match kw {
        // `EXPLAIN ANALYZE` runs what it wraps.
        "EXPLAIN" => {
            let wrapped = match rest {
                [Tok::Word(w), ..] if w == "ANALYZE" => 1,
                [Tok::Open, Tok::Word(w), ..] if w == "ANALYZE" || w == "FORMAT" => after_group(0),
                _ => 0,
            };
            check_read_only(&rest[wrapped..])
        }
        // `WITH a AS (…) INSERT …`: the statement is what follows the last
        // query's parentheses (not a column list's, which `AS` or `USING
        // KEY` follows).
        "WITH" => {
            let mut i = 0;
            while i < rest.len() {
                if rest[i] != Tok::Open {
                    i += 1;
                    continue;
                }
                i = after_group(i);
                match rest.get(i) {
                    Some(Tok::Word(w)) if w == "AS" || w == "USING" => {}
                    Some(Tok::Word(_) | Tok::Open) => return check_read_only(&rest[i..]),
                    _ => {}
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

impl SandboxSession {
    /// Load the archive's tables and seal the session. The tables are
    /// built from the opened snapshot: the same cells the archive stores
    /// (an archive is not kept decoded beside its snapshot).
    pub fn open(archive: &Archive, opts: SandboxOptions) -> Result<Self> {
        Self::from_snapshot(&archive.snapshot, opts)
    }

    /// Load a snapshot's dataset — a scope's slice — with the same limits
    /// and redaction as [`open`](Self::open).
    pub fn from_snapshot(snap: &Snapshot, opts: SandboxOptions) -> Result<Self> {
        Self::load(&snap.dataset, opts)
    }

    /// The archive's tables restricted to `scope` (the whole archive for
    /// [`Scope::All`]).
    pub fn open_scoped(archive: &Archive, scope: &Scope, opts: SandboxOptions) -> Result<Self> {
        if *scope == Scope::All {
            return Self::open(archive, opts);
        }
        Self::from_snapshot(&crate::scope::slice(&archive.snapshot, scope)?, opts)
    }

    /// The dataset's tables as an archive holds them (ranks filled), a
    /// slice of rows at a time: a table is never held whole as Arrow.
    fn load(ds: &crate::model::Dataset, opts: SandboxOptions) -> Result<Self> {
        const SLICE: usize = 64 * 1024;
        let conn = Connection::open_in_memory().map_err(sql_err)?;
        let ranks = crate::rules::chunk_ranks(ds);
        for spec in tables::ALL {
            let empty = expose(
                &spec,
                &RecordBatch::new_empty(tables::schema(&spec)),
                opts.exposure,
            )?;
            let cols = empty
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
            let mut app = conn.appender(spec.name).map_err(sql_err)?;
            let mut append = |batch: RecordBatch| -> Result<()> {
                if batch.num_rows() > 0 {
                    app.append_record_batch(expose(&spec, &batch, opts.exposure)?)
                        .map_err(sql_err)?;
                }
                Ok(())
            };
            if spec.name == tables::CHUNKS.name {
                for start in (0..ds.chunks.len()).step_by(SLICE) {
                    let end = (start + SLICE).min(ds.chunks.len());
                    append(tables::chunk_slice(ds, start..end, &ranks)?)?;
                }
            } else {
                append(tables::table_batch(ds, &spec, Some(&ranks))?)?;
            }
            app.flush().map_err(sql_err)?;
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
        const MAX_RESULT_BYTES: usize = 16 << 20;
        let mut stmt = self.conn.prepare(sql).map_err(sql_err)?;
        let arrow = stmt.query_arrow([]).map_err(sql_err)?;
        let schema = arrow.get_schema();
        let mut rows = Vec::new();
        let mut truncated = false;
        let mut approx_bytes = 0usize;
        'outer: for b in arrow {
            let fmts = b
                .columns()
                .iter()
                .map(|c| ArrayFormatter::try_new(c.as_ref(), &FormatOptions::default()))
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|e| CoreError::Sql(e.to_string()))?;
            for i in 0..b.num_rows() {
                if rows.len() >= self.opts.max_rows || approx_bytes >= MAX_RESULT_BYTES {
                    truncated = true;
                    break 'outer;
                }
                let row: Vec<Value> = b
                    .columns()
                    .iter()
                    .zip(&fmts)
                    .map(|(c, f)| json_cell(c.as_ref(), i, f))
                    .collect();
                for cell in &row {
                    approx_bytes += match cell {
                        Value::String(s) => s.len() + 2,
                        Value::Array(a) => a.len() * 16 + 2,
                        _ => 12,
                    };
                }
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
        assert!(check_statement("SELECT 1; -- done").is_ok());
        assert_eq!(leading_keyword("/*a*/ -- b\n ( select"), "SELECT");
    }
}
