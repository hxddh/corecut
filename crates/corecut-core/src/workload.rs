//! The queries a table serves, replayed on its metadata: what each one
//! reads now ([`reads`]) and what it would read after a rewrite
//! ([`predict`]).
//!
//! A query is its conditions. Their literals stay here: every text that
//! leaves ([`Query::text`]) shows `?` for them unless asked otherwise, and
//! no message of this module repeats one.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::{Deserialize, Serialize};

use crate::archive::Snapshot;
use crate::error::{CoreError, Result};
use crate::keycodec::{self, KeyKind};
use crate::metrics::{self, Axis, Interval};
use crate::model::{
    ChunkRow, Dataset, FieldRow, FileKind, FileRow, Format, ProbeStatus, Reachability,
};
use crate::sim::{self, Curve, Measured, Predicate, QueryOp, QueryShape, Rewrite, SimPlan};

// ---------------------------------------------------------------------------
// Queries
// ---------------------------------------------------------------------------

/// A literal as written.
#[derive(Clone, PartialEq, Eq)]
enum Lit {
    Num(String),
    Str(String),
    Bool(bool),
    /// A value taken from a column's bounds, already encoded.
    Key(Vec<u8>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cmp {
    Eq,
    Lt,
    Le,
    Gt,
    Ge,
}

impl Cmp {
    fn sql(self) -> &'static str {
        match self {
            Self::Eq => "=",
            Self::Lt => "<",
            Self::Le => "<=",
            Self::Gt => ">",
            Self::Ge => ">=",
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
enum Test {
    Cmp(Cmp, Lit),
    Between(Lit, Lit),
    In(Vec<Lit>),
    /// Nearest neighbours on a vector column (Lance).
    Vector(u32),
}

#[derive(Clone, PartialEq, Eq)]
struct Condition {
    column: String,
    test: Test,
}

/// Conditions on columns, joined with AND, and the columns selected.
#[derive(Clone, PartialEq, Eq)]
pub struct Query {
    /// The columns read; `None` is every column.
    select: Option<Vec<String>>,
    conds: Vec<Condition>,
    /// Rows fetched by position: a training batch.
    take: Option<Batch>,
}

/// `rows` rows by position, in runs of `block` neighbours, each run drawn
/// from anywhere: 1 is a full shuffle, `rows` reads the table in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Batch {
    pub rows: u32,
    pub block: u32,
}

/// Never the literals: a debug print may end up in a log.
impl std::fmt::Debug for Query {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Query({})", self.text(false))
    }
}

fn bad(msg: impl std::fmt::Display) -> CoreError {
    CoreError::InvalidArgument(format!(
        "query: {msg} (conditions joined with AND: col = v, <, <=, >, >=, BETWEEN a AND b, IN (…); take(n) or take(n, block) for a training batch; on Lance also vector(col, k); SELECT a, b WHERE … reads only those columns)"
    ))
}

/// Why a query has no number: a stable code for translations, and the words
/// only that reason has.
pub const REASONS: [(&str, &str); 10] = [
    ("vector_search", "a vector search reads"),
    ("curve", "Z-order or Hilbert layout"),
    ("no_sort_column", "sorts by no column"),
    ("wide_key", "how far sorting shrinks it"),
    ("few_values", "a few values own much of the data"),
    ("no_min_max", "rows have no min/max of"),
    ("index_matches", "a value of a"),
    ("new_encoding", "a page layout this version does not know"),
    ("shuffled_copy", "a shuffled copy is for training batches"),
    // The rewrite lost it: a proof's answer, an error before that.
    ("unknown_column", "unknown column"),
];

/// The code of a reason of [`QueryView::reason`]; `other` for the errors a
/// plan itself ends with and for a query the other snapshot cannot answer.
pub fn reason_code(reason: &str) -> &'static str {
    REASONS
        .iter()
        .find(|(_, words)| reason.contains(words))
        .map_or("other", |(code, _)| code)
}

/// Why a query has no number (it is not a mistake in the query).
fn no_estimate(msg: impl Into<String>) -> CoreError {
    CoreError::Unsupported(msg.into())
}

#[derive(Clone, PartialEq)]
enum Tok {
    /// An unquoted word or path.
    Word(String),
    /// A quoted identifier (or a path with a quoted part).
    Name(String),
    Num(String),
    Str(String),
    Op(Cmp),
    Open,
    Close,
    Comma,
    Star,
}

fn lex(s: &str) -> Result<Vec<Tok>> {
    let c: Vec<char> = s.chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    // A quoted run from `i` (at the quote); a doubled quote is one.
    let quoted = |mut i: usize| -> Result<(String, usize)> {
        let q = c[i];
        let mut v = String::new();
        i += 1;
        loop {
            match c.get(i) {
                None => return Err(bad("a quote is not closed")),
                Some(x) if *x == q && c.get(i + 1) == Some(&q) => {
                    v.push(q);
                    i += 2;
                }
                Some(x) if *x == q => return Ok((v, i + 1)),
                Some(x) => {
                    v.push(*x);
                    i += 1;
                }
            }
        }
    };
    let digits =
        |i: usize, n: usize| (i..i + n).all(|k| c.get(k).is_some_and(char::is_ascii_digit));
    while let Some(&x) = c.get(i) {
        match x {
            _ if x.is_whitespace() => i += 1,
            // A comment to the end of the line.
            '#' => break,
            ';' if c[i + 1..].iter().all(|x| x.is_whitespace()) => break,
            '(' | ')' | ',' | '*' => {
                out.push(match x {
                    '(' => Tok::Open,
                    ')' => Tok::Close,
                    '*' => Tok::Star,
                    _ => Tok::Comma,
                });
                i += 1;
            }
            '=' => {
                i += if c.get(i + 1) == Some(&'=') { 2 } else { 1 };
                out.push(Tok::Op(Cmp::Eq));
            }
            '<' | '>' => {
                let eq = c.get(i + 1) == Some(&'=');
                if x == '<' && c.get(i + 1) == Some(&'>') {
                    return Err(bad("`<>` prunes nothing and is not supported"));
                }
                out.push(Tok::Op(match (x, eq) {
                    ('<', true) => Cmp::Le,
                    ('<', false) => Cmp::Lt,
                    (_, true) => Cmp::Ge,
                    _ => Cmp::Gt,
                }));
                i += if eq { 2 } else { 1 };
            }
            '\'' => {
                let (v, n) = quoted(i)?;
                out.push(Tok::Str(v));
                i = n;
            }
            // A bare date or timestamp: 2026-01-31, 2026-01-31T10:00:00Z.
            _ if digits(i, 4)
                && c.get(i + 4) == Some(&'-')
                && digits(i + 5, 2)
                && c.get(i + 7) == Some(&'-')
                && digits(i + 8, 2) =>
            {
                let mut n = i + 10;
                if c.get(n) == Some(&'T') || (c.get(n) == Some(&' ') && digits(n + 1, 2)) {
                    n += 1;
                    while c.get(n).is_some_and(|x| {
                        x.is_ascii_digit() || matches!(x, ':' | '.' | 'Z' | '+' | '-')
                    }) {
                        n += 1;
                    }
                }
                out.push(Tok::Str(c[i..n].iter().collect()));
                i = n;
            }
            _ if x.is_ascii_digit()
                || (matches!(x, '-' | '+' | '.')
                    && c.get(i + 1)
                        .is_some_and(|n| n.is_ascii_digit() || *n == '.')) =>
            {
                let mut n = i + 1;
                while c.get(n).is_some_and(|x| {
                    x.is_ascii_alphanumeric()
                        || matches!(x, '.' | '_')
                        || (matches!(x, '+' | '-') && matches!(c[n - 1], 'e' | 'E'))
                }) {
                    n += 1;
                }
                let t: String = c[i..n].iter().filter(|x| **x != '_').collect();
                if parse_decimal(&t).is_none() && t.parse::<f64>().is_err() {
                    return Err(bad(
                        "a value starts like a number but is not one; quote text",
                    ));
                }
                out.push(Tok::Num(t));
                i = n;
            }
            _ if x == '"' || x == '`' || x == '_' || x.is_alphabetic() => {
                let mut name = String::new();
                let mut plain = true;
                loop {
                    match c.get(i) {
                        Some('"' | '`') => {
                            let (v, n) = quoted(i)?;
                            name.push_str(&v);
                            plain = false;
                            i = n;
                        }
                        _ => {
                            while let Some(x) = c.get(i)
                                && (x.is_alphanumeric() || matches!(x, '_' | '$'))
                            {
                                name.push(*x);
                                i += 1;
                            }
                        }
                    }
                    if c.get(i) == Some(&'.') {
                        name.push('.');
                        i += 1;
                    } else {
                        break;
                    }
                }
                if name.is_empty() || name.ends_with('.') {
                    return Err(bad("a column name is not complete"));
                }
                out.push(if plain {
                    Tok::Word(name)
                } else {
                    Tok::Name(name)
                });
            }
            '!' => return Err(bad("`!=` prunes nothing and is not supported")),
            _ => return Err(bad(format!("unexpected `{x}`"))),
        }
    }
    Ok(out)
}

struct Parser {
    toks: Vec<Tok>,
    at: usize,
}

impl Parser {
    fn next(&mut self) -> Option<Tok> {
        let t = self.toks.get(self.at).cloned();
        self.at += 1;
        t
    }

    fn word(&mut self, w: &str) -> bool {
        let hit = matches!(self.toks.get(self.at), Some(Tok::Word(x)) if x.eq_ignore_ascii_case(w));
        self.at += usize::from(hit);
        hit
    }

    fn expect(&mut self, t: &Tok, what: &str) -> Result<()> {
        if self.toks.get(self.at) == Some(t) {
            self.at += 1;
            Ok(())
        } else {
            Err(bad(format!("expected {what}")))
        }
    }

    fn lit(&mut self) -> Result<Lit> {
        // DATE '…' and TIMESTAMP '…' read as their text.
        if matches!(self.toks.get(self.at + 1), Some(Tok::Str(_))) {
            let _ = self.word("date") || self.word("timestamp") || self.word("timestamptz");
        }
        match self.next() {
            Some(Tok::Num(n)) => Ok(Lit::Num(n)),
            Some(Tok::Str(s)) => Ok(Lit::Str(s)),
            Some(Tok::Word(w)) if w.eq_ignore_ascii_case("true") => Ok(Lit::Bool(true)),
            Some(Tok::Word(w)) if w.eq_ignore_ascii_case("false") => Ok(Lit::Bool(false)),
            _ => Err(bad(
                "expected a value: a number, 'text', a date or true/false",
            )),
        }
    }

    /// `SELECT a, b WHERE`, if the query starts with one.
    fn select(&mut self) -> Result<Option<Vec<String>>> {
        // `select = 1` is a condition on a column of that name.
        let condition = match self.toks.get(self.at + 1) {
            Some(Tok::Word(w)) => ["in", "between"].iter().any(|k| w.eq_ignore_ascii_case(k)),
            Some(Tok::Op(_)) | None => true,
            _ => false,
        };
        if condition || !self.word("select") {
            return Ok(None);
        }
        let mut names = Vec::new();
        let all = self.toks.get(self.at) == Some(&Tok::Star);
        if all {
            self.at += 1;
        } else {
            loop {
                match self.next() {
                    Some(Tok::Word(w) | Tok::Name(w)) => {
                        if !names.contains(&w) {
                            names.push(w);
                        }
                    }
                    _ => return Err(bad("expected SELECT column, … WHERE")),
                }
                if self.toks.get(self.at) != Some(&Tok::Comma) {
                    break;
                }
                self.at += 1;
            }
        }
        if !self.word("where") {
            return Err(bad("expected WHERE after the columns of SELECT"));
        }
        Ok((!all).then_some(names))
    }

    /// `take(n)` or `take(n, block)`.
    fn take(&mut self) -> Result<Option<Batch>> {
        if self.toks.get(self.at + 1) != Some(&Tok::Open) || !self.word("take") {
            return Ok(None);
        }
        self.at += 1;
        let mut whole = |what: &str| -> Result<u32> {
            match self.next() {
                Some(Tok::Num(n)) => n.parse().ok().filter(|n| *n > 0),
                _ => None,
            }
            .ok_or_else(|| bad(format!("take(n, block): {what} is a positive whole number")))
        };
        let rows = whole("n")?;
        let mut block = 1;
        if self.toks.get(self.at) == Some(&Tok::Comma) {
            self.at += 1;
            block = match self.next() {
                Some(Tok::Num(b)) => b.parse().ok().filter(|b| (1..=rows).contains(b)),
                _ => None,
            }
            .ok_or_else(|| {
                bad("take(n, block): block is a whole number from 1 to n, the rows read side by side")
            })?;
        }
        self.expect(&Tok::Close, "`)` after take(n")?;
        if self.at < self.toks.len() {
            return Err(bad("take(n) stands alone: it has no conditions"));
        }
        Ok(Some(Batch { rows, block }))
    }

    fn condition(&mut self) -> Result<Condition> {
        let column = match self.next() {
            Some(Tok::Word(w))
                if w.eq_ignore_ascii_case("vector")
                    && self.toks.get(self.at) == Some(&Tok::Open) =>
            {
                self.at += 1;
                let Some(Tok::Word(column) | Tok::Name(column)) = self.next() else {
                    return Err(bad("expected vector(column, k)"));
                };
                self.expect(&Tok::Comma, "vector(column, k)")?;
                let k = match self.next() {
                    Some(Tok::Num(n)) => n.parse().ok().filter(|k| *k > 0),
                    _ => None,
                }
                .ok_or_else(|| bad("vector(column, k): k is a positive whole number"))?;
                self.expect(&Tok::Close, "`)` after vector(column, k")?;
                return Ok(Condition {
                    column,
                    test: Test::Vector(k),
                });
            }
            Some(Tok::Word(w) | Tok::Name(w)) => w,
            _ => return Err(bad("expected a column name")),
        };
        let test = match self.next() {
            Some(Tok::Op(op)) => Test::Cmp(op, self.lit()?),
            Some(Tok::Word(w)) if w.eq_ignore_ascii_case("between") => {
                let a = self.lit()?;
                if !self.word("and") {
                    return Err(bad("BETWEEN needs two values: BETWEEN a AND b"));
                }
                Test::Between(a, self.lit()?)
            }
            Some(Tok::Word(w)) if w.eq_ignore_ascii_case("in") => {
                self.expect(&Tok::Open, "`(` after IN")?;
                let mut v = vec![self.lit()?];
                while self.toks.get(self.at) == Some(&Tok::Comma) {
                    self.at += 1;
                    v.push(self.lit()?);
                }
                self.expect(&Tok::Close, "`)` at the end of IN (…)")?;
                Test::In(v)
            }
            _ => {
                return Err(bad(format!(
                    "expected =, <, <=, >, >=, BETWEEN or IN after `{column}`"
                )));
            }
        };
        Ok(Condition { column, test })
    }
}

fn quote_name(n: &str) -> String {
    let plain = |p: &str| {
        p.chars()
            .next()
            .is_some_and(|c| c.is_alphabetic() || c == '_')
            && p.chars()
                .all(|c| c.is_alphanumeric() || c == '_' || c == '$')
    };
    let keyword = [
        "and", "between", "in", "vector", "take", "select", "where", "true", "false",
    ]
    .iter()
    .any(|k| n.eq_ignore_ascii_case(k));
    if !keyword && n.split('.').all(plain) {
        n.to_string()
    } else {
        format!("\"{}\"", n.replace('"', "\"\""))
    }
}

impl Query {
    /// `user_id = 42 AND ts >= '2026-01-01'`: `=`, `<`, `<=`, `>`, `>=`,
    /// `BETWEEN a AND b`, `IN (…)`, `take(n)` or `take(n, block)`, and
    /// `vector(col, k)` on Lance, after `SELECT a, b WHERE` when it reads only some columns. Text
    /// is quoted with `'`, column names with `"` where they need it.
    pub fn parse(s: &str) -> Result<Self> {
        let mut p = Parser {
            toks: lex(s)?,
            at: 0,
        };
        if p.toks.is_empty() {
            return Err(bad("it is empty"));
        }
        let select = p.select()?;
        if let Some(n) = p.take()? {
            return Ok(Self {
                select,
                conds: Vec::new(),
                take: Some(n),
            });
        }
        let mut conds = vec![p.condition()?];
        while p.at < p.toks.len() {
            if p.word("or") {
                return Err(bad("OR is not supported: give each side as its own query"));
            }
            if !p.word("and") {
                return Err(bad("expected AND between conditions"));
            }
            conds.push(p.condition()?);
        }
        Ok(Self {
            select,
            conds,
            take: None,
        })
    }

    /// The query in one spelling; its literals only with `show_values`.
    pub fn text(&self, show_values: bool) -> String {
        let c = self.conditions(show_values);
        match &self.select {
            None => c,
            Some(v) => format!(
                "SELECT {} WHERE {c}",
                v.iter()
                    .map(|n| quote_name(n))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        }
    }

    /// The columns it selects; `None` is every column.
    pub fn columns(&self) -> Option<&[String]> {
        self.select.as_deref()
    }

    /// The rows it fetches by position.
    pub fn takes(&self) -> Option<Batch> {
        self.take
    }

    /// The column and number of neighbours of a vector search.
    pub fn nearest(&self) -> Option<(&str, u32)> {
        self.conds.iter().find_map(|c| match c.test {
            Test::Vector(k) => Some((c.column.as_str(), k)),
            _ => None,
        })
    }

    /// What follows `WHERE`.
    pub fn conditions(&self, show_values: bool) -> String {
        if let Some(n) = self.take {
            return if n.block > 1 {
                format!("take({}, {})", n.rows, n.block)
            } else {
                format!("take({})", n.rows)
            };
        }
        let lit = |l: &Lit| match l {
            _ if !show_values => "?".to_string(),
            Lit::Num(n) => n.clone(),
            Lit::Str(s) => format!("'{}'", s.replace('\'', "''")),
            Lit::Bool(b) => b.to_string(),
            Lit::Key(_) => "?".to_string(),
        };
        self.conds
            .iter()
            .map(|c| {
                let n = quote_name(&c.column);
                match &c.test {
                    Test::Cmp(op, v) => format!("{n} {} {}", op.sql(), lit(v)),
                    Test::Between(a, b) => format!("{n} BETWEEN {} AND {}", lit(a), lit(b)),
                    Test::In(v) if !show_values && v.len() > 3 => {
                        format!("{n} IN (?, … {} values)", v.len())
                    }
                    Test::In(v) => {
                        format!(
                            "{n} IN ({})",
                            v.iter().map(lit).collect::<Vec<_>>().join(", ")
                        )
                    }
                    Test::Vector(k) => format!("vector({n}, {k})"),
                }
            })
            .collect::<Vec<_>>()
            .join(" AND ")
    }

    /// A lookup of one value in the middle of what `column` holds in `s`:
    /// what to try when nobody gave a query. `None` without bounds (on
    /// Lance the value does not matter).
    pub fn lookup_in(s: &Snapshot, column: &str) -> Option<Self> {
        let ds = &s.dataset;
        let f = find_field(ds, column).ok()??;
        let mid = |bound: fn(&ChunkRow) -> Option<&[u8]>| {
            let mut v: Vec<&[u8]> = ds
                .chunks
                .iter()
                .filter(|c| c.field_id == f.field_id)
                .filter_map(bound)
                .collect();
            v.sort_unstable();
            v.get(v.len() / 2).copied()
        };
        let key = match (
            mid(|c| c.min_sort_key.as_deref()),
            mid(|c| c.max_sort_key.as_deref()),
        ) {
            (Some(lo), Some(hi)) => midpoint(lo, hi),
            _ if ds.meta.format == Format::Lance => Vec::new(),
            _ => return None,
        };
        Some(Self {
            select: None,
            take: None,
            conds: vec![Condition {
                column: f.path.clone(),
                test: Test::Cmp(Cmp::Eq, Lit::Key(key)),
            }],
        })
    }

    /// Whether it asks for nearest neighbours.
    pub fn is_vector(&self) -> bool {
        self.nearest().is_some()
    }

    /// The `k` nearest neighbours on `column`.
    pub fn neighbours(column: &str, k: u32) -> Self {
        Self {
            select: None,
            take: None,
            conds: vec![Condition {
                column: column.to_string(),
                test: Test::Vector(k),
            }],
        }
    }

    /// `n` rows by position.
    pub fn batch(n: u32) -> Self {
        Self {
            select: None,
            take: Some(Batch { rows: n, block: 1 }),
            conds: Vec::new(),
        }
    }

    /// The same batch in runs of `block` rows; any other query as it is.
    #[must_use]
    pub fn in_blocks(&self, block: u32) -> Self {
        let mut q = self.clone();
        if let Some(b) = &mut q.take {
            b.block = block.clamp(1, b.rows);
        }
        q
    }

    /// The same batch read in order: how a shuffled copy is read.
    #[must_use]
    pub fn in_order(&self) -> Self {
        self.in_blocks(u32::MAX)
    }

    /// The same query as the shape the pruning funnel and the automatic
    /// plan follow (each range at its default width); `None` for a vector
    /// query.
    pub fn shape(&self) -> Option<QueryShape> {
        if self.is_vector() || self.take.is_some() {
            return None;
        }
        let mut predicates: Vec<Predicate> = Vec::new();
        for c in &self.conds {
            let op = match c.test {
                Test::Cmp(Cmp::Eq, _) | Test::In(_) => QueryOp::Point,
                _ => QueryOp::Range,
            };
            match predicates.iter_mut().find(|p| p.column == c.column) {
                Some(p) if op == QueryOp::Point => p.op = op,
                Some(_) => {}
                None => predicates.push(Predicate {
                    column: c.column.clone(),
                    op,
                    range_pct: QueryShape::default().range_pct,
                }),
            }
        }
        Some(QueryShape {
            op: predicates.first()?.op,
            predicates,
            ..QueryShape::default()
        })
    }
}

/// Half-way between two keys, read as big-endian fractions.
fn midpoint(lo: &[u8], hi: &[u8]) -> Vec<u8> {
    let n = lo.len().max(hi.len()).min(24);
    let at = |k: &[u8], i: usize| u16::from(k.get(i).copied().unwrap_or(0));
    let mut sum = vec![0u16; n];
    let mut carry = 0;
    for i in (0..n).rev() {
        let v = at(lo, i) + at(hi, i) + carry;
        sum[i] = v & 0xff;
        carry = v >> 8;
    }
    let mut rem = carry;
    sum.iter()
        .map(|v| {
            let x = rem << 8 | v;
            rem = x & 1;
            (x >> 1) as u8
        })
        .collect()
}

/// One query a line; blank lines and `#` comments are skipped.
pub fn parse_file(text: &str) -> Result<Vec<Query>> {
    let mut out = Vec::new();
    for (i, line) in text.lines().enumerate() {
        let t = line.trim();
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        out.push(Query::parse(t).map_err(|e| match e {
            CoreError::InvalidArgument(m) => {
                CoreError::InvalidArgument(format!("line {}: {m}", i + 1))
            }
            e => e,
        })?);
    }
    if out.is_empty() {
        return Err(CoreError::InvalidArgument(
            "the query file has no query (one per line, # for comments)".into(),
        ));
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Literals as sort keys
// ---------------------------------------------------------------------------

/// A set of values as a range of sort keys.
#[derive(Clone, PartialEq, Default)]
struct KeyRange {
    /// Bound and whether it is excluded.
    lo: Option<(Vec<u8>, bool)>,
    hi: Option<(Vec<u8>, bool)>,
}

impl KeyRange {
    /// Whether a value of `[min, max]` may be in the set.
    fn hits(&self, min: &[u8], max: &[u8]) -> bool {
        self.lo.as_ref().is_none_or(|(k, open)| {
            if *open {
                max > k.as_slice()
            } else {
                max >= k.as_slice()
            }
        }) && self.hi.as_ref().is_none_or(|(k, open)| {
            if *open {
                min < k.as_slice()
            } else {
                min <= k.as_slice()
            }
        })
    }
}

/// `12.50e1` as unscaled digits and scale.
fn parse_decimal(t: &str) -> Option<(i128, i32)> {
    let (m, e) = match t.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().ok()?),
        None => (t, 0),
    };
    let (neg, m) = match m.strip_prefix('-') {
        Some(m) => (true, m),
        None => (false, m.strip_prefix('+').unwrap_or(m)),
    };
    let (i, f) = m.split_once('.').unwrap_or((m, ""));
    if (i.is_empty() && f.is_empty()) || !i.chars().chain(f.chars()).all(|c| c.is_ascii_digit()) {
        return None;
    }
    let v: i128 = format!("0{i}{f}").parse().ok()?;
    Some((
        if neg { -v } else { v },
        i32::try_from(f.len()).ok()?.checked_sub(e)?,
    ))
}

/// A literal at a column's scale: rounded down, and whether that is exact.
fn at_scale(t: &str, scale: i32) -> Option<(i128, bool)> {
    let (v, s) = parse_decimal(t.trim())?;
    let d = scale.checked_sub(s)?;
    if d >= 0 {
        Some((v.checked_mul(10i128.checked_pow(d.unsigned_abs())?)?, true))
    } else {
        let p = 10i128.checked_pow(d.unsigned_abs())?;
        Some((v.div_euclid(p), v.rem_euclid(p) == 0))
    }
}

/// How a column's values become keys.
struct Coder<'a> {
    f: &'a FieldRow,
    scale: i32,
    logical: String,
    /// Bounds were rounded down to the microsecond.
    nanos: bool,
}

/// Digits after the point of a column's decimal keys: the largest scale any
/// footer uses (their bounds as shown keep it), else the table's.
pub(crate) fn decimal_scale(ds: &Dataset, f: &FieldRow) -> i32 {
    let shown = ds
        .chunks
        .iter()
        .filter(|c| c.field_id == f.field_id)
        .filter_map(|c| c.min_display.as_deref())
        .map(|d| d.split_once('.').map_or(0, |(_, x)| x.len() as i32))
        .max();
    shown.unwrap_or_else(|| {
        let l = f.logical_type.as_deref().unwrap_or("");
        let digits = |s: &str| -> Option<i32> {
            let s = s.trim_start();
            let n = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
            s[..n].parse().ok()
        };
        // `Decimal(… scale: 2 …)`, `decimal(10,2)`, `decimal:128:10:2`.
        l.split_once("scale:")
            .and_then(|(_, r)| digits(r))
            .or_else(|| l.rsplit_once([',', ':']).and_then(|(_, r)| digits(r)))
            .unwrap_or(0)
    })
}

const DAY_US: i128 = 86_400_000_000;

impl<'a> Coder<'a> {
    fn new(ds: &Dataset, f: &'a FieldRow) -> Self {
        let logical = f.logical_type.as_deref().unwrap_or("").to_ascii_lowercase();
        Self {
            f,
            scale: if f.key_kind == KeyKind::Decimal {
                decimal_scale(ds, f)
            } else {
                0
            },
            nanos: logical.contains("nanos") || logical.contains("_ns") || logical.contains(":ns"),
            logical,
        }
    }

    fn is_time(&self) -> bool {
        self.logical.starts_with("time") && !self.logical.starts_with("timestamp")
    }

    /// Whether the column's timestamps are instants (stored in UTC).
    fn zoned(&self) -> bool {
        let l = &self.logical;
        l.contains("is_adjusted_to_u_t_c: true")
            || l.starts_with("timestamptz")
            // Delta's `timestamp` is an instant; so are Parquet's converted types.
            || (l == "timestamp" && self.f.physical_type.starts_with("delta:"))
            || l.starts_with("timestamp_m")
            || (l.starts_with("timestamp:") && l.splitn(3, ':').nth(2).is_some_and(|z| z != "-"))
    }

    fn wrong(&self, what: &str) -> CoreError {
        bad(format!("`{}` is compared with {what}", self.f.path))
    }

    /// Microseconds of a date, time or timestamp literal, rounded down,
    /// and whether that is exact.
    fn micros(&self, s: &str) -> Result<(i128, bool)> {
        use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Timelike};
        let s = s.trim();
        let split = |ns_of_s: u32, us: i64| (i128::from(us), ns_of_s.is_multiple_of(1000));
        if self.is_time() {
            let t = ["%H:%M:%S%.f", "%H:%M"]
                .iter()
                .find_map(|f| NaiveTime::parse_from_str(s, f).ok())
                .ok_or_else(|| self.wrong("a value that is not a time (HH:MM:SS)"))?;
            let ns = i128::from(t.num_seconds_from_midnight()) * 1_000_000_000
                + i128::from(t.nanosecond());
            return Ok((ns.div_euclid(1000), ns.rem_euclid(1000) == 0));
        }
        if let Ok(d) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
            let us = d.and_time(NaiveTime::MIN).and_utc().timestamp_micros();
            return Ok((i128::from(us), true));
        }
        let iso = s.replacen(' ', "T", 1);
        for f in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M"] {
            if let Ok(t) = NaiveDateTime::parse_from_str(&iso, f) {
                return Ok(split(t.nanosecond(), t.and_utc().timestamp_micros()));
            }
        }
        let t = DateTime::parse_from_rfc3339(&iso)
            .or_else(|_| DateTime::parse_from_str(&iso, "%Y-%m-%dT%H:%M:%S%.f%#z"))
            .map_err(|_| self.wrong("a value that is not a date or timestamp"))?;
        if !self.zoned() {
            return Err(self.wrong(
                "a timestamp with a time zone, but the column has none: leave the zone out",
            ));
        }
        Ok(split(t.nanosecond(), t.timestamp_micros()))
    }

    /// A value of an integer-like column: rounded down, and exact.
    fn whole(&self, l: &Lit) -> Result<(i128, bool)> {
        match (self.f.key_kind, l) {
            (KeyKind::Temporal, Lit::Str(s)) => self.micros(s),
            (KeyKind::Temporal, _) => {
                Err(self.wrong("a value that is not a date or time: quote it, '2026-01-31'"))
            }
            (_, Lit::Num(t) | Lit::Str(t)) => {
                at_scale(t, self.scale).ok_or_else(|| self.wrong("a value that is not a number"))
            }
            _ => Err(self.wrong("a value that is not a number")),
        }
    }

    /// Whole values `lo..=hi` as keys; `None` when no value of the type is
    /// in them.
    fn span(&self, lo: Option<i128>, hi: Option<i128>) -> Option<KeyRange> {
        let k = self.f.key_kind;
        let (min, max) = match k {
            KeyKind::UInt => (0, i128::from(u64::MAX)),
            KeyKind::Decimal => (i128::MIN, i128::MAX),
            _ => (i128::from(i64::MIN), i128::from(i64::MAX)),
        };
        if lo.is_some_and(|v| v > max)
            || hi.is_some_and(|v| v < min)
            || matches!((lo, hi), (Some(a), Some(b)) if a > b)
        {
            return None;
        }
        let key = |v: i128| -> Vec<u8> {
            let v = v.clamp(min, max);
            match k {
                KeyKind::UInt => keycodec::uint_key(v as u64),
                KeyKind::Decimal => keycodec::decimal_key(v, 0, 0).unwrap_or_default(),
                _ => keycodec::int_key(k, v as i64),
            }
        };
        Some(KeyRange {
            lo: lo.map(|v| (key(v), false)),
            hi: hi.map(|v| (key(v), false)),
        })
    }

    fn cmp(&self, op: Cmp, l: &Lit) -> Result<Option<KeyRange>> {
        // `lo` and `hi` enclose the literal as the column stores it.
        let around = |lo: Vec<u8>, hi: Vec<u8>| {
            let open = lo == hi;
            match op {
                Cmp::Eq => KeyRange {
                    lo: Some((lo, false)),
                    hi: Some((hi, false)),
                },
                Cmp::Lt => KeyRange {
                    lo: None,
                    hi: Some((hi, open)),
                },
                Cmp::Le => KeyRange {
                    lo: None,
                    hi: Some((hi, false)),
                },
                Cmp::Gt => KeyRange {
                    lo: Some((lo, open)),
                    hi: None,
                },
                Cmp::Ge => KeyRange {
                    lo: Some((lo, false)),
                    hi: None,
                },
            }
        };
        if let Lit::Key(k) = l {
            return Ok(Some(around(k.clone(), k.clone())));
        }
        Ok(match self.f.key_kind {
            KeyKind::Int | KeyKind::UInt | KeyKind::Decimal | KeyKind::Temporal => {
                let (v, exact) = self.whole(l)?;
                // Bounds rounded down to the microsecond: a value above one
                // may share its key.
                let up = i128::from(!self.nanos);
                match op {
                    Cmp::Eq if exact || self.nanos => self.span(Some(v), Some(v)),
                    Cmp::Eq => None,
                    Cmp::Lt if exact => self.span(None, v.checked_sub(1)),
                    Cmp::Lt | Cmp::Le => self.span(None, Some(v)),
                    Cmp::Gt => self.span(v.checked_add(up), None),
                    Cmp::Ge if exact => self.span(Some(v), None),
                    Cmp::Ge => self.span(v.checked_add(up), None),
                }
            }
            KeyKind::Float => {
                let (Lit::Num(t) | Lit::Str(t)) = l else {
                    return Err(self.wrong("a value that is not a number"));
                };
                let v: f64 = t
                    .trim()
                    .parse()
                    .ok()
                    .filter(|v: &f64| !v.is_nan())
                    .ok_or_else(|| self.wrong("a value that is not a number"))?;
                // Single precision stores the nearest value: both are kept.
                let single = self.f.physical_type == "FLOAT"
                    || self.logical.starts_with("float")
                    || self.logical == "halffloat";
                let r = if single { f64::from(v as f32) } else { v };
                let key = |v: f64| keycodec::float_key(v).unwrap_or_default();
                Some(around(key(v.min(r)), key(v.max(r))))
            }
            KeyKind::Bytes => {
                let Lit::Str(s) = l else {
                    return Err(self.wrong("a value that is not text: quote it"));
                };
                let raw = if self.logical.contains("uuid") {
                    let h: String = s.chars().filter(|c| *c != '-').collect();
                    hex::decode(h)
                        .ok()
                        .filter(|b| b.len() == 16)
                        .ok_or_else(|| self.wrong("a value that is not a UUID"))?
                } else {
                    s.as_bytes().to_vec()
                };
                // The whole value, however long: only bounds are cut.
                let mut k = keycodec::bytes_key(&[], false);
                k.extend_from_slice(&raw);
                Some(around(k.clone(), k))
            }
            KeyKind::Bool => {
                let v = match l {
                    Lit::Bool(b) => *b,
                    Lit::Str(s) if s.eq_ignore_ascii_case("true") => true,
                    Lit::Str(s) if s.eq_ignore_ascii_case("false") => false,
                    _ => return Err(self.wrong("a value that is not true or false")),
                };
                let k = keycodec::bool_key(v);
                Some(around(k.clone(), k))
            }
            KeyKind::Unsupported => Some(KeyRange::default()),
        })
    }

    /// The condition's values as key ranges (none: nothing can match).
    fn ranges(&self, t: &Test) -> Result<Vec<KeyRange>> {
        Ok(match t {
            Test::Cmp(op, l) => self.cmp(*op, l)?.into_iter().collect(),
            Test::Between(a, b) => {
                let (Some(lo), Some(hi)) = (self.cmp(Cmp::Ge, a)?, self.cmp(Cmp::Le, b)?) else {
                    return Ok(Vec::new());
                };
                if matches!((&lo.lo, &hi.hi), (Some(a), Some(b)) if a.0 > b.0) {
                    return Ok(Vec::new());
                }
                vec![KeyRange {
                    lo: lo.lo,
                    hi: hi.hi,
                }]
            }
            Test::In(v) => {
                let mut out = Vec::new();
                for l in v {
                    out.extend(self.cmp(Cmp::Eq, l)?);
                }
                out
            }
            Test::Vector(_) => Vec::new(),
        })
    }
}

/// A Hive directory value against a condition, when no schema types it:
/// numbers as numbers, everything else as text (ISO dates order as text).
fn hive_hits(v: &str, t: &Test) -> bool {
    use std::cmp::Ordering;
    let order = |l: &Lit| -> Ordering {
        let text = match l {
            Lit::Num(t) | Lit::Str(t) => t.clone(),
            Lit::Bool(b) => b.to_string(),
            Lit::Key(_) => return Ordering::Equal,
        };
        match (v.parse::<f64>(), text.parse::<f64>()) {
            (Ok(a), Ok(b)) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
            _ => v.cmp(text.as_str()),
        }
    };
    match t {
        Test::Cmp(op, l) => {
            let o = order(l);
            match op {
                Cmp::Eq => o == Ordering::Equal,
                Cmp::Lt => o == Ordering::Less,
                Cmp::Le => o != Ordering::Greater,
                Cmp::Gt => o == Ordering::Greater,
                Cmp::Ge => o != Ordering::Less,
            }
        }
        Test::Between(a, b) => order(a) != Ordering::Less && order(b) != Ordering::Greater,
        Test::In(v) => v.iter().any(|l| order(l) == Ordering::Equal),
        Test::Vector(_) => true,
    }
}

// ---------------------------------------------------------------------------
// Replay
// ---------------------------------------------------------------------------

/// Where a number of [`QueryReads`] comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadsBasis {
    /// Every row group's recorded min/max.
    RowGroups,
    /// Whole files' min/max from the table's metadata, for some or all.
    Files,
    /// A model of Lance's index and scan reads (it keeps no min/max), with
    /// the rows a query is known to match: one a value asked for.
    LanceModel,
    /// The planned layout, rows even between today's bounds.
    Quantiles,
    /// The planned layout, on keys sampled from the data.
    Sampled,
    /// A batch of rows by position: the row groups it falls in, whole (what
    /// Parquet readers do), on average over where it falls.
    Batches,
    /// No more than this: the planned layout, whose sort column the query
    /// does not filter on, or a vector index read whole.
    UpperBound,
}

/// What one query reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryReads {
    /// Data files opened for their data.
    pub files: u64,
    /// Row groups read (whole files where only their metadata was read;
    /// fragments scanned or looked up on Lance).
    pub units: u64,
    /// Bytes read: the columns selected of those units, and `delete_bytes`.
    pub bytes: u64,
    /// Bytes a query without conditions reads.
    pub total_bytes: u64,
    /// Of `bytes`: delete files read beside the data.
    pub delete_bytes: u64,
    /// Columns whose condition skipped nothing.
    pub unpruned: Vec<String>,
    pub basis: ReadsBasis,
    /// Lance: bytes each further matching row adds. How many rows a value
    /// or a range matches is not in the metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_bytes: Option<u64>,
    /// Requests, for rows fetched by position.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requests: Option<u64>,
    /// Bytes the rows of a batch hold in the columns it reads: what it could
    /// read at best.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needed_bytes: Option<u64>,
}

impl QueryReads {
    /// `bytes` as a share of the table.
    pub fn share(&self) -> f64 {
        self.bytes as f64 / self.total_bytes.max(1) as f64
    }
}

/// One query of a workload: what it reads now and, with a plan, after.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueryView {
    /// The query, `?` for its values unless they were asked for.
    pub text: String,
    pub reads: Option<QueryReads>,
    /// After the plan, when one was given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predicted: Option<QueryReads>,
    /// Why a number is missing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// [`reason_code`] of `reason`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_code: Option<String>,
    /// For a training batch: whether it reads far more than its rows hold,
    /// and what would change that.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch: Option<BatchAdvice>,
}

/// How a training batch reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchVerdict {
    /// About what its rows hold, in few requests.
    Good,
    /// Far more bytes than its rows hold.
    Bytes,
    /// Few bytes too many, but a request for every few rows.
    Requests,
}

/// What would make a batch read less.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchChange {
    /// Read runs of neighbouring rows, each from anywhere. Changes the
    /// loader, not the data; the rows of a run are not independent.
    Blocks,
    /// Name the columns: here the largest alone.
    Columns,
    /// Shuffle once into a copy and read that in order.
    Copy,
}

/// One change and what the batch reads with it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchOption {
    pub change: BatchChange,
    /// The query that says so (for a copy, on the copy).
    pub text: String,
    pub bytes: u64,
    pub requests: Option<u64>,
}

/// The judgement on a training batch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchAdvice {
    pub verdict: BatchVerdict,
    /// The cheapest to do first; none when nothing helps, or it is good.
    pub options: Vec<BatchOption>,
}

const UNSEEN: u32 = u32::MAX;

struct Unit {
    /// Index in [`Replay::files`].
    file: usize,
    bytes: u64,
    rows: u64,
}

/// A snapshot prepared for replaying queries: its storage units and which
/// one each chunk belongs to. Built once for a whole workload.
pub(crate) struct Replay<'a> {
    s: &'a Snapshot,
    /// Live data files.
    files: Vec<&'a FileRow>,
    /// Live data files modelled from manifests or Delta stats (only planned
    /// columns have chunks; other columns live in `FieldRow::extra_bytes`).
    modelled: BTreeSet<u64>,
    units: Vec<Unit>,
    /// The unit of each chunk ([`UNSEEN`]: not of the table queries read).
    unit_of: Vec<u32>,
    /// Partition of each file: its label and values.
    parts: Vec<(&'a str, serde_json::Value)>,
    basis: ReadsBasis,
    deletes: Vec<&'a FileRow>,
}

/// The fields a query reads: those it selects, with all inside them, and
/// those it filters on. `None` is every one.
fn selected(ds: &Dataset, q: &Query) -> Result<Option<BTreeSet<i32>>> {
    let Some(names) = &q.select else {
        return Ok(None);
    };
    let mut out = BTreeSet::new();
    let filtered = q
        .conds
        .iter()
        .filter(|c| !matches!(c.test, Test::Vector(_)));
    for (n, required) in names
        .iter()
        .map(|n| (n, true))
        .chain(filtered.map(|c| (&c.column, false)))
    {
        let within = |root: &str| {
            let root = format!("{root}.");
            ds.fields
                .iter()
                .filter(move |f| !f.is_tombstoned && f.path.starts_with(&root))
                .map(|f| f.field_id)
                .collect::<Vec<_>>()
        };
        match find_field(ds, n)? {
            Some(f) => {
                out.insert(f.field_id);
                out.extend(within(&f.path));
            }
            // A group has no row of its own in some formats. A partition
            // key is in the path, not the file.
            None => {
                let inner = within(n);
                let key = || {
                    ds.fragments.iter().any(|f| {
                        f.partition
                            .as_deref()
                            .and_then(|p| serde_json::from_str::<serde_json::Value>(p).ok())
                            .is_some_and(|v| v.get(n).is_some())
                    })
                };
                if inner.is_empty() && required && !key() {
                    return Err(bad(format!("unknown column `{n}`")));
                }
                out.extend(inner);
            }
        }
    }
    Ok(Some(out))
}

/// A condition bound to a snapshot.
struct Bound<'q> {
    path: String,
    field: Option<i32>,
    ranges: Vec<KeyRange>,
    /// The partition key it matches, per file.
    part_hit: Option<Vec<bool>>,
    test: &'q Test,
}

/// The column a query names: by path, by last path segment, or ignoring
/// case, when only one fits.
fn find_field<'a>(ds: &'a Dataset, name: &str) -> Result<Option<&'a FieldRow>> {
    let live = || {
        ds.fields
            .iter()
            .filter(|f| !f.is_tombstoned && !f.is_system_lineage)
    };
    if let Some(f) = live().find(|f| f.path == name) {
        return Ok(Some(f));
    }
    let tail = |f: &&FieldRow| f.path.rsplit('.').next() == Some(name);
    let fold = |f: &&FieldRow| f.path.eq_ignore_ascii_case(name);
    for m in [
        live().filter(tail).collect::<Vec<_>>(),
        live().filter(fold).collect::<Vec<_>>(),
    ] {
        match m.as_slice() {
            [] => {}
            [f] => return Ok(Some(f)),
            _ => {
                return Err(bad(format!(
                    "more than one column is called `{name}`: give its path"
                )));
            }
        }
    }
    Ok(None)
}

impl<'a> Replay<'a> {
    pub fn new(s: &'a Snapshot) -> Result<Self> {
        let ds = &s.dataset;
        // Lance keeps no min/max to begin with.
        if ds.meta.redaction == "redacted" && ds.meta.format != Format::Lance {
            return Err(CoreError::InvalidArgument(
                "a redacted archive keeps ranks instead of min/max values: queries cannot be replayed on it; scan without --redact".into(),
            ));
        }
        let files: Vec<&FileRow> = ds.files.iter().filter(|f| f.is_live_data()).collect();
        let index: HashMap<u64, usize> = files
            .iter()
            .enumerate()
            .map(|(i, f)| (f.file_id, i))
            .collect();
        let modelled = crate::rules::modelled_files(ds);
        let skip: BTreeSet<i32> = ds
            .fields
            .iter()
            .filter(|f| f.is_tombstoned || f.is_system_lineage)
            .map(|f| f.field_id)
            .collect();
        let mut units: Vec<Unit> = Vec::new();
        let mut unit_of = Vec::with_capacity(ds.chunks.len());
        let mut ids: HashMap<(u64, u32), u32> = HashMap::new();
        let mut last: Option<((u64, u32), u32)> = None;
        let lance = ds.meta.format == Format::Lance;
        let mut seen = vec![false; files.len()];
        for c in &ds.chunks {
            let Some(&fi) = index.get(&c.file_id) else {
                unit_of.push(UNSEEN);
                continue;
            };
            // On Lance the ordinal is the column's.
            let id = (c.file_id, if lance { 0 } else { c.unit_ordinal });
            let u = match last {
                Some((k, u)) if k == id => u,
                _ => *ids.entry(id).or_insert_with(|| {
                    let whole = modelled.contains(&c.file_id);
                    units.push(Unit {
                        file: fi,
                        bytes: if whole {
                            files[fi]
                                .size_bytes
                                .saturating_sub(files[fi].tombstoned_bytes)
                        } else {
                            0
                        },
                        rows: c.row_count,
                    });
                    seen[fi] = true;
                    (units.len() - 1) as u32
                }),
            };
            last = Some((id, u));
            unit_of.push(u);
            if !skip.contains(&c.field_id) && !modelled.contains(&c.file_id) {
                units[u as usize].bytes += c.compressed_bytes;
            }
        }
        // Files whose metadata could not be read: read whole.
        for (i, f) in files.iter().enumerate().filter(|(i, _)| !seen[*i]) {
            units.push(Unit {
                file: i,
                bytes: f.size_bytes.saturating_sub(f.tombstoned_bytes),
                rows: f.row_count.unwrap_or(0),
            });
        }
        let frags: HashMap<u64, &str> = ds
            .fragments
            .iter()
            .map(|f| (f.fragment_id, f.partition.as_deref().unwrap_or("")))
            .collect();
        let mut parsed: HashMap<&str, serde_json::Value> = HashMap::new();
        let parts = files
            .iter()
            .map(|f| {
                let p = f
                    .fragment_id
                    .and_then(|id| frags.get(&id))
                    .copied()
                    .unwrap_or("");
                let v = parsed
                    .entry(p)
                    .or_insert_with(|| serde_json::from_str(p).unwrap_or_default());
                (p, v.clone())
            })
            .collect();
        let deletes = ds
            .files
            .iter()
            .filter(|f| {
                matches!(
                    f.kind,
                    FileKind::PositionDelete
                        | FileKind::EqualityDelete
                        | FileKind::DeletionVector
                        | FileKind::LanceDeletion
                ) && f.reachability == Reachability::Active
                    && !f.is_pinned()
                    && !matches!(&f.probe, ProbeStatus::Skipped(r)
                        if r == crate::formats::iceberg::DANGLING)
            })
            .collect();
        let basis = if lance {
            ReadsBasis::LanceModel
        } else if files.iter().any(|f| modelled.contains(&f.file_id)) {
            ReadsBasis::Files
        } else {
            ReadsBasis::RowGroups
        };
        Ok(Self {
            s,
            files,
            modelled,
            units,
            unit_of,
            parts,
            basis,
            deletes,
        })
    }

    fn bind<'q>(&self, q: &'q Query) -> Result<Vec<Bound<'q>>> {
        let ds = &self.s.dataset;
        q.conds
            .iter()
            .map(|c| {
                let field = find_field(ds, &c.column)?;
                let coder = field.map(|f| Coder::new(ds, f));
                let ranges = match &coder {
                    Some(k) => k.ranges(&c.test)?,
                    None => Vec::new(),
                };
                // The partition key of that name. On Iceberg a transformed
                // partition field may share its source column's name (e.g.
                // day(ts) named "ts"), so only bind when the spec says it is
                // an identity transform of that field.
                let pf = &ds.meta.maintenance.partition_fields;
                let key = self
                    .parts
                    .iter()
                    .filter_map(|(_, v)| v.as_object())
                    .flat_map(|m| m.keys())
                    .find(|k| match field {
                        Some(f) if ds.meta.format == Format::Iceberg && !pf.is_empty() => {
                            pf.iter().any(|p| {
                                p.name == **k
                                    && p.source_id == f.field_id
                                    && p.transform == "identity"
                            })
                        }
                        Some(f) => **k == f.path,
                        None => {
                            ds.meta.format != Format::Iceberg && k.eq_ignore_ascii_case(&c.column)
                        }
                    })
                    .cloned();
                if field.is_none() && key.is_none() {
                    return Err(bad(format!("unknown column `{}`", c.column)));
                }
                let part_hit = key.map(|k| {
                    let mut memo: HashMap<&str, bool> = HashMap::new();
                    self.parts
                        .iter()
                        .map(|(label, v)| {
                            *memo.entry(label).or_insert_with(|| {
                                part_hits(ds, v.get(&k), coder.as_ref(), &ranges, &c.test)
                            })
                        })
                        .collect()
                });
                Ok(Bound {
                    path: field.map_or_else(|| c.column.clone(), |f| f.path.clone()),
                    field: field.map(|f| f.field_id),
                    ranges,
                    part_hit,
                    test: &c.test,
                })
            })
            .collect()
    }

    /// Which units each condition leaves, and which all of them do.
    fn hits(&self, bound: &[Bound<'_>]) -> Vec<Vec<bool>> {
        bound
            .iter()
            .map(|b| {
                let mut hit: Vec<bool> = match &b.part_hit {
                    Some(p) => self.units.iter().map(|u| p[u.file]).collect(),
                    None => vec![true; self.units.len()],
                };
                let Some(id) = b.field else { return hit };
                for (c, u) in self.s.dataset.chunks.iter().zip(&self.unit_of) {
                    if c.field_id == id && *u != UNSEEN && hit[*u as usize] {
                        hit[*u as usize] = chunk_hits(c, &b.ranges);
                    }
                }
                hit
            })
            .collect()
    }

    /// Delete files read beside the data `read` marks (by unit): one a
    /// data file owns when that file is read, one of a partition when any
    /// file of it is (see [`crate::sim::funnel`]).
    fn delete_bytes(&self, read: &[bool]) -> u64 {
        if self.deletes.is_empty() {
            return 0;
        }
        let ds = &self.s.dataset;
        let part_of: HashMap<u64, &str> = ds
            .fragments
            .iter()
            .map(|f| (f.fragment_id, f.partition.as_deref().unwrap_or("")))
            .collect();
        let (mut frags, mut parts) = (BTreeSet::new(), BTreeSet::new());
        let (mut got, mut all) = (0u64, 0u64);
        for (u, r) in self.units.iter().zip(read) {
            all += u.bytes;
            if *r {
                got += u.bytes;
                frags.extend(self.files[u.file].fragment_id);
                parts.insert(self.parts[u.file].0);
            }
        }
        self.deletes
            .iter()
            .map(|f| {
                let spread = matches!(&f.probe, ProbeStatus::Skipped(r)
                    if r == crate::formats::iceberg::SPREAD);
                let hit = match f.fragment_id {
                    _ if spread => {
                        return (f.size_bytes as f64 * got as f64 / all.max(1) as f64).round()
                            as u64;
                    }
                    Some(id) if f.kind != FileKind::EqualityDelete => frags.contains(&id),
                    Some(id) => part_of.get(&id).is_none_or(|p| parts.contains(p)),
                    None => got > 0,
                };
                if hit { f.size_bytes } else { 0 }
            })
            .sum()
    }

    /// Of each unit's bytes, those of `fields`; a file whose columns are
    /// not known is read whole.
    fn narrow(&self, fields: &BTreeSet<i32>) -> Vec<u64> {
        let mut of = vec![(0u64, 0u64); self.units.len()];
        for (c, u) in self.s.dataset.chunks.iter().zip(&self.unit_of) {
            if *u != UNSEEN {
                let e = &mut of[*u as usize];
                e.1 += c.compressed_bytes;
                if fields.contains(&c.field_id) {
                    e.0 += c.compressed_bytes;
                }
            }
        }
        // On modelled files (manifest/stats-first), only planned columns have
        // chunks; the rest of the columns live in `FieldRow::extra_bytes`.
        let (mut extra_sel, mut extra_all) = (0u64, 0u64);
        if !self.modelled.is_empty() {
            for f in &self.s.dataset.fields {
                if !f.is_tombstoned && !f.is_system_lineage {
                    extra_all = extra_all.saturating_add(f.extra_bytes);
                    if fields.contains(&f.field_id) {
                        extra_sel = extra_sel.saturating_add(f.extra_bytes);
                    }
                }
            }
        }
        self.units
            .iter()
            .zip(of)
            .map(|(u, (part, all))| {
                if self.modelled.contains(&self.files[u.file].file_id) && extra_all > 0 {
                    let chunk_part = if all > u.bytes && all > 0 {
                        (u.bytes as u128 * part as u128 / all as u128) as u64
                    } else {
                        part
                    };
                    let rest = u.bytes.saturating_sub(all);
                    let extra_part = (rest as u128 * extra_sel as u128 / extra_all as u128) as u64;
                    chunk_part.saturating_add(extra_part).min(u.bytes)
                } else if all == 0 {
                    u.bytes
                } else {
                    // A modelled file's bytes are its size: scale.
                    (u.bytes as u128 * part as u128 / all as u128).min(u.bytes as u128) as u64
                }
            })
            .collect()
    }

    /// What `q` reads now.
    pub fn reads(&self, q: &Query) -> Result<QueryReads> {
        let lance = self.s.dataset.meta.format == Format::Lance;
        if !lance && q.is_vector() {
            return Err(bad("vector(…) needs a Lance dataset"));
        }
        let fields = selected(&self.s.dataset, q)?;
        if lance {
            return Lance::now(self, fields).query(q);
        }
        if let Some(b) = q.take {
            return Ok(self.batch(b, fields.as_ref()));
        }
        let bound = self.bind(q)?;
        let hits = self.hits(&bound);
        let read: Vec<bool> = (0..self.units.len())
            .map(|i| hits.iter().all(|h| h[i]))
            .collect();
        let part = fields.map(|f| self.narrow(&f));
        Ok(self.sum(&read, unpruned(&bound, &hits), part.as_deref()))
    }

    /// A training batch: the row groups its runs of rows fall in, whole. A
    /// run starts at a multiple of its length, so one as long as the row
    /// groups reads one of them.
    fn batch(&self, b: Batch, fields: Option<&BTreeSet<i32>>) -> QueryReads {
        let part = fields.map(|f| self.narrow(f));
        let of = |i: usize| part.as_ref().map_or(self.units[i].bytes, |p| p[i]);
        let rows: u64 = self.units.iter().map(|u| u.rows).sum();
        let (n, len) = (u64::from(b.rows).min(rows), u64::from(b.block));
        // Runs drawn, of all the runs there are.
        let runs = (n.div_ceil(len.max(1)) as f64).max(1.0);
        let all = rows.div_ceil(len.max(1)).max(1) as f64;
        let columns = &self.s.assessment.columns;
        let wanted = columns
            .iter()
            .filter(|c| fields.is_some_and(|f| f.contains(&c.field_id)))
            .count() as u64;
        let (mut at, mut units, mut bytes) = (0u64, 0f64, 0f64);
        let mut in_file: BTreeMap<usize, f64> = BTreeMap::new();
        for (i, u) in self.units.iter().enumerate().filter(|(_, u)| u.rows > 0) {
            let last = (at + u.rows - 1) / len.max(1);
            let touching = (last - at / len.max(1) + 1) as f64;
            at += u.rows;
            // Drawn without replacement: none of them touches it.
            let miss = if runs + touching > all {
                0.0
            } else {
                (1.0 - touching / all).powf(runs)
            };
            units += 1.0 - miss;
            bytes += (1.0 - miss) * of(i) as f64;
            *in_file.entry(u.file).or_insert(1.0) *= miss;
        }
        let total: u64 = (0..self.units.len()).map(of).sum();
        let deletes: u64 = self.deletes.iter().map(|f| f.size_bytes).sum();
        let units = units.round() as u64;
        // Neighbouring columns come in one request: with columns named, at
        // most one each.
        let each = if fields.is_some() { wanted.max(1) } else { 1 };
        let delete_bytes = (deletes as f64 * bytes / total.max(1) as f64) as u64;
        QueryReads {
            files: in_file.values().map(|m| 1.0 - m).sum::<f64>().ceil() as u64,
            units,
            bytes: bytes as u64 + delete_bytes,
            total_bytes: total + deletes,
            delete_bytes,
            unpruned: Vec::new(),
            basis: ReadsBasis::Batches,
            row_bytes: None,
            requests: Some(units * each),
            needed_bytes: Some((total as u128 * n as u128 / rows.max(1) as u128) as u64),
        }
    }

    fn sum(&self, read: &[bool], unpruned: Vec<String>, part: Option<&[u64]>) -> QueryReads {
        let of = |i: usize| part.map_or(self.units[i].bytes, |p| p[i]);
        let mut files = BTreeSet::new();
        let (mut units, mut bytes) = (0, 0);
        for (i, u) in self.units.iter().enumerate().filter(|(i, _)| read[*i]) {
            files.insert(u.file);
            units += 1;
            bytes += of(i);
        }
        let delete_bytes = self.delete_bytes(read);
        QueryReads {
            files: files.len() as u64,
            units,
            bytes: bytes + delete_bytes,
            total_bytes: (0..self.units.len()).map(of).sum::<u64>()
                + self.deletes.iter().map(|f| f.size_bytes).sum::<u64>(),
            delete_bytes,
            unpruned,
            basis: self.basis,
            row_bytes: None,
            requests: None,
            needed_bytes: None,
        }
    }

    /// What `q` would read once `plan` ran. `Unsupported` with the reason
    /// when the metadata cannot tell.
    pub fn predict(
        &self,
        plan: &SimPlan,
        q: &Query,
        measured: Option<&Measured>,
    ) -> Result<QueryReads> {
        let lance = self.s.dataset.meta.format == Format::Lance;
        if !lance && q.is_vector() {
            return Err(bad("vector(…) needs a Lance dataset"));
        }
        let fields = selected(&self.s.dataset, q)?;
        if plan.shuffle {
            let Some(b) = q.take else {
                return Err(no_estimate(
                    "a shuffled copy is for training batches: run other queries on the original",
                ));
            };
            return self.shuffled(b, &sim::project(self.s, plan, measured)?, fields);
        }
        let p = sim::project(self.s, plan, measured)?;
        if lance {
            return Lance::after(self, &p, fields).query(q);
        }
        if let Some(b) = q.take {
            // Which rows share a row group does not matter to a batch, only
            // how large the row groups are.
            if p.surgical.is_some() {
                return Err(no_estimate(
                    "the plan sorts by no column: which rows share a row group afterwards is unknown",
                ));
            }
            return Ok(self.batch_after(b, &p, fields.as_ref()));
        }
        let bound = self.bind(q)?;
        if let Some(sg) = &p.surgical {
            // The files left alone as they are, the selection rewritten.
            let rest: BTreeSet<u64> = self
                .files
                .iter()
                .map(|f| f.file_id)
                .filter(|id| !sg.file_ids.contains(id))
                .collect();
            let part = crate::scope::subset(self.s, &sg.file_ids);
            let full = SimPlan {
                rewrite: Rewrite::Full,
                ..p.plan.clone()
            };
            let mut a = Replay::new(&part)?.predict(&full, q, measured)?;
            if !rest.is_empty() {
                let kept = crate::scope::subset(self.s, &rest);
                let b = Replay::new(&kept)?.reads(q)?;
                a.files += b.files;
                a.units += b.units;
                a.bytes += b.bytes;
                a.total_bytes += b.total_bytes;
                a.delete_bytes += b.delete_bytes;
                a.unpruned.retain(|c| b.unpruned.contains(c));
            }
            return Ok(a);
        }
        let part = fields.as_ref().map(|f| self.narrow(f));
        self.predict_full(&p, &bound, measured, fields.as_ref(), part.as_deref())
    }

    /// A batch on the layout a rewrite leaves: even row groups.
    fn batch_after(
        &self,
        b: Batch,
        p: &sim::Projection,
        fields: Option<&BTreeSet<i32>>,
    ) -> QueryReads {
        let now = self.batch(b, fields);
        let total: f64 = p
            .columns
            .iter()
            .filter(|c| fields.is_none_or(|f| f.contains(&c.field_id)))
            .map(|c| c.bytes_after as f64)
            .sum();
        let rows: u64 = self.units.iter().map(|u| u.rows).sum();
        let n = p.after.units.max(1) as f64;
        let runs = u64::from(b.rows).min(rows).div_ceil(u64::from(b.block)) as f64;
        // A run lies across a boundary as often as it is long beside one.
        let span = (1.0 + f64::from(b.block) * n / rows.max(1) as f64).min(n);
        let units = n * (1.0 - (1.0 - span / n).powf(runs));
        QueryReads {
            files: units.ceil().min(p.after.files as f64) as u64,
            units: units.round() as u64,
            bytes: (total * units / n) as u64,
            total_bytes: total as u64,
            delete_bytes: 0,
            requests: now
                .requests
                .map(|r| (r as f64 / now.units.max(1) as f64 * units).round() as u64),
            ..now
        }
    }

    /// A batch read in order from a shuffled copy: its own rows and little
    /// else.
    fn shuffled(
        &self,
        b: Batch,
        p: &sim::Projection,
        fields: Option<BTreeSet<i32>>,
    ) -> Result<QueryReads> {
        let whole = Batch {
            rows: b.rows,
            block: b.rows,
        };
        if self.s.dataset.meta.format == Format::Lance {
            return Lance::after(self, p, fields).take(whole);
        }
        // The copy's row groups hold a batch, or a few small ones.
        let now = self.batch(whole, fields.as_ref());
        let needed = now.needed_bytes.unwrap_or(0);
        Ok(QueryReads {
            files: 1,
            units: 1,
            bytes: needed
                * (sim::shuffle::group_rows(self.s, u64::from(b.rows).max(1))
                    / u64::from(b.rows).max(1)),
            total_bytes: now.total_bytes - self.deletes.iter().map(|f| f.size_bytes).sum::<u64>(),
            delete_bytes: 0,
            requests: now.requests.map(|r| r / now.units.max(1)),
            ..now
        })
    }

    fn predict_full(
        &self,
        p: &sim::Projection,
        bound: &[Bound<'_>],
        measured: Option<&Measured>,
        fields: Option<&BTreeSet<i32>>,
        part: Option<&[u64]>,
    ) -> Result<QueryReads> {
        let of = |i: usize| part.map_or(self.units[i].bytes, |p| p[i]);
        let ds = &self.s.dataset;
        let plan = &p.plan;
        if plan.curve != Curve::None {
            return Err(no_estimate(
                "a Z-order or Hilbert layout's min/max values cannot be derived from today's",
            ));
        }
        let Some(sort) = plan.order_by.first() else {
            return Err(no_estimate(
                "the plan sorts by no column: which rows share a row group afterwards is unknown",
            ));
        };
        let sort = find_field(ds, sort)?.ok_or_else(|| bad(format!("unknown column `{sort}`")))?;
        let on_sort: Vec<&Bound<'_>> = bound
            .iter()
            .filter(|b| b.field == Some(sort.field_id))
            .collect();
        let hits = self.hits(bound);

        // Units by partition, in label order.
        let mut by_part: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
        for (i, u) in self.units.iter().enumerate() {
            by_part.entry(self.parts[u.file].0).or_default().push(i);
        }
        // Each partition's files and row groups, as `sim::project` counts
        // them.
        let parts = crate::rules::file_partitions(ds);
        let target = plan.target_file_mb.max(1) << 20;
        let layout = sim::parts_after(self.s, &parts, p.after.data_bytes as f64, target);
        // Column bytes only, as `reads` counts them.
        let before: u64 = (0..self.units.len()).map(of).sum();
        let after: f64 = p
            .columns
            .iter()
            .filter(|c| fields.is_none_or(|f| f.contains(&c.field_id)))
            .map(|c| c.bytes_after as f64)
            .sum();
        let per_byte = after / before.max(1) as f64;

        let sample = measured
            .and_then(|m| m.key_sample.as_ref())
            .filter(|k| k.path == sort.path);
        let mass = (!on_sort.is_empty())
            .then(|| KeyMass::new(self, sort, &on_sort, sample))
            .transpose()?;
        let (mut files, mut units, mut bytes) = (0u64, 0u64, 0f64);
        let mut sort_skips = false;
        for (label, idx) in &by_part {
            // Row groups of the partition the sort conditions leave.
            let (pf, pu) = layout.get(label).map_or((1, 1), |l| (l.files, l.units));
            let read: u64 = match &mass {
                None => pu,
                Some(m) => {
                    let spans = m.spans(idx, pu, &on_sort)?;
                    sort_skips |= spans.iter().map(|(a, b)| b - a).sum::<u64>() < pu;
                    spans.iter().map(|(a, b)| b - a).sum()
                }
            };
            // Any other column spans the partition in every one of them:
            // it prunes only what it rules out for the whole partition.
            let possible = bound
                .iter()
                .zip(&hits)
                .all(|(b, h)| b.field == Some(sort.field_id) || idx.iter().any(|i| h[*i]));
            if !possible || read == 0 {
                continue;
            }
            let b: u64 = idx.iter().map(|i| of(*i)).sum();
            units += read;
            files += read.div_ceil(pu.div_ceil(pf)).min(pf);
            bytes += b as f64 * per_byte * read as f64 / pu as f64;
        }
        // Sorting shrinks a column by anything from nothing to nearly all of
        // it: without a sample, a wide one leaves the prediction too open.
        let share = |c: &crate::rules::ColumnStats| {
            let all = part.map_or(self.s.assessment.totals.chunk_bytes, |_| before);
            sim::disorder(c) * c.compressed_bytes as f64 / all.max(1) as f64
        };
        if bytes > 0.0
            && measured.is_none()
            && let Some(k) = self
                .s
                .assessment
                .columns
                .iter()
                .find(|c| c.field_id == sort.field_id)
                .map(share)
            && k > crate::prove::TOLERANCE
        {
            return Err(no_estimate(format!(
                "`{}` is {:.0}% of what it reads, and how far sorting shrinks it is unknown: --sample-mb measures it",
                sort.path,
                k * 100.0
            )));
        }
        let mut open: Vec<String> = Vec::new();
        for (b, h) in bound.iter().zip(&hits) {
            let skips = if b.field == Some(sort.field_id) {
                sort_skips
            } else {
                by_part.values().any(|idx| !idx.iter().any(|i| h[*i]))
            };
            if !skips && !open.contains(&b.path) {
                open.push(b.path.clone());
            }
        }
        Ok(QueryReads {
            files,
            units,
            bytes: bytes.round() as u64,
            total_bytes: after.round() as u64,
            delete_bytes: 0,
            unpruned: open,
            basis: match (&mass, sample) {
                (None, _) => ReadsBasis::UpperBound,
                (_, Some(_)) => ReadsBasis::Sampled,
                _ => ReadsBasis::Quantiles,
            },
            row_bytes: None,
            requests: None,
            needed_bytes: None,
        })
    }
}

fn unpruned(bound: &[Bound<'_>], hits: &[Vec<bool>]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for (b, h) in bound.iter().zip(hits) {
        if h.iter().all(|x| *x) && !out.contains(&b.path) {
            out.push(b.path.clone());
        }
    }
    out
}

/// Whether a chunk may hold a value of `ranges`. Without bounds it may,
/// unless every value is null: no comparison matches a null.
fn chunk_hits(c: &ChunkRow, ranges: &[KeyRange]) -> bool {
    if ranges.is_empty() || (c.row_count > 0 && c.null_count == Some(c.row_count)) {
        return false;
    }
    match (&c.min_sort_key, &c.max_sort_key) {
        (Some(lo), Some(hi)) => ranges.iter().any(|r| r.hits(lo, hi)),
        _ => true,
    }
}

/// Whether a partition value may match: a null never does, one that cannot
/// be read always may.
fn part_hits(
    ds: &Dataset,
    v: Option<&serde_json::Value>,
    coder: Option<&Coder<'_>>,
    ranges: &[KeyRange],
    test: &Test,
) -> bool {
    use serde_json::Value;
    let lit = match v {
        None | Some(Value::Object(_) | Value::Array(_)) => return true,
        Some(Value::Null) => return false,
        // Hive's name for a null.
        Some(Value::String(s)) if s == "__HIVE_DEFAULT_PARTITION__" => return false,
        Some(Value::String(s)) => Lit::Str(s.clone()),
        Some(Value::Bool(b)) => Lit::Bool(*b),
        Some(Value::Number(n)) => Lit::Num(n.to_string()),
    };
    let Some(k) = coder else {
        return match &lit {
            Lit::Str(s) | Lit::Num(s) => hive_hits(s, test),
            Lit::Bool(b) => hive_hits(&b.to_string(), test),
            Lit::Key(_) => true,
        };
    };
    let key = match (&lit, k.f.key_kind) {
        // Iceberg writes a date partition in days, a timestamp in units.
        (Lit::Num(n), KeyKind::Temporal) if ds.meta.format == Format::Iceberg => {
            let Ok(n) = n.parse::<i64>() else { return true };
            let us = match k.logical.as_str() {
                "date" => i128::from(n) * DAY_US,
                _ if k.nanos => i128::from(n).div_euclid(1000),
                _ => i128::from(n),
            };
            k.span(Some(us), Some(us))
        }
        _ => k.cmp(Cmp::Eq, &lit).ok().flatten(),
    };
    match key {
        Some(KeyRange {
            lo: Some((lo, _)),
            hi: Some((hi, _)),
        }) => ranges.iter().any(|r| r.hits(&lo, &hi)),
        _ => true,
    }
}

// ---------------------------------------------------------------------------
// The planned layout
// ---------------------------------------------------------------------------

/// Sampled bounds a row group must hold to take its rows' spread from
/// them rather than spreading them evenly.
const MIN_SAMPLED: usize = 16;

/// How the sort column's rows are spread over its values.
struct KeyMass<'r, 'a> {
    r: &'r Replay<'a>,
    column: &'a str,
    axis: Axis,
    /// The sort column's chunk of each unit.
    chunk: Vec<Option<&'a ChunkRow>>,
    /// Sampled runs of equal row counts, sorted, and their positions.
    sample: Vec<(Vec<u8>, Vec<u8>)>,
}

impl<'r, 'a> KeyMass<'r, 'a> {
    fn new(
        r: &'r Replay<'a>,
        sort: &'a FieldRow,
        on_sort: &[&Bound<'_>],
        sample: Option<&sim::KeySample>,
    ) -> Result<Self> {
        let mut chunk: Vec<Option<&ChunkRow>> = vec![None; r.units.len()];
        for (c, u) in r.s.dataset.chunks.iter().zip(&r.unit_of) {
            if c.field_id == sort.field_id && *u != UNSEEN {
                chunk[*u as usize] = Some(c);
            }
        }
        let sample: Vec<(Vec<u8>, Vec<u8>)> = sample.map(|s| s.runs.clone()).unwrap_or_default();
        let bounds: Vec<(&[u8], &[u8])> = chunk
            .iter()
            .flatten()
            .filter_map(|c| Some((c.min_sort_key.as_deref()?, c.max_sort_key.as_deref()?)))
            .collect();
        if sample.is_empty() {
            Self::refuse_skew(&sort.path, &bounds, on_sort)?;
        }
        let mut keys: Vec<&[u8]> = bounds.iter().flat_map(|(a, b)| [*a, *b]).collect();
        keys.extend(
            sample
                .iter()
                .flat_map(|(a, b)| [a.as_slice(), b.as_slice()]),
        );
        for q in on_sort.iter().flat_map(|b| &b.ranges) {
            keys.extend(
                [&q.lo, &q.hi]
                    .into_iter()
                    .flatten()
                    .map(|(k, _)| k.as_slice()),
            );
        }
        Ok(Self {
            r,
            column: &sort.path,
            axis: Axis::of_keys(keys),
            chunk,
            sample,
        })
    }

    /// Bounds show no more than where values start and end. When they
    /// repeat, few values own many rows, and an even spread would promise
    /// too much.
    fn refuse_skew(path: &str, bounds: &[(&[u8], &[u8])], on_sort: &[&Bound<'_>]) -> Result<()> {
        if bounds.len() < 4 {
            return Ok(());
        }
        let mut ends: BTreeMap<&[u8], usize> = BTreeMap::new();
        for (a, b) in bounds {
            *ends.entry(a).or_default() += 1;
            if a != b {
                *ends.entry(b).or_default() += 1;
            }
        }
        // A value that bounds half of the row groups or more, asked for.
        let hot = ends.iter().any(|(k, n)| {
            n * 2 >= bounds.len()
                && on_sort
                    .iter()
                    .all(|b| b.ranges.iter().any(|q| q.hits(k, k)))
        });
        if hot || ends.len() * 2 <= bounds.len() {
            return Err(no_estimate(format!(
                "row groups share the same min/max values of `{path}`: a few values own much of the data, and how much is not in the metadata; sample it (sim --sample-mb)"
            )));
        }
        Ok(())
    }

    /// The row groups `pu` of a partition (its units `idx`) that the
    /// conditions on the sort column leave, as half-open spans.
    fn spans(&self, idx: &[usize], pu: u64, on_sort: &[&Bound<'_>]) -> Result<Vec<(u64, u64)>> {
        let mut iv: Vec<Interval> = Vec::new();
        let (mut rows, mut nulls, mut unknown) = (0f64, 0f64, 0f64);
        let (mut min, mut max): (Option<&[u8]>, Option<&[u8]>) = (None, None);
        for i in idx {
            let u = &self.r.units[*i];
            let all = u.rows as f64;
            let n = self.chunk[*i]
                .and_then(|c| Option::<u64>::from(c.null_count))
                .unwrap_or(0)
                .min(u.rows);
            let live = u.rows - n;
            rows += all;
            nulls += n as f64;
            match self.chunk[*i]
                .and_then(|c| Some((c.min_sort_key.as_deref()?, c.max_sort_key.as_deref()?)))
            {
                _ if live == 0 => {}
                Some((lo, hi)) => {
                    min = Some(min.map_or(lo, |m| m.min(lo)));
                    max = Some(max.map_or(hi, |m| m.max(hi)));
                    self.spread(lo, hi, live, &mut iv);
                }
                None => unknown += live as f64,
            }
        }
        if unknown > 0.1 * rows {
            return Err(no_estimate(format!(
                "{:.0}% of a partition's rows have no min/max of `{}`",
                unknown / rows * 100.0,
                self.column
            )));
        }
        let (Some(min), Some(max)) = (min, max) else {
            return Ok(Vec::new());
        };
        let pieces = metrics::pieces(&iv);
        let mass = metrics::Mass::of(&pieces);
        let known = mass.total();
        // Rows below `x` (with those at `x` when `incl`), as a position
        // among the row groups; nulls sort to one end.
        let scale = if known > 0.0 {
            (rows - nulls) / known * pu as f64 / rows
        } else {
            0.0
        };
        let below = |x: f64, incl: bool| -> f64 { mass.below(x, incl) * scale };
        let mut left = vec![(0u64, pu)];
        for b in on_sort {
            let mut spans: Vec<(u64, u64)> = b
                .ranges
                .iter()
                .filter(|q| q.hits(min, max))
                .map(|q| {
                    let a =
                        q.lo.as_ref()
                            .map_or(0.0, |(k, open)| below(self.axis.pos(k), *open));
                    let z =
                        q.hi.as_ref()
                            .map_or(scale * known, |(k, open)| below(self.axis.pos(k), !*open));
                    // At least the row group the value falls in.
                    let s = ((a + 1e-9).floor() as u64).min(pu - 1);
                    let e = ((z - 1e-9).ceil().max(0.0) as u64).clamp(s + 1, pu);
                    (s, e)
                })
                .collect();
            spans.sort_unstable();
            let mut merged: Vec<(u64, u64)> = Vec::new();
            for (s, e) in spans {
                match merged.last_mut() {
                    Some(l) if s <= l.1 => l.1 = l.1.max(e),
                    _ => merged.push((s, e)),
                }
            }
            left = left
                .iter()
                .flat_map(|(a, b)| {
                    merged
                        .iter()
                        .map(|(s, e)| (*(a.max(s)), *(b.min(e))))
                        .filter(|(s, e)| s < e)
                        .collect::<Vec<_>>()
                })
                .collect();
        }
        Ok(left)
    }

    /// `rows` rows between `lo` and `hi`: as the sampled keys in between
    /// are spread, evenly without enough of them.
    fn spread(&self, lo: &[u8], hi: &[u8], rows: u64, out: &mut Vec<Interval>) {
        let from = self.sample.partition_point(|(a, _)| a.as_slice() < lo);
        let to = self.sample.partition_point(|(_, b)| b.as_slice() <= hi);
        let mut push = |a: &[u8], b: &[u8], rows: u64| {
            out.push(Interval {
                lo: self.axis.pos(a),
                hi: self.axis.pos(b),
                bytes: 0,
                rows,
            });
        };
        if to < from + MIN_SAMPLED {
            return push(lo, hi, rows);
        }
        let n = (to - from) as u64;
        let mut given = 0;
        for (i, (a, b)) in self.sample[from..to].iter().enumerate() {
            let upto = (u128::from(rows) * (i as u128 + 1) / u128::from(n)) as u64;
            push(a, b, upto - given);
            given = upto;
        }
    }
}

// ---------------------------------------------------------------------------
// Lance
// ---------------------------------------------------------------------------

/// Entries of one B-tree page.
const LANCE_INDEX_PAGE_ROWS: f64 = 4096.0;
/// Fixed-width columns narrower than this are read whole by a filtered
/// scan, the others only at the rows that match: Lance's own thresholds,
/// for local disks and for object stores.
const EARLY_BYTES_LOCAL: u64 = 10;
const EARLY_BYTES_CLOUD: u64 = 1000;
/// Reads closer together than this become one request, and what lies between
/// is read too: Lance's block size on local disks and on object stores.
const LANCE_BLOCK_LOCAL: u64 = 4 * 1024;
const LANCE_BLOCK_CLOUD: u64 = 64 * 1024;
/// The most one mini-block holds; a value in it costs all of it.
const LANCE_CHUNK_BYTES: u64 = 16 * 1024;

/// Lance keeps no min/max: what a query reads follows from the columns it
/// selects, from which of them a filtered scan reads whole, and from which
/// fragments an index covers. Checked against pylance's own read counters
/// on public tables (`tests/real_tables`): scans within a few percent, rows
/// fetched one by one within about 2×.
struct Lance<'r, 'a> {
    r: &'r Replay<'a>,
    frags: Vec<LanceFrag>,
    /// The columns the query reads, by field.
    columns: BTreeMap<i32, LanceColumn>,
    /// The maintenance ran: each index covers everything.
    maintained: bool,
    /// Live bytes after over before.
    scale: f64,
}

#[derive(Default, Clone)]
struct LanceFrag {
    rows: u64,
    /// Its data files that hold a column the query reads, and the bytes
    /// read to open them.
    files: u64,
    open: u64,
    /// Bytes of each column the query reads.
    columns: HashMap<i32, u64>,
    any_index: bool,
}

impl LanceFrag {
    fn bytes(&self) -> u64 {
        self.open + self.columns.values().sum::<u64>()
    }
}

/// One column a query reads.
struct LanceColumn {
    bytes: u64,
    /// Stored width of a value; `None` when it varies.
    width: Option<u64>,
    /// Inside a list: its values are not the table's rows.
    nested: bool,
    /// Bytes of the mini-block a value lies in, where it does (2.1+).
    chunk: u64,
    /// Offsets and bytes lie apart (2.0 format): a value takes two requests.
    apart: bool,
    /// The version of a file whose page layout is not known: what a row
    /// fetched from it costs is not either.
    unknown: Option<String>,
}

/// What a scalar index says for one condition.
struct LanceIndex {
    covered: Vec<bool>,
    /// Bytes read to look one value up, and for each matching row.
    lookup: f64,
    entry: f64,
}

/// Stored width of a fixed-width Lance type.
fn lance_width(logical: &str) -> Option<u64> {
    let mut it = logical.split(':');
    Some(match it.next()? {
        "bool" | "int8" | "uint8" => 1,
        "int16" | "uint16" | "halffloat" => 2,
        "int32" | "uint32" | "float" | "date32" | "time32" => 4,
        "int64" | "uint64" | "double" | "date64" | "time64" | "timestamp" | "duration" => 8,
        "decimal" => 16,
        "fixed_size_binary" => it.next()?.parse().ok()?,
        "fixed_size_list" => {
            let (item, n) = logical.strip_prefix("fixed_size_list:")?.rsplit_once(':')?;
            lance_width(item)? * n.parse::<u64>().ok()?
        }
        _ => return None,
    })
}

/// Vectors shorter than this are measurements (a position, a box), not
/// embeddings: nobody builds an index on them.
const EMBEDDING_DIMENSIONS: u64 = 32;

/// Whether a column holds embeddings, what nearest-neighbour searches are
/// for.
pub(crate) fn is_vector_type(logical: &str) -> bool {
    logical
        .strip_prefix("fixed_size_list:")
        .and_then(|r| r.rsplit_once(':'))
        .is_some_and(|(item, n)| {
            matches!(item, "float" | "double" | "halffloat")
                && n.parse::<u64>().is_ok_and(|n| n >= EMBEDDING_DIMENSIONS)
        })
}

impl<'r, 'a> Lance<'r, 'a> {
    /// The table as it is, seen through the columns in `fields` (`None`:
    /// every one).
    fn now(r: &'r Replay<'a>, fields: Option<BTreeSet<i32>>) -> Self {
        let ds = &r.s.dataset;
        let mut frags: BTreeMap<u64, LanceFrag> = BTreeMap::new();
        for f in &ds.fragments {
            let e = frags.entry(f.fragment_id).or_default();
            e.rows = f.row_count;
            e.any_index = f.has_index_coverage == Some(true);
        }
        let lists: Vec<String> = ds
            .fields
            .iter()
            .filter(|f| {
                let t = f.logical_type.as_deref().unwrap_or("");
                t.starts_with("list") || t.starts_with("large_list") || t.starts_with("map")
            })
            .map(|f| format!("{}.", f.path))
            .collect();
        let mut columns: BTreeMap<i32, LanceColumn> = BTreeMap::new();
        for f in ds.fields.iter().filter(|f| {
            !f.is_tombstoned
                && !f.is_system_lineage
                && fields.as_ref().is_none_or(|s| s.contains(&f.field_id))
        }) {
            columns.insert(
                f.field_id,
                LanceColumn {
                    bytes: 0,
                    width: lance_width(f.logical_type.as_deref().unwrap_or("")),
                    nested: lists.iter().any(|l| f.path.starts_with(l)),
                    chunk: 0,
                    apart: false,
                    unknown: None,
                },
            );
        }
        let files: HashMap<u64, &FileRow> = r.files.iter().map(|f| (f.file_id, *f)).collect();
        let mut opened: BTreeSet<u64> = BTreeSet::new();
        let mut layouts: HashMap<i32, String> = HashMap::new();
        for (c, u) in ds.chunks.iter().zip(&r.unit_of) {
            let (Some(col), Some(f)) = (columns.get_mut(&c.field_id), files.get(&c.file_id)) else {
                continue;
            };
            if *u == UNSEEN {
                continue;
            }
            col.bytes += c.compressed_bytes;
            if let Some(l) = crate::formats::lance::chunk_layout(c) {
                layouts.entry(c.field_id).or_insert_with(|| l.to_string());
            } else if c.compressed_bytes > 0
                && let Some(v) = f.format_version.as_deref()
                && crate::formats::lance::file_version(v) >= (2, 1)
            {
                col.unknown = Some(v.to_string());
            }
            let e = frags.entry(f.fragment_id.unwrap_or(0)).or_default();
            *e.columns.entry(c.field_id).or_default() += c.compressed_bytes;
            if opened.insert(c.file_id) {
                e.files += 1;
                e.open += f.meta_bytes.unwrap_or(0);
            }
        }
        // A file whose columns are not known is read whole.
        let known: BTreeSet<u64> = ds.chunks.iter().map(|c| c.file_id).collect();
        for f in r.files.iter().filter(|f| !known.contains(&f.file_id)) {
            let e = frags.entry(f.fragment_id.unwrap_or(0)).or_default();
            e.files += 1;
            e.open += f.size_bytes.saturating_sub(f.tombstoned_bytes);
        }
        let frags: Vec<LanceFrag> = frags.into_values().filter(|f| f.files > 0).collect();
        let rows: u64 = frags.iter().map(|f| f.rows).sum();
        for (id, c) in &mut columns {
            let own = c.bytes / rows.max(1);
            match layouts.get(id).map(String::as_str) {
                Some("mini-block") => c.chunk = (own * 256).clamp(1024, LANCE_CHUNK_BYTES),
                Some(_) => {}
                None => c.apart = c.width.is_none(),
            }
        }
        Self {
            r,
            frags,
            columns,
            maintained: false,
            scale: 1.0,
        }
    }

    /// Compacted into the projection's files, every index covering them.
    fn after(r: &'r Replay<'a>, p: &sim::Projection, fields: Option<BTreeSet<i32>>) -> Self {
        let now = Self::now(r, fields);
        let before: u64 = r
            .files
            .iter()
            .map(|f| f.size_bytes.saturating_sub(f.tombstoned_bytes))
            .sum();
        let scale = p.after.data_bytes as f64 / before.max(1) as f64;
        let n = p.after.files.max(1);
        let deleted: u64 = r.s.dataset.fragments.iter().map(|f| f.deleted_rows).sum();
        let rows: u64 = now.frags.iter().map(|f| f.rows).sum();
        let mut one = LanceFrag {
            rows: rows.saturating_sub(deleted) / n,
            files: 1,
            open: now.frags.iter().map(|f| f.open).sum::<u64>() / now.frags.len().max(1) as u64,
            any_index: true,
            ..LanceFrag::default()
        };
        let mut columns = now.columns;
        for (id, c) in &mut columns {
            c.bytes = (c.bytes as f64 * scale) as u64;
            one.columns.insert(*id, c.bytes / n);
        }
        Self {
            r,
            frags: vec![one; n as usize],
            columns,
            maintained: true,
            scale,
        }
    }

    fn rows(&self) -> u64 {
        self.frags.iter().map(|f| f.rows).sum()
    }

    /// The fragments an index covers.
    fn covered(&self, i: &crate::model::TableIndexRow) -> Vec<bool> {
        let n = self.frags.len();
        if self.maintained || i.uncovered_fragments == 0 {
            return vec![true; n];
        }
        if i.covered_fragments == 0 {
            return vec![false; n];
        }
        // Several indexes with different coverage: only the count is known
        // for each. The largest fragments are taken as not covered.
        let mut covered: Vec<bool> = self.frags.iter().map(|f| f.any_index).collect();
        let mut on: Vec<usize> = (0..n).filter(|k| covered[*k]).collect();
        on.sort_by_key(|k| self.frags[*k].bytes());
        for k in on.into_iter().skip(i.covered_fragments as usize) {
            covered[k] = false;
        }
        covered
    }

    /// The scalar index a condition on `field` goes through; `None` when it
    /// is scanned.
    fn index(&self, field: i32) -> Result<Option<LanceIndex>> {
        let ds = &self.r.s.dataset;
        let kind = |i: &crate::model::TableIndexRow| sim::funnel::scalar_index_type(&i.kind);
        let on = |k: &'static str| {
            ds.indices
                .iter()
                .filter(move |i| i.fields == [field] && kind(i) == Some(k))
                .max_by_key(|i| i.covered_fragments)
        };
        // A B-tree is read a page at a time, a bitmap index at most whole.
        let (i, paged) = match (on("BTREE"), on("BITMAP")) {
            (Some(i), _) => (i, true),
            (None, Some(i)) => (i, false),
            // These skip blocks of rows: how many is in the index.
            (None, None) => {
                return match on("ZONEMAP")
                    .map(|_| "ZONEMAP")
                    .or(on("BLOOMFILTER").map(|_| "BLOOMFILTER"))
                {
                    Some(k) => Err(no_estimate(format!(
                        "how many rows a value of a {k} index matches is unknown: measure it"
                    ))),
                    // Text, label and spatial indexes answer other questions.
                    None => Ok(None),
                };
            }
        };
        let covered = self.covered(i);
        let rows: u64 = self
            .frags
            .iter()
            .zip(&covered)
            .filter(|(_, c)| **c)
            .map(|(f, _)| f.rows)
            .sum();
        let size = i.size_bytes.unwrap_or(0) as f64 * self.scale;
        Ok(Some(if paged {
            let entry = (size / rows.max(1) as f64).clamp(2.0, 16.0);
            LanceIndex {
                covered,
                lookup: entry * LANCE_INDEX_PAGE_ROWS,
                entry,
            }
        } else {
            LanceIndex {
                covered,
                lookup: size,
                entry: 0.0,
            }
        }))
    }

    /// Whether the table is on an object store.
    fn remote(&self) -> bool {
        let at = &self.r.s.dataset.meta.location;
        at.contains("://") && !at.starts_with("file:")
    }

    /// Bytes and requests `n` rows cost in the columns `of` keeps, drawn at
    /// random in runs of `block`: each run, and what lies between two that
    /// are close.
    fn fetch(&self, n: u64, block: u64, of: impl Fn(i32) -> bool) -> (u64, u64) {
        if n == 0 {
            return (0, 0);
        }
        let rows = self.rows().max(1);
        let near = if self.remote() {
            LANCE_BLOCK_CLOUD
        } else {
            LANCE_BLOCK_LOCAL
        } as f64;
        let count = n as f64 / block.clamp(1, n) as f64;
        // `count` pieces of `piece` bytes, anywhere in `all`: gaps between
        // neighbours are exponential around their mean.
        let spread = |all: u64, piece: u64| {
            let others = (count - 1.0).max(0.0);
            let gap = (all as f64 / count - piece as f64).max(1.0);
            let apart = (-near / gap).exp();
            let between = others * (gap - (gap + near) * apart);
            let bytes = (count * piece as f64 + between).min(all as f64);
            (bytes, 1.0 + others * apart)
        };
        let (mut bytes, mut requests) = (0.0, 0.0);
        for (_, c) in self
            .columns
            .iter()
            .filter(|(id, c)| of(**id) && c.bytes > 0)
        {
            let offsets = if c.apart {
                (rows * 8).min(c.bytes / 2)
            } else {
                0
            };
            let values = c.bytes - offsets;
            let own = values / rows;
            let more = (block.clamp(1, n) - 1) * own;
            for (all, piece) in [
                (offsets, 8 + 8 * block.clamp(1, n)),
                (values, more + own.max(c.chunk).max(1)),
            ] {
                if all > 0 {
                    let (b, r) = spread(all, piece);
                    bytes += b;
                    requests += r;
                }
            }
        }
        (bytes as u64, requests.round() as u64)
    }

    /// Bytes of those columns to a row, when many are read together.
    fn row_bytes(&self, of: impl Fn(i32) -> bool) -> u64 {
        let all: u64 = self
            .columns
            .iter()
            .filter(|(id, _)| of(**id))
            .map(|(_, c)| c.bytes)
            .sum();
        all.div_ceil(self.rows().max(1))
    }

    /// Bytes read to open the files `n` rows lie in.
    fn open(&self, n: u64) -> u64 {
        let all: u64 = self.frags.iter().map(|f| f.open).sum();
        let k = self.frags.len().max(1) as u64;
        (all as u128 * n.min(k) as u128 / k as u128) as u64
    }

    fn deletes(&self) -> u64 {
        if self.maintained {
            0
        } else {
            self.r.deletes.iter().map(|f| f.size_bytes).sum()
        }
    }

    fn total(&self) -> u64 {
        self.frags.iter().map(LanceFrag::bytes).sum::<u64>() + self.deletes()
    }

    fn query(&self, q: &Query) -> Result<QueryReads> {
        if let Some(n) = q.take {
            return self.take(n);
        }
        if q.is_vector() {
            return self.nearest(q);
        }
        self.filter(&self.r.bind(q)?)
    }

    /// Rows by position, each run of them somewhere else.
    fn take(&self, b: Batch) -> Result<QueryReads> {
        if let Some(v) = self.columns.values().find_map(|c| c.unknown.as_ref()) {
            return Err(no_estimate(format!(
                "its Lance {v} files use a page layout this version does not know: measure it"
            )));
        }
        let n = u64::from(b.rows).min(self.rows());
        let runs = n.div_ceil(u64::from(b.block));
        let touched = runs.min(self.frags.len() as u64);
        let (fetched, requests) = self.fetch(n, u64::from(b.block), |_| true);
        let deletes = self.deletes();
        Ok(QueryReads {
            files: touched.saturating_mul(
                self.frags
                    .iter()
                    .map(|f| f.files)
                    .sum::<u64>()
                    .div_ceil(self.frags.len().max(1) as u64),
            ),
            units: touched,
            bytes: (self.open(runs) + fetched + deletes).min(self.total()),
            total_bytes: self.total(),
            delete_bytes: deletes,
            unpruned: Vec::new(),
            basis: ReadsBasis::LanceModel,
            row_bytes: None,
            requests: Some(requests),
            needed_bytes: Some(n * self.row_bytes(|_| true)),
        })
    }

    /// Nearest neighbours: every vector no index holds is read, and of the
    /// index at most all.
    fn nearest(&self, q: &Query) -> Result<QueryReads> {
        let ds = &self.r.s.dataset;
        let (name, k) = q.nearest().unwrap_or_default();
        let field = find_field(ds, name)?.ok_or_else(|| bad(format!("unknown column `{name}`")))?;
        if q.conds.len() > 1 {
            return Err(no_estimate(
                "a vector search reads what its other conditions leave: how much is measured, never estimated",
            ));
        }
        let index = ds
            .indices
            .iter()
            .filter(|i| i.fields == [field.field_id] && sim::funnel::is_vector_index(&i.kind))
            .max_by_key(|i| i.covered_fragments);
        // The maintenance creates the index a large vector column lacks.
        let created = index.is_none()
            && self.maintained
            && crate::rules::unindexed_vectors(ds)
                .iter()
                .any(|(id, _)| *id == field.field_id);
        let covered = index.map_or_else(|| vec![created; self.frags.len()], |i| self.covered(i));
        let size = match index {
            Some(i) => i.size_bytes.map_or_else(
                || {
                    Err(no_estimate(
                        "a vector search reads part of its index, whose size is not recorded",
                    ))
                },
                |b| Ok((b as f64 * self.scale) as u64),
            )?,
            None if created => {
                let dimensions = field
                    .logical_type
                    .as_deref()
                    .and_then(|t| t.rsplit(':').next())
                    .and_then(|n| n.parse().ok())
                    .unwrap_or(0);
                sim::lance::vector_index_bytes(self.rows(), dimensions)
            }
            None => 0,
        };
        // The vector column itself, selected or not.
        let own = Self::now(self.r, Some(BTreeSet::from([field.field_id])));
        let own_rows = own.rows().max(1) as f64;
        let (mut files, mut units, mut bytes) = (0u64, 0u64, 0u64);
        for (f, _) in self.frags.iter().zip(&covered).filter(|(_, c)| !**c) {
            files += f.files.max(1);
            units += 1;
            bytes += f.open
                + if self.maintained {
                    (own.columns.values().map(|c| c.bytes).sum::<u64>() as f64 * f.rows as f64
                        / own_rows) as u64
                } else {
                    0
                };
        }
        if !self.maintained {
            // By fragment: some may not hold the column yet.
            let of = |f: &LanceFrag| f.columns.values().sum::<u64>();
            bytes += if own.frags.len() == self.frags.len() {
                own.frags
                    .iter()
                    .zip(&covered)
                    .filter(|(_, c)| !**c)
                    .map(|(f, _)| of(f))
                    .sum::<u64>()
            } else {
                let all: u64 = own.frags.iter().map(of).sum();
                let out: u64 = self
                    .frags
                    .iter()
                    .zip(&covered)
                    .filter(|(_, c)| !**c)
                    .map(|(f, _)| f.rows)
                    .sum();
                (all as f64 * out as f64 / self.rows().max(1) as f64) as u64
            };
        }
        let through = covered.iter().any(|c| *c);
        if through {
            bytes += size + self.open(u64::from(k));
        }
        let scanned = units > 0;
        let deletes = self.deletes();
        // The neighbours' other columns.
        bytes += self
            .fetch(u64::from(k), 1, |id| id != field.field_id || through)
            .0
            + deletes;
        let own_bytes: u64 = own.columns.values().map(|c| c.bytes).sum();
        let total = self.total()
            + if self.columns.contains_key(&field.field_id) {
                0
            } else {
                own_bytes
            };
        Ok(QueryReads {
            files,
            units,
            bytes: bytes.min(total + size),
            total_bytes: total,
            delete_bytes: deletes,
            unpruned: if scanned && !through {
                vec![field.path.clone()]
            } else {
                Vec::new()
            },
            basis: if through {
                ReadsBasis::UpperBound
            } else {
                ReadsBasis::LanceModel
            },
            row_bytes: None,
            requests: None,
            needed_bytes: None,
        })
    }

    fn filter(&self, bound: &[Bound<'_>]) -> Result<QueryReads> {
        // Values an equality asks for: at least one matching row each. How
        // many a range matches is not known: none are counted.
        let values = |b: &Bound<'_>| match b.test {
            Test::Cmp(Cmp::Eq, _) => Some(1u64),
            Test::In(v) => Some(v.len() as u64),
            _ => None,
        };
        let matched = bound.iter().filter_map(values).min().unwrap_or(0);
        let mut idx = Vec::new();
        for b in bound {
            idx.push(match b.field {
                Some(f) => self.index(f)?,
                None => None,
            });
        }
        let by_index: Vec<usize> = (0..bound.len()).filter(|i| idx[*i].is_some()).collect();
        // A fragment is looked up when every index used covers it.
        let looked_up: Vec<bool> = (0..self.frags.len())
            .map(|k| {
                !by_index.is_empty()
                    && by_index
                        .iter()
                        .all(|i| idx[*i].as_ref().is_some_and(|x| x.covered[k]))
            })
            .collect();
        let whole_rows = by_index.len() == bound.len();
        let limit = if self.remote() {
            EARLY_BYTES_CLOUD
        } else {
            EARLY_BYTES_LOCAL
        };
        // What a filtered scan reads whole: the columns it filters on, and
        // narrow ones it returns.
        let early: BTreeSet<i32> = self
            .columns
            .iter()
            .filter(|(_, c)| !c.nested && c.width.is_some_and(|w| w < limit))
            .map(|(id, _)| *id)
            .chain(bound.iter().filter_map(|b| b.field))
            .collect();
        let up = looked_up.iter().filter(|x| **x).count() as u64;
        let scanned = self.frags.len() as u64 - up;
        let (mut files, mut units, mut bytes) = (0u64, 0u64, 0u64);
        for (f, up) in self.frags.iter().zip(&looked_up) {
            if *up {
                continue;
            }
            files += f.files;
            units += 1;
            bytes += if whole_rows {
                f.bytes()
            } else {
                f.open
                    + f.columns
                        .iter()
                        .filter(|(id, _)| early.contains(id))
                        .map(|(_, b)| b)
                        .sum::<u64>()
            };
        }
        let mut entry = 0.0;
        if up > 0 {
            for i in &by_index {
                if let Some(x) = &idx[*i] {
                    bytes += (values(&bound[*i]).unwrap_or(1) as f64 * x.lookup) as u64;
                    entry += x.entry;
                }
            }
            let found = matched.min(up);
            units += found;
            files += found;
            bytes += self.open(found);
        }
        // The rest of a matching row, unless the scan read it already.
        let late = |id: i32| up > 0 || !early.contains(&id);
        let fetched = up > 0 || !whole_rows;
        if fetched {
            bytes += self.fetch(matched, 1, late).0;
        }
        let deletes = self.deletes();
        let delete_bytes = if scanned > 0 { deletes } else { 0 };
        let mut unpruned: Vec<String> = Vec::new();
        for (b, x) in bound.iter().zip(&idx) {
            let covers = x.as_ref().is_some_and(|x| x.covered.contains(&true));
            if !covers && !unpruned.contains(&b.path) {
                unpruned.push(b.path.clone());
            }
        }
        let total = self.total();
        Ok(QueryReads {
            files,
            units,
            bytes: (bytes + delete_bytes).min(total),
            total_bytes: total,
            delete_bytes,
            unpruned,
            basis: ReadsBasis::LanceModel,
            row_bytes: fetched
                .then(|| self.row_bytes(late) + entry.round() as u64)
                .filter(|b| *b > 0),
            requests: None,
            needed_bytes: None,
        })
    }
}

// ---------------------------------------------------------------------------
// Entry points
// ---------------------------------------------------------------------------

/// What `q` reads now: a replay of the recorded min/max values. A unit is
/// read unless a condition's values miss its bounds. `Unsupported` carries
/// the reason when there is no honest number.
pub fn reads(s: &Snapshot, q: &Query) -> Result<QueryReads> {
    Replay::new(s)?.reads(q)
}

/// What `q` would read once `plan` ran: a replay on the layout the plan
/// leaves, laid out partition by partition from the quantiles of the sort
/// column's rows. `Unsupported` carries the reason when it cannot be
/// trusted.
pub fn predict(
    s: &Snapshot,
    plan: &SimPlan,
    q: &Query,
    measured: Option<&Measured>,
) -> Result<QueryReads> {
    Replay::new(s)?.predict(plan, q, measured)
}

/// The reason of an [`CoreError::Unsupported`], or the error itself.
pub(crate) fn or_reason<T>(r: Result<T>) -> Result<std::result::Result<T, String>> {
    match r {
        Ok(v) => Ok(Ok(v)),
        Err(CoreError::Unsupported(m)) => Ok(Err(m)),
        Err(e) => Err(e),
    }
}

/// Values longer than this on average are text or images: nobody looks one
/// up by all of it.
const LOOKUP_VALUE_BYTES: u64 = 64;

/// Queries most tables get, for a table whose own are not known: a lookup on
/// its keys (or the likeliest short column), a search of its vectors and,
/// on Lance and on Parquet files with no known key, a shuffled batch.
pub fn typical(s: &Snapshot) -> Vec<QueryView> {
    let ds = &s.dataset;
    let keys = &s.assessment.keys;
    let lance = ds.meta.format == Format::Lance;
    let names: Vec<&String> = if keys.is_empty() {
        let rows = crate::rules::stored_rows(ds);
        let short = |n: &&String| {
            s.assessment
                .columns
                .iter()
                .find(|c| c.path == **n)
                .is_none_or(|c| c.compressed_bytes <= LOOKUP_VALUE_BYTES * rows.max(1))
        };
        keys.candidates.iter().find(short).into_iter().collect()
    } else {
        keys.keys.iter().map(|k| &k.path).take(2).collect()
    };
    let vectors = ds.fields.iter().filter(|f| {
        lance && !f.is_tombstoned && is_vector_type(f.logical_type.as_deref().unwrap_or(""))
    });
    let queries: Vec<Query> = names
        .into_iter()
        .filter_map(|n| Query::lookup_in(s, n))
        .chain(vectors.take(2).map(|f| Query::neighbours(&f.path, 10)))
        .chain(
            (lance || ds.meta.format == Format::Parquet && keys.is_empty())
                .then(|| Query::batch(256)),
        )
        .collect();
    if ds.chunks.is_empty() || queries.is_empty() {
        return Vec::new();
    }
    view(s, &queries, None, false).unwrap_or_default()
}

/// What a query on one Lance column reads before and after the maintenance
/// in `p`: a lookup, a range over `pct` percent of the rows, or a search.
pub(crate) fn lance_reads(
    s: &Snapshot,
    p: &sim::Projection,
    column: &str,
    range_pct: Option<u32>,
    vector: Option<u32>,
) -> Result<(u64, u64)> {
    let r = Replay::new(s)?;
    let q = Query {
        select: None,
        take: None,
        conds: vec![Condition {
            column: column.to_string(),
            test: match (vector, range_pct) {
                (Some(k), _) => Test::Vector(k),
                (_, Some(_)) => Test::Cmp(Cmp::Ge, Lit::Key(Vec::new())),
                _ => Test::Cmp(Cmp::Eq, Lit::Key(Vec::new())),
            },
        }],
    };
    let bytes = |x: QueryReads, rows: u64| {
        let matched = rows as f64 * f64::from(range_pct.unwrap_or(0).min(100)) / 100.0;
        (x.bytes + (matched * x.row_bytes.unwrap_or(0) as f64) as u64).min(x.total_bytes)
    };
    let now = Lance::now(&r, None);
    let then = Lance::after(&r, p, None);
    Ok((
        bytes(now.query(&q)?, now.rows()),
        bytes(then.query(&q)?, then.rows()),
    ))
}

/// A wasteful batch reads over this many times what its rows hold …
const BATCH_TIMES: u64 = 2;
/// … and at least this much more: a small read is cheap whatever the times.
const BATCH_SLACK: u64 = 1 << 20;
/// Fewer places than this in a batch are hardly a shuffle.
const BATCH_RUNS: u32 = 4;

/// Whether a batch of `n` rows reads far more than they hold. Requests
/// count on an object store, where each waits for the network.
fn judge(r: &QueryReads, n: u32, remote: bool) -> BatchVerdict {
    let needed = r.needed_bytes.unwrap_or(r.bytes);
    if r.bytes > needed.saturating_mul(BATCH_TIMES) && r.bytes - needed > BATCH_SLACK {
        BatchVerdict::Bytes
    } else if remote && r.requests.is_some_and(|q| q > u64::from(n / 4).max(16)) {
        BatchVerdict::Requests
    } else {
        BatchVerdict::Good
    }
}

/// Judges a batch that reads `now`, and prices what would change it: runs
/// of rows, fewer columns, a shuffled copy.
fn advice(r: &Replay<'_>, q: &Query, b: Batch, now: &QueryReads) -> Result<BatchAdvice> {
    let ds = &r.s.dataset;
    let at = &ds.meta.location;
    let remote = at.contains("://") && !at.starts_with("file:");
    let verdict = judge(now, b.rows, remote);
    let mut options = Vec::new();
    if verdict == BatchVerdict::Good {
        return Ok(BatchAdvice { verdict, options });
    }
    // Worth saying when it saves a third of the bytes or of the requests.
    let helps = |x: &QueryReads| {
        x.bytes < now.bytes / 3 * 2
            || verdict == BatchVerdict::Requests
                && x.requests.unwrap_or(0) < now.requests.unwrap_or(0) / 3 * 2
    };
    let option = |change, q: &Query, x: &QueryReads| BatchOption {
        change,
        text: q.text(true),
        bytes: x.bytes,
        requests: x.requests,
    };
    // The shortest runs that are good, else the longest that still shuffle.
    let mut runs = None;
    let mut block = 8;
    while block <= b.rows / BATCH_RUNS {
        if block > b.block {
            let longer = q.in_blocks(block);
            let x = r.reads(&longer)?;
            let good = judge(&x, b.rows, remote) == BatchVerdict::Good;
            runs = Some((longer, x));
            if good {
                break;
            }
        }
        block *= 2;
    }
    if let Some((longer, x)) = runs.filter(|(_, x)| helps(x)) {
        options.push(option(BatchChange::Blocks, &longer, &x));
    }
    let live = |c: &&crate::rules::ColumnStats| !c.is_dead && !c.is_system_lineage;
    let columns = r.s.assessment.columns.iter().filter(live);
    if q.select.is_none()
        && columns.clone().count() > 1
        && let Some(widest) = columns.max_by_key(|c| c.compressed_bytes)
    {
        let one = Query {
            select: Some(vec![widest.path.clone()]),
            ..q.clone()
        };
        // A name two columns share, or one inside a list, has no such query.
        if let Ok(x) = r.reads(&one)
            && helps(&x)
        {
            options.push(option(BatchChange::Columns, &one, &x));
        }
    }
    if sim::shuffle::refusal(r.s).is_none() {
        let plan = SimPlan {
            shuffle: true,
            ..SimPlan::default()
        };
        if let Ok(x) = r.predict(&plan, q, None)
            && helps(&x)
        {
            options.push(option(BatchChange::Copy, &q.in_order(), &x));
        }
    }
    Ok(BatchAdvice { verdict, options })
}

/// Each query of a workload: what it reads now and, with a plan, after.
pub fn view(
    s: &Snapshot,
    queries: &[Query],
    plan: Option<(&SimPlan, Option<&Measured>)>,
    show_values: bool,
) -> Result<Vec<QueryView>> {
    let r = Replay::new(s)?;
    queries
        .iter()
        .map(|q| {
            let now = or_reason(r.reads(q))?;
            let then = plan
                .map(|(p, m)| or_reason(r.predict(p, q, m)))
                .transpose()?;
            let reason = now
                .as_ref()
                .err()
                .or(then.as_ref().and_then(|t| t.as_ref().err()))
                .cloned();
            let batch = match (q.take, &now) {
                (Some(b), Ok(x)) => Some(advice(&r, q, b, x)?),
                _ => None,
            };
            Ok(QueryView {
                text: q.text(show_values),
                reads: now.ok(),
                predicted: then.and_then(std::result::Result::ok),
                reason_code: reason.as_deref().map(|r| reason_code(r).to_string()),
                reason,
                batch,
            })
        })
        .collect()
}
