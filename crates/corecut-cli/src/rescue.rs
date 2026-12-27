//! `corecut check`, `corecut undelete` and `corecut rescue`.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use corecut_core::Location;
use corecut_core::error::{CoreError, Result};
use corecut_core::probe::{Budget, ProbeCx};
use corecut_core::report::Envelope;
use corecut_core::rescue::survey::{self, Checked, Found as Looked, Recovery, Survey};
use corecut_core::rescue::undelete::{Outcome as Found, Undelete, day};
use corecut_core::rescue::{self, Report, RescueOptions, State};
use corecut_core::scan::ScanOptions;
use tokio_util::sync::CancellationToken;

use crate::commands::parse_rewrites;
use crate::human::{bytes, one_line};
use crate::{RescueArgs, StoreArgs, TableArgs, UndeleteArgs, exit};

/// How many problems the text output lists of each kind.
const SHOWN: usize = 20;

/// What a rescue leaves behind.
pub struct Outcome {
    pub env: Envelope,
    pub text: String,
    pub code: u8,
}

/// Writes the command that comes next so that it runs as it stands: with the
/// options this one had, and a directory no other command printed here names.
struct Next<'a> {
    store: &'a StoreArgs,
    named: std::collections::BTreeSet<String>,
}

impl<'a> Next<'a> {
    fn new(store: &'a StoreArgs) -> Self {
        Self {
            store,
            named: std::collections::BTreeSet::new(),
        }
    }

    /// `corecut <verb> <uri> <more> <store options>`.
    fn run(&self, verb: &str, uri: &str, more: &[(&str, &str)]) -> String {
        let mut c = format!("corecut {verb} {}", shell_word(uri));
        let s = self.store;
        let of = |v: &'a Option<String>| v.as_deref();
        let store = [
            ("--endpoint", of(&s.endpoint)),
            ("--region", of(&s.region)),
            ("--profile", of(&s.profile)),
        ];
        let store = store.iter().filter_map(|(k, v)| Some((*k, (*v)?)));
        for (k, v) in more.iter().copied().chain(store) {
            let _ = write!(c, " {k} {}", shell_word(v));
        }
        for (k, on) in [("--path-style", s.path_style), ("--no-sign", s.no_sign)] {
            if on {
                let _ = write!(c, " {k}");
            }
        }
        one_line(&c)
    }

    /// The same, writing to a new directory named after `uri`.
    fn write(&mut self, verb: &str, uri: &str, more: &[(&str, &str)]) -> String {
        let last = uri.trim_end_matches('/').rsplit('/').next().unwrap_or("");
        let last: String = last
            .chars()
            .map(|c| {
                if c.is_alphanumeric() || "._-".contains(c) {
                    c
                } else {
                    '-'
                }
            })
            .collect();
        let stem = format!(
            "./{}-{last}",
            if verb == "rescue" {
                "rescued"
            } else {
                "restore"
            }
        );
        let mut dir = stem.clone();
        let mut n = 1;
        let free = |d: &str| {
            let d = Path::new(d);
            vacant(d).is_ok() || verb == "undelete" && ours(d, uri)
        };
        while self.named.contains(&dir) || !free(&dir) {
            n += 1;
            dir = format!("{stem}-{n}");
        }
        self.named.insert(dir.clone());
        let more: Vec<_> = more.iter().copied().chain([("-o", dir.as_str())]).collect();
        self.run(verb, uri, &more)
    }
}

/// Whether the storage may keep deleted files.
fn keeps(uri: &str) -> bool {
    ["s3://", "gs://", "abfss://"]
        .iter()
        .any(|s| uri.starts_with(s))
}

/// The table's place, the options to read it with, and its address as the
/// user wrote it.
async fn locate(
    table: &TableArgs,
    rewrite: &[String],
    store: &StoreArgs,
) -> Result<(Location, ScanOptions, String)> {
    let mut scan = ScanOptions {
        metadata: table.metadata.clone(),
        store: store.options(),
        rewrite_prefixes: parse_rewrites(rewrite)?,
        ..ScanOptions::default()
    };
    let token = corecut_core::catalog::token_from_env();
    let loc = corecut_core::catalog::locate(&table.uri, token.as_deref(), &mut scan).await?;
    let source = match &loc {
        Location::S3 { .. } | Location::Azure { .. }
            if !corecut_core::catalog::is_table_url(&table.uri) =>
        {
            table.uri.trim().to_string()
        }
        l => l.display_safe(),
    };
    Ok((loc, scan, source))
}

async fn diagnose(
    table: &TableArgs,
    rewrite: &[String],
    store: &StoreArgs,
    mut opts: RescueOptions,
    cancel: CancellationToken,
) -> Result<(Location, Report)> {
    let (loc, scan, source) = locate(table, rewrite, store).await?;
    opts.source = source;
    let r = rescue::diagnose(&loc, &opts, &scan, cancel).await?;
    Ok((loc, r))
}

pub async fn check(
    table: &TableArgs,
    rewrite: &[String],
    store: &StoreArgs,
    cancel: CancellationToken,
) -> Result<Outcome> {
    let cx = ProbeCx::new(Budget::unlimited(), cancel);
    if corecut_core::catalog::is_list_url(&table.uri) {
        let scan = ScanOptions {
            metadata: table.metadata.clone(),
            store: store.options(),
            rewrite_prefixes: parse_rewrites(rewrite)?,
            ..ScanOptions::default()
        };
        let token = corecut_core::catalog::token_from_env();
        let s = survey::check_catalog(&table.uri, token.as_deref(), &scan, &cx).await?;
        return Ok(surveyed(&table.uri, None, &s, store, &cx));
    }
    let (loc, scan, _) = locate(table, rewrite, store).await?;
    let r = match survey::check(&loc, &scan, &cx).await? {
        Checked::One(r) => *r,
        Checked::Many(s) => return Ok(surveyed(&table.uri, Some(&loc), &s, store, &cx)),
    };
    let code = if r.state == State::Intact {
        exit::OK
    } else {
        exit::FINDINGS
    };
    let mut text = verdict(&r);
    // Neither of the other commands takes rewritten prefixes.
    if r.state != State::Intact && rewrite.is_empty() {
        let metadata = table.metadata.as_deref().map(|m| ("--metadata", m));
        let more: Vec<_> = metadata.into_iter().collect();
        let mut next = Next::new(store);
        if keeps(&r.location) {
            let c = next.write("undelete", &table.uri, &more);
            let _ = writeln!(text, "\nnext: {c}");
        } else if r.state != State::Undecided {
            let c = next.write("rescue", &table.uri, &more);
            let _ = writeln!(text, "\nnext: {c}");
        }
    }
    let mut env = Envelope::ok("check", &r);
    env.probe_telemetry = r.telemetry;
    Ok(Outcome { env, text, code })
}

/// The outcome of a check of many tables: 6 when one is broken, 3 when none
/// is but one could not be checked. `dir`: where they are, unless a catalog
/// named them.
fn surveyed(
    uri: &str,
    dir: Option<&Location>,
    s: &Survey,
    store: &StoreArgs,
    cx: &ProbeCx,
) -> Outcome {
    let mut next = Next::new(store);
    // `undelete` takes the directory whole, unless it is itself a table.
    let kept = dir.map(Location::display_safe).filter(|d| keeps(d));
    let together = kept.is_some_and(|d| {
        let d = d.trim_end_matches('/');
        s.tables.iter().all(|t| t.uri.trim_end_matches('/') != d)
    });
    let is = |t: &&survey::Table| t.state == Some(State::Intact);
    let whole = s.tables.iter().filter(is).count();
    let unread = s.tables.iter().filter(|t| t.error.is_some()).count();
    let broken = s.tables.len() - whole - unread;
    let mut text = format!(
        "{}: {} table(s), {whole} intact, {broken} broken, {unread} not checked\n",
        one_line(&corecut_core::redact::scrub(uri)),
        s.tables.len()
    );
    for t in &s.tables {
        let at = one_line(&t.uri);
        if let Some(e) = &t.error {
            let _ = writeln!(text, "\nNOT CHECKED {at}\n  {}", one_line(&e.message));
        }
        let Some(r) = &t.report else { continue };
        let rows = r.lost_rows.map_or("some".into(), |n| n.to_string());
        let _ = match r.state {
            State::RowsLost => writeln!(
                text,
                "\nBROKEN {at}: {rows} row(s) in {} file(s) lost",
                r.lost_files
            ),
            State::Undecided => writeln!(text, "\nBROKEN {at}: what it held is not settled"),
            _ => writeln!(text, "\nBROKEN {at}: no row lost"),
        };
        if let Some(p) = r.problems.first() {
            let more = match r.problems.len() - 1 {
                0 => String::new(),
                n => format!(" (and {n} more)"),
            };
            let _ = writeln!(
                text,
                "  {}: {}{more}",
                one_line(&p.path),
                one_line(&p.detail)
            );
        } else if let Some(b) = r.blocked.first() {
            let _ = writeln!(text, "  {}", one_line(b));
        }
        if !together {
            let verb = if keeps(&r.location) {
                "undelete"
            } else {
                "rescue"
            };
            let c = next.write(verb, &t.uri, &[]);
            let _ = writeln!(text, "  next: {c}");
        }
    }
    if together && broken > 0 {
        let c = next.write("undelete", uri, &[]);
        let _ = writeln!(text, "\nnext, for all of them: {c}");
    } else if together {
        let _ = writeln!(
            text,
            "\na table deleted whole leaves nothing to check; to list those the storage still keeps: {}",
            next.run("undelete", uri, &[])
        );
    }
    if s.other_files > 0 {
        let _ = writeln!(
            text,
            "\n{} file(s) are in none of these tables. A table that lost its whole log or metadata cannot be told from them",
            s.other_files
        );
    }
    let mut env = Envelope::ok("check", s);
    env.partial = unread > 0;
    env.probe_telemetry = Some(cx.telemetry.snapshot());
    Outcome {
        env,
        text,
        code: match (broken, unread) {
            (0, 0) => exit::OK,
            (0, _) => exit::PARTIAL,
            _ => exit::FINDINGS,
        },
    }
}

pub async fn run(
    args: &RescueArgs,
    store: &StoreArgs,
    cancel: CancellationToken,
) -> Result<Outcome> {
    let out = args
        .output
        .as_deref()
        .map(|p| std::path::absolute(p).map_err(|e| CoreError::io(&p.display().to_string(), e)))
        .transpose()?;
    if let Some(p) = &out {
        vacant(p)?;
    }
    let destination = match (&args.location, &out) {
        (Some(l), _) => l.trim_end_matches('/').to_string(),
        (None, Some(p)) => p.display().to_string(),
        (None, None) => String::new(),
    };
    let opts = RescueOptions {
        source: String::new(),
        destination,
        version: args.snapshot,
        accept_loss: args.accept_loss,
        accept_undeleted: args.accept_undeleted,
    };
    let (loc, r) = diagnose(&args.table, &[], store, opts, cancel).await?;
    let mut text = verdict(&r);
    let mut written = Vec::new();
    match (&out, r.state) {
        (_, State::Intact) => text.push_str("\nnothing to rescue\n"),
        (_, State::Undecided) => text.push_str("\nnothing was written\n"),
        (None, _) => {
            let version = args.snapshot.map(|v| v.to_string());
            let more: Vec<_> = [
                ("--metadata", args.table.metadata.as_deref()),
                ("--snapshot", version.as_deref()),
            ]
            .into_iter()
            .filter_map(|(k, v)| Some((k, v?)))
            .collect();
            let mut c = Next::new(store).write("rescue", &args.table.uri, &more);
            for (k, on) in [
                ("--accept-loss", args.accept_loss),
                ("--accept-undeleted", args.accept_undeleted),
            ] {
                if on {
                    let _ = write!(c, " {k}");
                }
            }
            let _ = writeln!(
                text,
                "\nnothing was written. next, to write the new table's metadata: {c}"
            );
        }
        (Some(dir), _) => {
            if let Location::Local(root) = &loc
                && within(dir, root)
            {
                return Err(CoreError::InvalidArgument(
                    "-o must be outside the table: a rescue never writes into it".into(),
                ));
            }
            written = write_files(dir, &r.output)?;
            let _ = write!(text, "{}", how_to_open(&r, dir, args.location.as_deref()));
        }
    }
    let mut data = serde_json::to_value(&r).unwrap_or_default();
    data["written"] = serde_json::json!(written);
    let mut env = Envelope::ok("rescue", data);
    env.partial = r.state == State::RowsLost;
    env.probe_telemetry = r.telemetry;
    Ok(Outcome {
        env,
        text,
        code: match r.state {
            State::Intact | State::Recoverable => exit::OK,
            State::RowsLost => exit::PARTIAL,
            State::Undecided => exit::FINDINGS,
        },
    })
}

/// Refuse a directory that holds anything.
fn vacant(dir: &Path) -> Result<()> {
    match std::fs::read_dir(dir) {
        Ok(mut d) => match d.next() {
            None => Ok(()),
            Some(_) => Err(CoreError::InvalidArgument(format!(
                "{} is not empty: a rescue is written to a new directory",
                dir.display()
            ))),
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(CoreError::io(&dir.display().to_string(), e)),
    }
}

/// Whether `dir` is `root` or below it, links followed.
fn within(dir: &Path, root: &Path) -> bool {
    let real = |p: &Path| {
        let mut rest = Vec::new();
        let mut at = p.to_path_buf();
        loop {
            if let Ok(r) = at.canonicalize() {
                return rest.iter().rev().fold(r, |a: PathBuf, b| a.join(b));
            }
            match (at.file_name().map(ToOwned::to_owned), at.parent()) {
                (Some(n), Some(up)) => {
                    rest.push(n);
                    at = up.to_path_buf();
                }
                _ => return p.to_path_buf(),
            }
        }
    };
    real(dir).starts_with(real(root))
}

fn write_files(dir: &Path, files: &[(String, bytes::Bytes)]) -> Result<Vec<String>> {
    let mut written = Vec::new();
    for (rel, b) in files {
        let path = dir.join(rel);
        let err = |e: std::io::Error| CoreError::io(&path.display().to_string(), e);
        if let Some(up) = path.parent() {
            std::fs::create_dir_all(up).map_err(err)?;
        }
        let mut f = std::fs::File::create_new(&path).map_err(err)?;
        std::io::Write::write_all(&mut f, b).map_err(err)?;
        f.sync_all().map_err(err)?;
        written.push(rel.clone());
    }
    Ok(written)
}

fn how_to_open(r: &Report, dir: &Path, location: Option<&str>) -> String {
    use corecut_core::model::Format;
    let at = location.map_or_else(|| dir.display().to_string(), str::to_string);
    let at = one_line(at.trim_end_matches('/'));
    let mut s = format!(
        "\nwrote {} ({} file(s), {})\n",
        one_line(&dir.display().to_string()),
        r.output.len(),
        bytes(r.output.iter().map(|(_, b)| b.len() as u64).sum())
    );
    if location.is_some() {
        let _ = writeln!(s, "copy its contents to {at} first");
    }
    let _ = match r.format {
        Some(Format::Iceberg) => {
            let name = r
                .output
                .iter()
                .find(|(n, _)| n.ends_with(".metadata.json"))
                .map_or("", |(n, _)| n);
            writeln!(
                s,
                "open it with: CALL <catalog>.system.register_table('<db>.<new table>', '{at}/{name}')"
            )
        }
        Some(Format::Delta) => writeln!(
            s,
            "open it with: spark.read.format(\"delta\").load(\"{at}\")"
        ),
        _ => writeln!(s, "open it with: lance.dataset(\"{at}\")"),
    };
    s.push_str(
        "it reads the old table's files where they are: keep them, and run no cleanup (VACUUM, expire_snapshots, remove_orphan_files, cleanup_old_versions) on the old table. To be free of it, copy the new table (CREATE TABLE … AS SELECT)\n",
    );
    s
}

fn verdict(r: &Report) -> String {
    let mut s = String::new();
    let version = r.version.map_or(String::new(), |v| {
        format!(
            ", {} {v}",
            match r.format {
                Some(corecut_core::model::Format::Iceberg) => "snapshot",
                _ => "version",
            }
        )
    });
    let format = r
        .format
        .and_then(|f| serde_json::to_value(f).ok())
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default();
    let _ = writeln!(s, "{format} table {}{version}", one_line(&r.location));
    let rows = |n: Option<u64>| n.map_or("an unrecorded number of".into(), |n| n.to_string());
    let left = format!(
        "{} data file(s) with {} row(s){}",
        r.files,
        rows(r.rows),
        if r.deleted_rows > 0 {
            format!(", {} of them deleted", r.deleted_rows)
        } else {
            String::new()
        }
    );
    let _ = match r.state {
        State::Intact => writeln!(s, "INTACT: {left}"),
        State::Recoverable => writeln!(s, "BROKEN, nothing lost: recoverable {left}"),
        State::RowsLost => writeln!(
            s,
            "BROKEN, {} row(s) in {} file(s) lost: recoverable {left}",
            rows(r.lost_rows),
            r.lost_files
        ),
        State::Undecided => writeln!(s, "BROKEN, and what it held is not settled"),
    };
    let mut kinds: Vec<&str> = r.problems.iter().map(|p| p.kind).collect();
    kinds.dedup();
    for k in kinds {
        let all: Vec<_> = r.problems.iter().filter(|p| p.kind == k).collect();
        let _ = writeln!(s, "\n{} ({})", k.replace('_', " "), all.len());
        for p in all.iter().take(SHOWN) {
            let _ = writeln!(s, "  {}: {}", one_line(&p.path), one_line(&p.detail));
        }
        if all.len() > SHOWN {
            let _ = writeln!(s, "  … {} more (--json lists all)", all.len() - SHOWN);
        }
    }
    if !r.blocked.is_empty() {
        s.push_str("\nnot settled\n");
        for b in &r.blocked {
            let _ = writeln!(s, "  {}", one_line(b));
        }
        if let Some(v) = r.fallback_version {
            let _ = writeln!(
                s,
                "  --snapshot {v} goes back to the newest earlier version that is whole"
            );
        }
    }
    if !r.checks.is_empty() && r.state != State::Intact {
        s.push_str("\nchecked against what the table recorded\n");
        for c in &r.checks {
            let _ = writeln!(
                s,
                "  {}: {} recorded, {} found in the metadata recovered{}",
                c.what,
                c.recorded,
                c.recovered,
                if c.recorded == c.recovered {
                    ""
                } else {
                    " (DIFFERENT)"
                }
            );
        }
    }
    if !r.notes.is_empty() {
        s.push_str("\nnotes\n");
        for n in &r.notes {
            let _ = writeln!(s, "  {}", one_line(n));
        }
    }
    s
}

/// Whether `dir` holds a script `undelete` wrote for `uri`, and nothing else.
fn ours(dir: &Path, uri: &str) -> bool {
    let Ok(mut all) = std::fs::read_dir(dir) else {
        return false;
    };
    let known = |n: &str| {
        matches!(n, "restore.sh" | "files.tsv")
            || n.starts_with("delete-markers-") && n.ends_with(".json")
            || n.starts_with("requests-") && n.ends_with(".cfg")
    };
    all.all(|e| e.is_ok_and(|e| e.file_name().to_str().is_some_and(known)))
        && std::fs::read_to_string(dir.join("restore.sh"))
            .is_ok_and(|s| s.lines().nth(1) == Some(script_for(uri).as_str()))
}

fn script_for(uri: &str) -> String {
    format!("# For {}", one_line(uri.trim_end_matches('/')))
}

/// Write the script, in place of an earlier one for the same address, and
/// have it end with the command that comes after it.
fn write_script(
    dir: &Path,
    uri: &str,
    script: &[(String, bytes::Bytes)],
    then: &str,
) -> Result<Vec<String>> {
    let io = |e: std::io::Error| CoreError::io(&dir.display().to_string(), e);
    if ours(dir, uri) {
        // The script first: half of a restore must not run.
        std::fs::remove_file(dir.join("restore.sh")).map_err(io)?;
        for e in std::fs::read_dir(dir).map_err(io)? {
            std::fs::remove_file(e.map_err(io)?.path()).map_err(io)?;
        }
    }
    let script: Vec<_> = script
        .iter()
        .map(|(name, b)| {
            let mut b = b.clone();
            if name == "restore.sh" {
                let sh = String::from_utf8_lossy(&b);
                let (first, rest) = sh.split_once('\n').unwrap_or((&sh, ""));
                b = format!(
                    "{first}\n{}\n{rest}printf 'next: %s\\n' '{}'\n",
                    script_for(uri),
                    then.replace('\'', r"'\''")
                )
                .into();
            }
            (name.clone(), b)
        })
        .collect();
    write_files(dir, &script)
}

/// `corecut undelete`.
pub async fn undelete(
    args: &UndeleteArgs,
    store: &StoreArgs,
    cancel: CancellationToken,
) -> Result<Outcome> {
    let uri = &args.table.uri;
    let out = args
        .output
        .as_deref()
        .map(|p| std::path::absolute(p).map_err(|e| CoreError::io(&p.display().to_string(), e)))
        .transpose()?;
    if let Some(p) = &out
        && !ours(p, uri)
    {
        vacant(p)?;
    }
    if corecut_core::catalog::is_list_url(uri) {
        return Err(CoreError::InvalidArgument(
            "give the directory the tables are in, or one table of the catalog: `corecut check` prints the command for each".into(),
        ));
    }
    let (loc, scan, source) = locate(&args.table, &[], store).await?;
    let opts = RescueOptions {
        source,
        version: args.snapshot,
        ..RescueOptions::default()
    };
    let cx = ProbeCx::new(
        Budget::new(scan.max_requests, scan.max_transfer_bytes),
        cancel,
    );
    let u = match survey::undelete(&loc, &opts, &scan, &cx).await? {
        Looked::One(u) => *u,
        Looked::Many(r) => return recovered(args, &r, out.as_deref(), store, &cx),
    };
    let mut text = match u.outcome {
        Found::Undecided => verdict(&u.table),
        _ => found(&u),
    };
    let mut next = Next::new(store);
    let version = args.snapshot.map(|v| v.to_string());
    let metadata = u.metadata.as_deref().or(args.table.metadata.as_deref());
    let named: Vec<_> = metadata.map(|m| ("--metadata", m)).into_iter().collect();
    let mut asked = named.clone();
    asked.extend(version.as_deref().map(|v| ("--snapshot", v)));
    let mut written = Vec::new();
    if u.script.is_empty() {
        match u.outcome {
            Found::Lost => {
                let c = next.write("rescue", uri, &asked);
                let _ = writeln!(text, "\nnext, to keep what is left: {c}");
            }
            Found::Undecided => text
                .push_str("\nnothing was written: run the command again with the choice added\n"),
            _ => {}
        }
    } else if let Some(dir) = &out {
        let at = args.output.as_deref().unwrap_or(dir).display().to_string();
        let then = match u.outcome {
            Found::MetadataFirst => {
                asked.push(("-o", &at));
                next.run("undelete", uri, &asked)
            }
            Found::Partly => next.write("rescue", uri, &asked),
            _ => next.run("check", uri, &named),
        };
        written = write_script(dir, uri, &u.script, &then)?;
        text.push_str(&how_to_restore(&at, &then));
    } else {
        let c = next.write("undelete", uri, &asked);
        let _ = writeln!(
            text,
            "\nnothing was written. next, for the script that restores them: {c}"
        );
    }
    let mut data = serde_json::to_value(&u).unwrap_or_default();
    data["written"] = serde_json::json!(written);
    let mut env = Envelope::ok("undelete", data);
    env.partial = matches!(
        u.outcome,
        Found::Partly | Found::Lost | Found::MetadataFirst
    );
    env.probe_telemetry = Some(cx.telemetry.snapshot());
    Ok(Outcome {
        env,
        text,
        code: match u.outcome {
            Found::NothingMissing | Found::Restorable | Found::MetadataFirst => exit::OK,
            Found::Partly | Found::Lost => exit::PARTIAL,
            Found::Undecided => exit::FINDINGS,
        },
    })
}

fn how_to_restore(dir: &str, then: &str) -> String {
    let dir = dir.trim_end_matches('/');
    format!(
        "\nwrote {}: look at files.tsv in it, then run\n  bash {}\nand after it\n  {then}\n",
        one_line(dir),
        one_line(&shell_word(&format!("{dir}/restore.sh"))),
    )
}

/// The outcome of an undelete of many tables: 6 when what one held is not
/// settled, 3 when one cannot come back whole or could not be read.
fn recovered(
    args: &UndeleteArgs,
    r: &Recovery,
    out: Option<&Path>,
    store: &StoreArgs,
    cx: &ProbeCx,
) -> Result<Outcome> {
    let uri = &args.table.uri;
    let mut next = Next::new(store);
    let need: Vec<_> = r
        .tables
        .iter()
        .filter(|t| t.undelete.is_some() && !t.set_back)
        .collect();
    let mut text = format!(
        "{}: {} table(s), {} with files missing, {} deleted whole\n",
        one_line(&corecut_core::redact::scrub(uri)),
        r.tables.len(),
        need.len(),
        r.dropped.len()
    );
    if !r.store_keeps_deleted {
        text.push_str("the storage keeps no deleted files (versioning or soft delete is off, or their time ran out)\n");
    }
    let (mut code, mut first) = (exit::OK, false);
    for t in &r.tables {
        let at = one_line(&t.uri);
        if let Some(e) = &t.error {
            code = code.max(exit::PARTIAL);
            let _ = writeln!(text, "\nNOT CHECKED {at}\n  {}", one_line(&e.message));
        }
        let Some(u) = &t.undelete else { continue };
        let files = format!(
            "{} deleted file(s), {}",
            u.restore.len(),
            bytes(u.restore_bytes)
        );
        if t.set_back {
            let _ = writeln!(
                text,
                "\nSET BACK {at}: whole as it is, but later versions of it were deleted; not in the script\n  if that was a mistake: {}",
                next.write("undelete", &t.uri, &[])
            );
            continue;
        }
        let rescue = |next: &mut Next<'_>, when: &str| {
            format!("\n  {when}: {}", next.write("rescue", &t.uri, &[]))
        };
        let _ = match u.outcome {
            Found::NothingMissing => Ok(()),
            Found::Restorable => writeln!(text, "\nRESTORABLE {at}: {files}, bring it back whole"),
            Found::MetadataFirst => {
                first = true;
                writeln!(
                    text,
                    "\nSTEP 1 {at}: {files}, are its metadata; what else it needs shows only after that"
                )
            }
            Found::Partly => {
                code = code.max(exit::PARTIAL);
                let c = rescue(&mut next, "once they are back, to keep what is left");
                writeln!(
                    text,
                    "\nPARTLY RESTORABLE {at}: {files}, can come back, others cannot{c}"
                )
            }
            Found::Lost => {
                code = code.max(exit::PARTIAL);
                let c = rescue(&mut next, "next, to keep what is left");
                writeln!(
                    text,
                    "\nNOT RESTORABLE {at}: the storage does not keep what is missing{c}"
                )
            }
            Found::Undecided => {
                code = exit::FINDINGS;
                let why = u.table.blocked.first().map_or("", String::as_str);
                let c = next.run("undelete", &t.uri, &[]);
                writeln!(
                    text,
                    "\nNOT SETTLED {at}: {}\n  for the choices: {c}",
                    one_line(why)
                )
            }
        };
    }
    if !r.dropped.is_empty() {
        text.push_str("\ndeleted whole, maybe on purpose: not in the script. To bring one back, run its command\n");
        for d in r.dropped.iter().take(SHOWN) {
            let when = d
                .deleted_ms
                .map_or(String::new(), |t| format!(", deleted {}", day(t)));
            let until = d
                .expires_ms
                .map_or(String::new(), |t| format!(", kept until {}", day(t)));
            let what = match (d.files, d.directories) {
                (0, _) => "a directory, and what was in it".to_string(),
                (n, 0) => format!("{n} file(s), {}", bytes(d.bytes)),
                (n, _) => format!("{n} file(s), {}, and directories", bytes(d.bytes)),
            };
            let left = match d.left {
                0 => String::new(),
                n => format!(", {n} file(s) still there"),
            };
            let _ = writeln!(
                text,
                "  {}: {what}{when}{until}{left}\n    {}",
                one_line(&d.uri),
                next.write("undelete", &d.uri, &[])
            );
        }
        if r.dropped.len() > SHOWN {
            let _ = writeln!(
                text,
                "  … {} more (--json lists all)",
                r.dropped.len() - SHOWN
            );
        }
    }
    let ends = need
        .iter()
        .filter_map(|t| {
            t.undelete
                .as_ref()?
                .restore
                .iter()
                .filter_map(|i| i.expires_ms)
                .min()
        })
        .min();
    if let Some(t) = ends {
        let _ = writeln!(
            text,
            "\nthe first file to restore is gone for good on {}",
            day(t)
        );
    } else if r.restore_count > 0 {
        text.push_str("\nhow long the storage keeps them is not known here: a lifecycle rule may remove them at any time\n");
    }
    let mut written = Vec::new();
    if r.script.is_empty() {
        if need.is_empty() {
            text.push_str("\nno table that is there needs a deleted file\n");
        } else {
            let _ = writeln!(
                text,
                "\nnothing more for a script to restore. next: {}",
                next.run("check", uri, &[])
            );
        }
    } else if let Some(dir) = out {
        let at = args.output.as_deref().unwrap_or(dir).display().to_string();
        let then = if first {
            next.run("undelete", uri, &[("-o", &at)])
        } else {
            next.run("check", uri, &[])
        };
        written = write_script(dir, uri, &r.script, &then)?;
        text.push_str(&how_to_restore(&at, &then));
    } else {
        let c = next.write("undelete", uri, &[]);
        let _ = writeln!(
            text,
            "\nnothing was written. next, for one script that restores all {} file(s), {}: {c}",
            r.restore_count,
            bytes(r.restore_bytes)
        );
    }
    let mut data = serde_json::to_value(r).unwrap_or_default();
    data["written"] = serde_json::json!(written);
    let mut env = Envelope::ok("undelete", data);
    env.partial = code != exit::OK || first;
    env.probe_telemetry = Some(cx.telemetry.snapshot());
    Ok(Outcome { env, text, code })
}

fn shell_word(s: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || "/:._-@+=,".contains(c);
    if !s.is_empty() && s.chars().all(plain) {
        s.to_string()
    } else {
        format!("'{}'", s.replace('\'', r"'\''"))
    }
}

fn found(u: &Undelete) -> String {
    let mut s = String::new();
    let n = u.restore.len();
    let size = bytes(u.restore_bytes);
    let _ = match u.outcome {
        Found::NothingMissing => {
            writeln!(s, "NOTHING MISSING: every file the table needs is there")
        }
        Found::Restorable => writeln!(
            s,
            "RESTORABLE: {n} deleted file(s), {size}, bring the whole table back"
        ),
        Found::MetadataFirst => writeln!(
            s,
            "STEP 1: restore {n} deleted metadata file(s), {size}. This storage lets no one read a deleted file, so which data files are needed shows only after that"
        ),
        Found::Partly => writeln!(
            s,
            "PARTLY RESTORABLE: {n} deleted file(s), {size}, can come back; what is listed below cannot"
        ),
        _ => writeln!(
            s,
            "NOT RESTORABLE: {}",
            if u.store_keeps_deleted {
                "the storage no longer keeps what is missing"
            } else {
                "the storage keeps no deleted files (versioning or soft delete is off, or their time ran out)"
            }
        ),
    };
    if let Some(t) = u.restore.iter().filter_map(|i| i.expires_ms).min() {
        let at = day(t);
        let _ = writeln!(s, "the first of them is gone for good on {at}");
    } else if n > 0 {
        s.push_str("how long the storage keeps them is not known here: a lifecycle rule may remove them at any time\n");
    }
    for i in u.restore.iter().take(SHOWN) {
        let _ = writeln!(s, "  {} ({})", one_line(&i.path), bytes(i.size));
    }
    if n > SHOWN {
        let _ = writeln!(s, "  … {} more (--json lists all)", n - SHOWN);
    }
    if u.outcome == Found::MetadataFirst {
        for n in &u.table.notes {
            let _ = writeln!(s, "{}", one_line(n));
        }
    } else {
        s.push_str(if n > 0 {
            "\nthe table with them back:\n"
        } else {
            "\n"
        });
        s.push_str(&verdict(&u.table));
        if n > 0 {
            s.push_str("earlier versions of the table are not looked at: files only they need stay deleted\n");
        }
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_next_command_runs_as_it_stands() {
        let store = StoreArgs {
            endpoint: Some("http://h:1".into()),
            profile: Some("a b".into()),
            path_style: true,
            ..StoreArgs::default()
        };
        let mut n = Next::new(&store);
        assert_eq!(
            n.run("check", "s3://b/it's", &[("--metadata", "s3://b/m x")]),
            r"corecut check 's3://b/it'\''s' --metadata 's3://b/m x' --endpoint http://h:1 --profile 'a b' --path-style"
        );
        // Tables of one name do not share a directory.
        let store = StoreArgs::default();
        n.store = &store;
        for (uri, dir) in [
            ("s3://b/x/orders/", "./restore-orders"),
            ("s3://b/y/orders", "./restore-orders-2"),
        ] {
            assert_eq!(
                n.write("undelete", uri, &[]),
                format!("corecut undelete {uri} -o {dir}")
            );
        }
        assert_eq!(
            n.write("rescue", "/d/o", &[]),
            "corecut rescue /d/o -o ./rescued-o"
        );
    }

    #[test]
    fn only_a_script_for_the_same_address_is_replaced() {
        let t = tempfile::tempdir().unwrap();
        let dir = t.path().join("r");
        let sh = |s: &str| ("restore.sh".to_string(), bytes::Bytes::from(s.to_string()));
        let part = |n: &str| (n.to_string(), bytes::Bytes::from_static(b"x"));
        let uri = "gs://b/t";
        let first = [
            sh("#!/usr/bin/env bash\necho one\n"),
            part("requests-00001.cfg"),
            part("requests-00002.cfg"),
        ];
        assert!(!ours(&dir, uri));
        write_script(&dir, uri, &first, "corecut check 'gs://b/t'").unwrap();
        let text = std::fs::read_to_string(dir.join("restore.sh")).unwrap();
        assert_eq!(
            text,
            "#!/usr/bin/env bash\n# For gs://b/t\necho one\nprintf 'next: %s\\n' 'corecut check '\\''gs://b/t'\\'''\n"
        );
        assert!(ours(&dir, "gs://b/t/") && !ours(&dir, "gs://b/other"));

        // No request of the first script is left for the second to send.
        let second = [
            sh("#!/usr/bin/env bash\necho two\n"),
            part("requests-00001.cfg"),
        ];
        write_script(&dir, uri, &second, "x").unwrap();
        assert!(!dir.join("requests-00002.cfg").exists());
        let text = std::fs::read_to_string(dir.join("restore.sh")).unwrap();
        assert!(text.contains("echo two"));

        // Nor is a directory with anything else in it touched.
        std::fs::write(dir.join("notes.txt"), "mine").unwrap();
        assert!(!ours(&dir, uri));
        assert!(write_script(&dir, uri, &second, "x").is_err());
        assert!(dir.join("notes.txt").exists());
    }

    #[test]
    fn the_help_names_every_command() {
        use clap::CommandFactory as _;
        let help = crate::Cli::command().render_help().to_string();
        for c in crate::Cli::command().get_subcommands() {
            assert!(
                help.contains(&format!("\n  {} ", c.get_name())),
                "{} is missing",
                c.get_name()
            );
        }
    }
}
