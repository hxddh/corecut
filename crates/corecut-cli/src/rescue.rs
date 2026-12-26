//! `corecut check`, `corecut undelete` and `corecut rescue`.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use corecut_core::Location;
use corecut_core::error::{CoreError, Result};
use corecut_core::probe::{Budget, ProbeCx};
use corecut_core::report::Envelope;
use corecut_core::rescue::survey::{self, Checked, Survey};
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
        return Ok(surveyed(&table.uri, &s, &cx));
    }
    let (loc, scan, _) = locate(table, rewrite, store).await?;
    let r = match survey::check(&loc, &scan, &cx).await? {
        Checked::One(r) => *r,
        Checked::Many(s) => return Ok(surveyed(&table.uri, &s, &cx)),
    };
    let code = if r.state == State::Intact {
        exit::OK
    } else {
        exit::FINDINGS
    };
    let mut text = verdict(&r);
    if matches!(r.state, State::Recoverable | State::RowsLost) {
        text.push_str("\n`corecut rescue` with the same arguments writes a table that opens; `corecut undelete` looks for the files among what the storage keeps after deletion\n");
    }
    let mut env = Envelope::ok("check", &r);
    env.probe_telemetry = r.telemetry;
    Ok(Outcome { env, text, code })
}

/// The outcome of a check of many tables: 6 when one is broken, 3 when none
/// is but one could not be checked.
fn surveyed(uri: &str, s: &Survey, cx: &ProbeCx) -> Outcome {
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
        let kept = ["s3://", "gs://", "abfss://"]
            .iter()
            .any(|s| r.location.starts_with(s));
        let next = if kept { "undelete" } else { "rescue" };
        let _ = writeln!(text, "  next: corecut {next} {}", shell_word(&t.uri));
    }
    if broken > 0 {
        text.push_str("\ngive each command the options this check had\n");
    }
    if s.other_files > 0 {
        let _ = writeln!(
            text,
            "\n{} file(s) are in none of these tables. A table that lost its whole log or metadata cannot be told from them: give `corecut undelete` its old address",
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
            text.push_str("\nPass -o DIR to write the new table's metadata there\n");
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

/// `corecut undelete`.
pub async fn undelete(
    args: &UndeleteArgs,
    store: &StoreArgs,
    cancel: CancellationToken,
) -> Result<Outcome> {
    use corecut_core::rescue::undelete::{self, Outcome as Found};
    let out = args
        .output
        .as_deref()
        .map(|p| std::path::absolute(p).map_err(|e| CoreError::io(&p.display().to_string(), e)))
        .transpose()?;
    if let Some(p) = &out {
        vacant(p)?;
    }
    let (loc, scan, source) = locate(&args.table, &[], store).await?;
    let opts = RescueOptions {
        source,
        version: args.snapshot,
        ..RescueOptions::default()
    };
    let reader = corecut_core::probe::reader_for(&loc, &scan.store)?;
    let cx = corecut_core::probe::ProbeCx::new(
        corecut_core::probe::Budget::new(scan.max_requests, scan.max_transfer_bytes),
        cancel,
    );
    let u = undelete::undelete(&loc, reader.as_ref(), &opts, &scan, &cx).await?;
    let mut text = match u.outcome {
        Found::Undecided => verdict(&u.table),
        _ => found(&u),
    };
    let mut written = Vec::new();
    if u.script.is_empty() {
        if u.outcome == Found::Undecided {
            text.push_str("\nnothing was written\n");
        }
    } else if let Some(dir) = &out {
        written = write_files(dir, &u.script)?;
        let mut then = format!(
            "corecut {} {}",
            if u.outcome == Found::MetadataFirst {
                "undelete"
            } else {
                "check"
            },
            shell_word(&args.table.uri)
        );
        if let Some(m) = &u.metadata {
            let _ = write!(then, " --metadata {}", shell_word(m));
        }
        if let Some(v) = args.snapshot.filter(|_| u.outcome == Found::MetadataFirst) {
            let _ = write!(then, " --snapshot {v}");
        }
        if u.outcome == Found::MetadataFirst {
            then.push_str(" -o <another new directory>");
        }
        let _ = write!(
            text,
            "\nwrote {d}. Look at files.tsv, then run\n  bash {}\nand after it, with the same storage options\n  {}\n",
            shell_word(&dir.join("restore.sh").display().to_string()),
            one_line(&then),
            d = one_line(&dir.display().to_string()),
        );
    } else {
        text.push_str("\nPass -o DIR to write the script that restores them\n");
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

fn shell_word(s: &str) -> String {
    let plain = |c: char| c.is_ascii_alphanumeric() || "/:._-@+=,".contains(c);
    if !s.is_empty() && s.chars().all(plain) {
        s.to_string()
    } else {
        format!("'{}'", s.replace('\'', r"'\''"))
    }
}

fn found(u: &corecut_core::rescue::undelete::Undelete) -> String {
    use corecut_core::rescue::undelete::Outcome as Found;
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
        let at = corecut_core::rescue::undelete::day(t);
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
