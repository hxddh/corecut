//! `corecut check` and `corecut rescue`.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use corecut_core::Location;
use corecut_core::error::{CoreError, Result};
use corecut_core::report::Envelope;
use corecut_core::rescue::{self, Report, RescueOptions, State};
use corecut_core::scan::ScanOptions;
use tokio_util::sync::CancellationToken;

use crate::commands::parse_rewrites;
use crate::human::{bytes, one_line};
use crate::{RescueArgs, StoreArgs, TableArgs, exit};

/// How many problems the text output lists of each kind.
const SHOWN: usize = 20;

/// What a rescue leaves behind.
pub struct Outcome {
    pub env: Envelope,
    pub text: String,
    pub code: u8,
}

async fn diagnose(
    table: &TableArgs,
    rewrite: &[String],
    store: &StoreArgs,
    mut opts: RescueOptions,
    cancel: CancellationToken,
) -> Result<(Location, Report)> {
    let mut scan = ScanOptions {
        metadata: table.metadata.clone(),
        store: store.options(),
        rewrite_prefixes: parse_rewrites(rewrite)?,
        ..ScanOptions::default()
    };
    let token = corecut_core::catalog::token_from_env();
    let loc = corecut_core::catalog::locate(&table.uri, token.as_deref(), &mut scan).await?;
    opts.source = match &loc {
        Location::S3 { .. } if !corecut_core::catalog::is_table_url(&table.uri) => {
            table.uri.trim().to_string()
        }
        l => l.display_safe(),
    };
    let r = rescue::diagnose(&loc, &opts, &scan, cancel).await?;
    Ok((loc, r))
}

pub async fn check(
    table: &TableArgs,
    rewrite: &[String],
    store: &StoreArgs,
    cancel: CancellationToken,
) -> Result<Outcome> {
    let (_, r) = diagnose(table, rewrite, store, RescueOptions::default(), cancel).await?;
    let code = if r.state == State::Intact {
        exit::OK
    } else {
        exit::FINDINGS
    };
    let mut text = verdict(&r);
    if matches!(r.state, State::Recoverable | State::RowsLost) {
        text.push_str("\n`corecut rescue` with the same arguments writes a table that opens\n");
    }
    let mut env = Envelope::ok("check", &r);
    env.probe_telemetry = r.telemetry;
    Ok(Outcome { env, text, code })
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
            written = write(dir, &r)?;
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

fn write(dir: &Path, r: &Report) -> Result<Vec<String>> {
    let mut written = Vec::new();
    for (rel, b) in &r.output {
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
