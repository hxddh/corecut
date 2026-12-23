//! Plain-text rendering.

use std::fmt::Write;

use corecut_core::forensics::{Forensics, FragmentMatrix, PartitionHeat};
use corecut_core::metrics::ratio_str;
use corecut_core::prove::{Proof, Verdict};
use corecut_core::report::{ColumnPhysics, DiffReport, FileDetail, Overview};
use corecut_core::scan::DryRunEstimate;
use corecut_core::scope::{ScopeChoices, ScopeSummary};
use corecut_core::sim::sample::SampleReport;
use corecut_core::sim::{AutoPlan, Projection};
use corecut_core::sql::QueryResult;
use corecut_core::workload::{
    BatchAdvice, BatchChange, BatchVerdict, QueryReads, QueryView, ReadsBasis,
};

pub fn bytes(n: u64) -> String {
    const U: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let mut v = n as f64;
    let mut i = 0;
    while v >= 1024.0 && i + 1 < U.len() {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{n} B")
    } else {
        format!("{v:.1} {}", U[i])
    }
}

/// A name, path or value from the dataset on one line: line breaks and other
/// control characters, and those that reorder text, are shown as `\u{…}`.
/// Everything the dataset's writer chose goes through this, so it can
/// neither forge a line of this output nor a CI workflow command.
pub fn one_line(s: &str) -> String {
    let odd = |c: char| {
        c.is_control()
            || matches!(c, '\u{200e}' | '\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
    };
    if !s.contains(odd) {
        return s.to_string();
    }
    s.chars()
        .map(|c| {
            if odd(c) {
                c.escape_unicode().to_string()
            } else {
                c.to_string()
            }
        })
        .collect()
}

/// [`one_line`] of each, joined.
fn names<S: AsRef<str>>(v: &[S], sep: &str) -> String {
    v.iter()
        .map(|s| one_line(s.as_ref()))
        .collect::<Vec<_>>()
        .join(sep)
}

fn signed_bytes(n: i64) -> String {
    let s = bytes(n.unsigned_abs());
    if n < 0 {
        format!("-{s}")
    } else {
        format!("+{s}")
    }
}

fn pct(v: f64) -> String {
    format!("{:.1}%", v * 100.0)
}

fn opt(v: Option<f64>) -> String {
    v.map(|x| format!("{x:.3}")).unwrap_or_else(|| "–".into())
}

/// A health score, or that there is none.
pub fn health(assessed: bool, score: u32) -> String {
    if assessed {
        format!("{score}/100")
    } else {
        "not assessed".into()
    }
}

/// The overview; `archive` is the snapshot's file, named in the next
/// step (a scan without `-o` suggests writing one).
pub fn overview(o: &Overview, archive: Option<&std::path::Path>) -> String {
    let mut s = String::new();
    let d = &o.dataset;
    let t = &o.totals;
    let _ = writeln!(
        s,
        "Corecut · {:?} {} · {}",
        d.format,
        one_line(&d.format_version),
        one_line(&d.location)
    );
    let _ = writeln!(
        s,
        "Health {}   Data {} in {} files   Rows {}   Probe read {} ({})",
        health(o.assessed, o.health_score),
        bytes(t.active_data_bytes),
        t.active_data_files,
        t.rows,
        pct(t.probe_ratio),
        bytes(t.probe_wire_bytes)
    );
    let r = &o.reclaimable;
    let _ = writeln!(
        s,
        "Reclaimable {} (orphans {}, historical {}, dead columns {})",
        bytes(r.total_bytes),
        bytes(r.orphan_bytes),
        bytes(r.historical_bytes),
        bytes(r.dead_column_bytes)
    );
    if let Some(c) = &o.cost {
        let _ = writeln!(
            s,
            "Cost {} {}/month stored, {} {}/month reclaimable",
            c.storage_per_month, c.currency, c.reclaimable_per_month, c.currency
        );
    }
    let _ = writeln!(s, "{}", keys_line(&o.keys));
    if d.partial {
        let _ = writeln!(
            s,
            "PARTIAL: part of the table was not read (see warnings); the figures cover what was"
        );
    }
    let _ = writeln!(s, "\nFindings");
    if let Some(u) = o.unscored {
        let _ = writeln!(s, "  no health score: {}", u.text());
    }
    if o.findings.is_empty() && o.unscored != Some(corecut_core::rules::Unscored::Unread) {
        let _ = writeln!(s, "  none");
    }
    for f in &o.findings {
        let _ = writeln!(
            s,
            "  {:<8} {:?} {} — {} of {} ({}){}  [{}]",
            format!("{:?}", f.severity).to_uppercase(),
            f.rule,
            one_line(&f.title),
            bytes(f.affected_bytes),
            bytes(f.base_bytes),
            pct(f.ratio),
            f.reclaimable_bytes
                .map(|b| format!(", reclaim {}", bytes(b)))
                .unwrap_or_default(),
            one_line(&f.evidence_sql_id)
        );
        if !f.columns.is_empty() {
            let _ = writeln!(s, "           on {}", column_list(&f.columns));
        }
    }
    if !o.hotspots.is_empty() {
        let _ = writeln!(
            s,
            "\nPartition hotspots (rules firing inside one partition; --scope partition=… shows them)"
        );
        for h in o.hotspots.iter().take(10) {
            let rules: Vec<String> = h.rules.iter().map(|r| format!("{r:?}")).collect();
            let _ = writeln!(
                s,
                "  {:<36} {:<14} {:>4} files {:>10}{}",
                truncate(&h.label, 36),
                rules.join(" "),
                h.files,
                bytes(h.bytes),
                if h.columns.is_empty() {
                    String::new()
                } else {
                    format!("  on {}", column_list(&h.columns))
                }
            );
        }
    }
    let _ = writeln!(s, "\nColumns (largest {})", o.columns.len().min(20));
    let _ = writeln!(
        s,
        "  read: share of the column a lookup on it reads (query keys only; 1/N when sorted, 100% when not)\n  files: share of the data such a lookup opens, file by file; † dropped column"
    );
    let _ = writeln!(
        s,
        "  {:<32} {:>10} {:>7} {:>7} {:>7} {:>5} {:>7} {:>7}",
        "column", "bytes", "share", "compr", "plain", "key", "read", "files"
    );
    for c in o.columns.iter().take(20) {
        let mut name = c.path.clone();
        if c.is_dead {
            name.push_str(" †");
        }
        let key = o.keys.contains(c.field_id);
        let read = c.intra.as_ref().and_then(|p| p.ebsf).or(c.overlap.ebsf);
        let files = c.files.as_ref().and_then(|f| f.ebsf);
        let _ = writeln!(
            s,
            "  {:<32} {:>10} {:>7} {:>7} {:>7} {:>5} {:>7} {:>7}",
            truncate(&name, 32),
            bytes(c.compressed_bytes),
            pct(c.share),
            c.compression_ratio
                .map(|r| format!("{r:.1}×"))
                .unwrap_or_else(|| "–".into()),
            c.plain_ratio.map(pct).unwrap_or_else(|| "–".into()),
            if key { "●" } else { "" },
            if key {
                read.map(pct).unwrap_or_else(|| "–".into())
            } else {
                "–".into()
            },
            if key {
                files.map(pct).unwrap_or_else(|| "–".into())
            } else {
                "–".into()
            },
        );
    }
    if !o.typical.is_empty() {
        let _ = writeln!(s, "\nWhat typical queries read (inspect --query for yours)");
        s.push_str(&query_lines(&o.typical));
    }
    if let Some(next) = next_step(o, archive) {
        let _ = writeln!(s, "\nNext: {next}");
    }
    for w in &o.warnings {
        let _ = writeln!(s, "warning {}: {}", one_line(&w.code), one_line(&w.message));
    }
    s
}

/// A shell word: as it is when it is safe, else quoted.
fn sh_quote(s: &str) -> String {
    let s = one_line(s);
    if !s.is_empty()
        && s.chars().all(|c| {
            c.is_ascii_alphanumeric()
                || "-_./=:@%+,".contains(c)
                || cfg!(windows) && "\\~".contains(c)
        })
    {
        s.to_string()
    } else if cfg!(windows) {
        // cmd knows no single quotes; a file name holds no double ones.
        format!("\"{s}\"")
    } else {
        format!("'{}'", s.replace('\'', "'\\''"))
    }
}

/// The command worth running next, from the findings.
fn next_step(o: &Overview, archive: Option<&std::path::Path>) -> Option<String> {
    use corecut_core::model::Format;
    use corecut_core::rules::RuleId;
    let arc = archive
        .map(|p| sh_quote(&p.display().to_string()))
        .unwrap_or_else(|| "<archive written with -o>".into());
    let found = |rules: &[RuleId]| o.findings.iter().any(|f| rules.contains(&f.rule));
    // Lance is maintained, not sorted: no key is needed to plan it.
    if o.dataset.format == Format::Lance {
        return found(&[RuleId::R4, RuleId::R5, RuleId::R6, RuleId::R7])
            .then(|| format!("corecut sim {arc} --emit-sql lance-maintenance"));
    }
    if o.keys.keys.is_empty() && !o.keys.candidates.is_empty() {
        return Some(format!(
            "corecut inspect {arc} --key {}   (say which column queries filter on)",
            sh_quote(&o.keys.candidates[0])
        ));
    }
    if !found(&[
        RuleId::R1,
        RuleId::R2,
        RuleId::R3,
        RuleId::R4,
        RuleId::R6,
        RuleId::R7,
    ]) {
        return None;
    }
    // The plan sorts by the query key (sim does by default): a compaction
    // that does not sort loses the order queries filter on.
    let mut cmd = format!("corecut sim {arc} --rewrite dirty");
    if let Some(k) = o.keys.keys.first() {
        cmd.push_str(&format!(" --order-by {}", sh_quote(&k.path)));
    }
    cmd.push_str(match o.dataset.format {
        Format::Parquet => " --emit-sql duckdb",
        Format::Iceberg => " --emit-sql iceberg --table CATALOG.NAMESPACE.TABLE",
        _ => " --emit-sql spark",
    });
    Some(cmd)
}

/// Which columns order was judged on, and where they come from.
pub fn keys_line(k: &corecut_core::keys::QueryKeys) -> String {
    use corecut_core::keys::KeySource;
    let mut s = if k.keys.is_empty() {
        let mut line =
            "Query keys: none known — order is not judged; declare them with --key".to_string();
        if !k.candidates.is_empty() {
            line.push_str(&format!(" (candidates: {})", names(&k.candidates, ", ")));
        }
        if let Some(l) = &k.layout {
            line.push_str(&format!(
                "; the data is written in {} order, which does not say queries filter on it",
                l.path
            ));
        }
        line
    } else {
        let names: Vec<String> = k
            .keys
            .iter()
            .map(|q| {
                let src = match q.source {
                    KeySource::Declared => "declared",
                    KeySource::SortOrder => "table sort order",
                    KeySource::Identifier => "identifier field",
                    KeySource::Index => "scalar index",
                    KeySource::Clustering => "clustering column",
                    KeySource::Inferred => "inferred from the layout",
                };
                format!("{} ({src})", one_line(&q.path))
            })
            .collect();
        format!("Query keys: {}", names.join(", "))
    };
    if !k.unknown.is_empty() {
        s.push_str(&format!("; no such column: {}", names(&k.unknown, ", ")));
    }
    s
}

fn truncate(s: &str, n: usize) -> String {
    let s = one_line(s);
    if s.chars().count() <= n {
        s.to_string()
    } else {
        format!("{}…", s.chars().take(n - 1).collect::<String>())
    }
}

/// Keeps the trailing end of a long path or URI so the table name stays visible.
fn truncate_tail(s: &str, n: usize) -> String {
    let s = one_line(s);
    let len = s.chars().count();
    if len <= n {
        s.to_string()
    } else {
        format!("…{}", s.chars().skip(len - (n - 1)).collect::<String>())
    }
}

pub fn column(p: &ColumnPhysics) -> String {
    let mut s = String::new();
    let c = &p.column;
    let _ = writeln!(
        s,
        "{} ({:?})  {} in {} row groups  a lookup reads {}  ({} row groups overlap on average)",
        one_line(&c.path),
        c.key_kind,
        bytes(c.compressed_bytes),
        c.chunks,
        p.overlap.ebsf.map(pct).unwrap_or_else(|| "–".into()),
        opt(p.overlap.mean_overlap_depth)
    );
    if let Some(i) = &c.intra {
        let _ = writeln!(
            s,
            "inside one of {} partitions a lookup reads {}  (sorted it would read {})",
            i.partitions,
            i.ebsf.map(pct).unwrap_or_else(|| "–".into()),
            i.ideal_ebsf.map(pct).unwrap_or_else(|| "–".into())
        );
    }
    let max = p.skyline.buckets.iter().copied().fold(1.0f32, f32::max);
    let bars = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
    let line: String = p
        .skyline
        .buckets
        .chunks((p.skyline.buckets.len() / 64).max(1))
        .map(|w| {
            let v = w.iter().copied().fold(0.0f32, f32::max);
            bars[((v / max) * 7.0).round().clamp(0.0, 7.0) as usize]
        })
        .collect();
    let _ = writeln!(
        s,
        "overlap along the values (up to {max:.0} row groups): {line}"
    );
    let _ = writeln!(s, "\nWidest intervals");
    for v in &p.widest {
        let _ = writeln!(
            s,
            "  file {:>5} unit {:>3}  span {}  {}  {}",
            v.file_id,
            v.unit_ordinal,
            v.x0.zip(v.x1)
                .map(|(a, b)| ratio_str(b - a))
                .unwrap_or_else(|| "–".into()),
            bytes(v.compressed_bytes),
            one_line(&v.path)
        );
    }
    s
}

pub fn file(f: &FileDetail) -> String {
    let mut s = String::new();
    let x = &f.file;
    let _ = writeln!(
        s,
        "file {} {}  {:?} {:?}  {}  rows {}  probe {}",
        x.file_id,
        one_line(&x.path),
        x.kind,
        x.reachability,
        bytes(x.size_bytes),
        x.row_count
            .map(|r| r.to_string())
            .unwrap_or_else(|| "–".into()),
        one_line(&String::from(x.probe.clone()))
    );
    if let Some(w) = &x.writer {
        let _ = writeln!(s, "writer {}", one_line(w));
    }
    for c in &f.chunks {
        let _ = writeln!(
            s,
            "  unit {:>3} field {:>7}  {:>10}  {}  {}",
            c.unit_ordinal,
            c.field_id,
            bytes(c.compressed_bytes),
            one_line(c.codec.as_deref().unwrap_or_default()),
            one_line(&c.encodings.join(","))
        );
    }
    s
}

pub fn diff(d: &DiffReport) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "before {}  →  after {}",
        one_line(&d.before.dataset.location),
        one_line(&d.after.dataset.location)
    );
    let _ = writeln!(
        s,
        "health {} → {} ({:+})",
        health(d.before.assessed, d.before.health_score),
        health(d.after.assessed, d.after.health_score),
        d.delta.health_score
    );
    let _ = writeln!(
        s,
        "data {} → {} ({})   files {:+}   orphans {}   historical {}   dead columns {}",
        bytes(d.before.totals.active_data_bytes),
        bytes(d.after.totals.active_data_bytes),
        signed_bytes(d.delta.active_data_bytes),
        d.delta.active_data_files,
        signed_bytes(d.delta.orphan_bytes),
        signed_bytes(d.delta.historical_bytes),
        signed_bytes(d.delta.dead_column_bytes)
    );
    let _ = writeln!(
        s,
        "resolved {:?}  introduced {:?}  persisting {:?}",
        d.resolved, d.introduced, d.persisting
    );
    for c in d.columns.iter().take(20) {
        let intra = if c.before_intra_ebsf.is_some() || c.after_intra_ebsf.is_some() {
            format!(
                "  inside a partition {} → {}",
                c.before_intra_ebsf.map(pct).unwrap_or_else(|| "–".into()),
                c.after_intra_ebsf.map(pct).unwrap_or_else(|| "–".into())
            )
        } else {
            String::new()
        };
        let _ = writeln!(
            s,
            "  {:<32} {:>12}  a lookup reads {} → {}{intra}",
            truncate(&c.path, 32),
            signed_bytes(c.delta_bytes),
            c.before_ebsf.map(pct).unwrap_or_else(|| "–".into()),
            c.after_ebsf.map(pct).unwrap_or_else(|| "–".into())
        );
    }
    if let Some(at) = &d.attribution {
        let _ = writeln!(
            s,
            "\nAttribution  added {} files ({})  removed {} ({})  new delete files {} ({})",
            at.added_files,
            bytes(at.added_bytes),
            at.removed_files,
            bytes(at.removed_bytes),
            at.added_delete_files,
            bytes(at.added_delete_bytes)
        );
        for c in &at.causes {
            let _ = writeln!(s, "  {}", one_line(&c.sentence()));
            for w in c.writers.iter().skip(1) {
                let _ = writeln!(
                    s,
                    "    writer {}  {}  {} files  {}",
                    one_line(&w.name),
                    pct(w.share),
                    w.files,
                    bytes(w.bytes)
                );
            }
            for p in c.partitions.iter().skip(1) {
                let _ = writeln!(
                    s,
                    "    partition {}  {}  {} files  {}",
                    one_line(&p.name),
                    pct(p.share),
                    p.files,
                    bytes(p.bytes)
                );
            }
        }
        if let Some(n) = &at.note {
            let _ = writeln!(s, "  note: {}", one_line(n));
        }
    }
    for w in &d.warnings {
        let _ = writeln!(s, "warning {}: {}", one_line(&w.code), one_line(&w.message));
    }
    s
}

pub fn query(q: &QueryResult) -> String {
    let mut s = String::new();
    let cells: Vec<Vec<String>> = q
        .rows
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    serde_json::Value::String(x) => one_line(x),
                    serde_json::Value::Null => "NULL".into(),
                    other => other.to_string(),
                })
                .collect()
        })
        .collect();
    let columns: Vec<String> = q.columns.iter().map(|c| one_line(c)).collect();
    let widths: Vec<usize> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            cells
                .iter()
                .map(|r| r[i].chars().count())
                .chain([c.len()])
                .max()
                .unwrap_or(0)
                .min(48)
        })
        .collect();
    let line = |vals: &[String]| {
        vals.iter()
            .zip(&widths)
            .map(|(v, w)| format!("{:<w$}", truncate(v, *w), w = *w))
            .collect::<Vec<_>>()
            .join(" │ ")
    };
    let _ = writeln!(s, "{}", line(&columns));
    let _ = writeln!(
        s,
        "{}",
        widths
            .iter()
            .map(|w| "─".repeat(*w))
            .collect::<Vec<_>>()
            .join("─┼─")
    );
    for r in &cells {
        let _ = writeln!(s, "{}", line(r));
    }
    let _ = writeln!(
        s,
        "({} row{}{}, {} ms)",
        q.rows.len(),
        if q.rows.len() == 1 { "" } else { "s" },
        if q.truncated { ", truncated" } else { "" },
        q.elapsed_ms
    );
    s
}

pub fn dry_run(e: &DryRunEstimate) -> String {
    format!(
        "dry run: {} objects listed, {} files to probe, {} metadata objects\nestimated {} requests, {}\n",
        e.objects_listed,
        e.files_to_probe,
        e.metadata_objects,
        e.estimated_requests,
        bytes(e.estimated_wire_bytes)
    )
}

pub fn projection(p: &Projection, sample: Option<&SampleReport>) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "Fix plan — {}",
        match (p.basis, sample) {
            (corecut_core::sim::Basis::Measured, Some(r)) => format!(
                "estimate calibrated on a {} sample ({} row groups)",
                bytes(r.sample_wire_bytes),
                r.sampled_row_groups
            ),
            (corecut_core::sim::Basis::Measured, None) => "estimate calibrated on a sample".into(),
            _ => "estimate (not calibrated; --sample-mb measures it)".into(),
        }
    );
    let _ = writeln!(
        s,
        "  files {} → {}   row groups {} → {}   data {} → {}",
        p.before.files,
        p.after.files,
        p.before.units,
        p.after.units,
        bytes(p.before.data_bytes),
        bytes(p.after.data_bytes)
    );
    let f = &p.freed;
    if f.total_bytes > 0 {
        let parts: Vec<String> = [
            ("dead columns", f.dead_column_bytes),
            ("deleted rows", f.deleted_row_bytes),
            ("delete files", f.delete_file_bytes),
            ("orphans", f.orphan_bytes),
            ("history", f.historical_bytes),
        ]
        .iter()
        .filter(|(_, b)| *b > 0)
        .map(|(n, b)| format!("{n} {}", bytes(*b)))
        .collect();
        let _ = writeln!(s, "  frees {} ({})", bytes(f.total_bytes), parts.join(", "));
    }
    // What a query on the sort key reads: the number that matters.
    for c in p.columns.iter().filter(|c| c.sort_position.is_some()) {
        if let (Some(b), Some(a)) = (c.ebsf_before, c.ebsf_after) {
            let _ = write!(
                s,
                "  a lookup on {} reads {} → {} of it",
                one_line(&c.path),
                pct(b),
                pct(a)
            );
            if let (Some(b), Some(a)) = (c.intra_ebsf_before, c.intra_ebsf_after) {
                let _ = write!(
                    s,
                    "; {} → {} of its partition when named too",
                    pct(b),
                    pct(a)
                );
            }
            s.push('\n');
        }
    }
    match (p.payback_queries, &p.payback_note) {
        (Some(q), _) => {
            let _ = writeln!(
                s,
                "  the rewrite ({} read and written) pays back after ~{q} such queries",
                bytes(p.rewrite_bytes)
            );
        }
        (None, Some(n)) => {
            let _ = writeln!(s, "  {}", one_line(n));
        }
        _ => {}
    }
    for c in p.columns.iter().filter(|c| c.bloom) {
        let _ = writeln!(s, "  Bloom filter on {}", one_line(&c.path));
    }
    if let Some(sg) = &p.surgical {
        let _ = writeln!(
            s,
            "  rewrites {} of {} {} ({} files, {} of the data), most worth it first:",
            sg.selected.len(),
            sg.partitions,
            if sg.partitioned {
                "partitions"
            } else {
                "groups"
            },
            sg.selected_files,
            pct(sg.share)
        );
        for r in sg.selected.iter().take(10) {
            let _ = writeln!(
                s,
                "    {:<36} {:>10}",
                truncate(&r.label, 36),
                bytes(r.bytes)
            );
        }
    }
    if let Some(f) = &p.funnel {
        let one = |col: &str, op: corecut_core::sim::QueryOp, pct: u32| {
            let col = one_line(col);
            match op {
                corecut_core::sim::QueryOp::Point => format!("{col} = ?"),
                corecut_core::sim::QueryOp::Range => format!("{col} in a {pct}% range"),
            }
        };
        let q = if f.query.predicates.is_empty() {
            one(&f.column, f.query.op, f.query.range_pct)
        } else {
            f.query
                .predicates
                .iter()
                .map(|p| one(&p.column, p.op, p.range_pct))
                .collect::<Vec<_>>()
                .join(" and ")
        };
        let _ = writeln!(
            s,
            "  bytes left for {q}{} (before → after):",
            if f.query.partition_filter {
                " and one partition"
            } else {
                ""
            }
        );
        // Stages that do nothing for this table (no partition filter, no
        // page index, no index) are left out.
        for (i, st) in f.stages.iter().enumerate() {
            let prev = i.checked_sub(1).and_then(|j| f.stages.get(j));
            if matches!(st.stage.as_str(), "partitions" | "pages" | "indexes")
                && prev.is_some_and(|p| p.before == st.before && p.after == st.after)
            {
                continue;
            }
            let _ = writeln!(
                s,
                "    {:<11} {:>10} → {:>10}",
                st.stage,
                bytes(st.before),
                bytes(st.after)
            );
        }
        if let Some(d) = &f.deletes {
            let _ = writeln!(
                s,
                "    {:<11} {:>10} → {:>10}  ({} live delete files, {})",
                "+ deletes",
                bytes(d.before),
                bytes(d.after),
                d.files,
                bytes(d.bytes)
            );
        }
        if f.predicates.len() > 1 {
            for p in &f.predicates {
                let _ = writeln!(
                    s,
                    "    {:<24} zone maps leave {} → {}",
                    truncate(&p.column, 24),
                    pct(p.zone_maps_before),
                    pct(p.zone_maps_after)
                );
            }
        }
        for n in &f.notes {
            let _ = writeln!(s, "    ({})", one_line(n));
        }
    }
    if !p.assumptions.is_empty() {
        let _ = writeln!(s, "  assumes:");
        for a in &p.assumptions {
            let _ = writeln!(
                s,
                "    {}{}",
                one_line(&a.value),
                if a.measured { "  (measured)" } else { "" }
            );
        }
    }
    for n in &p.notes {
        let _ = writeln!(s, "  note: {}", one_line(n));
    }
    s
}

/// What each query reads, now and after a plan.
pub fn queries(v: &[QueryView]) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "What your queries read (bytes; every column unless SELECT names some)"
    );
    s.push_str(&query_lines(v));
    s
}

/// The queries, without a title.
fn query_lines(v: &[QueryView]) -> String {
    let mut s = String::new();
    let reads = |r: &QueryReads| {
        let read = format!(
            "{} of {} ({})",
            bytes(r.bytes),
            bytes(r.total_bytes),
            pct(r.share())
        );
        // All through an index: no data file is scanned.
        if r.units == 0 && r.bytes > 0 {
            read
        } else {
            format!("{read}, {} row groups in {} files", r.units, r.files)
        }
    };
    let most = |r: &QueryReads| match r.basis {
        ReadsBasis::UpperBound => "at most ",
        _ => "",
    };
    for q in v {
        let _ = writeln!(s, "  {}", one_line(&q.text));
        if let Some(r) = &q.reads {
            let _ = writeln!(s, "    now       {}{}", most(r), reads(r));
            if let Some(n) = r.requests {
                let _ = writeln!(s, "              in about {n} requests");
            }
            if let Some(b) = r.row_bytes {
                let _ = writeln!(
                    s,
                    "              and {} more for each further matching row",
                    bytes(b)
                );
            }
            if r.delete_bytes > 0 {
                let _ = writeln!(
                    s,
                    "              {} of it delete files",
                    bytes(r.delete_bytes)
                );
            }
            if !r.unpruned.is_empty() {
                let _ = writeln!(
                    s,
                    "    skips nothing by {}",
                    one_line(&r.unpruned.join(", "))
                );
            }
        }
        if let Some(a) = &q.batch {
            s.push_str(&batch_lines(a, q.reads.as_ref()));
        }
        if let Some(p) = &q.predicted {
            let _ = writeln!(s, "    predicted {}{}", most(p), reads(p));
        }
        if let Some(r) = &q.reason {
            let _ = writeln!(s, "    no number: {}", one_line(r));
        }
    }
    if v.iter()
        .flat_map(|q| &q.reads)
        .any(|r| r.basis == ReadsBasis::LanceModel)
    {
        let _ = writeln!(
            s,
            "  (Lance keeps no min/max: modelled from the columns read and the indexes, one matching row per value; rows fetched one by one are within about 2x)"
        );
    }
    s
}

/// What is wrong with a training batch, and what would change it.
fn batch_lines(a: &BatchAdvice, now: Option<&QueryReads>) -> String {
    let mut s = String::new();
    let needed = now.and_then(|r| r.needed_bytes).unwrap_or(0);
    let read = now.map_or(0, |r| r.bytes);
    let _ = match a.verdict {
        BatchVerdict::Good => writeln!(s, "    good      its rows hold {}", bytes(needed)),
        BatchVerdict::Bytes => writeln!(
            s,
            "    wasteful  {:.0}× the {} its rows hold",
            read as f64 / needed.max(1) as f64,
            bytes(needed)
        ),
        BatchVerdict::Requests => writeln!(
            s,
            "    wasteful  a request for every few rows; its rows hold {}",
            bytes(needed)
        ),
    };
    for o in &a.options {
        let _ = writeln!(
            s,
            "    instead   {}{}  {}",
            bytes(o.bytes),
            o.requests
                .map_or(String::new(), |n| format!(" in about {n} requests")),
            one_line(&o.text)
        );
        let _ = writeln!(
            s,
            "              {}",
            match o.change {
                BatchChange::Blocks if now.is_some_and(|r| r.basis == ReadsBasis::Batches) =>
                    "a loader setting: rows side by side come together, each run from anywhere, so batches are less random",
                BatchChange::Blocks =>
                    "a loader setting: rows side by side come together (LanceDB: shuffle_clump_size), each run from anywhere, so batches are less random",
                BatchChange::Columns =>
                    "name only the columns the model uses; here the largest alone",
                BatchChange::Copy =>
                    "from a shuffled copy, read front to back: sim --emit-sql training writes the script",
            }
        );
    }
    s
}

/// A rewrite's proof.
pub fn proof(p: &Proof) -> String {
    let mut s = String::new();
    let none = Default::default();
    let _ = writeln!(
        s,
        "{:<14} {:>10} {:>10} {:>10}  {:<18} query",
        "verdict", "before", "predicted", "after", "change"
    );
    let size = |b: Option<u64>| b.map_or("–".to_string(), bytes);
    for q in &p.queries {
        let _ = writeln!(
            s,
            "{:<14} {:>10} {:>10} {:>10}  {:<18} {}{}",
            match q.verdict {
                Verdict::Delivered => "delivered",
                Verdict::Partly => "partly",
                Verdict::NotDelivered => "NOT DELIVERED",
                Verdict::Unchanged => "unchanged",
                Verdict::Worse => "WORSE",
                Verdict::Less => "less",
                Verdict::More => "MORE",
                Verdict::Unknown => "no number",
            },
            size(q.before_bytes),
            size(q.predicted_bytes),
            size(q.after_bytes),
            corecut_core::document::change(q.times_less, q.after_bytes, &none),
            one_line(&q.text),
            if q.measured { "  (measured)" } else { "" }
        );
        if let Some(r) = &q.reason {
            let _ = writeln!(
                s,
                "  no {}: {}",
                if q.after_bytes.is_some() {
                    "prediction"
                } else {
                    "number"
                },
                one_line(r)
            );
        }
        if let Some(r) = q.after.as_ref().filter(|r| !r.unpruned.is_empty()) {
            let _ = writeln!(
                s,
                "  still skips nothing by {}",
                one_line(&r.unpruned.join(", "))
            );
        }
    }
    let i = &p.integrity;
    let n = |v: Option<u64>| v.map_or("unknown".to_string(), |v| v.to_string());
    let _ = writeln!(
        s,
        "\nlive rows      {} → {}  {}",
        n(i.rows_before),
        n(i.rows_after),
        match i.rows_match {
            Some(true) => "equal",
            Some(false) => "DIFFERENT",
            None => "not compared",
        }
    );
    if i.columns_missing.is_empty() && i.columns_retyped.is_empty() {
        let _ = writeln!(s, "columns        all present");
    }
    for (k, v) in [
        ("columns MISSING", &i.columns_missing),
        ("columns RETYPED", &i.columns_retyped),
        ("columns added", &i.columns_added),
    ] {
        if !v.is_empty() {
            let _ = writeln!(s, "{k}: {}", one_line(&v.join(", ")));
        }
    }
    if let Some(x) = &i.note {
        let _ = writeln!(s, "  {}", one_line(x));
    }
    s.push('\n');
    for b in &p.basis_notes {
        let _ = writeln!(s, "({})", b.text);
    }
    s
}

pub fn scope_line(m: &ScopeSummary) -> String {
    format!(
        "Scope {}: {} files, {} ({} of the data), {} in dirty files\n\n",
        one_line(&m.scope.to_string()),
        m.files,
        bytes(m.bytes),
        pct(m.share),
        bytes(m.dirty_bytes)
    )
}

pub fn scopes(c: &ScopeChoices) -> String {
    let mut s = String::new();
    let row = |s: &mut String, x: &corecut_core::scope::ScopeChoice| {
        let _ = writeln!(
            s,
            "  {:<40} {:>6} files {:>10}  dirty {:>10}{}",
            truncate(&x.scope.to_string(), 40),
            x.files,
            bytes(x.bytes),
            bytes(x.dirty_bytes),
            if x.rules.is_empty() {
                String::new()
            } else {
                format!(
                    "  {}",
                    x.rules
                        .iter()
                        .map(|r| format!("{r:?}"))
                        .collect::<Vec<_>>()
                        .join(" ")
                )
            }
        );
    };
    let _ = writeln!(s, "Scopes (pass one to --scope)");
    if let Some(d) = &c.dirty {
        row(&mut s, d);
    }
    if !c.partitions.is_empty() {
        let _ = writeln!(
            s,
            "Partitions ({} of {}, dirtiest first; --json lists up to {})",
            c.partitions.len().min(50),
            c.partition_count,
            corecut_core::scope::MAX_PARTITION_CHOICES
        );
        for x in c.partitions.iter().take(50) {
            row(&mut s, x);
        }
    }
    let _ = writeln!(s, "Writers");
    for x in &c.writers {
        row(&mut s, x);
    }
    if !c.recent.is_empty() {
        let _ = writeln!(s, "Recent");
        for x in &c.recent {
            row(&mut s, x);
        }
    }
    s
}

fn when(ms: Option<i64>) -> String {
    corecut_core::forensics::format_time(ms)
}

fn span(ms: i64) -> String {
    let h = ms / 3_600_000;
    if h >= 48 {
        format!("{}d", h / 24)
    } else if h >= 1 {
        format!("{h}h")
    } else {
        format!("{}m", ms / 60_000)
    }
}

/// The partitions with the most small files, each with when they were
/// written (one line each, at most five); empty without a heat map.
pub fn heat(h: Option<&PartitionHeat>) -> String {
    let Some(h) = h else {
        return String::new();
    };
    let mut s = String::new();
    let _ = writeln!(
        s,
        "\nSmall files (under {}) by partition: {} partitions hold them",
        bytes(h.small_bytes),
        h.partition_count
    );
    for (i, p) in h.partitions.iter().take(5).enumerate() {
        let span: Vec<i64> = h
            .cells
            .iter()
            .filter(|c| c.p == i)
            .filter_map(|c| h.buckets.get(c.b).copied())
            .collect();
        let _ = writeln!(
            s,
            "  {:<40} {:>6} files  {} … {}",
            truncate(&p.label, 40),
            p.files,
            when(span.iter().min().copied()),
            when(span.iter().max().map(|m| m + h.bucket_ms))
        );
    }
    s
}

pub fn forensics(f: &Forensics) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "Writer cohorts{}",
        f.key_column
            .as_ref()
            .map(|c| format!(" (read: what a lookup on {} reads)", one_line(c)))
            .unwrap_or_default()
    );
    let _ = writeln!(
        s,
        "  {:<32} {:>6} {:>10} {:>7} {:>9} {:>6} {:>6} {:>6} {:>7}",
        "writer", "files", "bytes", "share", "rowgroup", "plain", "pgidx", "read", "dirty"
    );
    for c in &f.cohorts {
        let _ = writeln!(
            s,
            "  {:<32} {:>6} {:>10} {:>7} {:>9} {:>6} {:>6} {:>6} {:>7}",
            truncate(&c.writer, 32),
            c.files,
            bytes(c.bytes),
            pct(c.share),
            c.median_unit_bytes.map(bytes).unwrap_or_else(|| "–".into()),
            c.plain_ratio.map(pct).unwrap_or_else(|| "–".into()),
            c.page_index_ratio.map(pct).unwrap_or_else(|| "–".into()),
            c.ebsf.map(pct).unwrap_or_else(|| "–".into()),
            bytes(c.dirty_bytes)
        );
        let _ = writeln!(
            s,
            "  {:<32} codecs {}  {} … {}",
            "",
            names(&c.codecs, ","),
            when(c.first_mtime_ms),
            when(c.last_mtime_ms)
        );
    }
    match &f.commits {
        Some(c) => {
            let _ = writeln!(
                s,
                "\nCommits: {} snapshots, {} … {}",
                c.snapshots,
                when(c.first_ms),
                when(c.last_ms)
            );
            let ops = c
                .operations
                .iter()
                .map(|(k, v)| format!("{} {v}", one_line(k)))
                .collect::<Vec<_>>()
                .join(", ");
            if !ops.is_empty() {
                let _ = writeln!(s, "  operations: {ops}");
            }
            let _ = writeln!(
                s,
                "  median interval {}, peak {} commits/hour{}",
                c.median_interval_ms.map(span).unwrap_or_else(|| "–".into()),
                c.peak_commits_per_hour,
                if c.micro_commit_storm {
                    "  — micro-commit storm"
                } else {
                    ""
                }
            );
        }
        None => {
            let _ = writeln!(s, "\nNo snapshots: timeline from file modification times");
        }
    }
    let max = f
        .timeline
        .iter()
        .map(|b| b.commits.max(b.files))
        .max()
        .unwrap_or(0)
        .max(1);
    let bars = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
    let line: String = f
        .timeline
        .iter()
        .map(|b| {
            let v = b.commits.max(b.files);
            if v == 0 {
                ' '
            } else {
                bars[((v as f64 / max as f64) * 7.0).round() as usize]
            }
        })
        .collect();
    if !line.trim().is_empty() {
        let _ = writeln!(s, "  {line}");
    }
    if f.pinned.is_empty() {
        let _ = writeln!(s, "\nNo refs pin old snapshots.");
    } else {
        let _ = writeln!(
            s,
            "\nPinned refs (expiry keeps {} of historical files while they exist{})",
            bytes(f.historical_bytes),
            if f.ref_pinned_bytes > 0 {
                format!(
                    ", plus {} pinned exclusively by non-main refs",
                    bytes(f.ref_pinned_bytes)
                )
            } else {
                String::new()
            }
        );
        for r in &f.pinned {
            let _ = writeln!(
                s,
                "  {:<24} snapshot {:<20} {}  {} older than current",
                truncate(&r.name, 24),
                r.snapshot_id,
                when(r.timestamp_ms),
                r.age_ms.map(span).unwrap_or_else(|| "–".into())
            );
        }
    }
    s
}

pub fn rank(rows: &[corecut_core::archive::RankedDataset], dir: &std::path::Path) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "Corecut rank · {} ({} dataset{})",
        one_line(&dir.display().to_string()),
        rows.len(),
        if rows.len() == 1 { "" } else { "s" }
    );
    if rows.is_empty() {
        let _ = writeln!(s, "  no .corecut snapshots found");
        return s;
    }
    let _ = writeln!(
        s,
        "  {:<34} {:>6} {:>10} {:>10} {:>7} {:>8}  top finding",
        "dataset", "health", "reclaim", "affected", "surplus", "severity"
    );
    for r in rows {
        let sev = r
            .peek
            .max_severity
            .map(|x| format!("{x:?}").to_uppercase())
            .unwrap_or_else(|| "OK".into());
        let top = r.peek.top_title.as_deref().unwrap_or("–");
        let _ = writeln!(
            s,
            "  {:<34} {:>6} {:>10} {:>10} {:>7} {:>8}  {}",
            truncate_tail(&r.label, 34),
            if r.peek.assessed {
                health(true, r.peek.health_score)
            } else {
                "–".into()
            },
            bytes(r.peek.reclaimable_bytes),
            bytes(r.peek.affected_bytes),
            r.peek.surplus_files,
            sev,
            truncate(top, 44)
        );
    }
    s
}

pub fn matrix(m: &FragmentMatrix) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "Fragments: {} ({} rows, {} deleted, {} dead column bytes)",
        m.fragment_count,
        m.rows,
        m.deleted_rows,
        bytes(m.tombstoned_bytes)
    );
    let _ = writeln!(
        s,
        "  {:>8} {:>10} {:>9} {:>7} {:>6} {:>10} {:>10} {:>5}",
        "fragment", "rows", "deleted", "del%", "files", "bytes", "dead", "index"
    );
    for f in m.fragments.iter().take(200) {
        let _ = writeln!(
            s,
            "  {:>8} {:>10} {:>9} {:>7} {:>6} {:>10} {:>10} {:>5}",
            f.fragment_id,
            f.rows,
            f.deleted_rows,
            pct(f.delete_ratio),
            f.data_files,
            bytes(f.data_bytes),
            bytes(f.tombstoned_bytes),
            match f.index_covered {
                Some(true) => "yes",
                Some(false) => "NO",
                None => "–",
            }
        );
    }
    if m.fragments.len() > 200 {
        let _ = writeln!(s, "  … {} more (use --json)", m.fragments.len() - 200);
    }
    if !m.indices.is_empty() {
        let _ = writeln!(s, "Indexes");
        for i in &m.indices {
            let _ = write!(
                s,
                "  {:<24} {} {:<14} on {:<20} covers {}",
                truncate(&i.name, 24),
                if i.vector { "vector" } else { "scalar" },
                truncate(&one_line(&i.kind), 14),
                truncate(&i.columns.join(","), 20),
                pct(i.coverage)
            );
            let _ = match (i.covered_rows, i.uncovered_rows) {
                (Some(c), Some(0)) => writeln!(s, " of the rows ({c})"),
                (Some(c), Some(u)) => writeln!(
                    s,
                    " of the rows: {c} in, {u} out; every query through it scans {} more",
                    bytes(i.uncovered_bytes.unwrap_or(0))
                ),
                _ => writeln!(
                    s,
                    " ({}/{} fragments)",
                    i.covered_fragments,
                    i.covered_fragments + i.uncovered_fragments
                ),
            };
        }
    }
    s
}

/// Up to three column names, then how many more.
pub fn column_list(cols: &[String]) -> String {
    let mut out = names(&cols[..cols.len().min(3)], ", ");
    if cols.len() > 3 {
        out.push_str(&format!(" +{}", cols.len() - 3));
    }
    out
}

/// The automatic plan: the choice, the runners-up and what it rests on.
pub fn auto_plan(a: &AutoPlan) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "automatic plan for `{}` ({} plan{} tried)",
        one_line(&a.query.to_string()),
        a.evaluated,
        if a.evaluated == 1 { "" } else { "s" }
    );
    if let Some(r) = &a.reason {
        let _ = writeln!(s, "  no plan: {}", one_line(r));
    }
    if !a.top.is_empty() {
        let _ = writeln!(
            s,
            "  {:<44} {:>10} → {:>10} {:>10} {:>9}",
            "plan", "reads now", "after", "rewrite", "payback"
        );
        for (i, c) in a.top.iter().enumerate() {
            let _ = writeln!(
                s,
                "  {}{:<42} {:>10} → {:>10} {:>10} {:>9}",
                if i == 0 { "▸ " } else { "  " },
                truncate(&c.summary, 42),
                bytes(c.read_before),
                bytes(c.read_after),
                bytes(c.rewrite_bytes),
                c.payback_queries
                    .map_or_else(|| "–".into(), |q| format!("{q} q")),
            );
        }
    }
    if !a.assumptions.is_empty() {
        let _ = writeln!(s, "  assumes:");
    }
    for x in &a.assumptions {
        let _ = writeln!(s, "    {}", one_line(x));
    }
    if let Some(n) = &a.script_note {
        let _ = writeln!(s, "  no script: {}", one_line(n));
    }
    s
}
