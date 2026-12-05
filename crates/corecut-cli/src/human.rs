//! Plain-text rendering.

use std::fmt::Write;

use corecut_core::forensics::{Forensics, FragmentMatrix};
use corecut_core::metrics::ratio_str;
use corecut_core::report::{ColumnPhysics, DiffReport, FileDetail, Overview};
use corecut_core::scan::DryRunEstimate;
use corecut_core::scope::{ScopeChoices, ScopeSummary};
use corecut_core::sim::Projection;
use corecut_core::sim::sample::SampleReport;
use corecut_core::sql::QueryResult;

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

pub fn overview(o: &Overview) -> String {
    let mut s = String::new();
    let d = &o.dataset;
    let t = &o.totals;
    let _ = writeln!(
        s,
        "Corecut · {:?} {} · {}",
        d.format, d.format_version, d.location
    );
    let _ = writeln!(
        s,
        "Health {}/100   Data {} in {} files   Rows {}   Probe read {} ({})",
        o.health_score,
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
        let _ = writeln!(s, "PARTIAL: the probe budget stopped the scan early");
    }
    let _ = writeln!(s, "\nFindings");
    if o.findings.is_empty() {
        let _ = writeln!(s, "  none");
    }
    for f in &o.findings {
        let _ = writeln!(
            s,
            "  {:<8} {:?} {} — {} of {} ({}){}  [{}]",
            format!("{:?}", f.severity).to_uppercase(),
            f.rule,
            f.title,
            bytes(f.affected_bytes),
            bytes(f.base_bytes),
            pct(f.ratio),
            f.reclaimable_bytes
                .map(|b| format!(", reclaim {}", bytes(b)))
                .unwrap_or_default(),
            f.evidence_sql_id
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
    if o.columns.iter().any(|c| c.intra.is_some()) {
        let _ = writeln!(s, "  p.ebsf: EBSF inside partitions, which R3 judges");
    }
    let _ = writeln!(
        s,
        "  {:<32} {:>10} {:>7} {:>7} {:>7} {:>7} {:>7} {:>7}",
        "column", "bytes", "share", "ratio", "plain", "ebsf", "depth", "p.ebsf"
    );
    for c in o.columns.iter().take(20) {
        let mut name = c.path.clone();
        if c.is_dead {
            name.push_str(" †");
        }
        let _ = writeln!(
            s,
            "  {:<32} {:>10} {:>7} {:>7} {:>7} {:>7} {:>7} {:>7}",
            truncate(&name, 32),
            bytes(c.compressed_bytes),
            pct(c.share),
            opt(c.compression_ratio),
            c.plain_ratio.map(pct).unwrap_or_else(|| "–".into()),
            opt(c.overlap.ebsf),
            opt(c.overlap.mean_overlap_depth),
            opt(c.intra.as_ref().and_then(|p| p.ebsf))
        );
    }
    for w in &o.warnings {
        let _ = writeln!(s, "warning {}: {}", w.code, w.message);
    }
    s
}

/// Which columns order was judged on, and where they come from.
pub fn keys_line(k: &corecut_core::keys::QueryKeys) -> String {
    use corecut_core::keys::KeySource;
    let mut s = if k.keys.is_empty() {
        let mut line =
            "Query keys: none known — order is not judged; declare them with --key".to_string();
        if !k.candidates.is_empty() {
            line.push_str(&format!(" (candidates: {})", k.candidates.join(", ")));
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
                    KeySource::Inferred => "inferred from the layout",
                };
                format!("{} ({src})", q.path)
            })
            .collect();
        format!("Query keys: {}", names.join(", "))
    };
    if !k.unknown.is_empty() {
        s.push_str(&format!("; no such column: {}", k.unknown.join(", ")));
    }
    s
}

fn truncate(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        s.to_string()
    } else {
        format!("{}…", s.chars().take(n - 1).collect::<String>())
    }
}

pub fn column(p: &ColumnPhysics) -> String {
    let mut s = String::new();
    let c = &p.column;
    let _ = writeln!(
        s,
        "{} ({:?})  {} in {} chunks  EBSF {}  mean depth {}",
        c.path,
        c.key_kind,
        bytes(c.compressed_bytes),
        c.chunks,
        opt(p.overlap.ebsf),
        opt(p.overlap.mean_overlap_depth)
    );
    if let Some(i) = &c.intra {
        let _ = writeln!(
            s,
            "within {} partitions: EBSF {}  mean depth {}  (sorted: {})",
            i.partitions,
            opt(i.ebsf),
            opt(i.mean_overlap_depth),
            opt(i.ideal_ebsf)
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
    let _ = writeln!(s, "skyline (max depth {max:.0}): {line}");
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
            v.path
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
        x.path,
        x.kind,
        x.reachability,
        bytes(x.size_bytes),
        x.row_count
            .map(|r| r.to_string())
            .unwrap_or_else(|| "–".into()),
        String::from(x.probe.clone())
    );
    if let Some(w) = &x.writer {
        let _ = writeln!(s, "writer {w}");
    }
    for c in &f.chunks {
        let _ = writeln!(
            s,
            "  unit {:>3} field {:>7}  {:>10}  {}  {}",
            c.unit_ordinal,
            c.field_id,
            bytes(c.compressed_bytes),
            c.codec.clone().unwrap_or_default(),
            c.encodings.join(",")
        );
    }
    s
}

pub fn diff(d: &DiffReport) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "before {}  →  after {}",
        d.before.dataset.location, d.after.dataset.location
    );
    let _ = writeln!(
        s,
        "health {} → {} ({:+})",
        d.before.health_score, d.after.health_score, d.delta.health_score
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
                "  intra-partition {} → {}",
                opt(c.before_intra_ebsf),
                opt(c.after_intra_ebsf)
            )
        } else {
            String::new()
        };
        let _ = writeln!(
            s,
            "  {:<32} {:>12}  ebsf {} → {}{intra}",
            truncate(&c.path, 32),
            signed_bytes(c.delta_bytes),
            opt(c.before_ebsf),
            opt(c.after_ebsf)
        );
    }
    for w in &d.warnings {
        let _ = writeln!(s, "warning {}: {}", w.code, w.message);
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
                    serde_json::Value::String(x) => x.clone(),
                    serde_json::Value::Null => "NULL".into(),
                    other => other.to_string(),
                })
                .collect()
        })
        .collect();
    let widths: Vec<usize> = q
        .columns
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
    let _ = writeln!(s, "{}", line(&q.columns));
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
    let _ = writeln!(s, "Relayout projection ({:?})", p.basis);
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
    let _ = writeln!(
        s,
        "  freed {} (dead columns {}, deleted rows {}, delete files {}, orphans {}, historical {})",
        bytes(f.total_bytes),
        bytes(f.dead_column_bytes),
        bytes(f.deleted_row_bytes),
        bytes(f.delete_file_bytes),
        bytes(f.orphan_bytes),
        bytes(f.historical_bytes)
    );
    if let (Some(b), Some(a)) = (p.scan_bytes_before, p.scan_bytes_after) {
        let _ = writeln!(s, "  point-lookup scan {} → {}", bytes(b), bytes(a));
    }
    match (p.payback_queries, &p.payback_note) {
        (Some(q), _) => {
            let _ = writeln!(
                s,
                "  rewrite {} pays back after ~{q} queries",
                bytes(p.rewrite_bytes)
            );
        }
        (None, Some(n)) => {
            let _ = writeln!(s, "  payback: {n}");
        }
        _ => {}
    }
    for c in p
        .columns
        .iter()
        .filter(|c| c.sort_position.is_some() || c.bloom)
    {
        let _ = writeln!(
            s,
            "  {:<28} {:>10} → {:>10}  ebsf {} → {}{}{}",
            truncate(&c.path, 28),
            bytes(c.bytes_before),
            bytes(c.bytes_after),
            opt(c.ebsf_before),
            opt(c.ebsf_after),
            if c.intra_ebsf_before.is_some() || c.intra_ebsf_after.is_some() {
                format!(
                    "  intra-partition {} → {}",
                    opt(c.intra_ebsf_before),
                    opt(c.intra_ebsf_after)
                )
            } else {
                String::new()
            },
            if c.bloom { "  bloom" } else { "" }
        );
    }
    if let Some(r) = sample {
        let _ = writeln!(
            s,
            "  sample: {} row groups from {} files, {} rows, read {}",
            r.sampled_row_groups,
            r.sampled_files,
            r.sample_rows,
            bytes(r.sample_wire_bytes)
        );
    }
    if !p.assumptions.is_empty() {
        let _ = writeln!(s, "  assumes:");
        for a in &p.assumptions {
            let _ = writeln!(
                s,
                "    {}{}",
                a.value,
                if a.measured { "  (measured)" } else { "" }
            );
        }
    }
    if let Some(sg) = &p.surgical {
        let _ = writeln!(
            s,
            "  surgical: {} of {} {} ({} files, {} of the bytes): excess scan −{}, deleted rows −{}",
            sg.selected.len(),
            sg.partitions,
            if sg.partitioned {
                "partitions"
            } else {
                "groups"
            },
            sg.selected_files,
            pct(sg.share),
            pct(sg.overlap_removed),
            pct(sg.deleted_rows_removed)
        );
        for r in sg.selected.iter().take(10) {
            let _ = writeln!(
                s,
                "    {:<36} {:>10}  return {}",
                truncate(&r.label, 36),
                bytes(r.bytes),
                ratio_str(r.roi)
            );
        }
    }
    if let Some(f) = &p.funnel {
        let q = match f.query.op {
            corecut_core::sim::QueryOp::Point => format!("{} = ?", f.column),
            corecut_core::sim::QueryOp::Range => {
                format!("{} in a {}% range", f.column, f.query.range_pct)
            }
        };
        let _ = writeln!(
            s,
            "  pruning funnel for {q}{} (before → after):",
            if f.query.partition_filter {
                " and one partition"
            } else {
                ""
            }
        );
        for st in &f.stages {
            let _ = writeln!(
                s,
                "    {:<11} {:>10} → {:>10}",
                st.stage,
                bytes(st.before),
                bytes(st.after)
            );
        }
        for n in &f.notes {
            let _ = writeln!(s, "    ({n})");
        }
    }
    for n in &p.notes {
        let _ = writeln!(s, "  note: {n}");
    }
    s
}

pub fn scope_line(m: &ScopeSummary) -> String {
    format!(
        "Scope {}: {} files, {} ({} of the data), {} in dirty files\n\n",
        m.scope,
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

pub fn forensics(f: &Forensics) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "Writer cohorts{}",
        f.key_column
            .as_ref()
            .map(|c| format!(" (EBSF on {c})"))
            .unwrap_or_default()
    );
    let _ = writeln!(
        s,
        "  {:<32} {:>6} {:>10} {:>7} {:>9} {:>6} {:>6} {:>6} {:>7}",
        "writer", "files", "bytes", "share", "unit", "plain", "pgidx", "ebsf", "dirty"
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
            opt(c.ebsf),
            bytes(c.dirty_bytes)
        );
        let _ = writeln!(
            s,
            "  {:<32} codecs {}  {} … {}",
            "",
            c.codecs.join(","),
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
                .map(|(k, v)| format!("{k} {v}"))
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
            "\nPinned refs (expiry keeps {} of historical files while they exist)",
            bytes(f.historical_bytes)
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
            let _ = writeln!(
                s,
                "  {:<24} {:<10} on {:<20} covers {}/{} fragments ({})",
                truncate(&i.name, 24),
                i.kind,
                truncate(&i.columns.join(","), 20),
                i.covered_fragments,
                i.covered_fragments + i.uncovered_fragments,
                pct(i.coverage)
            );
        }
    }
    s
}

/// Up to three column names, then how many more.
pub fn column_list(cols: &[String]) -> String {
    let mut out = cols.iter().take(3).cloned().collect::<Vec<_>>().join(", ");
    if cols.len() > 3 {
        out.push_str(&format!(" +{}", cols.len() - 3));
    }
    out
}
