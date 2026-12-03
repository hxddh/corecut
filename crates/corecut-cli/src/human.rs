//! Plain-text rendering.

use std::fmt::Write;

use corecut_core::metrics::ratio_str;
use corecut_core::report::{ColumnPhysics, DiffReport, FileDetail, Overview};
use corecut_core::scan::DryRunEstimate;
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
        let _ = writeln!(
            s,
            "  {:<32} {:>12}  ebsf {} → {}",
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
            "  {:<28} {:>10} → {:>10}  ebsf {} → {}{}",
            truncate(&c.path, 28),
            bytes(c.bytes_before),
            bytes(c.bytes_after),
            opt(c.ebsf_before),
            opt(c.ebsf_after),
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
    for n in &p.notes {
        let _ = writeln!(s, "  note: {n}");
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
