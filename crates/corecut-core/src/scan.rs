//! Scan orchestration: list once, detect the format, probe files
//! concurrently, assemble the unified model.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::sync::Arc;

use futures::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::error::{CoreError, Result, Warning, warn};
use crate::formats::{self, FieldRegistry};
use crate::keycodec;
use crate::location::{Location, join_key, strip_key_prefix};
use crate::model::{
    ChunkRow, Dataset, DatasetMeta, FileKind, FileRow, Format, FragmentRow, OrphanAnalysis,
    ProbeStatus, Reachability, SnapshotRow, TableIndexRow,
};
use crate::probe::tail::{W_INITIAL, WindowCalibrator};
use crate::probe::{
    Budget, ListEntry, ProbeCx, ProbeTelemetry, RangeReader, StoreOptions, reader_for,
};

/// Options of `corecut scan`.
#[derive(Debug, Clone)]
pub struct ScanOptions {
    pub max_requests: Option<u64>,
    pub max_transfer_bytes: Option<u64>,
    pub dry_run: bool,
    pub orphan_grace_hours: u64,
    /// Explicit Iceberg metadata file (`--metadata`).
    pub metadata: Option<String>,
    pub store: StoreOptions,
    pub initial_window: u64,
    /// Upper bound on concurrently pending file probes (the AIMD limiter
    /// governs actual requests).
    pub max_pending: usize,
    /// `(from, to)` URI prefix rewrites applied to paths found in table
    /// metadata before they are resolved (relocated or copied tables).
    pub rewrite_prefixes: Vec<(String, String)>,
    /// Skip orphan analysis. Iceberg and Lance tables are then listed by
    /// their metadata directories only (`metadata/`; `_versions/`,
    /// `_indices/`, `_deletions/`), never `data/`.
    pub skip_orphans: bool,
    /// Read the footer of every data file, however large the table. By
    /// default an Iceberg table of more than
    /// [`MANIFEST_FIRST_FILES`](crate::formats::manifest_stats::MANIFEST_FIRST_FILES)
    /// data files is modelled from its manifests, with the footers of
    /// `footer_sample` files.
    pub full_footers: bool,
    /// Data files whose footers are read on a large Iceberg table.
    pub footer_sample: usize,
    /// Declared query keys (column paths): they always get per-file
    /// intervals on a table modelled from its manifests.
    pub keys: Vec<String>,
    /// Read a directory with a `_delta_log/` as plain Parquet files, as
    /// Corecut did before it read Delta logs (`--as-parquet`).
    pub as_parquet: bool,
}

impl Default for ScanOptions {
    fn default() -> Self {
        Self {
            max_requests: None,
            max_transfer_bytes: None,
            dry_run: false,
            orphan_grace_hours: 72,
            metadata: None,
            store: StoreOptions::default(),
            initial_window: W_INITIAL,
            max_pending: 1024,
            rewrite_prefixes: Vec::new(),
            skip_orphans: false,
            full_footers: false,
            footer_sample: crate::formats::manifest_stats::DEFAULT_FOOTER_SAMPLE,
            keys: Vec::new(),
            as_parquet: false,
        }
    }
}

/// Estimate produced by `--dry-run`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DryRunEstimate {
    pub objects_listed: u64,
    pub files_to_probe: u64,
    pub metadata_objects: u64,
    pub estimated_requests: u64,
    pub estimated_wire_bytes: u64,
}

/// Result of a scan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScanOutput {
    pub dataset: Dataset,
    pub telemetry: ProbeTelemetry,
    /// True when the budget stopped probing early, or a live file or a
    /// manifest could not be read.
    pub partial: bool,
    pub dry_run: Option<DryRunEstimate>,
    /// What [`reconcile`] needs to complete orphan analysis later, when the
    /// scan skipped it ([`ScanOptions::skip_orphans`] on a table).
    #[serde(skip)]
    pub resume: Option<Resume>,
}

/// How a format classifies one listed object (its key, its key relative to
/// the dataset root).
#[derive(Debug)]
pub enum Listed {
    /// Already a row (a referenced file).
    Skip,
    Fixed(FileKind, Reachability),
    /// A live Lance blob sidecar, with the fragment of its data file
    /// (`None`: only a tag or branch holds it).
    Sidecar(Option<u64>),
    /// Referenced by nothing: an orphan, recent or not, when orphan
    /// analysis is on; `Unknown` otherwise.
    Unreferenced(FileKind),
}

/// A format's classification of listed objects, kept so a later full
/// listing classifies exactly as a single scan would.
#[derive(Clone)]
pub struct Classifier(pub Arc<ClassifyFn>);

/// `(entry, key relative to the root) -> classification`.
pub type ClassifyFn = dyn Fn(&ListEntry, &str) -> Listed + Send + Sync;

impl std::fmt::Debug for Classifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Classifier")
    }
}

/// State a scan that skipped orphan analysis keeps for [`reconcile`].
#[derive(Debug, Clone)]
pub struct Resume {
    classify: Classifier,
    /// Index of the first file row made from the listing.
    listing_start: usize,
    root_key: String,
    now_ms: i64,
    grace_ms: i64,
    /// A reason the full scan would have disabled orphan analysis for
    /// (masked by the skip), and whether it warns.
    suppressed: Option<(String, bool)>,
}

impl PartialEq for Resume {
    fn eq(&self, other: &Self) -> bool {
        self.listing_start == other.listing_start && self.root_key == other.root_key
    }
}

/// The row of one listed object, or `None` when it is already a row.
fn listed_row(
    classify: &Classifier,
    e: &ListEntry,
    rel: &str,
    orphans: bool,
    now_ms: i64,
    grace_ms: i64,
) -> Option<FileRow> {
    let mut fragment_id = None;
    let (kind, reachability) = match (classify.0)(e, rel) {
        Listed::Skip => return None,
        Listed::Sidecar(f) => {
            fragment_id = f;
            (FileKind::Other, Reachability::Active)
        }
        Listed::Fixed(k, r) => (k, r),
        Listed::Unreferenced(k) if orphans => {
            // Without a modification time the file's age is unknown: keep it
            // inside the grace period rather than call it an orphan.
            let recent = e.mtime_ms.is_none_or(|t| now_ms - t < grace_ms);
            (
                k,
                if recent {
                    Reachability::UnreferencedRecent
                } else {
                    Reachability::UnreferencedOrphan
                },
            )
        }
        Listed::Unreferenced(k) => (k, Reachability::Unknown),
    };
    Some(FileRow {
        file_id: 0,
        fragment_id,
        path: crate::redact::scrub(rel),
        kind,
        reachability,
        size_bytes: e.size,
        meta_bytes: None,
        row_count: None,
        mtime_ms: e.mtime_ms,
        writer: None,
        format_version: None,
        encryption: crate::model::Encryption::None,
        tombstoned_bytes: 0,
        lineage_bytes: 0,
        probe: ProbeStatus::NotProbed,
    })
}

/// Complete a scan that skipped orphan analysis: list the whole location
/// once and classify what the first scan did not list, reusing everything
/// it read. No object is read again. Scans with nothing to complete are
/// returned as they are.
pub async fn reconcile(
    loc: &Location,
    reader: Arc<dyn RangeReader>,
    first: &ScanOutput,
    cx: &ProbeCx,
) -> Result<ScanOutput> {
    let Some(r) = &first.resume else {
        return Ok(first.clone());
    };
    let (_, mut listing) = discover(loc, reader.as_ref(), &loc.root_key(), cx).await?;
    listing.sort_by(|a, b| a.key.cmp(&b.key));
    let mut out = first.clone();
    out.resume = None;
    let ds = &mut out.dataset;
    ds.files.truncate(r.listing_start);
    // Rows the first scan made without a listing entry.
    for f in &mut ds.files {
        if f.mtime_ms.is_some() && f.size_bytes > 0 {
            continue;
        }
        let key = join_key(&r.root_key, &f.path);
        if let Ok(i) = listing.binary_search_by(|e| e.key.as_str().cmp(&key)) {
            f.mtime_ms = f.mtime_ms.or(listing[i].mtime_ms);
            if f.size_bytes == 0 {
                f.size_bytes = listing[i].size;
            }
        }
    }
    let orphans = r.suppressed.is_none();
    for e in &listing {
        let Some(rel) = strip_key_prefix(&e.key, &r.root_key) else {
            continue;
        };
        if let Some(mut row) = listed_row(&r.classify, e, rel, orphans, r.now_ms, r.grace_ms) {
            row.file_id = ds.files.len() as u64;
            ds.files.push(row);
        }
    }
    let mut warnings: BTreeSet<Warning> = std::mem::take(&mut ds.meta.warnings)
        .into_iter()
        .filter(|w| !(w.code == warn::ORPHAN_ANALYSIS_DISABLED && w.message == SKIPPED_ORPHANS))
        .collect();
    ds.meta.orphan_analysis = match &r.suppressed {
        None => OrphanAnalysis::Enabled,
        Some((reason, warns)) => {
            if *warns {
                warnings.insert(Warning::new(warn::ORPHAN_ANALYSIS_DISABLED, reason.clone()));
            }
            OrphanAnalysis::Disabled(reason.clone())
        }
    };
    ds.meta.warnings = warnings.into_iter().collect();
    ds.meta.telemetry = cx.telemetry.snapshot();
    out.telemetry = cx.telemetry.snapshot();
    Ok(out)
}

/// Scan a location with a fresh reader.
pub async fn scan(
    loc: &Location,
    opts: &ScanOptions,
    cancel: CancellationToken,
) -> Result<ScanOutput> {
    let reader = reader_for(loc, &opts.store)?;
    let cx = ProbeCx::new(
        Budget::new(opts.max_requests, opts.max_transfer_bytes),
        cancel,
    );
    scan_with(loc, reader, opts, &cx).await
}

/// Scan with a caller-provided reader and context (tests, GUI bridge).
pub async fn scan_with(
    loc: &Location,
    reader: Arc<dyn RangeReader>,
    opts: &ScanOptions,
    cx: &ProbeCx,
) -> Result<ScanOutput> {
    let calib = WindowCalibrator::new(opts.initial_window);
    let root_key = loc.root_key();
    let tree = if opts.skip_orphans {
        metadata_listing(loc, reader.as_ref(), &root_key, opts, cx).await?
    } else {
        None
    };
    let (single, listing) = match tree {
        Some(l) => (None, l),
        None => discover(loc, reader.as_ref(), &root_key, cx).await?,
    };
    let ctx = ScanCtx {
        loc,
        reader: reader.as_ref(),
        cx,
        calib: &calib,
        opts,
        root_key: root_key.trim_end_matches('/').to_string(),
        listing: &listing,
        now_ms: chrono::Utc::now().timestamp_millis(),
    };
    let format = if let Some(entry) = &single {
        if entry.key.to_ascii_lowercase().ends_with(".lance") {
            Format::Lance
        } else {
            Format::Parquet
        }
    } else {
        detect_format(&ctx)
    };
    let mut b = Builder::new(&ctx, format);
    // Plain Parquet directories are listed whole and have no orphans.
    if opts.skip_orphans && format != Format::Parquet {
        b.disable_orphans(SKIPPED_ORPHANS);
    }
    match (format, &single) {
        (Format::Lance, Some(e)) => formats::lance::scan_single_file(&ctx, &mut b, e).await?,
        (Format::Parquet, Some(e)) => {
            formats::parquet::scan_files(&ctx, &mut b, std::slice::from_ref(e)).await?
        }
        (Format::Lance, None) => formats::lance::scan_dataset(&ctx, &mut b).await?,
        (Format::Iceberg, _) => formats::iceberg::scan_table(&ctx, &mut b).await?,
        (Format::Delta, _) => formats::delta::scan_table(&ctx, &mut b).await?,
        (Format::Parquet, None) => {
            let files = formats::parquet::select_data_files(&ctx, &mut b);
            formats::parquet::scan_files(&ctx, &mut b, &files).await?;
        }
    }
    Ok(b.finish(&ctx))
}

/// Run `f` over a full listing of `loc`.
pub(crate) async fn with_listing<R>(
    loc: &Location,
    reader: &dyn RangeReader,
    opts: &ScanOptions,
    cx: &ProbeCx,
    listing: &[ListEntry],
    f: impl AsyncFnOnce(ScanCtx<'_>) -> Result<R>,
) -> Result<R> {
    let calib = WindowCalibrator::new(opts.initial_window);
    let root_key = loc.root_key();
    f(ScanCtx {
        loc,
        reader,
        cx,
        calib: &calib,
        opts,
        root_key: root_key.trim_end_matches('/').to_string(),
        listing,
        now_ms: chrono::Utc::now().timestamp_millis(),
    })
    .await
}

/// Everything at `loc`.
pub(crate) async fn list_all(
    loc: &Location,
    reader: &dyn RangeReader,
    cx: &ProbeCx,
) -> Result<Vec<ListEntry>> {
    Ok(discover(loc, reader, &loc.root_key(), cx).await?.1)
}

/// Why orphan analysis is off under [`ScanOptions::skip_orphans`].
pub const SKIPPED_ORPHANS: &str = "orphan listing skipped (--no-orphans)";

/// The metadata directories of an Iceberg, Delta or Lance table at a directory
/// location, or `None` when it is neither (or not a directory): the scan
/// then lists the whole location. A missing directory lists as empty.
async fn metadata_listing(
    loc: &Location,
    reader: &dyn RangeReader,
    root_key: &str,
    opts: &ScanOptions,
    cx: &ProbeCx,
) -> Result<Option<Vec<ListEntry>>> {
    let explicit_iceberg = opts.metadata.is_some();
    let dir = match (loc, loc.store_key()) {
        (_, Some(key)) if key.is_empty() || key.ends_with('/') => key.to_string(),
        (_, Some(key)) => format!("{key}/"),
        (Location::Local(p), _) if p.is_dir() => {
            format!("{}/", root_key.trim_end_matches('/'))
        }
        _ => return Ok(None),
    };
    let list = |name: &'static str| {
        let prefix = format!("{dir}{name}/");
        async move {
            match reader.list_prefix(&prefix, cx).await {
                Ok(v) => Ok(v),
                Err(e @ (CoreError::Cancelled | CoreError::BudgetExceeded(_))) => Err(e),
                Err(_) => Ok(Vec::new()),
            }
        }
    };
    let rel = |e: &ListEntry| e.key.strip_prefix(&dir).map(str::to_string);
    let meta = list("metadata").await?;
    let iceberg = meta.iter().filter_map(rel).any(|r| {
        r.ends_with(".metadata.json")
            || r.ends_with(".metadata.json.gz")
            || r == "metadata/version-hint.text"
    });
    if iceberg || explicit_iceberg {
        return Ok(Some(meta));
    }
    let mut versions = list("_versions").await?;
    if !versions
        .iter()
        .filter_map(rel)
        .any(|r| r.ends_with(".manifest"))
    {
        // Not Lance: a Delta log, or a plain directory listed whole.
        if !opts.as_parquet {
            let log = list("_delta_log").await?;
            if log
                .iter()
                .filter_map(rel)
                .any(|r| formats::delta::is_delta_log(&r))
            {
                return Ok(Some(log));
            }
        }
        return Ok(None);
    }
    versions.extend(list("_indices").await?);
    versions.extend(list("_deletions").await?);
    let refs = list("_refs").await?;
    // Branches live under tree/, each with its own metadata.
    if refs
        .iter()
        .filter_map(rel)
        .any(|r| r.starts_with("_refs/branches/"))
    {
        versions.extend(list("tree").await?);
    }
    versions.extend(refs);
    versions.sort_by(|a, b| a.key.cmp(&b.key));
    Ok(Some(versions))
}

/// List the location. Returns the single object when the location names one.
async fn discover(
    loc: &Location,
    reader: &dyn RangeReader,
    root_key: &str,
    cx: &ProbeCx,
) -> Result<(Option<ListEntry>, Vec<ListEntry>)> {
    match loc {
        Location::Https(_) => Ok((
            Some(ListEntry {
                key: root_key.to_string(),
                size: 0,
                mtime_ms: None,
                etag: None,
            }),
            Vec::new(),
        )),
        Location::Local(p) => {
            let listing = reader.list_prefix(root_key, cx).await?;
            if p.is_file() {
                Ok((listing.into_iter().next(), Vec::new()))
            } else {
                Ok((None, listing))
            }
        }
        Location::S3 { key, .. }
        | Location::Gcs { key, .. }
        | Location::Azure { key, .. }
        | Location::Hf { key, .. } => {
            let dir = if key.is_empty() || key.ends_with('/') {
                key.clone()
            } else {
                format!("{key}/")
            };
            let listing = reader.list_prefix(&dir, cx).await?;
            if listing.is_empty() && !key.is_empty() && !key.ends_with('/') {
                let exact = reader.list_prefix(key, cx).await?;
                if let Some(e) = exact.into_iter().find(|e| &e.key == key) {
                    return Ok((Some(e), Vec::new()));
                }
            }
            Ok((None, listing))
        }
    }
}

fn detect_format(ctx: &ScanCtx<'_>) -> Format {
    if ctx.opts.metadata.is_some() {
        return Format::Iceberg;
    }
    let mut lance = false;
    let mut iceberg = false;
    let mut delta = false;
    for e in ctx.listing {
        let Some(rel) = ctx.rel(&e.key) else { continue };
        if rel.starts_with("_versions/") && rel.ends_with(".manifest") {
            lance = true;
        }
        if rel.starts_with("metadata/")
            && (rel.ends_with(".metadata.json")
                || rel.ends_with(".metadata.json.gz")
                || rel == "metadata/version-hint.text")
        {
            iceberg = true;
        }
        if !ctx.opts.as_parquet && formats::delta::is_delta_log(rel) {
            delta = true;
        }
    }
    // A UniForm table keeps Iceberg metadata beside its Delta log: the log
    // is the source of truth.
    if lance {
        Format::Lance
    } else if delta {
        Format::Delta
    } else if iceberg {
        Format::Iceberg
    } else {
        Format::Parquet
    }
}

/// Starts the key of a file in another store than the table's: no store
/// lists such a name.
pub(crate) const FAR: char = '\u{1}';

/// Shared scan context.
#[derive(Debug)]
pub struct ScanCtx<'a> {
    pub loc: &'a Location,
    pub reader: &'a dyn RangeReader,
    pub cx: &'a ProbeCx,
    pub calib: &'a WindowCalibrator,
    pub opts: &'a ScanOptions,
    /// Root key without a trailing `/`.
    pub root_key: String,
    pub listing: &'a [ListEntry],
    pub now_ms: i64,
}

impl ScanCtx<'_> {
    /// Key relative to the dataset root.
    pub fn rel<'k>(&self, key: &'k str) -> Option<&'k str> {
        if key.starts_with(FAR) {
            return None;
        }
        strip_key_prefix(key, &self.root_key)
    }
    pub fn key(&self, rel: &str) -> String {
        join_key(&self.root_key, rel)
    }
    pub fn listed(&self, key: &str) -> Option<&ListEntry> {
        self.listing
            .binary_search_by(|e| e.key.as_str().cmp(key))
            .ok()
            .map(|i| &self.listing[i])
    }
    /// Resolve a URI from table metadata into this location's key space,
    /// after applying `rewrite_prefixes` (first match wins).
    pub fn resolve(&self, uri: &str) -> Option<String> {
        self.loc.resolve_uri(&self.rewritten(uri))
    }

    pub(crate) fn rewritten<'u>(&self, uri: &'u str) -> std::borrow::Cow<'u, str> {
        let to = self.opts.rewrite_prefixes.iter().find_map(|(from, to)| {
            uri.strip_prefix(from.as_str())
                .map(|rest| format!("{to}{rest}"))
        });
        to.map_or(uri.into(), Into::into)
    }

    pub fn grace_ms(&self) -> i64 {
        (self.opts.orphan_grace_hours as i64).saturating_mul(3_600_000)
    }

    /// Run `f` over `items` with bounded pending futures and hand each result
    /// to `sink` as it arrives, so nothing waits in memory (a footer is
    /// folded into the model and dropped). Cancellation aborts everything.
    pub async fn probe_each<T, R, F, Fut>(
        &self,
        items: Vec<T>,
        f: F,
        mut sink: impl FnMut(T, Result<R>),
    ) -> Result<()>
    where
        T: Clone,
        F: Fn(T) -> Fut,
        Fut: Future<Output = Result<R>>,
    {
        let mut stream = futures::stream::iter(items.into_iter().map(|t| {
            let fut = f(t.clone());
            async move { (t, fut.await) }
        }))
        .buffer_unordered(self.opts.max_pending.max(1));
        while let Some((t, r)) = stream.next().await {
            if matches!(r, Err(CoreError::Cancelled)) || self.cx.cancel.is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            sink(t, r);
        }
        Ok(())
    }

    /// Run `f` over `items` with bounded pending futures, preserving order.
    /// Cancellation aborts everything (all in-flight futures are dropped).
    pub async fn probe_all<T, R, F, Fut>(&self, items: Vec<T>, f: F) -> Result<Vec<(T, Result<R>)>>
    where
        T: Clone,
        F: Fn(T) -> Fut,
        Fut: Future<Output = Result<R>>,
    {
        let n = items.len();
        let mut results: Vec<Option<(T, Result<R>)>> = (0..n).map(|_| None).collect();
        let mut stream = futures::stream::iter(items.into_iter().enumerate().map(|(i, t)| {
            let fut = f(t.clone());
            async move { (i, t, fut.await) }
        }))
        .buffer_unordered(self.opts.max_pending.max(1));
        while let Some((i, t, r)) = stream.next().await {
            if matches!(r, Err(CoreError::Cancelled)) || self.cx.cancel.is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            results[i] = Some((t, r));
        }
        Ok(results.into_iter().flatten().collect())
    }
}

/// Decode work in flight on the blocking pool: one per core.
fn decode_slots() -> &'static Arc<tokio::sync::Semaphore> {
    static SLOTS: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> = std::sync::OnceLock::new();
    SLOTS.get_or_init(|| {
        let n = std::thread::available_parallelism().map_or(4, |n| n.get());
        Arc::new(tokio::sync::Semaphore::new(n))
    })
}

static INLINE_DECODE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Decode on the async worker that read the bytes, as before 5.0 (tests
/// compare the two; results are the same).
#[doc(hidden)]
pub fn set_inline_decode(inline: bool) {
    INLINE_DECODE.store(inline, std::sync::atomic::Ordering::SeqCst);
}

#[doc(hidden)]
pub fn inline_decode() -> bool {
    INLINE_DECODE.load(std::sync::atomic::Ordering::SeqCst)
}

/// Run CPU-bound decoding (a Parquet footer, an Avro manifest) on Tokio's
/// blocking pool, at most one task per core at a time, so the async
/// workers keep driving I/O: [`ScanCtx::probe_each`]'s pending futures
/// still bound how many reads are in flight, and only the decode waits for
/// a slot. Outside a runtime it runs in place.
pub async fn decode<R, F>(f: F) -> Result<R>
where
    R: Send + 'static,
    F: FnOnce() -> Result<R> + Send + 'static,
{
    if inline_decode() {
        return f();
    }
    let Ok(rt) = tokio::runtime::Handle::try_current() else {
        return f();
    };
    let Ok(permit) = decode_slots().clone().acquire_owned().await else {
        return f();
    };
    match rt
        .spawn_blocking(move || {
            let _slot = permit;
            f()
        })
        .await
    {
        Ok(r) => r,
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        // The runtime is shutting down.
        Err(_) => Err(CoreError::Cancelled),
    }
}

/// Rescale decimal sort keys of a field to the largest scale any file uses,
/// so keys compare by value across files. A bound that overflows `i128` at the
/// larger scale is dropped (unknown bytes) rather than kept out of order.
pub fn align_decimal_scales(chunks: &mut [ChunkRow], scales: &BTreeMap<(u64, i32), i32>) {
    let mut max: BTreeMap<i32, (i32, i32)> = BTreeMap::new();
    for ((_, field), s) in scales {
        let e = max.entry(*field).or_insert((*s, *s));
        e.0 = e.0.min(*s);
        e.1 = e.1.max(*s);
    }
    for c in chunks {
        let Some(&(lo, hi)) = max.get(&c.field_id) else {
            continue;
        };
        let Some(&s) = scales.get(&(c.file_id, c.field_id)) else {
            continue;
        };
        if lo == hi || s == hi {
            continue;
        }
        let min = c
            .min_sort_key
            .as_deref()
            .and_then(|k| keycodec::rescale_decimal_key(k, s, hi));
        let max = c
            .max_sort_key
            .as_deref()
            .and_then(|k| keycodec::rescale_decimal_key(k, s, hi));
        (c.min_sort_key, c.max_sort_key) = match (min, max) {
            (Some(a), Some(b)) => (Some(a.into()), Some(b.into())),
            _ => (None, None),
        };
    }
}

/// Chunks in file order, each file's in the order they came: what a
/// stable sort by file gives, without its buffer of half the chunks (1.7 GB
/// for 20 million): a stable sort of their indices, applied in place.
fn sort_by_file(chunks: &mut [ChunkRow]) {
    if chunks.is_sorted_by_key(|c| c.file_id) {
        return;
    }
    let Ok(n) = u32::try_from(chunks.len()) else {
        chunks.sort_by_key(|c| c.file_id);
        return;
    };
    // `order[k]`: the index of the chunk that goes to place `k`.
    let mut order: Vec<u32> = (0..n).collect();
    order.sort_by_key(|&i| chunks[i as usize].file_id);
    let mut placed = vec![false; chunks.len()];
    for start in 0..chunks.len() {
        if placed[start] {
            continue;
        }
        // Follow the cycle through `start`: each swap brings a chunk to
        // its place and carries the one from `start` along.
        let mut k = start;
        loop {
            placed[k] = true;
            let src = order[k] as usize;
            if src == start {
                break;
            }
            chunks.swap(k, src);
            k = src;
        }
    }
}

/// Accumulates model rows during a scan.
#[derive(Debug)]
pub struct Builder {
    pub format: Format,
    pub format_version: String,
    pub metadata_resolution: Option<String>,
    pub current_snapshot_id: Option<i64>,
    pub reader_feature_flags: Option<u64>,
    pub writer_feature_flags: Option<u64>,
    pub orphan_analysis: OrphanAnalysis,
    pub warnings: BTreeSet<Warning>,
    pub fields: FieldRegistry,
    pub snapshots: Vec<SnapshotRow>,
    pub fragments: Vec<FragmentRow>,
    pub files: Vec<FileRow>,
    pub chunks: Vec<ChunkRow>,
    pub indices: Vec<TableIndexRow>,
    /// Page statistics of query-key column chunks.
    pub pages: Vec<crate::model::ChunkPages>,
    /// Page indexes of key columns left to read after the footers.
    pub pending_pages: Vec<(u64, crate::formats::parquet::PendingPages)>,
    /// Query keys the table declares about itself.
    pub table_keys: Vec<crate::keys::TableKey>,
    /// Table settings maintenance scripts respect.
    pub maintenance: crate::model::Maintenance,
    /// Data files whose footer declares each field as its first sorting
    /// column.
    pub sort_votes: BTreeMap<i32, u64>,
    pub partial: bool,
    /// Set when historical-only classification cannot be trusted (R8 fused).
    pub retention_fused: bool,
    /// Lance: fields whose values are stored outside the column (blobs).
    pub blob_fields: BTreeSet<i32>,
    pub dry_run: Option<DryRunEstimate>,
    /// Decimal scale per (file, field), for aligning keys across files.
    pub decimal_scales: BTreeMap<(u64, i32), i32>,
    /// Grace period for unreferenced files when the format asks for a
    /// longer one than the scan's (a Delta table's file retention).
    pub orphan_grace_hours: Option<u64>,
    failures: BTreeMap<String, u64>,
    /// The probe budget ran out (`partial` also covers unreadable files).
    out_of_budget: bool,
    /// The format's classification of listed objects ([`Builder::add_listed`]).
    listed: Option<(Classifier, usize)>,
    /// First reason to disable orphan analysis after `--no-orphans` did.
    suppressed: Option<(String, bool)>,
    /// Position of each fragment in `fragments` (kept up to date lazily).
    frag_index: HashMap<u64, usize>,
}

impl Builder {
    fn new(ctx: &ScanCtx<'_>, format: Format) -> Self {
        let _ = ctx;
        Self {
            format,
            format_version: String::new(),
            metadata_resolution: None,
            current_snapshot_id: None,
            reader_feature_flags: None,
            writer_feature_flags: None,
            orphan_analysis: OrphanAnalysis::Enabled,
            warnings: BTreeSet::new(),
            fields: FieldRegistry::default(),
            snapshots: Vec::new(),
            fragments: Vec::new(),
            files: Vec::new(),
            chunks: Vec::new(),
            indices: Vec::new(),
            pages: Vec::new(),
            pending_pages: Vec::new(),
            table_keys: Vec::new(),
            maintenance: Default::default(),
            sort_votes: BTreeMap::new(),
            partial: false,
            retention_fused: false,
            blob_fields: BTreeSet::new(),
            dry_run: None,
            decimal_scales: BTreeMap::new(),
            orphan_grace_hours: None,
            failures: BTreeMap::new(),
            out_of_budget: false,
            listed: None,
            suppressed: None,
            frag_index: HashMap::new(),
        }
    }

    /// The fragment `id`, found without a scan of every fragment.
    pub fn fragment_mut(&mut self, id: u64) -> Option<&mut FragmentRow> {
        if self.frag_index.len() != self.fragments.len() {
            self.frag_index = self
                .fragments
                .iter()
                .enumerate()
                .map(|(i, f)| (f.fragment_id, i))
                .collect();
        }
        let i = *self.frag_index.get(&id)?;
        self.fragments.get_mut(i)
    }

    /// Add a row for each listed object `classify` does not skip, and keep
    /// the classification for [`reconcile`].
    pub fn add_listed(&mut self, ctx: &ScanCtx<'_>, classify: Classifier) {
        let start = self.files.len();
        let orphans = self.orphans_enabled();
        let grace_ms = self.grace_ms(ctx);
        for e in ctx.listing {
            let Some(rel) = ctx.rel(&e.key) else { continue };
            if let Some(row) = listed_row(&classify, e, rel, orphans, ctx.now_ms, grace_ms) {
                self.add_file(row);
            }
        }
        self.listed = Some((classify, start));
    }

    /// The grace period applied to unreferenced files.
    fn grace_hours(&self, ctx: &ScanCtx<'_>) -> u64 {
        self.orphan_grace_hours
            .unwrap_or(ctx.opts.orphan_grace_hours)
    }

    fn grace_ms(&self, ctx: &ScanCtx<'_>) -> i64 {
        (self.grace_hours(ctx) as i64).saturating_mul(3_600_000)
    }

    /// Remember a reason that came after `--no-orphans` disabled analysis.
    fn suppress(&mut self, reason: String, warns: bool) {
        if self.orphan_analysis == OrphanAnalysis::Disabled(SKIPPED_ORPHANS.into())
            && self.suppressed.is_none()
        {
            self.suppressed = Some((reason, warns));
        }
    }

    pub fn warn(&mut self, code: &str, msg: impl Into<String>) {
        self.warnings.insert(Warning::new(code, msg));
    }

    /// Disable orphan analysis (first reason wins) and warn.
    pub fn disable_orphans(&mut self, reason: impl Into<String>) {
        let reason = reason.into();
        if self.orphan_analysis == OrphanAnalysis::Enabled {
            self.warn(warn::ORPHAN_ANALYSIS_DISABLED, reason.clone());
            self.orphan_analysis = OrphanAnalysis::Disabled(reason);
        } else {
            self.suppress(reason, true);
        }
    }

    pub fn orphans_enabled(&self) -> bool {
        self.orphan_analysis == OrphanAnalysis::Enabled
    }

    /// Mark orphan analysis as not applicable without a warning.
    pub fn disable_orphans_silently(&mut self, reason: impl Into<String>) {
        if self.orphan_analysis == OrphanAnalysis::Enabled {
            self.orphan_analysis = OrphanAnalysis::Disabled(reason.into());
        } else {
            self.suppress(reason.into(), false);
        }
    }

    /// Keys the files declare (a sorting column most of them share) and
    /// Lance ordered scalar indices (btree, zonemap), after what the table
    /// metadata declared.
    fn finish_table_keys(&mut self) {
        use crate::keys::{KeySource, TableKey};
        let probed = self
            .files
            .iter()
            .filter(|f| f.kind == FileKind::Data && f.probe == ProbeStatus::Ok)
            .count() as u64;
        let add = |keys: &mut Vec<TableKey>, id: i32, source| {
            if !keys.iter().any(|k| k.field_id == id) {
                keys.push(TableKey {
                    field_id: id,
                    source,
                });
            }
        };
        let has_table_sort = self
            .table_keys
            .iter()
            .any(|k| matches!(k.source, KeySource::SortOrder | KeySource::Clustering));
        if !has_table_sort {
            for (id, n) in &self.sort_votes {
                if probed > 0 && (2 * n > probed || (probed == 1 && *n == 1)) {
                    add(&mut self.table_keys, *id, KeySource::SortOrder);
                }
            }
        }
        for idx in &self.indices {
            let k = idx.kind.to_ascii_lowercase();
            let ordered_scalar = ["btree", "zonemap"].iter().any(|s| k.contains(s));
            if ordered_scalar {
                for id in &idx.fields {
                    add(&mut self.table_keys, *id, KeySource::Index);
                }
            }
        }
    }

    /// Append a file row, assigning its id.
    pub fn add_file(&mut self, mut row: FileRow) -> u64 {
        let id = self.files.len() as u64;
        row.file_id = id;
        self.files.push(row);
        id
    }

    /// Record that commits after the version read are lost, by what `why`
    /// says: their rows are missing here and their files would look like
    /// orphans.
    pub fn newest_version_lost(&mut self, why: &str) {
        self.partial = true;
        self.warn(
            warn::NEWEST_VERSION_LOST,
            format!(
                "the version read is not the table's last one: {why}. Rows committed after it are not counted; `corecut check` says what is missing and `corecut rescue` brings it back"
            ),
        );
        self.disable_orphans("files of a later, lost commit would look like orphans");
    }

    /// Record a live file that could not be read: the result is partial.
    pub fn record_failure(&mut self, file_id: u64, err: &CoreError) {
        self.partial = true;
        self.out_of_budget |= matches!(err, CoreError::BudgetExceeded(_));
        if let Some(f) = self.files.get_mut(file_id as usize) {
            f.probe = ProbeStatus::Failed(err.code().to_string());
        }
        *self.failures.entry(err.code().to_string()).or_default() += 1;
    }

    /// Made-up field ids are handed out as footers arrive; renumber them
    /// by the first file (and column position in it) that has each, so a
    /// directory of files of several schemas gets the same ids however its
    /// reads and decodes finish. Expects chunks sorted by file.
    fn renumber_synthetic_fields(&mut self) {
        let mut first: HashMap<i32, (u64, usize)> = HashMap::new();
        let (mut file, mut pos) = (None, 0usize);
        for c in &self.chunks {
            if file == Some(c.file_id) {
                pos += 1;
            } else {
                (file, pos) = (Some(c.file_id), 0);
            }
            if !FieldRegistry::is_explicit(c.field_id) {
                first.entry(c.field_id).or_insert((c.file_id, pos));
            }
        }
        let map = self.fields.renumber_synthetic(|id| first.get(&id).copied());
        if map.is_empty() {
            return;
        }
        let re = |id: i32| map.get(&id).copied().unwrap_or(id);
        for c in &mut self.chunks {
            c.field_id = re(c.field_id);
        }
        for p in &mut self.pages {
            p.field_id = re(p.field_id);
        }
        self.decimal_scales = std::mem::take(&mut self.decimal_scales)
            .into_iter()
            .map(|((f, id), s)| ((f, re(id)), s))
            .collect();
        self.sort_votes = std::mem::take(&mut self.sort_votes)
            .into_iter()
            .map(|(id, n)| (re(id), n))
            .collect();
        for k in &mut self.table_keys {
            k.field_id = re(k.field_id);
        }
        for i in &mut self.indices {
            for f in &mut i.fields {
                *f = re(*f);
            }
        }
    }

    fn finish(mut self, ctx: &ScanCtx<'_>) -> ScanOutput {
        // Footers arrive in any order: the model does not.
        sort_by_file(&mut self.chunks);
        self.renumber_synthetic_fields();
        self.pages
            .sort_by_key(|p| (p.file_id, p.unit_ordinal, p.field_id));
        align_decimal_scales(&mut self.chunks, &self.decimal_scales);
        for (code, n) in std::mem::take(&mut self.failures) {
            self.warn(
                warn::FILE_PROBE_FAILED,
                format!("{n} file(s) not probed: {code}"),
            );
        }
        if self.partial {
            self.warn(
                warn::PARTIAL_RESULT,
                if self.out_of_budget {
                    "probe budget exhausted; results are partial"
                } else {
                    "some of the table could not be read; results are partial"
                },
            );
        }
        if ctx
            .cx
            .telemetry
            .range_ignored
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            self.warn(
                warn::RANGE_IGNORED,
                "the server ignored HTTP Range for at least one request",
            );
        }
        let resume = match self.listed.take() {
            Some((classify, listing_start))
                if self.orphan_analysis == OrphanAnalysis::Disabled(SKIPPED_ORPHANS.into()) =>
            {
                Some(Resume {
                    classify,
                    listing_start,
                    root_key: ctx.root_key.clone(),
                    now_ms: ctx.now_ms,
                    grace_ms: self.grace_ms(ctx),
                    suppressed: self.suppressed.take(),
                })
            }
            _ => None,
        };
        self.finish_table_keys();
        let orphan_grace_hours = self.grace_hours(ctx);
        let location = ctx.loc.display_safe();
        let mut h = Sha256::new();
        h.update(location.as_bytes());
        h.update([self.format as u8]);
        let dataset_id = hex::encode(&h.finalize()[..8]);
        let meta = DatasetMeta {
            dataset_id,
            format: self.format,
            format_version: self.format_version,
            location,
            metadata_resolution: self.metadata_resolution,
            scanned_at_ms: ctx.now_ms,
            current_snapshot_id: self.current_snapshot_id,
            reader_feature_flags: self.reader_feature_flags,
            writer_feature_flags: self.writer_feature_flags,
            orphan_analysis: self.orphan_analysis,
            orphan_grace_hours,
            warnings: self.warnings.into_iter().collect(),
            telemetry: ctx.cx.telemetry.snapshot(),
            partial: self.partial,
            redaction: "safe".into(),
            table_keys: self.table_keys,
            maintenance: self.maintenance,
        };
        ScanOutput {
            dataset: Dataset {
                meta,
                snapshots: self.snapshots,
                fields: self.fields.into_rows(),
                fragments: self.fragments,
                files: self.files,
                chunks: self.chunks,
                indices: self.indices,
                pages: self.pages,
            },
            telemetry: ctx.cx.telemetry.snapshot(),
            partial: self.partial,
            dry_run: self.dry_run,
            resume,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_sort_by_file_stably_in_place() {
        let row = |file_id: u64, unit_ordinal: u32| ChunkRow {
            file_id,
            unit_ordinal,
            field_id: 0,
            row_count: 0,
            compressed_bytes: 0,
            uncompressed_bytes: crate::model::OptU64::NONE,
            unencoded_bytes: crate::model::OptU64::NONE,
            codec: None,
            encodings: crate::model::EncList::default(),
            data_page_plain_ratio: None,
            dict_present: false,
            null_count: crate::model::OptU64::NONE,
            distinct_count: crate::model::OptU64::NONE,
            min_sort_key: None,
            max_sort_key: None,
            min_display: None,
            max_display: None,
            has_bloom: false,
            has_page_index: false,
            min_rank: crate::model::OptU64::NONE,
            max_rank: crate::model::OptU64::NONE,
        };
        let mut rng = fastrand::Rng::with_seed(7);
        for n in [0usize, 1, 2, 5, 64, 1000] {
            let mut v: Vec<ChunkRow> = (0..n).map(|i| row(rng.u64(0..8), i as u32)).collect();
            let mut want = v.clone();
            want.sort_by_key(|c| c.file_id);
            sort_by_file(&mut v);
            assert_eq!(v, want, "{n} chunks");
        }
    }

    #[test]
    fn an_unreferenced_file_of_unknown_age_is_never_an_orphan() {
        let classify = Classifier(Arc::new(|_, _| Listed::Unreferenced(FileKind::Other)));
        let entry = |mtime_ms| ListEntry {
            key: "t/data/x".into(),
            size: 1,
            mtime_ms,
            etag: None,
        };
        let hour = 3_600_000;
        let row = |e| listed_row(&classify, &e, "data/x", true, 1000 * hour, 72 * hour).unwrap();
        assert_eq!(
            row(entry(None)).reachability,
            Reachability::UnreferencedRecent
        );
        assert_eq!(
            row(entry(Some(0))).reachability,
            Reachability::UnreferencedOrphan
        );
    }
}
