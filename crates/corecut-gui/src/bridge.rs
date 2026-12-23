//! `AppBridge`: the state behind the workbench, in plain Rust (no UI types),
//! so its concurrency rules are unit-tested on their own.
//!
//! Every asynchronous request (open, scan, sample, diff, SQL) goes through
//! [`AppBridge::submit`]: it takes a new, strictly increasing generation for
//! its kind, cancels the running request of that kind, runs the work on the
//! bridge's own Tokio runtime (corecut-core's I/O needs Tokio), and applies
//! the result only if no newer request of the kind was made meanwhile. A
//! stale result is dropped and its caller is told so; the views always
//! re-read [`AppBridge::state_json`], which therefore never goes backwards.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Instant;

use corecut_core::archive::{self, Archive, DEFAULT_MEM_BUDGET, Snapshot};
use corecut_core::error::{CoreError, ErrorInfo, Result};
use corecut_core::forensics::{self, Forensics, FragmentMatrix};
/// The partition × time heat map lives in core (CLI and MCP show it too).
pub use corecut_core::forensics::{
    HEAT_BUCKETS, HEAT_PARTITIONS, HeatCell, HeatPartition, PartitionHeat, partition_heat,
};
use corecut_core::probe::{Budget, ProbeCx, ProbeTelemetry, StoreOptions, reader_for};
use corecut_core::prove::{self, LanceMeasured, Proof};
use corecut_core::redact::Redactor;
use corecut_core::report::{self, ColumnPhysics};
use corecut_core::rules::RuleConfig;
use corecut_core::scan::{DryRunEstimate, ScanOptions, reconcile, scan_with};
use corecut_core::scope::{self, Scope, ScopeChoices, ScopeSummary};
use corecut_core::sim::sample::{SampleOptions, SampleReport};
use corecut_core::sim::scripts::{Dialect, ScriptOptions};
use corecut_core::sim::{self, AutoPlan, Projection, SimPlan};
use corecut_core::sql::{QueryResult, SandboxOptions, SandboxSession};
use corecut_core::workload::{self, Query, QueryView};
use corecut_core::{Location, keycodec::KeyKind, keys::KeySource};
use futures::channel::oneshot;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

/// Kinds of asynchronous requests; each kind has its own generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobKind {
    /// Opening or scanning the current dataset.
    Load,
    Sample,
    Diff,
    Sql,
    Export,
    /// Slicing the dataset to a scope and deriving its reports.
    Scope,
}

/// How a request ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Outcome {
    /// Applied to the state.
    Applied,
    /// A newer request of the same kind was made; the result was dropped.
    Superseded,
    Cancelled,
    Failed {
        error: ErrorInfo,
    },
}

/// A request in progress.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Busy {
    pub kind: JobKind,
    /// A later phase of the request (`reconcile`: a scan's orphan listing
    /// after its first results are shown).
    pub phase: Option<String>,
    pub generation: u64,
    pub label: String,
    pub elapsed_ms: u64,
    pub requests: u64,
    pub wire_bytes: u64,
}

/// One side of the diff view.
#[derive(Debug, Clone)]
struct Slot {
    path: PathBuf,
    archive: Arc<Archive>,
}

/// The views the workbench shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum View {
    /// The summary: health, the top problems, where they are.
    Overview,
    /// Every finding, one at a time: what, why, where, how to fix.
    Findings,
    /// Every column: bytes, encoding, zone-map overlap.
    Columns,
    /// Every partition: files, bytes, what needs a rewrite.
    Partitions,
    /// Zone maps of one column (or the fragment matrix).
    Skyline,
    /// The layout simulator: a fix plan and its projection.
    Simulator,
    /// Two snapshots compared.
    Diff,
    /// The snapshots kept of this dataset, over time.
    History,
    /// Writers and history.
    Forensics,
}

/// The scan entry's options (the advanced panel), as the TSX sends them.
/// Blank strings mean "not set"; every field is optional in JSON.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ScanRequest {
    /// Stop after this many requests (a partial snapshot).
    pub max_requests: Option<u64>,
    /// Stop after transferring this many MiB (a partial snapshot).
    pub max_transfer_mb: Option<u64>,
    /// List only and estimate the scan's cost; the current dataset stays.
    pub dry_run: bool,
    /// An explicit Iceberg metadata file.
    pub metadata: Option<String>,
    /// `FROM=TO` prefix rewrites for paths found in table metadata.
    pub rewrite_prefixes: Vec<String>,
    /// Grace period for unreferenced files, in hours (default 72).
    pub orphan_grace_hours: Option<u64>,
    /// Skip orphan analysis (lists Iceberg and Lance metadata only).
    pub skip_orphans: bool,
    /// A custom S3 endpoint (MinIO, R2, …).
    pub endpoint: Option<String>,
    pub path_style: bool,
    /// Unsigned requests (public buckets).
    pub anonymous: bool,
    pub region: Option<String>,
    /// The AWS profile to sign with.
    pub profile: Option<String>,
    /// A folder that keeps a snapshot of every scan (the History page).
    pub history_dir: Option<String>,
    /// The columns queries filter on (the Columns page's query keys); empty:
    /// the table's own sort order, else its layout.
    pub keys: Vec<String>,
    /// Read a directory with a `_delta_log/` as plain Parquet files
    /// (`--as-parquet`).
    pub as_parquet: bool,
    /// Read every data file's footer, however large the table
    /// (`--full-footers`).
    pub full_footers: bool,
}

fn non_blank(v: &Option<String>) -> Option<String> {
    v.as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

impl ScanRequest {
    /// The store options this request asks for.
    pub fn store(&self) -> Result<StoreOptions> {
        let profile = non_blank(&self.profile);
        if self.anonymous && profile.is_some() {
            return Err(CoreError::InvalidArgument(
                "unsigned requests and an AWS profile exclude each other".into(),
            ));
        }
        Ok(StoreOptions {
            endpoint: non_blank(&self.endpoint),
            path_style: self.path_style,
            region: non_blank(&self.region),
            anonymous: self.anonymous,
            profile,
            vended: None,
        })
    }

    /// The scan options this request asks for.
    pub fn options(&self) -> Result<ScanOptions> {
        let rewrite_prefixes = self
            .rewrite_prefixes
            .iter()
            .map(|r| r.trim())
            .filter(|r| !r.is_empty())
            .map(|r| {
                r.split_once('=')
                    .filter(|(a, _)| !a.trim().is_empty())
                    .map(|(a, b)| (a.trim().to_string(), b.trim().to_string()))
                    .ok_or_else(|| {
                        CoreError::InvalidArgument(format!(
                            "a prefix rewrite is FROM=TO, got `{r}`"
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        let defaults = ScanOptions::default();
        Ok(ScanOptions {
            max_requests: self.max_requests.filter(|n| *n > 0),
            max_transfer_bytes: self.max_transfer_mb.filter(|n| *n > 0).map(|m| m << 20),
            dry_run: self.dry_run,
            orphan_grace_hours: self
                .orphan_grace_hours
                .unwrap_or(defaults.orphan_grace_hours),
            metadata: non_blank(&self.metadata),
            store: self.store()?,
            rewrite_prefixes,
            skip_orphans: self.skip_orphans,
            keys: self.keys.clone(),
            as_parquet: self.as_parquet,
            full_footers: self.full_footers,
            ..defaults
        })
    }
}

/// A dry run's estimate, kept until the next dataset loads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DryRunView {
    pub source: String,
    pub estimate: DryRunEstimate,
}

/// What a scan produced.
enum Scanned {
    Dataset {
        archive: Arc<Archive>,
        partial: bool,
    },
    /// The second phase of a two-phase scan: the full listing, applied over
    /// the first phase's dataset without resetting the views.
    Reconciled {
        archive: Arc<Archive>,
        partial: bool,
    },
    /// The second phase stopped short; the first phase's dataset stays.
    KeptFirst,
    DryRun(DryRunEstimate),
}

/// Everything the views show, as one serialisable projection.
#[derive(Debug, Clone, Serialize)]
pub struct StateView {
    pub revision: u64,
    pub view: View,
    pub dataset: Option<report::Overview>,
    pub source: Option<String>,
    pub column: Option<String>,
    pub sortable_columns: Vec<String>,
    pub plan: SimPlan,
    /// The plan's query as the CLI spells it (`point:user_id,range:ts:5`).
    pub query_text: String,
    pub projection: Option<Projection>,
    pub sample: Option<SampleReport>,
    pub diff: Option<report::DiffReport>,
    /// The queries of the table, one per line, as typed. They live here and
    /// in the app's own storage, never in an archive.
    pub queries: String,
    /// Someone chose the plan in view (it is not the untouched default).
    pub planned: bool,
    /// The file of measured reads the proof uses.
    pub measured: Option<String>,
    pub diff_paths: (Option<String>, Option<String>),
    pub busy: Vec<Busy>,
    pub last_error: Option<ErrorInfo>,
    pub drawer: Option<Drawer>,
    /// The current dataset is partial: a scan budget stopped probing early.
    pub partial: bool,
    pub dry_run: Option<DryRunView>,
    /// The options of the last scan (the advanced panel starts from them).
    pub scan_options: ScanRequest,
    /// The current dataset came from a scan (not a `.corecut`) and can be scanned again.
    pub can_rescan: bool,
    /// The part of the dataset the views show.
    pub scope: Scope,
    pub scope_summary: Option<ScopeSummary>,
    /// The scopes the whole dataset offers.
    pub scope_choices: Option<ScopeChoices>,
    /// The dataset's orphan analysis is still being completed in the
    /// background (the second phase of a scan).
    pub reconciling: bool,
    /// When the open snapshot was taken: a new scan changes it even when
    /// its overview reads the same.
    pub snapshot_at_ms: Option<i64>,
    /// How many times a table was opened: the same file opened again is
    /// judged again by the queries kept for it.
    pub opened: u64,
    /// Vector columns by path, as `float[64]`.
    pub vector_types: BTreeMap<String, String>,
}

/// The evidence drawer's content.
#[derive(Debug, Clone, Serialize)]
pub struct Drawer {
    pub id: Option<String>,
    pub title: String,
    pub sql: String,
    pub result: Option<QueryResult>,
    pub error: Option<ErrorInfo>,
}

#[derive(Debug)]
struct Running {
    generation: u64,
    phase: Option<String>,
    cancel: CancellationToken,
    label: String,
    started: Instant,
    telemetry: Option<Arc<corecut_core::probe::Telemetry>>,
}

#[derive(Debug)]
struct State {
    opened: u64,
    revision: u64,
    view: View,
    current: Option<Arc<Archive>>,
    source: Option<String>,
    column: Option<String>,
    plan: SimPlan,
    projection: Option<Projection>,
    sample: Option<SampleReport>,
    before: Option<Slot>,
    after: Option<Slot>,
    diff: Option<report::DiffReport>,
    /// The plan `before` was looked at with when the comparison was made:
    /// what the proof holds the result to.
    proof_plan: Option<SimPlan>,
    measured: Option<(String, Arc<LanceMeasured>)>,
    queries: String,
    /// The query keys without the queries' columns: what was declared.
    declared: Vec<String>,
    planned: bool,
    /// The user picked `column` (it stays when the queries change).
    column_picked: bool,
    running: BTreeMap<JobKind, Running>,
    last_error: Option<ErrorInfo>,
    drawer: Option<Drawer>,
    partial: bool,
    dry_run: Option<DryRunView>,
    scan_options: ScanRequest,
    /// The connection of the last scan; sampling reads with it too.
    store: StoreOptions,
    /// The location the current dataset was scanned from, unscrubbed
    /// (`None` for a `.corecut`): what Re-scan reads.
    scan_uri: Option<String>,
    scope: Scope,
    /// The scope's snapshot (`None` for the whole dataset).
    scoped: Option<Arc<Snapshot>>,
    /// Reports of the scope's snapshot, computed when it changes.
    derived: Option<Arc<Derived>>,
    /// Scopes of the whole dataset.
    choices: Option<ScopeChoices>,
}

/// Reports derived from the snapshot in view.
#[derive(Debug)]
struct Derived {
    overview: report::Overview,
    summary: Option<ScopeSummary>,
    forensics: Forensics,
    matrix: FragmentMatrix,
    heat: Option<PartitionHeat>,
    /// The recommended plan, computed on first request for the query it
    /// was asked for (the plan's query and file size).
    auto: Mutex<Option<(AutoBase, Arc<AutoPlan>)>>,
}

/// What a recommendation depends on besides the snapshot.
type AutoBase = (sim::QueryShape, u64);

/// Reports derived per (archive, scope), most recent first: going back to
/// a scope seen before (a partition, then another, then the first again)
/// derives nothing. An entry holds its archive weakly; the allocation a
/// `Weak` keeps cannot be reused by another archive, so the pointer is its
/// identity (a new scan, new keys or a reconciled listing is a new archive).
type DerivedCache = Vec<(Weak<Archive>, Scope, Arc<Derived>)>;
static DERIVED: Mutex<DerivedCache> = Mutex::new(Vec::new());
/// Scopes kept derived.
const DERIVED_KEPT: usize = 8;
/// How many times reports were derived (not taken from [`DERIVED`]).
static DERIVE_RUNS: AtomicU64 = AtomicU64::new(0);

/// How many times the reports of a scope were derived, process-wide.
pub fn derive_runs() -> u64 {
    DERIVE_RUNS.load(Ordering::Relaxed)
}

/// [`derive`], or the reports derived before for this archive and scope.
fn derived_for(current: &Arc<Archive>, sc: &Scope, snap: &Snapshot) -> Arc<Derived> {
    let same = |w: &Weak<Archive>| std::ptr::eq(w.as_ptr(), Arc::as_ptr(current));
    {
        let mut c = DERIVED.lock().unwrap_or_else(|e| e.into_inner());
        c.retain(|(w, _, _)| w.strong_count() > 0);
        if let Some(i) = c.iter().position(|(w, s, _)| s == sc && same(w)) {
            let hit = c.remove(i);
            let d = Arc::clone(&hit.2);
            c.insert(0, hit);
            return d;
        }
    }
    DERIVE_RUNS.fetch_add(1, Ordering::Relaxed);
    let d = Arc::new(derive(current, sc, snap));
    let mut c = DERIVED.lock().unwrap_or_else(|e| e.into_inner());
    if !c.iter().any(|(w, s, _)| s == sc && same(w)) {
        c.insert(0, (Arc::downgrade(current), sc.clone(), Arc::clone(&d)));
        c.truncate(DERIVED_KEPT);
    }
    d
}

/// A rescan's result: the current dataset, compared with how it was.
fn show_rescan(
    s: &mut StateHandle<'_>,
    before: &Arc<Archive>,
    after: Arc<Archive>,
    partial: bool,
    uri: &str,
    req: &ScanRequest,
    source: &str,
) {
    let plan = s.0.planned.then(|| s.0.plan.clone());
    s.show_scan(Arc::clone(&after), partial, uri, req);
    let st = &mut *s.0;
    st.diff = Some(report::diff(before, &after));
    st.proof_plan = plan;
    st.measured = None;
    st.before = Some(Slot {
        path: PathBuf::from(format!("{source} (before)")),
        archive: Arc::clone(before),
    });
    st.after = Some(Slot {
        path: PathBuf::from(format!("{source} (rescanned)")),
        archive: after,
    });
    st.view = View::Diff;
}

/// The reports of `snap`, the slice of `current` that `sc` names.
fn derive(current: &Archive, sc: &Scope, snap: &Snapshot) -> Derived {
    let summary = scope::summary(&current.snapshot, sc).ok();
    // A writer's slice keeps the comparison of every writer: the forensics
    // of the whole dataset, the writer's row marked.
    let fx = match sc {
        Scope::Writer(_) => forensics::forensics(&current.snapshot),
        _ => forensics::forensics(snap),
    };
    Derived {
        overview: report::overview(snap, None),
        summary,
        forensics: fx,
        matrix: forensics::fragment_matrix(snap),
        heat: partition_heat(snap),
        auto: Mutex::new(None),
    }
}

/// A scope sliced and derived away from the state lock.
struct ScopeComputed {
    archive: Arc<Archive>,
    scope: Scope,
    scoped: Option<Arc<Snapshot>>,
    columns: Vec<String>,
    /// The column the views follow when the slice lacks the one in view.
    column: Option<String>,
    plan: SimPlan,
    projection: Option<Projection>,
    derived: Arc<Derived>,
}

/// The snapshot in view: the whole archive or a scope's slice.
#[derive(Debug, Clone)]
pub enum SnapRef {
    Whole(Arc<Archive>),
    Slice(Arc<Snapshot>),
}

impl std::ops::Deref for SnapRef {
    type Target = Snapshot;
    fn deref(&self) -> &Snapshot {
        match self {
            Self::Whole(a) => &a.snapshot,
            Self::Slice(s) => s,
        }
    }
}

/// What is wrong with a query, without the syntax reminder every message
/// ends with (the box shows it once).
fn query_error(e: &CoreError) -> String {
    let m = e.to_string();
    let m = m
        .rsplit_once(" (conditions joined with AND")
        .map_or(m.as_str(), |(a, _)| a);
    m.split_once("query: ").map_or(m, |(_, b)| b).to_string()
}

impl State {
    /// A comparison from `before` was made: the plan in view is what it is
    /// held to when it was made for that snapshot.
    fn compared(&mut self, before: &Arc<Archive>) {
        let ours = self
            .current
            .as_ref()
            .is_some_and(|c| Arc::ptr_eq(c, before));
        self.proof_plan = (ours && self.planned).then(|| self.plan.clone());
        self.measured = None;
    }

    fn snapshot(&self) -> Option<SnapRef> {
        match (&self.scoped, &self.current) {
            (Some(s), Some(_)) => Some(SnapRef::Slice(Arc::clone(s))),
            (None, Some(a)) => Some(SnapRef::Whole(Arc::clone(a))),
            _ => None,
        }
    }

    fn rederive(&mut self) {
        self.derived = match (&self.current, self.snapshot()) {
            (Some(a), Some(snap)) => Some(derived_for(a, &self.scope, &snap)),
            _ => None,
        };
    }

    /// Install a scope computed off the lock ([`AppBridge::set_scope_async`]).
    fn install_scope(&mut self, c: ScopeComputed) {
        self.scope = c.scope;
        self.scoped = c.scoped;
        if !self.column.as_ref().is_some_and(|x| c.columns.contains(x)) {
            self.column = c.column;
        }
        self.projection = if self.plan == c.plan {
            c.projection
        } else {
            self.snapshot()
                .and_then(|snap| sim::project(&snap, &self.plan, None).ok())
        };
        self.sample = None;
        self.derived = Some(c.derived);
    }

    /// Show `scope`: slice, keep the column if the slice has it, project
    /// the plan again.
    fn apply_scope(&mut self, sc: Scope) -> Result<()> {
        let a = self
            .current
            .clone()
            .ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
        self.scoped = match &sc {
            Scope::All => None,
            other => Some(Arc::new(scope::slice(&a.snapshot, other)?)),
        };
        self.scope = sc;
        let snap = self.snapshot().expect("a dataset is open");
        if !self
            .column
            .as_ref()
            .is_some_and(|c| snap.assessment.columns.iter().any(|x| &x.path == c))
        {
            self.column = default_column(&snap, &self.queries);
        }
        self.projection = sim::project(&snap, &self.plan, None).ok();
        self.sample = None;
        self.rederive();
        Ok(())
    }
}

impl Default for State {
    fn default() -> Self {
        Self {
            revision: 0,
            opened: 0,
            view: View::Overview,
            current: None,
            source: None,
            column: None,
            plan: SimPlan::default(),
            projection: None,
            sample: None,
            before: None,
            after: None,
            diff: None,
            proof_plan: None,
            measured: None,
            queries: String::new(),
            declared: Vec::new(),
            planned: false,
            column_picked: false,
            running: BTreeMap::new(),
            last_error: None,
            drawer: None,
            partial: false,
            dry_run: None,
            scan_options: ScanRequest::default(),
            store: StoreOptions::default(),
            scan_uri: None,
            scope: Scope::All,
            scoped: None,
            derived: None,
            choices: None,
        }
    }
}

/// The workbench's state and request runner.
pub struct AppBridge {
    rt: tokio::runtime::Runtime,
    state: Arc<Mutex<State>>,
    generation: AtomicU64,
    /// The heavy parts of the last light state, as JSON by name.
    parts: Mutex<BTreeMap<&'static str, String>>,
    /// The light state of the last revision, without `busy`: while a job
    /// runs the revision stays and only `busy` is read again.
    light: Mutex<Option<(u64, serde_json::Map<String, serde_json::Value>)>>,
}

/// The parts of the state the views read but that rarely change: sent
/// apart, so a view only parses one again when it did (`state_light_json`).
pub const STATE_PARTS: [&str; 7] = [
    "dataset",
    "projection",
    "scope_choices",
    "diff",
    "sortable_columns",
    "drawer",
    "scope_summary",
];

impl std::fmt::Debug for AppBridge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppBridge").finish_non_exhaustive()
    }
}

/// What the views read about one column (skyline view).
pub type ColumnView = ColumnPhysics;

/// A scanned dataset, assessed and round-tripped through the archive format
/// (what the views read is what an export writes).
fn archive_of(ds: corecut_core::model::Dataset, keys: &[String]) -> Result<Arc<Archive>> {
    let cfg = RuleConfig {
        keys: keys.to_vec(),
        ..RuleConfig::default()
    };
    let snap = report::snapshot(ds, &cfg, None);
    let bytes = archive::write(&snap, None)?;
    Ok(Arc::new(archive::read(bytes::Bytes::from(bytes))?))
}

/// Keeps a copy of a finished scan in `req.history_dir`, named after the
/// dataset and the scan time. A failure is reported, the scan stays.
fn keep_history(state: &Mutex<State>, req: &ScanRequest, uri: &str, a: &Archive) {
    let Some(dir) = non_blank(&req.history_dir) else {
        return;
    };
    let written =
        archive::write(&a.snapshot, a.manifest.salt_fingerprint.clone()).and_then(|bytes| {
            archive::keep_in_history(
                Path::new(&dir),
                uri,
                &a.snapshot.dataset.meta.dataset_id,
                a.manifest.created_at_ms,
                &bytes,
            )
        });
    if let Err(e) = written {
        let mut s = lock(state);
        s.last_error = Some(e.to_info());
        bump(&mut s);
    }
}

/// One snapshot of a history folder.
#[derive(Debug, Clone, Serialize)]
pub struct HistoryEntry {
    pub path: String,
    #[serde(flatten)]
    pub peek: archive::ArchivePeek,
}

/// The snapshots in `dir` of the dataset `dataset_id` (any dataset when
/// `None`), oldest first. Unreadable files are skipped.
pub fn history(dir: &Path, dataset_id: Option<&str>) -> Result<Vec<HistoryEntry>> {
    let rd = std::fs::read_dir(dir).map_err(|e| CoreError::io(&dir.display().to_string(), e))?;
    let mut out: Vec<HistoryEntry> = rd
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| is_archive(p))
        .filter_map(|p| {
            let peek = archive::peek(&p).ok()?;
            dataset_id
                .is_none_or(|id| peek.dataset_ids.iter().any(|d| d == id))
                .then(|| HistoryEntry {
                    path: p.display().to_string(),
                    peek,
                })
        })
        .collect();
    out.sort_by_key(|e| e.peek.created_at_ms);
    Ok(out)
}

/// Latest snapshot per dataset in `dir`, ranked by reclaimable waste.
pub fn history_all(dir: &Path) -> Result<Vec<archive::RankedDataset>> {
    archive::rank_dir(dir, archive::RankSort::Waste)
}

/// What runs now, with its progress.
fn busy_of(s: &State) -> Vec<Busy> {
    s.running
        .iter()
        .map(|(k, r)| {
            let t: Option<ProbeTelemetry> = r.telemetry.as_ref().map(|t| t.snapshot());
            Busy {
                kind: *k,
                phase: r.phase.clone(),
                generation: r.generation,
                label: r.label.clone(),
                elapsed_ms: r.started.elapsed().as_millis() as u64,
                requests: t.as_ref().map(|t| t.get + t.list).unwrap_or(0),
                wire_bytes: t.map(|t| t.wire_bytes).unwrap_or(0),
            }
        })
        .collect()
}

/// Wakes [`AppBridge::wait_revision`] callers: every state change goes
/// through [`bump`].
static CHANGED: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// A state change: a new revision, and whoever waits for one hears it.
fn bump(s: &mut State) {
    s.revision += 1;
    CHANGED.notify_waiters();
}

fn lock(s: &Mutex<State>) -> MutexGuard<'_, State> {
    s.lock().unwrap_or_else(|e| e.into_inner())
}

/// The column the zone maps open on: a declared query key, else one the
/// queries filter on. `None` when neither is known: an arbitrary column's
/// disorder says nothing about any query.
fn default_column(s: &Snapshot, queries: &str) -> Option<String> {
    let has = sortable_of(s);
    let keys = s.assessment.keys.keys.iter();
    keys.filter(|k| k.source != KeySource::Inferred)
        .map(|k| k.path.clone())
        .chain(query_columns(&parsed(queries)))
        .find(|c| has.contains(c))
}

/// The queries of `text` that parse, in order.
fn parsed(text: &str) -> Vec<Query> {
    query_lines(text)
        .filter_map(|(_, l)| Query::parse(l).ok())
        .collect()
}

/// The lines of `text` that hold a query, with their numbers (from 1).
fn query_lines(text: &str) -> impl Iterator<Item = (usize, &str)> {
    text.lines()
        .enumerate()
        .map(|(i, l)| (i + 1, l.trim()))
        .filter(|(_, l)| !l.is_empty() && !l.starts_with('#'))
}

/// The columns `queries` filter on by value, each once.
fn query_columns(queries: &[Query]) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for p in queries.iter().filter_map(Query::shape) {
        for p in p.predicates {
            if !out.contains(&p.column) {
                out.push(p.column);
            }
        }
    }
    out
}

/// One line of the queries as typed: what it reads now, or what is wrong
/// with it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct QueryLine {
    /// The line's number, from 1.
    pub line: usize,
    pub text: String,
    pub error: Option<String>,
    pub view: Option<QueryView>,
}

/// What a plan does for the queries, and when its rewrite pays back.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PlanEffect {
    pub queries: Vec<QueryView>,
    pub rewrite_bytes: u64,
    /// Bytes the queries with both numbers save, run once each.
    pub saved_bytes: u64,
    /// Rounds of the queries until the rewrite's bytes are saved; `None`
    /// when they save nothing worth it or no number is honest.
    pub payback_queries: Option<u64>,
    /// Queries with both numbers.
    pub known: usize,
}

fn plan_effect(rewrite_bytes: u64, queries: Vec<QueryView>) -> PlanEffect {
    let both: Vec<(u64, u64)> = queries
        .iter()
        .filter_map(|q| Some((q.reads.as_ref()?.bytes, q.predicted.as_ref()?.bytes)))
        .collect();
    let before: u64 = both.iter().map(|(b, _)| b).sum();
    let after: u64 = both.iter().map(|(_, a)| a).sum();
    let saved = before.saturating_sub(after);
    PlanEffect {
        queries,
        rewrite_bytes,
        saved_bytes: saved,
        payback_queries: sim::payback(rewrite_bytes, before, after),
        known: both.len(),
    }
}

/// Queries to prove a rewrite with when nobody typed any: a lookup on each
/// declared key, else on the column the plan sorts by.
fn stand_in_queries(before: &Snapshot, plan: Option<&SimPlan>) -> Vec<Query> {
    let keys = before.assessment.keys.keys.iter();
    let mut cols: Vec<String> = keys
        .filter(|k| k.source != KeySource::Inferred)
        .map(|k| k.path.clone())
        .collect();
    if cols.is_empty() {
        cols = plan
            .and_then(|p| sim::project(before, p, None).ok())
            .and_then(|p| p.plan.order_by.first().cloned())
            .into_iter()
            .collect();
    }
    cols.iter()
        .filter_map(|c| Query::lookup_in(before, c))
        .collect()
}

fn sortable(a: &Archive) -> Vec<String> {
    sortable_of(&a.snapshot)
}

fn sortable_of(s: &Snapshot) -> Vec<String> {
    s.assessment
        .columns
        .iter()
        .filter(|c| {
            !matches!(c.key_kind, KeyKind::Unsupported) && !c.is_dead && !c.is_system_lineage
        })
        .map(|c| c.path.clone())
        .collect()
}

impl AppBridge {
    pub fn new() -> Self {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("corecut-bridge")
            .enable_all()
            .build()
            .expect("tokio runtime");
        Self {
            rt,
            state: Arc::new(Mutex::new(State::default())),
            generation: AtomicU64::new(0),
            parts: Mutex::new(BTreeMap::new()),
            light: Mutex::new(None),
        }
    }

    // -- generation-guarded requests --------------------------------------

    /// Run `work` as the newest request of `kind`. `apply` runs under the
    /// state lock only if the request is still the newest of its kind.
    pub fn submit<T, F, A>(
        &self,
        kind: JobKind,
        label: &str,
        telemetry: Option<Arc<corecut_core::probe::Telemetry>>,
        work: impl FnOnce(CancellationToken) -> F,
        apply: A,
    ) -> oneshot::Receiver<Outcome>
    where
        T: Send + 'static,
        F: std::future::Future<Output = Result<T>> + Send + 'static,
        A: FnOnce(&mut StateHandle<'_>, T) + Send + 'static,
    {
        let generation = self.generation.fetch_add(1, Ordering::SeqCst) + 1;
        let cancel = CancellationToken::new();
        {
            let mut s = lock(&self.state);
            if let Some(prev) = s.running.insert(
                kind,
                Running {
                    generation,
                    phase: None,
                    cancel: cancel.clone(),
                    label: label.to_string(),
                    started: Instant::now(),
                    telemetry,
                },
            ) {
                prev.cancel.cancel();
            }
            bump(&mut s);
        }
        let fut = work(cancel.clone());
        let state = Arc::clone(&self.state);
        let (tx, rx) = oneshot::channel();
        self.rt.spawn(async move {
            let result = fut.await;
            let mut s = lock(&state);
            let current = s
                .running
                .get(&kind)
                .is_some_and(|r| r.generation == generation);
            let outcome = if !current {
                Outcome::Superseded
            } else {
                s.running.remove(&kind);
                bump(&mut s);
                if cancel.is_cancelled() {
                    Outcome::Cancelled
                } else {
                    match result {
                        Ok(v) => {
                            s.last_error = None;
                            apply(&mut StateHandle(&mut s), v);
                            Outcome::Applied
                        }
                        Err(CoreError::Cancelled) => Outcome::Cancelled,
                        Err(e) => {
                            let error = e.to_info();
                            s.last_error = Some(error.clone());
                            Outcome::Failed { error }
                        }
                    }
                }
            };
            let _ = tx.send(outcome);
        });
        rx
    }

    /// Cancel the running request of `kind` (or every kind). The request's
    /// own future observes the token at its next await point.
    pub fn cancel(&self, kind: Option<JobKind>) {
        let s = lock(&self.state);
        for (k, r) in &s.running {
            if kind.is_none_or(|x| x == *k) {
                r.cancel.cancel();
            }
        }
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    // -- loading -----------------------------------------------------------

    /// Open an archive as the current dataset.
    pub fn open(&self, path: PathBuf) -> oneshot::Receiver<Outcome> {
        let label = format!("Opening {}", path.display());
        let p2 = path.clone();
        self.submit(
            JobKind::Load,
            &label,
            None,
            move |cancel| async move {
                let a = tokio::task::spawn_blocking(move || archive::open(&p2, DEFAULT_MEM_BUDGET))
                    .await
                    .map_err(|e| CoreError::Io(e.to_string()))??;
                if cancel.is_cancelled() {
                    return Err(CoreError::Cancelled);
                }
                Ok(Arc::new(a))
            },
            move |s, a| s.set_current(a, Some(path.display().to_string())),
        )
    }

    /// Scan a location and make the result the current dataset.
    /// Scan `uri` with `req`'s options. A dry run keeps the current
    /// dataset and records the estimate; a scan replaces the dataset and
    /// remembers its connection for sampling.
    pub fn scan(&self, uri: String, req: ScanRequest) -> oneshot::Receiver<Outcome> {
        let telemetry = Arc::new(corecut_core::probe::Telemetry::default());
        let u2 = uri.clone();
        let tel2 = Arc::clone(&telemetry);
        let req2 = req.clone();
        let state = Arc::clone(&self.state);
        let (uri3, req3) = (uri.clone(), req.clone());
        let label = if req.dry_run {
            "Estimating"
        } else {
            "Scanning"
        };
        self.submit(
            JobKind::Load,
            &format!("{label} {}", corecut_core::redact::scrub(&uri)),
            Some(telemetry),
            move |cancel| async move {
                let mut opts = req2.options()?;
                let token = corecut_core::catalog::token_from_env();
                let loc = corecut_core::catalog::locate(&u2, token.as_deref(), &mut opts).await?;
                let reader = reader_for(&loc, &opts.store)?;
                let mut cx = ProbeCx::new(
                    Budget::new(opts.max_requests, opts.max_transfer_bytes),
                    cancel.clone(),
                );
                cx.telemetry = tel2;
                // A remote table is shown from its metadata tree first; its
                // full listing (orphans, sizes and times of listed files)
                // follows in the background (spec §9.3).
                let two_phase = !opts.dry_run
                    && !opts.skip_orphans
                    && matches!(loc, Location::S3 { .. } | Location::Hf { .. });
                if two_phase {
                    let fast = ScanOptions {
                        skip_orphans: true,
                        ..opts.clone()
                    };
                    let first = scan_with(&loc, Arc::clone(&reader), &fast, &cx).await?;
                    let partial = first.partial;
                    let table = first.resume.is_some();
                    let archive = archive_of(first.dataset.clone(), &req2.keys)?;
                    if !table {
                        return Ok(Scanned::Dataset { archive, partial });
                    }
                    {
                        let mut s = lock(&state);
                        if cancel.is_cancelled() {
                            return Err(CoreError::Cancelled);
                        }
                        StateHandle(&mut s).show_scan(Arc::clone(&archive), partial, &uri3, &req3);
                        if let Some(r) = s.running.get_mut(&JobKind::Load) {
                            r.phase = Some("reconcile".into());
                        }
                        bump(&mut s);
                    }
                    // Only the listing: every object the first phase read
                    // is reused, none is read again.
                    let full = match reconcile(&loc, reader, &first, &cx).await {
                        Ok(f) => f,
                        Err(CoreError::BudgetExceeded(_)) => {
                            keep_history(&state, &req2, &u2, &archive);
                            return Ok(Scanned::KeptFirst);
                        }
                        Err(e) => return Err(e),
                    };
                    let archive = archive_of(full.dataset, &req2.keys)?;
                    keep_history(&state, &req2, &u2, &archive);
                    return Ok(Scanned::Reconciled {
                        partial: full.partial,
                        archive,
                    });
                }
                let out = scan_with(&loc, reader, &opts, &cx).await?;
                if let Some(est) = out.dry_run {
                    return Ok(Scanned::DryRun(est));
                }
                let archive = archive_of(out.dataset, &req2.keys)?;
                keep_history(&state, &req2, &u2, &archive);
                Ok(Scanned::Dataset {
                    partial: out.partial,
                    archive,
                })
            },
            move |s, scanned| match scanned {
                Scanned::DryRun(estimate) => {
                    s.0.dry_run = Some(DryRunView {
                        source: corecut_core::redact::scrub(&uri),
                        estimate,
                    });
                    s.0.scan_options = req;
                }
                Scanned::Dataset { archive, partial } => s.show_scan(archive, partial, &uri, &req),
                Scanned::Reconciled { archive, partial } => {
                    s.replace_current(archive);
                    s.0.partial = partial;
                }
                Scanned::KeptFirst => {}
            },
        )
    }

    /// Save the current dataset as a `.corecut` (optionally redacted).
    /// `salt`: a salt file for redaction, so that archives redacted with the
    /// same salt stay comparable (`--redact-salt-file`); a random one otherwise.
    pub fn export(
        &self,
        path: PathBuf,
        redact: bool,
        salt: Option<PathBuf>,
    ) -> Result<oneshot::Receiver<Outcome>> {
        let current = self
            .current()
            .ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
        Ok(self.submit(
            JobKind::Export,
            &format!("Saving {}", path.display()),
            None,
            move |_| async move {
                tokio::task::spawn_blocking(move || {
                    let redactor = if redact {
                        let salt = match &salt {
                            Some(p) => std::fs::read(p)
                                .map_err(|e| CoreError::io(&p.display().to_string(), e))?,
                            None => Redactor::random_salt()?,
                        };
                        Some(Redactor::new(&salt))
                    } else {
                        None
                    };
                    let bytes = if let Some(r) = &redactor {
                        if current.manifest.redaction == "redacted" {
                            archive::write(
                                &current.snapshot,
                                current.manifest.salt_fingerprint.clone(),
                            )?
                        } else {
                            let snap = report::snapshot(
                                current.snapshot.dataset.clone(),
                                &current.snapshot.assessment.config,
                                Some(r),
                            );
                            archive::write(&snap, Some(r.fingerprint()))?
                        }
                    } else {
                        archive::write(
                            &current.snapshot,
                            current.manifest.salt_fingerprint.clone(),
                        )?
                    };
                    archive::write_file(&path, &bytes)
                })
                .await
                .map_err(|e| CoreError::Io(e.to_string()))?
            },
            |_, ()| {},
        ))
    }

    pub fn current(&self) -> Option<Arc<Archive>> {
        lock(&self.state).current.clone()
    }

    /// The projection of `plan` on the snapshot in view, without making
    /// it the plan (saved plans compared side by side).
    pub fn project(&self, plan: &SimPlan) -> Result<Projection> {
        let snap = lock(&self.state)
            .snapshot()
            .ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
        sim::project(&snap, plan, None)
    }

    /// The diagnosis of the snapshot in view as a document: the scope's
    /// overview, and the plan with its script when `script` names a dialect.
    pub fn report_doc(
        &self,
        format: corecut_core::document::DocFormat,
        labels: BTreeMap<String, String>,
        scope_label: Option<String>,
        with_plan: bool,
        script: Option<(String, Option<String>)>,
    ) -> Result<String> {
        let (overview, created, projection) = {
            let s = lock(&self.state);
            let d = s
                .derived
                .as_ref()
                .ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
            (
                d.overview.clone(),
                s.current.as_ref().map(|a| a.manifest.created_at_ms),
                if with_plan {
                    s.projection.clone()
                } else {
                    None
                },
            )
        };
        let script = match (&projection, script) {
            (Some(_), Some((dialect, table))) => Some(self.script(&dialect, table)?),
            _ => None,
        };
        let input = corecut_core::document::DocInput {
            scanned_at_ms: created,
            scope: scope_label,
            plan: projection.as_ref(),
            script,
            labels,
        };
        Ok(corecut_core::document::render(&overview, &input, format))
    }

    // -- views ---------------------------------------------------------------

    pub fn set_view(&self, v: View) {
        let mut s = lock(&self.state);
        s.view = v;
        bump(&mut s);
    }

    pub fn select_column(&self, column: &str) -> Result<()> {
        let mut s = lock(&self.state);
        let a = s
            .snapshot()
            .ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
        if !a.assessment.columns.iter().any(|c| c.path == column) {
            return Err(CoreError::InvalidArgument(format!(
                "unknown column `{column}`"
            )));
        }
        s.column = Some(column.to_string());
        s.column_picked = true;
        bump(&mut s);
        Ok(())
    }

    /// Zone-map strip and skyline of the selected column.
    pub fn column_view(&self, buckets: usize) -> Result<Option<ColumnView>> {
        let (a, snap, col) = {
            let s = lock(&self.state);
            (s.current.clone(), s.snapshot(), s.column.clone())
        };
        match (a, snap, col) {
            (Some(a), Some(snap), Some(c)) => {
                let with_values = a.manifest.redaction != "redacted";
                report::column_physics(&snap, &c, buckets, with_values).map(Some)
            }
            _ => Ok(None),
        }
    }

    /// Stage-1 projection, synchronous (spec: under 30 ms). Clears a stale sample.
    pub fn set_plan(&self, plan: SimPlan) -> Result<()> {
        let a = lock(&self.state)
            .snapshot()
            .ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
        let p = sim::project(&a, &plan, None)?;
        let mut s = lock(&self.state);
        if let Some(r) = s.running.get(&JobKind::Sample) {
            r.cancel.cancel();
        }
        s.plan = plan;
        s.planned = true;
        s.projection = Some(p);
        s.sample = None;
        bump(&mut s);
        Ok(())
    }

    /// Stage 2 for the current plan.
    pub fn sample(&self, sample_mb: u64) -> Result<oneshot::Receiver<Outcome>> {
        let (a, current_arc, scope_before, plan, source, store) = {
            let s = lock(&self.state);
            (
                s.snapshot(),
                s.current.clone(),
                s.scope.clone(),
                s.plan.clone(),
                s.source.clone(),
                s.store.clone(),
            )
        };
        let a = a.ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
        let telemetry = Arc::new(corecut_core::probe::Telemetry::default());
        let tel2 = Arc::clone(&telemetry);
        let plan2 = plan.clone();
        Ok(self.submit(
            JobKind::Sample,
            &format!("Sampling {sample_mb} MiB"),
            Some(telemetry),
            move |cancel| async move {
                let loc = Location::parse(&a.dataset.meta.location)?;
                let _ = source;
                let reader = reader_for(&loc, &store)?;
                let mut cx = ProbeCx::new(Budget::unlimited(), cancel);
                cx.telemetry = tel2;
                sim::sample::run(
                    &a,
                    &plan2,
                    &SampleOptions {
                        sample_mb,
                        source: None,
                    },
                    reader.as_ref(),
                    &cx,
                )
                .await
            },
            move |s, (p, r): (Projection, SampleReport)| {
                // A plan, scope, or dataset change while sampling makes the sample stale.
                let same_dataset =
                    s.0.current
                        .as_ref()
                        .zip(current_arc.as_ref())
                        .is_some_and(|(now, prev)| Arc::ptr_eq(now, prev));
                if same_dataset && s.0.scope == scope_before && s.0.plan == plan {
                    s.0.projection = Some(p);
                    s.0.sample = Some(r);
                }
            },
        ))
    }

    /// A maintenance script for the current plan.
    pub fn script(&self, dialect: &str, table: Option<String>) -> Result<String> {
        self.script_of(None, dialect, table)
    }

    /// The maintenance script of `plan` (`None`: the plan in view) on the
    /// snapshot in view: a saved plan's script, to hold against the current one.
    pub fn script_of(
        &self,
        plan: Option<SimPlan>,
        dialect: &str,
        table: Option<String>,
    ) -> Result<String> {
        let (a, plan, proj, sc, text) = {
            let s = lock(&self.state);
            let proj = if plan.is_none() {
                s.projection.clone()
            } else {
                None
            };
            (
                s.snapshot(),
                plan.unwrap_or_else(|| s.plan.clone()),
                proj,
                s.scope.clone(),
                s.queries.clone(),
            )
        };
        let a = a.ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
        let proj = match proj {
            Some(p) => p,
            None => sim::project(&a, &plan, None)?,
        };
        let d: Dialect = dialect.parse()?;
        // The Lance script measures them, the training one its batches; the
        // others only rewrite.
        let queries = if d == Dialect::LanceMaintenance {
            let all = parsed(&text).into_iter().map(|q| q.text(true));
            all.filter(|q| sim::scripts::measurable(&a.dataset, q))
                .collect()
        } else if d == Dialect::Training {
            let batches = parsed(&text).into_iter().filter(|q| q.takes().is_some());
            batches.map(|q| q.text(true)).collect()
        } else {
            Vec::new()
        };
        sim::scripts::emit(
            d,
            &a,
            &plan,
            &proj,
            &ScriptOptions {
                table,
                queries,
                partitions: match sc {
                    // A shuffled copy is of the whole table.
                    Scope::Partition(p) if d != Dialect::Training => vec![p],
                    _ => Vec::new(),
                },
                ..ScriptOptions::default()
            },
        )
    }

    /// The CLI command reproducing the current plan. `corecut sim` reads a
    /// `.corecut`: an opened archive is named (shell-quoted); a dataset that
    /// was scanned and not saved yet gets a placeholder to export to.
    pub fn repro_command(&self) -> String {
        let s = lock(&self.state);
        let archive = match (&s.scan_uri, &s.source) {
            (None, Some(src)) if is_archive(Path::new(src)) => sh_quote(src),
            _ => "<snapshot.corecut>".into(),
        };
        let mut cmd = format!("corecut sim {archive}");
        let list = |v: &[String]| sh_quote(&v.join(","));
        let p = &s.plan;
        if !p.order_by.is_empty() {
            cmd.push_str(&format!(" --order-by {}", list(&p.order_by)));
        }
        if p.curve != sim::Curve::None {
            cmd.push_str(&format!(" --curve {}", p.curve));
        }
        if let Some(c) = &p.codec {
            cmd.push_str(&format!(
                " --codec {}:{}",
                c.name.to_ascii_lowercase(),
                c.level.unwrap_or(3)
            ));
        }
        if !p.bloom.is_empty() {
            cmd.push_str(&format!(" --bloom {}", list(&p.bloom)));
        }
        cmd.push_str(&format!(" --target-file-mb {}", p.target_file_mb));
        if p.rewrite == sim::Rewrite::Dirty {
            cmd.push_str(" --rewrite dirty");
        }
        if p.query != sim::QueryShape::default() {
            // The CLI spelling round-trips every query, named columns too.
            cmd.push_str(&format!(" --query {}", sh_quote(&p.query.to_string())));
        }
        if s.scope != Scope::All {
            cmd.push_str(&format!(" --scope {}", sh_quote(&s.scope.to_string())));
        }
        // Query keys chosen in the app judge the snapshot as they do here.
        let declared = s
            .current
            .as_ref()
            .map(|a| a.snapshot.assessment.config.keys.clone())
            .unwrap_or_default();
        for k in &declared {
            cmd.push_str(&format!(" --key {}", sh_quote(k)));
        }
        // A scan option that changes what the snapshot holds: the snapshot
        // to simulate on is made the same way.
        if let (Some(uri), true) = (&s.scan_uri, s.scan_options.as_parquet) {
            cmd = format!(
                "corecut scan {} --as-parquet -o {archive} && {cmd}",
                sh_quote(uri)
            );
        }
        corecut_core::redact::scrub(&cmd)
    }

    // -- diff -----------------------------------------------------------------

    /// Load the two sides of the diff, strictly as `[before, after]`.
    pub fn load_diff(&self, before: PathBuf, after: PathBuf) -> oneshot::Receiver<Outcome> {
        let (b2, a2) = (before.clone(), after.clone());
        self.submit(
            JobKind::Diff,
            "Comparing snapshots",
            None,
            move |_| async move {
                tokio::task::spawn_blocking(move || -> Result<(Arc<Archive>, Arc<Archive>)> {
                    Ok((
                        Arc::new(archive::open(&b2, DEFAULT_MEM_BUDGET)?),
                        Arc::new(archive::open(&a2, DEFAULT_MEM_BUDGET)?),
                    ))
                })
                .await
                .map_err(|e| CoreError::Io(e.to_string()))?
            },
            move |s, (b, a)| {
                s.0.diff = Some(report::diff(&b, &a));
                s.0.compared(&b);
                s.0.before = Some(Slot {
                    path: before,
                    archive: b,
                });
                s.0.after = Some(Slot {
                    path: after,
                    archive: a,
                });
                s.0.view = View::Diff;
            },
        )
    }

    /// Fill one slot of the comparison: an archive at `path`, or the
    /// current snapshot when `path` is `None`. With both slots filled, the
    /// comparison is shown.
    pub fn diff_slot(&self, after: bool, path: Option<PathBuf>) -> oneshot::Receiver<Outcome> {
        let current = {
            let s = lock(&self.state);
            s.current
                .clone()
                .map(|a| (a, s.source.clone().unwrap_or_else(|| "current".into())))
        };
        self.submit(
            JobKind::Diff,
            "Comparing snapshots",
            None,
            move |_| async move {
                match path {
                    Some(p) => {
                        let p2 = p.clone();
                        let a = tokio::task::spawn_blocking(move || {
                            archive::open(&p2, DEFAULT_MEM_BUDGET)
                        })
                        .await
                        .map_err(|e| CoreError::Io(e.to_string()))??;
                        Ok(Slot {
                            path: p,
                            archive: Arc::new(a),
                        })
                    }
                    None => {
                        let (a, label) = current.ok_or_else(|| {
                            CoreError::InvalidArgument("no snapshot is open".into())
                        })?;
                        Ok(Slot {
                            path: PathBuf::from(label),
                            archive: a,
                        })
                    }
                }
            },
            move |s, slot| {
                if after {
                    s.0.after = Some(slot);
                } else {
                    s.0.before = Some(slot);
                }
                s.0.diff = match (&s.0.before, &s.0.after) {
                    (Some(b), Some(a)) => Some(report::diff(&b.archive, &a.archive)),
                    _ => None,
                };
                if let Some(b) = s.0.before.as_ref().map(|b| Arc::clone(&b.archive)) {
                    s.0.compared(&b);
                }
                s.0.view = View::Diff;
            },
        )
    }

    /// Scan the current dataset's location again and compare: the dataset
    /// as it was is the before, the new scan the after (and the current
    /// dataset). Nothing is written to disk.
    pub fn rescan_and_diff(&self, req: ScanRequest) -> Result<oneshot::Receiver<Outcome>> {
        let (before, uri, source) = {
            let s = lock(&self.state);
            match (&s.current, &s.scan_uri) {
                (Some(a), Some(u)) => (
                    Arc::clone(a),
                    u.clone(),
                    s.source.clone().unwrap_or_default(),
                ),
                _ => {
                    return Err(CoreError::InvalidArgument(
                        "nothing to re-scan: open a dataset by scanning it first".into(),
                    ));
                }
            }
        };
        let telemetry = Arc::new(corecut_core::probe::Telemetry::default());
        let tel2 = Arc::clone(&telemetry);
        let (u2, req2) = (uri.clone(), req.clone());
        let state = Arc::clone(&self.state);
        let (b2, src2) = (Arc::clone(&before), source.clone());
        let (u3, r3) = (uri.clone(), req.clone());
        // Judged with the keys the dataset was judged with, unless new ones
        // are given: a comparison compares like with like.
        let keys = if req.keys.is_empty() {
            before.snapshot.assessment.config.keys.clone()
        } else {
            req.keys.clone()
        };
        Ok(self.submit(
            JobKind::Load,
            &format!("Scanning {}", corecut_core::redact::scrub(&uri)),
            Some(telemetry),
            move |cancel| async move {
                let mut opts = ScanOptions {
                    dry_run: false,
                    ..req2.options()?
                };
                let token = corecut_core::catalog::token_from_env();
                let loc = corecut_core::catalog::locate(&u2, token.as_deref(), &mut opts).await?;
                let reader = reader_for(&loc, &opts.store)?;
                let mut cx = ProbeCx::new(
                    Budget::new(opts.max_requests, opts.max_transfer_bytes),
                    cancel.clone(),
                );
                cx.telemetry = tel2;
                // A remote table is compared from its metadata first; its
                // orphan listing follows, as a scan's does.
                if !opts.skip_orphans && matches!(loc, Location::S3 { .. } | Location::Hf { .. }) {
                    let fast = ScanOptions {
                        skip_orphans: true,
                        ..opts.clone()
                    };
                    let first = scan_with(&loc, Arc::clone(&reader), &fast, &cx).await?;
                    if first.resume.is_some() {
                        let a1 = archive_of(first.dataset.clone(), &keys)?;
                        {
                            let mut s = lock(&state);
                            if cancel.is_cancelled() {
                                return Err(CoreError::Cancelled);
                            }
                            show_rescan(
                                &mut StateHandle(&mut s),
                                &b2,
                                Arc::clone(&a1),
                                first.partial,
                                &u3,
                                &r3,
                                &src2,
                            );
                            if let Some(r) = s.running.get_mut(&JobKind::Load) {
                                r.phase = Some("reconcile".into());
                            }
                            bump(&mut s);
                        }
                        return match reconcile(&loc, reader, &first, &cx).await {
                            Ok(full) => Ok((full.partial, archive_of(full.dataset, &keys)?)),
                            Err(CoreError::BudgetExceeded(_)) => Ok((first.partial, a1)),
                            Err(e) => Err(e),
                        };
                    }
                    return Ok((first.partial, archive_of(first.dataset, &keys)?));
                }
                let out = scan_with(&loc, reader, &opts, &cx).await?;
                Ok((out.partial, archive_of(out.dataset, &keys)?))
            },
            move |s, (partial, after)| show_rescan(s, &before, after, partial, &uri, &req, &source),
        ))
    }

    /// Swap before and after (an explicit user action; nothing else reorders them).
    pub fn swap_diff(&self) {
        let mut s = lock(&self.state);
        let (b, a) = (s.before.take(), s.after.take());
        s.before = a;
        s.after = b;
        if let (Some(b), Some(a)) = (&s.before, &s.after) {
            s.diff = Some(report::diff(&b.archive, &a.archive));
        }
        s.proof_plan = None;
        s.measured = None;
        bump(&mut s);
    }

    // -- queries and proof -----------------------------------------------------

    /// The table's queries, one per line, and the query keys declared
    /// beside them. The columns they filter on are the keys order is judged
    /// on, so a changed set judges the dataset again.
    pub fn set_queries(&self, text: String, declared: Vec<String>) -> oneshot::Receiver<Outcome> {
        let (current, keys, same) = {
            let mut s = lock(&self.state);
            s.queries = text;
            let queries = parsed(&s.queries);
            // The simulator's own model follows the first query it can.
            if let Some(shape) = queries.iter().find_map(Query::shape) {
                let plan = SimPlan {
                    query: shape,
                    ..s.plan.clone()
                };
                if plan != s.plan
                    && let Some(p) = s
                        .snapshot()
                        .and_then(|snap| sim::project(&snap, &plan, None).ok())
                {
                    s.plan = plan;
                    s.projection = Some(p);
                    s.sample = None;
                }
            }
            let mut keys = if declared.is_empty() {
                s.declared.clone()
            } else {
                declared
            };
            let known = s.current.as_ref().map(|a| &a.snapshot);
            for c in query_columns(&queries) {
                // A name that matches nothing is the query's error, not a key.
                if !keys.contains(&c)
                    && known.is_some_and(|k| k.dataset.fields.iter().any(|f| f.path == c))
                {
                    keys.push(c);
                }
            }
            if !s.column_picked
                && let Some(snap) = s.snapshot()
            {
                s.column = default_column(&snap, &s.queries);
            }
            let same = s
                .current
                .as_ref()
                .is_none_or(|a| a.snapshot.assessment.config.keys == keys);
            bump(&mut s);
            (s.current.clone(), keys, same)
        };
        match current {
            Some(a) if !same => self.judge(a, keys),
            _ => {
                let (tx, rx) = oneshot::channel();
                let _ = tx.send(Outcome::Applied);
                rx
            }
        }
    }

    /// What each query reads now on the snapshot in view (with none open, on
    /// the first of the two compared), or what is wrong with it.
    pub fn query_lines(&self) -> Vec<QueryLine> {
        let (snap, before, text) = {
            let s = lock(&self.state);
            let before = s.before.as_ref().map(|b| Arc::clone(&b.archive));
            (s.snapshot(), before, s.queries.clone())
        };
        let Some(snap) = snap
            .as_deref()
            .or_else(|| before.as_deref().map(|a| &a.snapshot))
        else {
            return Vec::new();
        };
        let lines: Vec<(usize, &str, Result<Query>)> = query_lines(&text)
            .map(|(n, l)| (n, l, Query::parse(l)))
            .collect();
        let good: Vec<Query> = lines
            .iter()
            .filter_map(|l| l.2.as_ref().ok())
            .cloned()
            .collect();
        // One replay for all; a query naming a column that is not there
        // fails them together, then each says for itself.
        let mut all = workload::view(snap, &good, None, true)
            .ok()
            .map(Vec::into_iter);
        lines
            .into_iter()
            .map(|(line, text, q)| {
                let view = q.and_then(|q| match &mut all {
                    Some(v) => Ok(v.next()),
                    None => workload::view(snap, &[q], None, true).map(|v| v.into_iter().next()),
                });
                let (view, error) = match view {
                    Ok(v) => (v, None),
                    Err(e) => (None, Some(query_error(&e))),
                };
                QueryLine {
                    line,
                    text: text.to_string(),
                    error,
                    view,
                }
            })
            .collect()
    }

    /// What `plan` (`None`: the one in view, with its sample) does for the
    /// queries of the snapshot in view.
    pub fn plan_effect(&self, plan: Option<SimPlan>) -> Result<PlanEffect> {
        let (snap, plan, sample, text) = {
            let s = lock(&self.state);
            let sample = if plan.is_none() {
                s.sample.clone()
            } else {
                None
            };
            (
                s.snapshot(),
                plan.unwrap_or_else(|| s.plan.clone()),
                sample,
                s.queries.clone(),
            )
        };
        let snap = snap.ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
        let measured = sample.as_ref().map(|r| &r.measured);
        let rewrite = sim::project(&snap, &plan, measured)?.rewrite_bytes;
        let of = |q: &[Query]| workload::view(&snap, q, Some((&plan, measured)), true);
        let queries = parsed(&text);
        let views = of(&queries).unwrap_or_else(|_| {
            queries
                .iter()
                .filter_map(|q| of(std::slice::from_ref(q)).ok())
                .flatten()
                .collect()
        });
        Ok(plan_effect(rewrite, views))
    }

    /// The two snapshots compared, as a proof for the queries: what each
    /// read before and reads after, and whether it is still the same table.
    /// `show_values`: the queries as typed (the screen), or with `?` for
    /// their values (a document that leaves the machine).
    pub fn proof(&self, show_values: bool) -> Result<Option<Proof>> {
        let (before, after, plan, measured, text) = {
            let s = lock(&self.state);
            let (Some(b), Some(a)) = (&s.before, &s.after) else {
                return Ok(None);
            };
            (
                Arc::clone(&b.archive),
                Arc::clone(&a.archive),
                s.proof_plan.clone(),
                s.measured.as_ref().map(|(_, m)| Arc::clone(m)),
                s.queries.clone(),
            )
        };
        let (b, a) = (&before.snapshot, &after.snapshot);
        let mut queries = parsed(&text);
        if queries.is_empty() {
            let of_file = measured.iter().flat_map(|m| &m.queries);
            queries = of_file.filter_map(|q| Query::parse(&q.text).ok()).collect();
        }
        if queries.is_empty() {
            queries = stand_in_queries(b, plan.as_ref());
        }
        let run =
            |q: &[Query]| prove::compare(b, a, q, plan.as_ref(), measured.as_deref(), show_values);
        run(&queries)
            .or_else(|e| {
                // A query on a column `before` never had says so in the
                // queries box; the others are still proven.
                let n = queries.len();
                queries.retain(|q| workload::view(b, std::slice::from_ref(q), None, false).is_ok());
                if queries.len() < n {
                    run(&queries)
                } else {
                    Err(e)
                }
            })
            .map(Some)
    }

    /// The proof as a document, its queries' values left out.
    pub fn proof_doc(
        &self,
        format: corecut_core::document::DocFormat,
        labels: &BTreeMap<String, String>,
    ) -> Result<String> {
        let p = self
            .proof(false)?
            .ok_or_else(|| CoreError::InvalidArgument("nothing is compared".into()))?;
        Ok(corecut_core::document::render_proof(&p, labels, format))
    }

    /// Uses the reads the Lance script measured (`corecut.lance-measured/v1`)
    /// in the proof; `None` goes back to the model.
    pub fn set_measured(&self, path: Option<PathBuf>) -> Result<()> {
        let measured = match path {
            None => None,
            Some(p) => {
                let name = p.display().to_string();
                let text = std::fs::read_to_string(&p).map_err(|e| CoreError::io(&name, e))?;
                let m = Arc::new(LanceMeasured::parse(&text)?);
                Some((name, m))
            }
        };
        let old = {
            let mut s = lock(&self.state);
            std::mem::replace(&mut s.measured, measured)
        };
        // Measurements of another table are refused, not shown.
        if let Err(e) = self.proof(true) {
            lock(&self.state).measured = old;
            return Err(e);
        }
        bump(&mut lock(&self.state));
        Ok(())
    }

    // -- evidence --------------------------------------------------------------

    /// Run an evidence query (by id) or a typed one in the drawer.
    pub fn evidence(
        &self,
        id: Option<String>,
        sql: Option<String>,
    ) -> Result<oneshot::Receiver<Outcome>> {
        // The snapshot in view: a scope's queries see the scope's rows.
        let snap = lock(&self.state)
            .snapshot()
            .ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
        let (title, text) = match (&id, sql) {
            (Some(i), _) => {
                let ev = snap
                    .assessment
                    .evidence
                    .iter()
                    .find(|e| &e.id == i)
                    .ok_or_else(|| CoreError::InvalidArgument(format!("unknown evidence `{i}`")))?;
                (ev.title.clone(), ev.sql.clone())
            }
            (None, Some(q)) => ("Query".to_string(), q),
            (None, None) => {
                return Err(CoreError::InvalidArgument(
                    "pass an evidence id or SQL".into(),
                ));
            }
        };
        {
            let mut s = lock(&self.state);
            s.drawer = Some(Drawer {
                id: id.clone(),
                title: title.clone(),
                sql: text.clone(),
                result: None,
                error: None,
            });
            bump(&mut s);
        }
        let q2 = text.clone();
        Ok(self.submit(
            JobKind::Sql,
            "Running evidence SQL",
            None,
            move |_| async move {
                tokio::task::spawn_blocking(move || {
                    let s = match &snap {
                        SnapRef::Whole(a) => SandboxSession::open(a, SandboxOptions::default())?,
                        SnapRef::Slice(x) => {
                            SandboxSession::from_snapshot(x, SandboxOptions::default())?
                        }
                    };
                    s.query(&q2)
                })
                .await
                .map_err(|e| CoreError::Io(e.to_string()))?
            },
            move |s, r| {
                s.0.drawer = Some(Drawer {
                    id,
                    title,
                    sql: text,
                    result: Some(r),
                    error: None,
                });
            },
        ))
    }

    pub fn close_drawer(&self) {
        let mut s = lock(&self.state);
        if let Some(r) = s.running.get(&JobKind::Sql) {
            r.cancel.cancel();
        }
        s.drawer = None;
        bump(&mut s);
    }

    // -- projection -----------------------------------------------------------

    pub fn revision(&self) -> u64 {
        lock(&self.state).revision
    }

    pub fn state(&self) -> StateView {
        let s = lock(&self.state);
        StateView {
            revision: s.revision,
            view: s.view,
            dataset: s.derived.as_ref().map(|d| d.overview.clone()),
            source: s.source.clone(),
            column: s.column.clone(),
            sortable_columns: s.snapshot().map(|x| sortable_of(&x)).unwrap_or_default(),
            plan: s.plan.clone(),
            query_text: s.plan.query.to_string(),
            projection: s.projection.clone(),
            sample: s.sample.clone(),
            diff: s.diff.clone(),
            queries: s.queries.clone(),
            planned: s.planned,
            measured: s.measured.as_ref().map(|(p, _)| p.clone()),
            diff_paths: (
                s.before.as_ref().map(|x| x.path.display().to_string()),
                s.after.as_ref().map(|x| x.path.display().to_string()),
            ),
            busy: busy_of(&s),
            last_error: s.last_error.clone(),
            drawer: s.drawer.clone(),
            partial: s.partial,
            dry_run: s.dry_run.clone(),
            scan_options: s.scan_options.clone(),
            can_rescan: s.current.is_some() && s.scan_uri.is_some(),
            scope: s.scope.clone(),
            scope_summary: s.derived.as_ref().and_then(|d| d.summary.clone()),
            scope_choices: s.choices.clone(),
            reconciling: s
                .running
                .get(&JobKind::Load)
                .is_some_and(|r| r.phase.as_deref() == Some("reconcile")),
            opened: s.opened,
            vector_types: s
                .current
                .as_ref()
                .map(|a| vector_types(a))
                .unwrap_or_default(),
            snapshot_at_ms: s.current.as_ref().map(|a| a.manifest.created_at_ms),
        }
    }

    /// Show part of the dataset ([`Scope`]); the views re-read it at once.
    /// Show `sc`, slicing and deriving off the state lock and the UI thread;
    /// a newer scope supersedes it.
    pub fn set_scope_async(&self, sc: Scope) -> oneshot::Receiver<Outcome> {
        let (current, plan, queries) = {
            let s = lock(&self.state);
            (s.current.clone(), s.plan.clone(), s.queries.clone())
        };
        self.submit(
            JobKind::Scope,
            "Slicing",
            None,
            move |_| async move {
                tokio::task::spawn_blocking(move || -> Result<ScopeComputed> {
                    let a = current
                        .ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
                    let scoped = match &sc {
                        Scope::All => None,
                        other => Some(Arc::new(scope::slice(&a.snapshot, other)?)),
                    };
                    let snap: &Snapshot = scoped.as_deref().unwrap_or(&a.snapshot);
                    let derived = derived_for(&a, &sc, snap);
                    Ok(ScopeComputed {
                        columns: sortable_of(snap),
                        column: default_column(snap, &queries),
                        projection: sim::project(snap, &plan, None).ok(),
                        plan,
                        scoped,
                        derived,
                        scope: sc,
                        archive: a,
                    })
                })
                .await
                .map_err(|e| CoreError::Io(e.to_string()))?
            },
            move |s, c| {
                // Only onto the dataset it was cut from.
                if s.0
                    .current
                    .as_ref()
                    .is_some_and(|a| Arc::ptr_eq(a, &c.archive))
                {
                    s.0.install_scope(c);
                }
            },
        )
    }

    /// Judges the open dataset again with `keys` as its query keys (empty:
    /// the table's own); the view, scope and plan stay.
    pub fn set_keys(&self, keys: Vec<String>) -> Result<oneshot::Receiver<Outcome>> {
        let (current, queries) = {
            let mut s = lock(&self.state);
            s.declared = keys.clone();
            (s.current.clone(), s.queries.clone())
        };
        let current =
            current.ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
        if query_lines(&queries).next().is_some() {
            return Ok(self.set_queries(queries, keys));
        }
        Ok(self.judge(current, keys))
    }

    fn judge(&self, current: Arc<Archive>, keys: Vec<String>) -> oneshot::Receiver<Outcome> {
        let before = Arc::clone(&current);
        self.submit(
            JobKind::Scope,
            "Judging",
            None,
            move |_| async move {
                tokio::task::spawn_blocking(move || {
                    archive_of(current.snapshot.dataset.clone(), &keys)
                })
                .await
                .map_err(|e| CoreError::Io(e.to_string()))?
            },
            move |s, a| {
                if s.0
                    .current
                    .as_ref()
                    .is_some_and(|c| Arc::ptr_eq(c, &before))
                {
                    s.0.scan_options.keys = a.snapshot.assessment.config.keys.clone();
                    s.replace_current(a);
                }
            },
        )
    }

    pub fn set_scope(&self, sc: Scope) -> Result<()> {
        let mut s = lock(&self.state);
        s.apply_scope(sc)?;
        bump(&mut s);
        Ok(())
    }

    /// Writer cohorts, commits and pinned refs of the snapshot in view.
    pub fn forensics(&self) -> Option<Forensics> {
        lock(&self.state)
            .derived
            .as_ref()
            .map(|d| d.forensics.clone())
    }

    /// The fragment matrix of the snapshot in view.
    pub fn matrix(&self) -> Option<FragmentMatrix> {
        lock(&self.state).derived.as_ref().map(|d| d.matrix.clone())
    }

    /// The partition × time heat map of small files in view.
    pub fn heat(&self) -> Option<PartitionHeat> {
        lock(&self.state)
            .derived
            .as_ref()
            .and_then(|d| d.heat.clone())
    }

    /// The recommended plan for the snapshot in view, judged by the plan's
    /// query (and target file size): computed on first request, off the
    /// UI thread, and kept with the scope's other reports.
    pub fn auto_plan(&self) -> Result<Option<Arc<AutoPlan>>> {
        let (snap, derived, base, sc) = {
            let s = lock(&self.state);
            (
                s.snapshot(),
                s.derived.clone(),
                (s.plan.query.clone(), s.plan.target_file_mb),
                s.scope.clone(),
            )
        };
        let (Some(snap), Some(d)) = (snap, derived) else {
            return Ok(None);
        };
        if let Some((b, a)) = d.auto.lock().unwrap_or_else(|e| e.into_inner()).as_ref()
            && *b == base
        {
            return Ok(Some(Arc::clone(a)));
        }
        let plan = SimPlan {
            query: base.0.clone(),
            target_file_mb: base.1,
            ..SimPlan::default()
        };
        let a = Arc::new(sim::auto_plan(
            &snap,
            &plan,
            None,
            &ScriptOptions {
                partitions: match sc {
                    Scope::Partition(p) => vec![p],
                    _ => Vec::new(),
                },
                ..ScriptOptions::default()
            },
        )?);
        *d.auto.lock().unwrap_or_else(|e| e.into_inner()) = Some((base, Arc::clone(&a)));
        Ok(Some(a))
    }

    /// A query as the CLI spells it, checked against the snapshot in view
    /// (every column it names exists) with the rest of the plan in view.
    pub fn parse_query(&self, text: &str) -> Result<sim::QueryShape> {
        let q: sim::QueryShape = text.parse()?;
        let (snap, plan) = {
            let s = lock(&self.state);
            (s.snapshot(), s.plan.clone())
        };
        if let Some(snap) = snap {
            sim::validate(
                &snap,
                &SimPlan {
                    query: q.clone(),
                    ..plan
                },
            )?;
        }
        Ok(q)
    }

    pub fn state_json(&self) -> String {
        serde_json::to_string(&self.state()).unwrap_or_else(|_| "{}".into())
    }

    /// The state with its heavy parts ([`STATE_PARTS`]) left out: `parts`
    /// names each one's fingerprint, and [`Self::part_json`] returns it.
    /// A part whose fingerprint is unchanged need not be read again.
    pub fn state_light_json(&self) -> String {
        use std::hash::{Hash, Hasher};
        // Same revision: only what runs moved on (a job's progress).
        {
            let st = lock(&self.state);
            let cache = self.light.lock().unwrap_or_else(|e| e.into_inner());
            if let Some((rev, obj)) = cache.as_ref()
                && *rev == st.revision
            {
                let mut obj = obj.clone();
                obj.insert(
                    "busy".into(),
                    serde_json::to_value(busy_of(&st)).unwrap_or_default(),
                );
                return serde_json::Value::Object(obj).to_string();
            }
        }
        // Through text: `to_value` refuses maps whose keys are not strings,
        // which the JSON text writes as strings.
        let text = self.state_json();
        let Ok(serde_json::Value::Object(mut obj)) = serde_json::from_str(&text) else {
            return text;
        };
        let mut fingerprints = serde_json::Map::new();
        let mut kept = self.parts.lock().unwrap_or_else(|e| e.into_inner());
        for name in STATE_PARTS {
            let text = obj
                .insert(name.to_string(), serde_json::Value::Null)
                .unwrap_or(serde_json::Value::Null)
                .to_string();
            let mut h = std::collections::hash_map::DefaultHasher::new();
            text.hash(&mut h);
            fingerprints.insert(name.to_string(), format!("{:016x}", h.finish()).into());
            kept.insert(name, text);
        }
        obj.insert("parts".into(), serde_json::Value::Object(fingerprints));
        if let Some(serde_json::Value::Number(rev)) = obj.get("revision")
            && let Some(rev) = rev.as_u64()
        {
            *self.light.lock().unwrap_or_else(|e| e.into_inner()) = Some((rev, obj.clone()));
        }
        serde_json::Value::Object(obj).to_string()
    }

    /// Runs `f` off the UI thread (on the bridge's blocking pool).
    pub async fn off_ui<T, F>(&self, f: F) -> T
    where
        T: Send + 'static,
        F: FnOnce() -> T + Send + 'static,
    {
        match self.rt.spawn_blocking(f).await {
            Ok(v) => v,
            Err(e) => std::panic::resume_unwind(e.into_panic()),
        }
    }

    /// Resolves with the revision once it differs from `seen`; while a job
    /// runs, after at most 100 ms anyway (its progress moved), and after
    /// `idle_ms` at the latest. Nothing is read while nothing changes.
    pub async fn wait_revision(&self, seen: u64, idle_ms: u64) -> u64 {
        let state = Arc::clone(&self.state);
        let task = self.rt.spawn(async move {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(idle_ms);
            loop {
                let changed = CHANGED.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let (rev, busy) = {
                    let s = lock(&state);
                    (s.revision, !s.running.is_empty())
                };
                if rev != seen {
                    return rev;
                }
                let wake = if busy {
                    (tokio::time::Instant::now() + std::time::Duration::from_millis(100))
                        .min(deadline)
                } else {
                    deadline
                };
                tokio::select! {
                    _ = &mut changed => {}
                    _ = tokio::time::sleep_until(wake) => {
                        return lock(&state).revision;
                    }
                }
            }
        });
        task.await.unwrap_or(seen)
    }

    /// One heavy part of the last light state, as JSON (`null` when unknown).
    pub fn part_json(&self, name: &str) -> String {
        self.parts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(name)
            .cloned()
            .unwrap_or_else(|| "null".into())
    }

    /// Classify dropped or opened paths: two archives open the diff view,
    /// one archive opens, anything else is scanned with `req`'s options.
    pub fn open_paths(
        &self,
        paths: Vec<PathBuf>,
        req: ScanRequest,
    ) -> Option<oneshot::Receiver<Outcome>> {
        let archives: Vec<&PathBuf> = paths.iter().filter(|p| is_archive(p)).collect();
        match (archives.as_slice(), paths.first()) {
            ([b, a], _) => Some(self.load_diff((*b).clone(), (*a).clone())),
            ([one], _) => Some(self.open((*one).clone())),
            ([], Some(p)) => Some(self.scan(p.display().to_string(), req)),
            _ => None,
        }
    }

    /// Scan the current dataset's location again with `req`'s options.
    /// Judged with the keys it was judged with, unless `req` names others.
    pub fn rescan(&self, mut req: ScanRequest) -> Result<oneshot::Receiver<Outcome>> {
        let uri = {
            let s = lock(&self.state);
            if let Some(a) = s.current.as_ref().filter(|_| req.keys.is_empty()) {
                req.keys = a.snapshot.assessment.config.keys.clone();
            }
            s.current.as_ref().and(s.scan_uri.clone())
        };
        match uri {
            Some(uri) => Ok(self.scan(uri, req)),
            None => Err(CoreError::InvalidArgument(
                "nothing to re-scan: open a dataset by scanning it first".into(),
            )),
        }
    }

    /// Close the current snapshot or comparison: cancel what runs and go back
    /// to the empty view. The scan options are kept.
    pub fn close(&self) {
        let mut s = lock(&self.state);
        for r in std::mem::take(&mut s.running).into_values() {
            r.cancel.cancel();
        }
        let keep = (
            std::mem::take(&mut s.scan_options),
            std::mem::take(&mut s.store),
            s.revision,
            s.opened,
        );
        *s = State {
            scan_options: keep.0,
            store: keep.1,
            revision: keep.2 + 1,
            opened: keep.3,
            ..State::default()
        };
        CHANGED.notify_waiters();
    }
}

impl Default for AppBridge {
    fn default() -> Self {
        Self::new()
    }
}

/// Lance's vector columns (`fixed_size_list:float:64`) as `float[64]`.
fn vector_types(a: &Archive) -> BTreeMap<String, String> {
    let fields = a.snapshot.dataset.fields.iter();
    fields
        .filter_map(|f| {
            let list = f
                .logical_type
                .as_deref()?
                .strip_prefix("fixed_size_list:")?;
            let (item, n) = list.rsplit_once(':')?;
            let item = item.rsplit('.').next()?;
            Some((f.path.clone(), format!("{item}[{n}]")))
        })
        .collect()
}

/// `s` as one shell word: unchanged when it is plain, else quoted.
pub fn sh_quote(s: &str) -> String {
    let plain = !s.is_empty()
        && s.chars().all(|c| {
            c.is_ascii_alphanumeric()
                || "_-./:=,@%+".contains(c)
                || cfg!(windows) && "\\~".contains(c)
        });
    if plain {
        s.to_string()
    } else if cfg!(windows) {
        // cmd knows no single quotes; a file name holds no double ones.
        format!("\"{s}\"")
    } else {
        format!("'{}'", s.replace('\'', "'\\''"))
    }
}

/// `.corecut` by extension.
pub fn is_archive(p: &Path) -> bool {
    p.extension()
        .is_some_and(|e| e.eq_ignore_ascii_case("corecut"))
}

/// Mutable access to the state inside an `apply` callback.
#[derive(Debug)]
pub struct StateHandle<'a>(&'a mut State);

impl StateHandle<'_> {
    fn set_current(&mut self, a: Arc<Archive>, source: Option<String>) {
        let s = &mut *self.0;
        for kind in [JobKind::Sample, JobKind::Sql] {
            if let Some(r) = s.running.get(&kind) {
                r.cancel.cancel();
            }
        }
        // Another table's queries are not this one's.
        let id = |a: &Archive| a.snapshot.dataset.meta.dataset_id.clone();
        if s.current.as_ref().is_none_or(|c| id(c) != id(&a)) {
            s.queries = String::new();
        }
        s.opened += 1;
        s.declared = a.snapshot.assessment.config.keys.clone();
        s.column = default_column(&a.snapshot, &s.queries);
        s.column_picked = false;
        s.planned = false;
        s.plan = SimPlan::default();
        s.projection = sim::project(&a.snapshot, &s.plan, None).ok();
        s.sample = None;
        s.drawer = None;
        s.partial = false;
        s.dry_run = None;
        s.source = source;
        s.scan_uri = None;
        s.choices = Some(scope::choices(&a.snapshot));
        s.current = Some(a);
        s.scope = Scope::All;
        s.scoped = None;
        s.view = View::Overview;
        s.rederive();
    }

    /// A scan's dataset becomes the current one.
    fn show_scan(&mut self, a: Arc<Archive>, partial: bool, uri: &str, req: &ScanRequest) {
        // The same table scanned again keeps the page, the column and the
        // plan in view (when the new snapshot still has them).
        let again = self.0.scan_uri.as_deref() == Some(uri) && self.0.current.is_some();
        let kept = again.then(|| {
            let s = &self.0;
            let column = s.column.clone().filter(|_| s.column_picked);
            (s.view, column, s.plan.clone(), s.planned)
        });
        // Judged with the same keys again: those only the queries name stay
        // the queries', not declared.
        let keys_of = |a: &Archive| a.snapshot.assessment.config.keys.clone();
        let same = again
            && self
                .0
                .current
                .as_ref()
                .is_some_and(|c| keys_of(c) == keys_of(&a));
        let declared = if same {
            self.0.declared.clone()
        } else {
            req.keys.clone()
        };
        self.set_current(a, Some(corecut_core::redact::scrub(uri)));
        if let Some((view, column, plan, planned)) = kept {
            let s = &mut *self.0;
            if let Some(a) = s.current.clone() {
                if column.as_ref().is_some_and(|c| sortable(&a).contains(c)) {
                    s.column = column;
                    s.column_picked = true;
                }
                if sim::validate(&a.snapshot, &plan).is_ok() {
                    s.projection = sim::project(&a.snapshot, &plan, None).ok();
                    s.plan = plan;
                    s.planned = planned;
                }
            }
            s.view = view;
        }
        let s = &mut *self.0;
        s.partial = partial;
        s.store = req.store().unwrap_or_default();
        s.scan_uri = Some(uri.to_string());
        s.scan_options = ScanRequest {
            keys: declared.clone(),
            ..req.clone()
        };
        s.declared = declared;
    }

    /// The same dataset, completed (a scan's second phase): keep the view,
    /// the column, the scope (when it still matches) and the plan.
    fn replace_current(&mut self, a: Arc<Archive>) {
        let s = &mut *self.0;
        s.choices = Some(scope::choices(&a.snapshot));
        s.current = Some(a);
        let sc = std::mem::take(&mut s.scope);
        if s.apply_scope(sc).is_err() {
            let _ = s.apply_scope(Scope::All);
        }
    }

    /// Test hook: a free-form marker written by an `apply`.
    pub fn mark(&mut self, label: &str) {
        self.0.source = Some(label.to_string());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn wait(rx: oneshot::Receiver<Outcome>) -> Outcome {
        futures::executor::block_on(rx).expect("outcome")
    }

    #[test]
    fn scan_requests_map_to_scan_options() {
        let req: ScanRequest = serde_json::from_str(
            r#"{"max_requests":3,"max_transfer_mb":2,"metadata":"  ","rewrite_prefixes":["s3://a = s3://b",""],
                "endpoint":" http://localhost:9000 ","path_style":true,"profile":"work","region":"","skip_orphans":true}"#,
        )
        .unwrap();
        let o = req.options().unwrap();
        assert_eq!(o.max_requests, Some(3));
        assert_eq!(o.max_transfer_bytes, Some(2 << 20));
        assert_eq!(o.metadata, None);
        assert_eq!(o.rewrite_prefixes, vec![("s3://a".into(), "s3://b".into())]);
        assert_eq!(o.orphan_grace_hours, 72);
        assert_eq!(o.store.endpoint.as_deref(), Some("http://localhost:9000"));
        assert_eq!(o.store.region, None);
        assert_eq!(o.store.profile.as_deref(), Some("work"));
        assert!(o.store.path_style);
        assert!(o.skip_orphans);
        // Zero limits are no limits; `{}` is the defaults.
        let z: ScanRequest = serde_json::from_str(r#"{"max_requests":0}"#).unwrap();
        assert_eq!(z.options().unwrap().max_requests, None);
        assert_eq!(
            serde_json::from_str::<ScanRequest>("{}").unwrap(),
            ScanRequest::default()
        );
    }

    #[test]
    fn invalid_scan_requests_are_rejected() {
        let both = ScanRequest {
            anonymous: true,
            profile: Some("work".into()),
            ..ScanRequest::default()
        };
        assert_eq!(both.options().unwrap_err().code(), "E_INVALID_ARGUMENT");
        let bad = ScanRequest {
            rewrite_prefixes: vec!["no-equals".into()],
            ..ScanRequest::default()
        };
        assert_eq!(bad.options().unwrap_err().code(), "E_INVALID_ARGUMENT");
        let empty_from = ScanRequest {
            rewrite_prefixes: vec!["=s3://b".into()],
            ..ScanRequest::default()
        };
        assert!(empty_from.options().is_err());
    }

    #[test]
    fn a_newer_request_supersedes_an_older_slower_one() {
        let b = AppBridge::new();
        let slow = b.submit(
            JobKind::Load,
            "slow",
            None,
            |_| async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                Ok("old")
            },
            |s, v: &str| s.mark(v),
        );
        let fast = b.submit(
            JobKind::Load,
            "fast",
            None,
            |_| async { Ok("new") },
            |s, v: &str| s.mark(v),
        );
        assert_eq!(wait(fast), Outcome::Applied);
        assert_eq!(wait(slow), Outcome::Superseded);
        assert_eq!(
            b.state().source.as_deref(),
            Some("new"),
            "the stale result never lands"
        );
        assert!(b.state().busy.is_empty());
    }

    #[test]
    fn the_older_request_is_cancelled_when_superseded() {
        let b = AppBridge::new();
        let first = b.submit(
            JobKind::Sample,
            "first",
            None,
            |cancel| async move {
                tokio::select! {
                    _ = cancel.cancelled() => Err(CoreError::Cancelled),
                    _ = tokio::time::sleep(Duration::from_secs(30)) => Ok(()),
                }
            },
            |_, ()| {},
        );
        let t = Instant::now();
        let _second = b.submit(
            JobKind::Sample,
            "second",
            None,
            |_| async { Ok(()) },
            |_, ()| {},
        );
        assert_eq!(wait(first), Outcome::Superseded);
        assert!(t.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn explicit_cancel_reports_cancelled_and_clears_busy() {
        let b = AppBridge::new();
        let rx = b.submit(
            JobKind::Sample,
            "long",
            None,
            |cancel| async move {
                cancel.cancelled().await;
                Err::<(), _>(CoreError::Cancelled)
            },
            |_, ()| {},
        );
        assert_eq!(b.state().busy.len(), 1);
        b.cancel(Some(JobKind::Sample));
        assert_eq!(wait(rx), Outcome::Cancelled);
        assert!(b.state().busy.is_empty());
        assert!(b.state().last_error.is_none());
    }

    #[test]
    fn kinds_do_not_supersede_each_other() {
        let b = AppBridge::new();
        let a = b.submit(
            JobKind::Sql,
            "sql",
            None,
            |_| async { Ok(1) },
            |_, _: i32| {},
        );
        let c = b.submit(
            JobKind::Diff,
            "diff",
            None,
            |_| async { Ok(2) },
            |_, _: i32| {},
        );
        assert_eq!(wait(a), Outcome::Applied);
        assert_eq!(wait(c), Outcome::Applied);
    }

    #[test]
    fn failures_are_reported_and_kept_as_last_error() {
        let b = AppBridge::new();
        let rx = b.submit(
            JobKind::Load,
            "x",
            None,
            |_| async { Err::<(), _>(CoreError::NotFound("x".into())) },
            |_, ()| {},
        );
        match wait(rx) {
            Outcome::Failed { error } => assert_eq!(error.code, "E_NOT_FOUND"),
            o => panic!("{o:?}"),
        }
        assert_eq!(b.state().last_error.unwrap().code, "E_NOT_FOUND");
    }

    #[test]
    fn archive_extension() {
        assert!(is_archive(Path::new("/x/a.CORECUT")));
        assert!(!is_archive(Path::new("/x/a.parquet")));
    }

    #[test]
    fn cancelled_job_returning_ok_is_not_applied() {
        let b = AppBridge::new();
        let (tx, rx_gate) = oneshot::channel::<()>();
        let rx = b.submit(
            JobKind::Load,
            "ignoring-cancel",
            None,
            move |_cancel| async move {
                let _ = rx_gate.await;
                Ok("should-not-land")
            },
            |s, v: &str| s.mark(v),
        );
        b.cancel(Some(JobKind::Load));
        let _ = tx.send(());
        assert_eq!(wait(rx), Outcome::Cancelled);
        assert_eq!(b.state().source, None);
    }

    #[test]
    fn export_redacted_preserves_custom_keys() {
        let t = tempfile::tempdir().unwrap();
        let data = t.path().join("tbl");
        corecut_testkit::write_dir(
            &data,
            &[corecut_testkit::GenFile::new(
                "p0.parquet",
                corecut_testkit::parquet_gen::int_file(&(0..400).collect::<Vec<_>>(), 4, 100),
            )],
        );
        let b = AppBridge::new();
        let req = ScanRequest {
            keys: vec!["id".into()],
            ..ScanRequest::default()
        };
        assert_eq!(
            wait(b.scan(data.display().to_string(), req)),
            Outcome::Applied
        );
        let out = t.path().join("redacted.corecut");
        assert_eq!(
            wait(b.export(out.clone(), true, None).unwrap()),
            Outcome::Applied
        );
        let opened = archive::open(&out, DEFAULT_MEM_BUDGET).unwrap();
        assert_eq!(opened.manifest.redaction, "redacted");
        assert_eq!(opened.snapshot.assessment.config.keys.len(), 1);
    }

    #[test]
    fn history_all_dedups_and_ranks_by_waste() {
        let t = tempfile::tempdir().unwrap();
        let hist = t.path().join("hist");
        let a_dir = t.path().join("alpha");
        let b_dir = t.path().join("beta");
        corecut_testkit::write_dir(
            &a_dir,
            &[corecut_testkit::GenFile::new(
                "p0.parquet",
                corecut_testkit::parquet_gen::int_file(&(0..400).collect::<Vec<_>>(), 4, 100),
            )],
        );
        let shuffled: Vec<corecut_testkit::GenFile> = (0..8i64)
            .map(|i| {
                corecut_testkit::GenFile::new(
                    &format!("p{i}.parquet"),
                    corecut_testkit::parquet_gen::int_file(
                        &(0..1000).map(|r| r * 8 + i).collect::<Vec<_>>(),
                        4,
                        1000,
                    ),
                )
            })
            .collect();
        corecut_testkit::write_dir(&b_dir, &shuffled);

        let b = AppBridge::new();
        let req = ScanRequest {
            keys: vec!["id".into()],
            history_dir: Some(hist.display().to_string()),
            ..ScanRequest::default()
        };
        assert_eq!(
            wait(b.scan(a_dir.display().to_string(), req.clone())),
            Outcome::Applied
        );
        assert_eq!(
            wait(b.scan(b_dir.display().to_string(), req)),
            Outcome::Applied
        );

        let ranked = history_all(&hist).unwrap();
        assert_eq!(ranked.len(), 2);
        assert!(ranked[0].label.contains("beta"), "{ranked:?}");
    }

    /// Four Hive partitions of one small file each.
    fn four_partitions(dir: &Path) {
        let files: Vec<corecut_testkit::GenFile> = (0..4)
            .map(|p| {
                corecut_testkit::GenFile::new(
                    &format!("dt=2026-01-0{}/part-0.parquet", p + 1),
                    corecut_testkit::parquet_gen::int_file(&(0..400).collect::<Vec<_>>(), 4, 100),
                )
            })
            .collect();
        corecut_testkit::write_dir(dir, &files);
    }

    fn derived_of(b: &AppBridge) -> Arc<Derived> {
        Arc::clone(lock(&b.state).derived.as_ref().unwrap())
    }

    #[test]
    fn a_scope_seen_before_is_not_derived_again() {
        let t = tempfile::tempdir().unwrap();
        four_partitions(t.path());
        let b = AppBridge::new();
        assert_eq!(
            wait(
                b.open_paths(vec![t.path().to_path_buf()], ScanRequest::default())
                    .unwrap()
            ),
            Outcome::Applied
        );
        let whole = derived_of(&b);
        let a = Scope::Partition(r#"{"dt":"2026-01-01"}"#.into());
        let c = Scope::Partition(r#"{"dt":"2026-01-02"}"#.into());
        b.set_scope(a.clone()).unwrap();
        let first = derived_of(&b);
        assert!(!Arc::ptr_eq(&whole, &first));
        b.set_scope(c.clone()).unwrap();
        let second = derived_of(&b);
        assert!(!Arc::ptr_eq(&first, &second));
        // Back to a partition seen before, and to the whole table: the same
        // reports, derived once.
        b.set_scope(a).unwrap();
        assert!(Arc::ptr_eq(&first, &derived_of(&b)));
        assert_eq!(wait(b.set_scope_async(c)), Outcome::Applied);
        assert!(Arc::ptr_eq(&second, &derived_of(&b)));
        assert_eq!(wait(b.set_scope_async(Scope::All)), Outcome::Applied);
        assert!(Arc::ptr_eq(&whole, &derived_of(&b)));
        // Another archive of the same table derives its own.
        assert_eq!(
            wait(
                b.open_paths(vec![t.path().to_path_buf()], ScanRequest::default())
                    .unwrap()
            ),
            Outcome::Applied
        );
        assert!(!Arc::ptr_eq(&whole, &derived_of(&b)));
    }

    #[test]
    fn the_heat_map_counts_small_files_per_partition_and_time() {
        let t = tempfile::tempdir().unwrap();
        four_partitions(t.path());
        let b = AppBridge::new();
        assert_eq!(
            wait(
                b.open_paths(vec![t.path().to_path_buf()], ScanRequest::default())
                    .unwrap()
            ),
            Outcome::Applied
        );
        let h = b.heat().expect("four partitions of small files");
        assert_eq!(h.partition_count, 4);
        assert_eq!(h.partitions.len(), 4);
        assert!(
            h.partitions.iter().any(|p| p.label == "dt=2026-01-03"),
            "{h:?}"
        );
        assert!(!h.buckets.is_empty() && h.buckets.len() <= HEAT_BUCKETS);
        assert_eq!(h.cells.iter().map(|c| c.files).sum::<u64>(), 4);
        assert!(h.cells.iter().all(|c| c.p < 4 && c.b < h.buckets.len()));
        // One partition in view: nothing to set side by side.
        b.set_scope(Scope::Partition(r#"{"dt":"2026-01-01"}"#.into()))
            .unwrap();
        assert!(b.heat().is_none());
    }
}
