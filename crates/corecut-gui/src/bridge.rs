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
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use corecut_core::archive::{self, Archive, DEFAULT_MEM_BUDGET};
use corecut_core::error::{CoreError, ErrorInfo, Result};
use corecut_core::probe::{Budget, ProbeCx, ProbeTelemetry, StoreOptions, reader_for};
use corecut_core::redact::Redactor;
use corecut_core::report::{self, ColumnPhysics};
use corecut_core::rules::RuleConfig;
use corecut_core::scan::{ScanOptions, scan_with};
use corecut_core::sim::sample::{SampleOptions, SampleReport};
use corecut_core::sim::scripts::{Dialect, ScriptOptions};
use corecut_core::sim::{self, Projection, SimPlan};
use corecut_core::sql::{QueryResult, SandboxOptions, SandboxSession};
use corecut_core::{Location, keycodec::KeyKind};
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
    Overview,
    Skyline,
    Simulator,
    Diff,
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
    pub projection: Option<Projection>,
    pub sample: Option<SampleReport>,
    pub diff: Option<report::DiffReport>,
    pub diff_paths: (Option<String>, Option<String>),
    pub busy: Vec<Busy>,
    pub last_error: Option<ErrorInfo>,
    pub drawer: Option<Drawer>,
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
    cancel: CancellationToken,
    label: String,
    started: Instant,
    telemetry: Option<Arc<corecut_core::probe::Telemetry>>,
}

#[derive(Debug)]
struct State {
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
    running: BTreeMap<JobKind, Running>,
    last_error: Option<ErrorInfo>,
    drawer: Option<Drawer>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            revision: 0,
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
            running: BTreeMap::new(),
            last_error: None,
            drawer: None,
        }
    }
}

/// The workbench's state and request runner.
pub struct AppBridge {
    rt: tokio::runtime::Runtime,
    state: Arc<Mutex<State>>,
    generation: AtomicU64,
    store: StoreOptions,
}

impl std::fmt::Debug for AppBridge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppBridge").finish_non_exhaustive()
    }
}

/// What the views read about one column (skyline view).
pub type ColumnView = ColumnPhysics;

fn lock(s: &Mutex<State>) -> MutexGuard<'_, State> {
    s.lock().unwrap_or_else(|e| e.into_inner())
}

fn sortable(a: &Archive) -> Vec<String> {
    a.snapshot
        .assessment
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
            store: StoreOptions::default(),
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
                    cancel: cancel.clone(),
                    label: label.to_string(),
                    started: Instant::now(),
                    telemetry,
                },
            ) {
                prev.cancel.cancel();
            }
            s.revision += 1;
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
                s.revision += 1;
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
    pub fn scan(&self, uri: String, max_requests: Option<u64>) -> oneshot::Receiver<Outcome> {
        let cx_slot: Arc<Mutex<Option<ProbeCx>>> = Arc::new(Mutex::new(None));
        let telemetry = Arc::new(corecut_core::probe::Telemetry::default());
        let store = self.store.clone();
        let u2 = uri.clone();
        let tel2 = Arc::clone(&telemetry);
        self.submit(
            JobKind::Load,
            &format!("Scanning {}", corecut_core::redact::scrub(&uri)),
            Some(telemetry),
            move |cancel| async move {
                let loc = Location::parse(&u2)?;
                let reader = reader_for(&loc, &store)?;
                let mut cx = ProbeCx::new(Budget::new(max_requests, None), cancel);
                cx.telemetry = tel2;
                *cx_slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(cx.clone());
                let out = scan_with(&loc, reader, &ScanOptions::default(), &cx).await?;
                let snap = report::snapshot(out.dataset, &RuleConfig::default(), None);
                let bytes = archive::write(&snap, None)?;
                Ok(Arc::new(archive::read(bytes::Bytes::from(bytes))?))
            },
            move |s, a| s.set_current(a, Some(corecut_core::redact::scrub(&uri))),
        )
    }

    /// Save the current dataset as a `.corecut` (optionally redacted).
    pub fn export(&self, path: PathBuf, redact: bool) -> Result<oneshot::Receiver<Outcome>> {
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
                        Some(Redactor::new(&Redactor::random_salt()?))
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
                                &RuleConfig::default(),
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

    // -- views ---------------------------------------------------------------

    pub fn set_view(&self, v: View) {
        let mut s = lock(&self.state);
        s.view = v;
        s.revision += 1;
    }

    pub fn select_column(&self, column: &str) -> Result<()> {
        let mut s = lock(&self.state);
        let a = s
            .current
            .clone()
            .ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
        if !a
            .snapshot
            .assessment
            .columns
            .iter()
            .any(|c| c.path == column)
        {
            return Err(CoreError::InvalidArgument(format!(
                "unknown column `{column}`"
            )));
        }
        s.column = Some(column.to_string());
        s.revision += 1;
        Ok(())
    }

    /// Zone-map strip and skyline of the selected column.
    pub fn column_view(&self, buckets: usize) -> Result<Option<ColumnView>> {
        let (a, col) = {
            let s = lock(&self.state);
            (s.current.clone(), s.column.clone())
        };
        match (a, col) {
            (Some(a), Some(c)) => {
                let with_values = a.manifest.redaction != "redacted";
                report::column_physics(&a.snapshot, &c, buckets, with_values).map(Some)
            }
            _ => Ok(None),
        }
    }

    /// Stage-1 projection, synchronous (spec: under 30 ms). Clears a stale sample.
    pub fn set_plan(&self, plan: SimPlan) -> Result<()> {
        let a = self
            .current()
            .ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
        let p = sim::project(&a.snapshot, &plan, None)?;
        let mut s = lock(&self.state);
        if let Some(r) = s.running.get(&JobKind::Sample) {
            r.cancel.cancel();
        }
        s.plan = plan;
        s.projection = Some(p);
        s.sample = None;
        s.revision += 1;
        Ok(())
    }

    /// Stage 2 for the current plan.
    pub fn sample(&self, sample_mb: u64) -> Result<oneshot::Receiver<Outcome>> {
        let (a, plan, source) = {
            let s = lock(&self.state);
            (s.current.clone(), s.plan.clone(), s.source.clone())
        };
        let a = a.ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
        let telemetry = Arc::new(corecut_core::probe::Telemetry::default());
        let tel2 = Arc::clone(&telemetry);
        let store = self.store.clone();
        let plan2 = plan.clone();
        Ok(self.submit(
            JobKind::Sample,
            &format!("Sampling {sample_mb} MiB"),
            Some(telemetry),
            move |cancel| async move {
                let loc = Location::parse(&a.snapshot.dataset.meta.location)?;
                let _ = source;
                let reader = reader_for(&loc, &store)?;
                let mut cx = ProbeCx::new(Budget::unlimited(), cancel);
                cx.telemetry = tel2;
                sim::sample::run(
                    &a.snapshot,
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
                // A plan edited while sampling makes the sample stale.
                if s.0.plan == plan {
                    s.0.projection = Some(p);
                    s.0.sample = Some(r);
                }
            },
        ))
    }

    /// A maintenance script for the current plan.
    pub fn script(&self, dialect: &str, table: Option<String>) -> Result<String> {
        let (a, plan, proj) = {
            let s = lock(&self.state);
            (s.current.clone(), s.plan.clone(), s.projection.clone())
        };
        let a = a.ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
        let proj = match proj {
            Some(p) => p,
            None => sim::project(&a.snapshot, &plan, None)?,
        };
        let d: Dialect = dialect.parse()?;
        sim::scripts::emit(
            d,
            &a.snapshot,
            &plan,
            &proj,
            &ScriptOptions {
                table,
                ..ScriptOptions::default()
            },
        )
    }

    /// The CLI command reproducing the current plan.
    pub fn repro_command(&self) -> String {
        let s = lock(&self.state);
        let mut cmd = format!(
            "corecut sim {}",
            s.source.clone().unwrap_or_else(|| "<archive>".into())
        );
        let p = &s.plan;
        if !p.order_by.is_empty() {
            cmd.push_str(&format!(" --order-by {}", p.order_by.join(",")));
        }
        if p.curve != sim::Curve::None {
            cmd.push_str(&format!(
                " --curve {}",
                serde_json::to_value(p.curve)
                    .ok()
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default()
            ));
        }
        if let Some(c) = &p.codec {
            cmd.push_str(&format!(
                " --codec {}:{}",
                c.name.to_ascii_lowercase(),
                c.level.unwrap_or(3)
            ));
        }
        if !p.bloom.is_empty() {
            cmd.push_str(&format!(" --bloom {}", p.bloom.join(",")));
        }
        cmd.push_str(&format!(" --target-file-mb {}", p.target_file_mb));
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

    /// Swap before and after (an explicit user action; nothing else reorders them).
    pub fn swap_diff(&self) {
        let mut s = lock(&self.state);
        let (b, a) = (s.before.take(), s.after.take());
        s.before = a;
        s.after = b;
        if let (Some(b), Some(a)) = (&s.before, &s.after) {
            s.diff = Some(report::diff(&b.archive, &a.archive));
        }
        s.revision += 1;
    }

    // -- evidence --------------------------------------------------------------

    /// Run an evidence query (by id) or a typed one in the drawer.
    pub fn evidence(
        &self,
        id: Option<String>,
        sql: Option<String>,
    ) -> Result<oneshot::Receiver<Outcome>> {
        let a = self
            .current()
            .ok_or_else(|| CoreError::InvalidArgument("no dataset is open".into()))?;
        let (title, text) = match (&id, sql) {
            (Some(i), _) => {
                let ev = a
                    .snapshot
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
            s.revision += 1;
        }
        let q2 = text.clone();
        Ok(self.submit(
            JobKind::Sql,
            "Running evidence SQL",
            None,
            move |_| async move {
                tokio::task::spawn_blocking(move || {
                    let s = SandboxSession::open(&a, SandboxOptions::default())?;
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
        s.drawer = None;
        s.revision += 1;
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
            dataset: s
                .current
                .as_ref()
                .map(|a| report::overview(&a.snapshot, None)),
            source: s.source.clone(),
            column: s.column.clone(),
            sortable_columns: s.current.as_deref().map(sortable).unwrap_or_default(),
            plan: s.plan.clone(),
            projection: s.projection.clone(),
            sample: s.sample.clone(),
            diff: s.diff.clone(),
            diff_paths: (
                s.before.as_ref().map(|x| x.path.display().to_string()),
                s.after.as_ref().map(|x| x.path.display().to_string()),
            ),
            busy: s
                .running
                .iter()
                .map(|(k, r)| {
                    let t: Option<ProbeTelemetry> = r.telemetry.as_ref().map(|t| t.snapshot());
                    Busy {
                        kind: *k,
                        generation: r.generation,
                        label: r.label.clone(),
                        elapsed_ms: r.started.elapsed().as_millis() as u64,
                        requests: t.as_ref().map(|t| t.get + t.list).unwrap_or(0),
                        wire_bytes: t.map(|t| t.wire_bytes).unwrap_or(0),
                    }
                })
                .collect(),
            last_error: s.last_error.clone(),
            drawer: s.drawer.clone(),
        }
    }

    pub fn state_json(&self) -> String {
        serde_json::to_string(&self.state()).unwrap_or_else(|_| "{}".into())
    }

    /// Classify dropped or opened paths: two archives open the diff view,
    /// one archive opens, anything else is scanned.
    pub fn open_paths(&self, paths: Vec<PathBuf>) -> Option<oneshot::Receiver<Outcome>> {
        let archives: Vec<&PathBuf> = paths.iter().filter(|p| is_archive(p)).collect();
        match (archives.as_slice(), paths.first()) {
            ([b, a], _) => Some(self.load_diff((*b).clone(), (*a).clone())),
            ([one], _) => Some(self.open((*one).clone())),
            ([], Some(p)) => Some(self.scan(p.display().to_string(), None)),
            _ => None,
        }
    }
}

impl Default for AppBridge {
    fn default() -> Self {
        Self::new()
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
        s.column = sortable(&a).into_iter().next().or_else(|| {
            a.snapshot
                .assessment
                .columns
                .first()
                .map(|c| c.path.clone())
        });
        s.plan = SimPlan::default();
        s.projection = sim::project(&a.snapshot, &s.plan, None).ok();
        s.sample = None;
        s.drawer = None;
        s.source = source;
        s.current = Some(a);
        s.view = View::Overview;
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
}
