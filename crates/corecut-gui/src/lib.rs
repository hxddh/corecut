//! Corecut desktop workbench: the Rust half of a Native Shell app.
//!
//! TSX (`app/`) imports `corecut-native` and talks to one module, `Corecut`,
//! whose functions take and return JSON. All state lives in [`bridge::AppBridge`]:
//! the views re-read [`Corecut::state`] after every request and poll it while
//! something runs, so a stale request can never overwrite a newer view.

use std::path::PathBuf;
use std::sync::OnceLock;

use nsh_core::file_dialog::{FileFilter, OpenDialog, SaveDialog};
use nsh_core::prelude::*;

pub mod bridge;

use bridge::{AppBridge, JobKind, Outcome, ScanRequest, View};
use corecut_core::sim::SimPlan;

static BRIDGE: OnceLock<AppBridge> = OnceLock::new();

/// The process-wide bridge.
pub fn bridge() -> &'static AppBridge {
    BRIDGE.get_or_init(AppBridge::new)
}

fn outcome_json(o: Result<Outcome, futures::channel::oneshot::Canceled>) -> Result<String, String> {
    match o {
        Ok(o) => serde_json::to_string(&o).map_err(|e| e.to_string()),
        Err(_) => Err("the request was dropped".into()),
    }
}

fn err(e: corecut_core::CoreError) -> String {
    format!("{} ({})", e, e.code())
}

/// The advanced panel's options; an empty string is the defaults.
fn scan_request(json: &str) -> Result<ScanRequest, String> {
    if json.trim().is_empty() {
        return Ok(ScanRequest::default());
    }
    serde_json::from_str(json).map_err(|e| format!("invalid scan options: {e}"))
}

/// A dropped item or a path argument: a `file:` URI is decoded; anything else
/// is a path as it is (`C:/data` and a literal `%2F` stay what they are).
pub fn dropped_path(p: &str) -> PathBuf {
    if p.starts_with("file:") {
        // Not a well-formed URI (`file://C:\data`): the rest is a path.
        corecut_core::location::file_uri_to_path(p).unwrap_or_else(|_| {
            let rest = p
                .strip_prefix("file://")
                .or_else(|| p.strip_prefix("file:"));
            PathBuf::from(rest.unwrap_or(p))
        })
    } else {
        PathBuf::from(p)
    }
}

fn optional_path(p: &str) -> Option<PathBuf> {
    Some(p.trim()).filter(|p| !p.is_empty()).map(PathBuf::from)
}

/// A plan as JSON, "" for none.
fn parse_plan(json: &str) -> Result<Option<SimPlan>, String> {
    if json.trim().is_empty() {
        return Ok(None);
    }
    serde_json::from_str(json)
        .map(Some)
        .map_err(|e| format!("invalid plan: {e}"))
}

/// Writes `bytes` to the absolute `path`; resolves with the path.
fn write_file(path: &str, bytes: &[u8]) -> Result<String, String> {
    let p = PathBuf::from(path);
    if !p.is_absolute() {
        return Err(format!("`{path}` is not an absolute path"));
    }
    std::fs::write(&p, bytes).map_err(|e| format!("{}: {e}", p.display()))?;
    Ok(p.display().to_string())
}

fn kind(s: &str) -> Option<JobKind> {
    match s {
        "load" => Some(JobKind::Load),
        "sample" => Some(JobKind::Sample),
        "diff" => Some(JobKind::Diff),
        "sql" => Some(JobKind::Sql),
        "export" => Some(JobKind::Export),
        "scope" => Some(JobKind::Scope),
        _ => None,
    }
}

/// Corecut's workbench: datasets, views, simulation and evidence.
#[module]
#[derive(Debug)]
pub struct Corecut;

#[module]
impl Corecut {
    /// The Corecut version.
    pub fn version() -> String {
        env!("CARGO_PKG_VERSION").to_string()
    }

    /// The whole workbench state as JSON (see `StateView` in Rust).
    pub fn state() -> String {
        bridge().state_json()
    }

    /// The state without its heavy parts: `parts` names each part's
    /// fingerprint; read a part with [`Corecut::part`] when it changed.
    pub fn state_light() -> String {
        bridge().state_light_json()
    }

    /// One heavy part of the last light state as JSON: dataset, projection,
    /// scope_choices, diff or sortable_columns.
    pub fn part(name: String) -> String {
        bridge().part_json(&name)
    }

    /// A number that changes whenever the state changes.
    pub fn revision() -> f64 {
        bridge().revision() as f64
    }

    /// Resolves once the revision differs from `seen`, after at most
    /// 100 ms while a job runs (to show its progress), and after `idle_ms`
    /// at the latest: the app follows the state without polling it.
    pub async fn wait_revision(seen: f64, idle_ms: f64) -> f64 {
        bridge()
            .wait_revision(seen as u64, idle_ms.clamp(100.0, 60_000.0) as u64)
            .await as f64
    }

    /// Paths given on the command line or in `CORECUT_OPEN` (separated by the OS path separator).
    pub fn initial_paths() -> Vec<String> {
        let mut out: Vec<String> = std::env::args()
            .skip(1)
            .filter(|a| !a.starts_with('-'))
            .collect();
        if let Some(v) = std::env::var_os("CORECUT_OPEN") {
            out.extend(std::env::split_paths(&v).map(|p| p.display().to_string()));
        }
        // An empty argument or `CORECUT_OPEN=""` names nothing to open.
        out.retain(|p| !p.trim().is_empty());
        out
    }

    /// Shows view `name`: overview, findings, columns, partitions, skyline,
    /// simulator, diff, history or forensics.
    pub fn set_view(name: String) -> Result<(), String> {
        let v = match name.as_str() {
            "overview" => View::Overview,
            "findings" => View::Findings,
            "columns" => View::Columns,
            "partitions" => View::Partitions,
            "history" => View::History,
            "skyline" => View::Skyline,
            "simulator" => View::Simulator,
            "diff" => View::Diff,
            "forensics" => View::Forensics,
            _ => return Err(format!("unknown view `{name}`")),
        };
        bridge().set_view(v);
        Ok(())
    }

    /// Opens a `.corecut` archive; resolves with the request's outcome as JSON.
    pub async fn open(path: String) -> Result<String, String> {
        outcome_json(bridge().open(PathBuf::from(path)).await)
    }

    /// Scans a location (local path, s3://, https://) with the advanced
    /// panel's options (JSON `ScanRequest`, "" for the defaults); resolves
    /// with the outcome as JSON. A dry run only records an estimate.
    pub async fn scan(uri: String, options: String) -> Result<String, String> {
        let req = scan_request(&options)?;
        outcome_json(bridge().scan(uri, req).await)
    }

    /// The AWS profiles in `~/.aws/credentials` and `~/.aws/config`.
    pub fn aws_profiles() -> Vec<String> {
        corecut_core::probe::creds::CredentialChain::default().profiles()
    }

    /// Opens dropped or chosen paths: two archives compare, one archive
    /// opens, anything else is scanned with the advanced panel's options.
    pub async fn open_paths(paths: Vec<String>, options: String) -> Result<String, String> {
        let req = scan_request(&options)?;
        let paths: Vec<PathBuf> = paths.iter().map(|p| dropped_path(p)).collect();
        match bridge().open_paths(paths, req) {
            Some(rx) => outcome_json(rx.await),
            None => Err("nothing to open".into()),
        }
    }

    /// Scans the current dataset's location again with the given options.
    pub async fn rescan(options: String) -> Result<String, String> {
        let req = scan_request(&options)?;
        outcome_json(bridge().rescan(req).map_err(err)?.await)
    }

    /// Closes the current snapshot or comparison (back to the empty view).
    pub fn close() {
        bridge().close();
    }

    /// Asks for a `.corecut` file and opens it.
    pub async fn pick_archive() -> Result<String, String> {
        let picked = pick_paths(
            OpenDialog::files()
                .filter(FileFilter::new("Corecut snapshot", ["corecut"]))
                .button_label("Open"),
        )
        .await;
        match picked {
            Ok(Some(paths)) if !paths.is_empty() => {
                outcome_json(bridge().open(paths[0].clone()).await)
            }
            Ok(_) => Ok(r#"{"outcome":"cancelled"}"#.into()),
            Err(e) => Err(e.to_string()),
        }
    }

    /// Asks for a dataset directory and scans it with the panel's options.
    pub async fn pick_folder(options: String) -> Result<String, String> {
        let req = scan_request(&options)?;
        let picked = pick_paths(OpenDialog::folders().button_label("Scan")).await;
        match picked {
            Ok(Some(paths)) if !paths.is_empty() => {
                outcome_json(bridge().scan(paths[0].display().to_string(), req).await)
            }
            Ok(_) => Ok(r#"{"outcome":"cancelled"}"#.into()),
            Err(e) => Err(e.to_string()),
        }
    }

    /// Asks for two `.corecut` files, before then after, and compares them.
    pub async fn pick_diff() -> Result<String, String> {
        let filter = || FileFilter::new("Corecut snapshot", ["corecut"]);
        let before = pick_paths(OpenDialog::files().filter(filter()).button_label("Before")).await;
        let Ok(Some(b)) = before else {
            return Ok(r#"{"outcome":"cancelled"}"#.into());
        };
        let after = pick_paths(OpenDialog::files().filter(filter()).button_label("After")).await;
        let Ok(Some(a)) = after else {
            return Ok(r#"{"outcome":"cancelled"}"#.into());
        };
        match (b.first(), a.first()) {
            (Some(b), Some(a)) => outcome_json(bridge().load_diff(b.clone(), a.clone()).await),
            _ => Ok(r#"{"outcome":"cancelled"}"#.into()),
        }
    }

    /// Compares two archives given as paths, strictly in this order.
    pub async fn compare(before: String, after: String) -> Result<String, String> {
        outcome_json(
            bridge()
                .load_diff(PathBuf::from(before), PathBuf::from(after))
                .await,
        )
    }

    /// Fills one comparison slot: the archive at `path`, or the current
    /// snapshot when `path` is empty.
    pub async fn diff_slot(after: bool, path: String) -> Result<String, String> {
        let p = (!path.is_empty()).then(|| PathBuf::from(path));
        outcome_json(bridge().diff_slot(after, p).await)
    }

    /// Asks for one `.corecut` file and puts it in a comparison slot.
    pub async fn pick_diff_slot(after: bool) -> Result<String, String> {
        let filter = FileFilter::new("Corecut snapshot", ["corecut"]);
        let label = if after { "After" } else { "Before" };
        match pick_paths(OpenDialog::files().filter(filter).button_label(label)).await {
            Ok(Some(p)) => match p.first() {
                Some(p) => outcome_json(bridge().diff_slot(after, Some(p.clone())).await),
                None => Ok(r#"{"outcome":"cancelled"}"#.into()),
            },
            Ok(None) => Ok(r#"{"outcome":"cancelled"}"#.into()),
            Err(e) => Err(e.to_string()),
        }
    }

    /// Scans the current dataset again and compares it with how it was.
    pub async fn rescan_and_diff(options: String) -> Result<String, String> {
        let req = scan_request(&options)?;
        outcome_json(bridge().rescan_and_diff(req).map_err(err)?.await)
    }

    /// Swaps the before and after snapshots of the diff view.
    pub fn swap_diff() {
        bridge().swap_diff();
    }

    /// Asks for a file (a salt for redaction); resolves with its path, or "" when cancelled.
    pub async fn pick_file(title: String) -> Result<String, String> {
        match pick_paths(OpenDialog::files().button_label(title)).await {
            Ok(Some(paths)) => Ok(paths
                .first()
                .map(|p| p.display().to_string())
                .unwrap_or_default()),
            Ok(None) => Ok(String::new()),
            Err(e) => Err(e.to_string()),
        }
    }

    /// Saves the current dataset; `redact` anonymises names, paths and
    /// statistics, with the salt in `salt_path` ("" for a random one).
    pub async fn export(redact: bool, salt_path: String) -> Result<String, String> {
        let picked = pick_save_path(SaveDialog::new().file_name(if redact {
            "redacted.corecut"
        } else {
            "snapshot.corecut"
        }))
        .await;
        match picked {
            Ok(Some(path)) => match bridge().export(path, redact, optional_path(&salt_path)) {
                Ok(rx) => outcome_json(rx.await),
                Err(e) => Err(err(e)),
            },
            Ok(None) => Ok(r#"{"outcome":"cancelled"}"#.into()),
            Err(e) => Err(e.to_string()),
        }
    }

    /// The projection of a plan (JSON `SimPlan`) on the snapshot in view,
    /// without making it the plan.
    pub async fn project_plan(plan: String) -> Result<String, String> {
        let plan: SimPlan =
            serde_json::from_str(&plan).map_err(|e| format!("invalid plan: {e}"))?;
        bridge()
            .off_ui(move || {
                let p = bridge().project(&plan).map_err(err)?;
                serde_json::to_string(&p).map_err(|e| e.to_string())
            })
            .await
    }

    /// The keys of a report's labels (the app passes them translated).
    pub fn report_label_keys() -> Vec<String> {
        use corecut_core::{document::LABELS, sim::coded::WARNINGS};
        let warnings = WARNINGS.iter().map(|(c, _)| format!("warning.{c}"));
        LABELS
            .iter()
            .map(|(k, _)| k.to_string())
            .chain(warnings)
            .collect()
    }

    /// Writes the diagnosis in view as a document to `path` (the app asked
    /// where with `pickSavePath`): `format` md or html, `labels` translated
    /// labels (JSON), `scope` the scope in words ("" for the whole table),
    /// with the plan (and its script in `dialect`, "" for none) when
    /// `with_plan`. Resolves with the path written.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_report(
        path: String,
        format: String,
        labels: String,
        scope: String,
        with_plan: bool,
        dialect: String,
        table: String,
    ) -> Result<String, String> {
        let fmt: corecut_core::document::DocFormat = format.parse().map_err(err)?;
        let labels: std::collections::BTreeMap<String, String> =
            serde_json::from_str(&labels).map_err(|e| format!("invalid labels: {e}"))?;
        bridge()
            .off_ui(move || {
                let doc = bridge()
                    .report_doc(
                        fmt,
                        labels,
                        Some(scope).filter(|s| !s.trim().is_empty()),
                        with_plan,
                        Some(dialect)
                            .filter(|d| !d.is_empty())
                            .map(|d| (d, Some(table).filter(|t| !t.trim().is_empty()))),
                    )
                    .map_err(err)?;
                write_file(&path, doc.as_bytes())
            })
            .await
    }

    /// Writes the maintenance script in `dialect` (`table` for catalog
    /// dialects) to `path`: of the saved plan `plan` (JSON `SimPlan`), or of
    /// the plan in view when `plan` is "". Resolves with the path written.
    pub async fn write_script(
        path: String,
        dialect: String,
        table: String,
        plan: String,
    ) -> Result<String, String> {
        let plan = parse_plan(&plan)?;
        bridge()
            .off_ui(move || {
                let text = bridge()
                    .script_of(plan, &dialect, Some(table).filter(|t| !t.trim().is_empty()))
                    .map_err(err)?;
                write_file(&path, text.as_bytes())
            })
            .await
    }

    /// The maintenance script of a saved plan (JSON `SimPlan`; "" for the
    /// plan in view) on the snapshot in view, in `dialect`.
    pub async fn script_of(plan: String, dialect: String, table: String) -> Result<String, String> {
        let plan = parse_plan(&plan)?;
        bridge()
            .off_ui(move || {
                bridge()
                    .script_of(plan, &dialect, Some(table).filter(|t| !t.trim().is_empty()))
                    .map_err(err)
            })
            .await
    }

    /// Shows the file at `path` selected in the file manager (Finder,
    /// File Explorer): a report or script the app just wrote there.
    pub async fn reveal(path: String) -> Result<(), String> {
        let p = PathBuf::from(&path);
        if !p.is_absolute() {
            return Err(format!("`{path}` is not an absolute path"));
        }
        reveal_path(p).await
    }

    /// Moves a snapshot of the History folder to the trash, where the user
    /// can restore it. Only a `.corecut` file is trashed. Resolves with
    /// where it went when the system says (macOS), else "".
    pub async fn trash_snapshot(path: String) -> Result<String, String> {
        let p = PathBuf::from(&path);
        if !p.is_absolute() || !bridge::is_archive(&p) || !p.is_file() {
            return Err(format!("`{path}` is not a snapshot"));
        }
        match move_to_trash(p).await {
            Ok(Some(to)) => Ok(to.display().to_string()),
            Ok(None) => Ok(String::new()),
            Err(e) => Err(e),
        }
    }

    /// Asks for a folder; resolves with its path, or "" when cancelled.
    pub async fn pick_dir(title: String) -> Result<String, String> {
        match pick_paths(OpenDialog::folders().button_label(title)).await {
            Ok(Some(paths)) => Ok(paths
                .first()
                .map(|p| p.display().to_string())
                .unwrap_or_default()),
            Ok(None) => Ok(String::new()),
            Err(e) => Err(e.to_string()),
        }
    }

    /// The snapshots of the open dataset in the folder `dir`, oldest first
    /// (JSON `HistoryEntry[]`); every dataset's when none is open.
    pub async fn history(dir: String) -> Result<String, String> {
        let id = bridge()
            .current()
            .map(|a| a.snapshot.dataset.meta.dataset_id.clone());
        bridge()
            .off_ui(move || {
                let list =
                    bridge::history(std::path::Path::new(&dir), id.as_deref()).map_err(err)?;
                serde_json::to_string(&list).map_err(|e| e.to_string())
            })
            .await
    }

    /// Latest snapshot per dataset in `dir`, ranked by reclaimable waste
    /// (JSON `RankedDataset[]`).
    pub async fn history_all(dir: String) -> Result<String, String> {
        bridge()
            .off_ui(move || {
                let list = bridge::history_all(std::path::Path::new(&dir)).map_err(err)?;
                serde_json::to_string(&list).map_err(|e| e.to_string())
            })
            .await
    }

    /// Saves the current dataset to `path` (`salt_path` as in [`Corecut::export`]).
    pub async fn export_to(
        path: String,
        redact: bool,
        salt_path: String,
    ) -> Result<String, String> {
        match bridge().export(PathBuf::from(path), redact, optional_path(&salt_path)) {
            Ok(rx) => outcome_json(rx.await),
            Err(e) => Err(err(e)),
        }
    }

    /// Selects the column of the skyline view.
    pub fn select_column(name: String) -> Result<(), String> {
        bridge().select_column(&name).map_err(err)
    }

    /// The selected column's zone-map strip and skyline as JSON (`null` without a column).
    pub async fn column_view(buckets: f64) -> Result<String, String> {
        bridge()
            .off_ui(move || {
                let v = bridge()
                    .column_view(buckets.max(16.0) as usize)
                    .map_err(err)?;
                serde_json::to_string(&v).map_err(|e| e.to_string())
            })
            .await
    }

    /// Sets the relayout plan (JSON `SimPlan`) and computes stage 1 at once.
    pub fn set_plan(plan: String) -> Result<(), String> {
        let p = serde_json::from_str(&plan).map_err(|e| format!("invalid plan: {e}"))?;
        bridge().set_plan(p).map_err(err)
    }

    /// Calibrates the plan by sampling `megabytes` of row groups.
    pub async fn sample(megabytes: f64) -> Result<String, String> {
        match bridge().sample(megabytes.max(1.0) as u64) {
            Ok(rx) => outcome_json(rx.await),
            Err(e) => Err(err(e)),
        }
    }

    /// Cancels the running request of `kind` (load, sample, diff, sql, export), or every one for "all".
    pub fn cancel(kind_name: String) {
        bridge().cancel(kind(&kind_name));
    }

    /// The maintenance script of the current plan in `dialect`.
    pub async fn script(dialect: String, table: String) -> Result<String, String> {
        bridge()
            .off_ui(move || {
                bridge()
                    .script(&dialect, Some(table).filter(|t| !t.is_empty()))
                    .map_err(err)
            })
            .await
    }

    /// The `corecut sim` command reproducing the current plan.
    pub fn repro() -> String {
        bridge().repro_command()
    }

    /// Opens the evidence drawer with the query behind `id` and runs it.
    pub async fn evidence(id: String) -> Result<String, String> {
        match bridge().evidence(Some(id), None) {
            Ok(rx) => outcome_json(rx.await),
            Err(e) => Err(err(e)),
        }
    }

    /// Runs a read-only SQL query in the drawer.
    pub async fn query(sql: String) -> Result<String, String> {
        match bridge().evidence(None, Some(sql)) {
            Ok(rx) => outcome_json(rx.await),
            Err(e) => Err(err(e)),
        }
    }

    /// Closes the evidence drawer.
    pub fn close_drawer() {
        bridge().close_drawer();
    }

    /// Shows part of the dataset: a JSON `Scope` (`{"kind":"dirty"}`,
    /// `{"kind":"partition","value":"{…}"}`, `{"kind":"all"}`, …).
    pub fn set_scope(scope: String) -> Result<(), String> {
        let sc = serde_json::from_str(&scope).map_err(|e| format!("invalid scope: {e}"))?;
        bridge().set_scope(sc).map_err(err)
    }

    /// Shows part of the dataset, computed in the background.
    pub async fn set_scope_async(scope: String) -> Result<String, String> {
        let sc = serde_json::from_str(&scope).map_err(|e| format!("invalid scope: {e}"))?;
        outcome_json(bridge().set_scope_async(sc).await)
    }

    /// Judges the open dataset again with these query keys (a JSON array of
    /// column paths; empty: the table's own, else its layout).
    pub async fn set_keys(keys: String) -> Result<String, String> {
        let keys: Vec<String> =
            serde_json::from_str(&keys).map_err(|e| format!("invalid keys: {e}"))?;
        match bridge().set_keys(keys) {
            Ok(rx) => outcome_json(rx.await),
            Err(e) => Err(err(e)),
        }
    }

    /// Keeps the table's queries (one per line, as typed) and the query keys
    /// declared beside them (a JSON array); judges the dataset again when
    /// the columns they filter on changed.
    pub async fn set_queries(text: String, keys: String) -> Result<String, String> {
        let keys: Vec<String> =
            serde_json::from_str(&keys).map_err(|e| format!("invalid keys: {e}"))?;
        outcome_json(bridge().set_queries(text, keys).await)
    }

    /// What each query reads now, or what is wrong with it (JSON
    /// `QueryLine[]`).
    pub async fn query_lines() -> Result<String, String> {
        bridge()
            .off_ui(|| serde_json::to_string(&bridge().query_lines()).map_err(|e| e.to_string()))
            .await
    }

    /// What a plan (JSON `SimPlan`, "" for the one in view) does for the
    /// queries (JSON `PlanEffect`).
    pub async fn plan_effect(plan: String) -> Result<String, String> {
        let plan = parse_plan(&plan)?;
        bridge()
            .off_ui(move || {
                let e = bridge().plan_effect(plan).map_err(err)?;
                serde_json::to_string(&e).map_err(|e| e.to_string())
            })
            .await
    }

    /// The comparison as a proof for the queries (JSON `Proof`, `null`
    /// without two snapshots).
    pub async fn proof() -> Result<String, String> {
        bridge()
            .off_ui(|| {
                let p = bridge().proof(true).map_err(err)?;
                serde_json::to_string(&p).map_err(|e| e.to_string())
            })
            .await
    }

    /// Uses the measured reads in the file at `path` in the proof ("" for
    /// none).
    pub fn set_measured(path: String) -> Result<(), String> {
        bridge().set_measured(optional_path(&path)).map_err(err)
    }

    /// Writes the proof to `path` as `format` (md or html), its queries'
    /// values left out. Resolves with the path written.
    pub async fn write_proof(
        path: String,
        format: String,
        labels: String,
    ) -> Result<String, String> {
        let fmt: corecut_core::document::DocFormat = format.parse().map_err(err)?;
        let labels: std::collections::BTreeMap<String, String> =
            serde_json::from_str(&labels).map_err(|e| format!("invalid labels: {e}"))?;
        bridge()
            .off_ui(move || {
                let doc = bridge().proof_doc(fmt, &labels).map_err(err)?;
                write_file(&path, doc.as_bytes())
            })
            .await
    }

    /// Writer cohorts, commits and pinned refs of the snapshot in view (JSON, `null` without one).
    pub async fn forensics() -> String {
        bridge()
            .off_ui(|| {
                serde_json::to_string(&bridge().forensics()).unwrap_or_else(|_| "null".into())
            })
            .await
    }

    /// Fragments, deletes, dead bytes and index coverage of the snapshot in view (JSON, `null` without one).
    pub async fn matrix() -> String {
        bridge()
            .off_ui(|| serde_json::to_string(&bridge().matrix()).unwrap_or_else(|_| "null".into()))
            .await
    }

    /// The recommended plan for the snapshot in view, judged by the plan's
    /// query (JSON `AutoPlan` without its projection and script; `null`
    /// without a dataset). Computed once per scope and query.
    pub async fn auto_plan() -> Result<String, String> {
        bridge()
            .off_ui(|| {
                let a = bridge().auto_plan().map_err(err)?;
                let mut v = serde_json::to_value(a.as_deref()).map_err(|e| e.to_string())?;
                if let Some(m) = v.as_object_mut() {
                    // Heavy (a row per column) or shown elsewhere: the plan
                    // in view has its own projection and script.
                    m.remove("projection");
                    m.remove("script");
                }
                Ok(v.to_string())
            })
            .await
    }

    /// A query as the CLI spells it (`point`, `range:5`,
    /// `point:user_id,range:ts:5`, optionally `+partition`), as a JSON
    /// `QueryShape`, checked against the snapshot in view; an error names
    /// what is wrong (an unknown column, say).
    pub fn parse_query(text: String) -> Result<String, String> {
        let q = bridge().parse_query(&text).map_err(err)?;
        serde_json::to_string(&q).map_err(|e| e.to_string())
    }

    /// Writers and partitions over the snapshots of the open dataset in
    /// `dir` (JSON `HistoryTrend`).
    pub async fn history_trend(dir: String) -> Result<String, String> {
        let id = bridge()
            .current()
            .map(|a| a.snapshot.dataset.meta.dataset_id.clone());
        bridge()
            .off_ui(move || {
                let list =
                    bridge::history(std::path::Path::new(&dir), id.as_deref()).map_err(err)?;
                let peeks: Vec<corecut_core::archive::ArchivePeek> =
                    list.into_iter().map(|e| e.peek).collect();
                serde_json::to_string(&corecut_core::attribution::history_trend(&peeks))
                    .map_err(|e| e.to_string())
            })
            .await
    }

    /// Small files per partition per time bucket in view (JSON
    /// `PartitionHeat`, `null` with fewer than two such partitions).
    pub async fn heat() -> String {
        bridge()
            .off_ui(|| serde_json::to_string(&bridge().heat()).unwrap_or_else(|_| "null".into()))
            .await
    }
}

/// The props of [`Icon`].
#[derive(Debug, Clone, PartialEq, Props)]
pub struct IconProps {
    /// The icon: the `data:` URI of an SVG drawn with `currentColor`
    /// (`app/src/icons.ts`).
    pub icon: Prop<SharedString>,
    /// Its width and height in points.
    #[prop(default = 16.0)]
    pub size: Prop<f32>,
    /// What screen readers say for an icon that stands alone; left out, the
    /// icon is decorative and hidden from them.
    pub label: Prop<Option<SharedString>>,
}

/// An icon drawn in the text color around it (`class="text-primary"`).
#[component]
pub fn Icon(props: IconProps) -> impl IntoElement {
    svg(move || nsh_core::element::ImageSrc::from(props.icon.get()))
        .size(move || px(props.size.get()))
        .flex_shrink_0()
        .accessible(move || props.label.get().is_some())
        .accessibility_elements_hidden(move || props.label.get().is_none())
        .role(AccessibilityRole::Image)
        .label(move || props.label.get().unwrap_or_default())
}

#[native_module("corecut-native")]
fn native(registry: &mut Registry) {
    registry.module::<Corecut>();
    registry.register::<Icon>();
}
