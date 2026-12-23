// The app's single source of truth is the Rust bridge. TSX keeps a parsed
// copy, re-read after every request and whenever the bridge says it changed
// (`follow`), so a stale request can never overwrite a newer view (the
// bridge drops it).

import { announce, Clipboard, computed, signal } from "nsh";
import { Corecut } from "corecut-native";
import { Menu } from "nsh/desktop";
import { t } from "nsh/i18n";
import { saveKeys, savedKeys, savedQueries, saveQueries } from "./prefs";
import type { AutoPlan, ColumnPhysics, ColumnStats, DragItem, Finding, Forensics, FragmentMatrix, PartitionHeat, PlanEffect, Proof, QueryLine, ScanRequest, Scope, SimPlan, State, ViewName } from "./types";

/** The heavy parts last read, by name: kept (the same objects) while their
 *  fingerprint stays, so the views that read only them do no work. */
const parts: Record<string, { fingerprint: string; value: unknown }> = {};

/** The bridge's state: the light part every time, a heavy part only when
 *  it changed (`Corecut.stateLight`, `Corecut.part`). */
function readState(): State {
  const light = JSON.parse(Corecut.stateLight()) as Record<string, unknown> & { parts?: Record<string, string> };
  for (const [name, fingerprint] of Object.entries(light.parts ?? {})) {
    const kept = parts[name];
    if (!kept || kept.fingerprint !== fingerprint) parts[name] = { fingerprint, value: JSON.parse(Corecut.part(name)) };
    light[name] = parts[name].value;
  }
  delete (light as { parts?: unknown }).parts;
  return light as unknown as State;
}

export const state = signal<State>(readState());
/** What the toast says, and the one thing it offers to do (Show in Finder). */
export interface Toast {
  message: string;
  action?: { label: string; run: () => void };
}
export const toast = signal<Toast | null>(null);
export const drawerOpen = signal(false);

/** The advanced scan options; every scan (URI, folder, menu, drop) uses them. */
export const scanOptions = signal<ScanRequest>({ ...state().scan_options });
/** The address bar's text; kept here so that it survives the empty view being drawn again. */
export const address = signal("");
/** The Settings tab shown. */
export type SettingsTab = "general" | "scanning" | "connections" | "privacy";
export const settingsTab = signal<SettingsTab>("general");
/** Asks for Settings: each request opens (or focuses) them. */
export const settingsRequest = signal(0);
/** Opens Settings, at `tab` when given. */
export function openSettings(tab?: SettingsTab) {
  if (tab) settingsTab.set(tab);
  settingsRequest.update((n) => n + 1);
}
/** Whether the sidebar shows. */
export const sidebarOpen = signal(true);
/** The finding the Findings page shows (its rule), `null` for the first. */
export const selectedFinding = signal<string | null>(null);
/** A salt file for redacted exports ("" for a random salt). */
export const saltPath = signal("");

/** The options as the bridge takes them, without the one-off dry run flag unless asked. */
export function scanOptionsJson(dryRun = false): string {
  return JSON.stringify({ ...scanOptions(), dry_run: dryRun });
}

/** Scans `uri` with the current options. */
export function scanUri(uri: string, dryRun = false) {
  return run(Corecut.scan(uri, scanOptionsJson(dryRun)));
}

/** How long a toast stays before it dismisses itself. */
export const TOAST_MS = 6000;
let toastTimer: number | undefined;

/** Shows `message` as a toast that dismisses itself after `TOAST_MS`,
 *  with `action` as its button when given. */
export function notify(message: string, action?: Toast["action"]) {
  toast.set({ message, action });
  // Screen readers hear it too: the toast is not focused.
  try {
    announce(message);
  } catch {
    // No assistive technology bridge (tests).
  }
  if (toastTimer !== undefined) clearTimeout(toastTimer);
  toastTimer = setTimeout(() => {
    toastTimer = undefined;
    toast.set(null);
  }, TOAST_MS);
}

export function refresh() {
  const next: State = readState();
  if (next.revision !== state().revision || next.busy.length > 0 || state().busy.length > 0) state.set(next);
  if (next.busy.length > 0) void follow();
}

/** While a job runs, follows the bridge: wakes as soon as the state
 *  changes, or every 100 ms for the job's progress. A pending native call
 *  keeps the app busy, so none is held while nothing runs. */
let following = false;
async function follow() {
  if (following) return;
  following = true;
  try {
    while (state().busy.length > 0) {
      await Corecut.waitRevision(state().revision, 1000);
      refresh();
    }
  } catch {
    // The bridge is gone (the app quits).
  } finally {
    following = false;
  }
}

/** An error as a sentence: its known headline, then what the core said. */
export function errorText(code: string, message: string): string {
  const known = (t as unknown as (k: string) => string)(`err.${code}`);
  return known.endsWith(`err.${code}`) ? message : `${known} ${message}`;
}

/** Runs a bridge request; its progress shows as the bridge reports it. */
export async function run(request: Promise<string>): Promise<void> {
  refresh();
  try {
    const outcome = JSON.parse(await request);
    // A query's error shows in the evidence pane, not again as a toast.
    const sqlError = drawerOpen() && String(outcome.error?.code ?? "").startsWith("E_SQL");
    if (outcome.outcome === "failed" && !sqlError) notify(errorText(outcome.error.code, outcome.error.message));
  } catch (e) {
    notify(String((e as Error)?.message ?? e));
  } finally {
    refresh();
  }
}

/** Runs a synchronous bridge call, reporting a thrown error. */
export function act(f: () => void) {
  try {
    f();
  } catch (e) {
    notify(String((e as Error)?.message ?? e));
  }
  refresh();
}

export function show(view: ViewName) {
  act(() => Corecut.setView(view));
}

export function cancelAll() {
  Corecut.cancel("all");
  refresh();
}

export const busy = computed(() => state().busy);
// The heavy parts, each its own signal: unchanged, they notify nobody.
export const dataset = computed(() => state().dataset);
export const choices = computed(() => state().scope_choices);
export const projection = computed(() => state().projection);
export const diffReport = computed(() => state().diff);
export const sortable = computed(() => state().sortable_columns);

export const skylineBuckets = signal(256);

/** The scope in view and the snapshot, as a key that only changes with them. */
const scopeKey = computed(() => `${state().snapshot_at_ms ?? ""}|${JSON.stringify(state().scope)}`);
/** The column picked for zone maps. */
const columnKey = computed(() => state().column);

/** The selected column's physics, loaded off the UI thread again only when
 *  the column, the dataset, the scope or the bucket count changes (what it
 *  reads before its first `await`): a newer load supersedes a running one,
 *  and the strip in view stays while the next one loads. */
const physicsLoad = computed(
  async () => {
    const d = dataset();
    const column = columnKey();
    const buckets = skylineBuckets();
    scopeKey();
    if (!d || !column) return null;
    try {
      return JSON.parse(await Corecut.columnView(buckets)) as ColumnPhysics;
    } catch {
      return null;
    }
  },
  { initialValue: null as ColumnPhysics | null },
);
export const physics = computed<ColumnPhysics | null>(() => (dataset() && columnKey() ? physicsLoad() : null));

/** The dataset and scope in view and the keys they are judged by, as a key
 *  (`"none"` without a dataset). */
const viewKey = computed(() => (dataset() ? `${dataset()!.dataset.dataset_id}|${state().opened}|${JSON.stringify(dataset()!.keys.keys)}|${scopeKey()}` : "none"));

/** A report of the scope in view, loaded off the UI thread whenever the
 *  dataset or the scope changes (`null` without a dataset). */
function scopeReport<T>(load: () => Promise<string>) {
  const loaded = computed(
    async () => {
      if (viewKey() === "none") return null;
      try {
        return JSON.parse(await load()) as T | null;
      } catch {
        return null;
      }
    },
    { initialValue: null as T | null },
  );
  return computed<T | null>(() => (dataset() ? loaded() : null));
}

/** Writer cohorts and snapshot anatomy of the scope in view. */
export const forensics = scopeReport<Forensics>(() => Corecut.forensics());
/** The fragment matrix of the scope in view. */
export const matrix = scopeReport<FragmentMatrix>(() => Corecut.matrix());
/** Small files per partition and time bucket in the scope in view. */
export const heat = scopeReport<PartitionHeat>(() => Corecut.heat());

/** The table's queries as typed. */
const queriesKey = computed(() => state().queries);

/** What each query reads now, or what is wrong with it (none without
 *  queries), loaded off the UI thread. The lines in view stay while the next
 *  ones load. */
const linesLoad = computed(
  async () => {
    const none = viewKey() === "none" && !diffReport();
    if (none || queriesKey().trim() === "") return [];
    try {
      return JSON.parse(await Corecut.queryLines()) as QueryLine[];
    } catch {
      return [];
    }
  },
  { initialValue: [] as QueryLine[] },
);
export const queryLines = computed<QueryLine[]>(() => (dataset() || diffReport() ? linesLoad() : []));
/** Some query can be judged. Without one the app checks the layout's health
 *  and recommends no rewrite: nothing says what it would speed up. */
export const hasQueries = computed(() => queryLines().some((l) => l.view !== null));

/** What `plan` does for the queries (`null` when it cannot be worked out). */
export async function effectOf(plan: SimPlan | null): Promise<PlanEffect | null> {
  try {
    return JSON.parse(await Corecut.planEffect(plan ? JSON.stringify(plan) : "")) as PlanEffect;
  } catch {
    return null;
  }
}

/** What the plan in view does for the queries: the app's one payback number
 *  comes from here, for this plan, the recommended and the saved ones. */
const effectKey = computed(() => `${viewKey()}|${queriesKey()}|${JSON.stringify(state().plan)}|${JSON.stringify(state().sample)}`);
const effectLoad = computed(
  async () => {
    effectKey();
    return viewKey() === "none" ? null : effectOf(null);
  },
  { initialValue: null as PlanEffect | null },
);
export const planEffect = computed<PlanEffect | null>(() => (dataset() ? effectLoad() : null));

/** The comparison as a proof for the queries: what the Compare page shows. */
const proofKey = computed(() => `${queriesKey()}|${JSON.stringify(state().diff_paths)}|${state().measured ?? ""}|${state().snapshot_at_ms ?? ""}|${JSON.stringify(state().plan)}`);
const proofLoad = computed(
  async () => {
    proofKey();
    if (!diffReport()) return null;
    try {
      return JSON.parse(await Corecut.proof()) as Proof | null;
    } catch {
      return null;
    }
  },
  { initialValue: null as Proof | null },
);
export const proof = computed<Proof | null>(() => (diffReport() ? proofLoad() : null));

/** What the recommendation is judged by besides the scope in view: the
 *  plan's query and file size. */
const autoKey = computed(() => `${viewKey()}|${queriesKey()}|${state().query_text}|${state().plan.target_file_mb}`);
const autoLoad = computed(
  async () => {
    if (autoKey().startsWith("none|")) return null;
    try {
      return JSON.parse(await Corecut.autoPlan()) as AutoPlan | null;
    } catch {
      return null;
    }
  },
  { initialValue: null as AutoPlan | null },
);
/** The recommended plan for the scope in view (computed off the UI thread);
 *  none without a query to recommend it for. Lance is never sorted. */
export const recommended = computed<AutoPlan | null>(() => {
  const a = dataset() && hasQueries() ? autoLoad() : null;
  if (!a || !isLance()) return a;
  const top = a.top.filter((c) => c.plan.order_by.length === 0);
  return { ...a, top, plan: a.plan && a.plan.order_by.length === 0 ? a.plan : null };
});

/** The dataset in view is a Lance one: it has no sort order, codec or Bloom
 *  filters to plan. */
export const isLance = computed(() => dataset()?.dataset.format === "lance");

/** Whether `a` is the plan in view. */
export function isPlan(a: SimPlan): boolean {
  return JSON.stringify(a) === JSON.stringify(state().plan);
}

/** Loads a recommended plan and shows it on the Fix Plan page. */
export function useRecommended(plan: SimPlan) {
  setPlan(plan);
  show("simulator");
}

/** The query keys the user or the table declared: neither a guess from the
 *  layout nor a column only the queries name. */
export function declaredKeys(): string[] {
  const d = dataset();
  if (!d) return [];
  const saved = savedKeys(d.dataset.dataset_id);
  return saved.length > 0 ? saved : d.keys.keys.filter((k) => k.source !== "inferred" && !fromQueries(k)).map((k) => k.path);
}

/** A key only because a query filters on it. */
export function fromQueries(k: { path: string; source: string }): boolean {
  const d = dataset();
  return !!d && k.source === "declared" && queriesKey().trim() !== "" && !savedKeys(d.dataset.dataset_id).includes(k.path);
}

/** Judges the dataset with `keys` as its query keys and keeps them for it
 *  (an empty list goes back to the table's own keys or its layout). */
export function setKeys(keys: string[]) {
  const d = dataset();
  if (!d) return;
  saveKeys(d.dataset.dataset_id, keys);
  void run(Corecut.setKeys(JSON.stringify(keys)));
}

/** Makes `path` a query key, or stops it being one. */
export function toggleKey(path: string) {
  const current = declaredKeys();
  setKeys(current.includes(path) ? current.filter((k) => k !== path) : [...current, path]);
}

/** The dataset the queries belong to: the one in view, else the one compared. */
function queriesOf(): string | null {
  return dataset()?.dataset.dataset_id ?? diffReport()?.after.dataset.dataset_id ?? null;
}

/** What a table is judged with: the time it was opened, and the queries and keys kept
 *  for it. */
const attemptOf = (id: string) => `${id}|${state().opened}|${savedQueries(id)}|${JSON.stringify(savedKeys(id))}`;
let tried = "";

/** Keeps the queries typed for the table and judges it by them. */
export function setQueries(text: string) {
  const id = queriesOf();
  if (id === null) return;
  saveQueries(id, text);
  tried = attemptOf(id);
  void run(Corecut.setQueries(text, JSON.stringify(savedKeys(id))));
}

/** A table that opens is judged with the queries and keys kept for it
 *  (once each time: a name that matches nothing is not retried). */
export function applySaved() {
  const id = queriesOf();
  if (id === null) {
    tried = "";
    return;
  }
  const d = dataset();
  const keys = savedKeys(id);
  const queries = savedQueries(id);
  const attempt = attemptOf(id);
  if (attempt === tried) return;
  tried = attempt;
  if (queries !== "") {
    void run(Corecut.setQueries(queries, JSON.stringify(keys)));
    return;
  }
  const judged = d ? [...d.keys.keys.filter((k) => k.source === "declared").map((k) => k.path), ...(d.keys.unknown ?? [])] : [];
  if (!d || keys.length === 0 || [...keys].sort().join("\n") === [...judged].sort().join("\n")) return;
  void run(Corecut.setKeys(JSON.stringify(keys)));
}

/** Shows part of the dataset. */
export function setScope(scope: Scope) {
  void run(Corecut.setScopeAsync(JSON.stringify(scope)));
}

export function sameScope(a: Scope, b: Scope): boolean {
  return a.kind === b.kind && ("value" in a ? a.value : null) === ("value" in b ? b.value : null);
}

/** The scope as `--scope` spells it, with a partition's `k=v` label. */
export function scopeLabel(sc: Scope): string {
  switch (sc.kind) {
    case "all":
      return "all";
    case "dirty":
      return "dirty";
    case "partition": {
      const c = state().scope_choices?.partitions.find((p) => sameScope(p.scope, sc));
      return `partition=${c ? c.label : sc.value}`;
    }
    case "writer":
      return `writer=${sc.value}`;
    case "recent_hours":
      return `recent=${sc.value}h`;
  }
}

/** Replaces the simulator's plan. */
export function setPlan(plan: SimPlan) {
  act(() => Corecut.setPlan(JSON.stringify(plan)));
}

/** The dirty files are a small part of a partitioned table: rewrite those only. */
function localized(): boolean {
  const s = state();
  const o = s.dataset;
  if (!o || !o.columns.some((c) => c.intra)) return false;
  const dirty = s.scope_choices?.dirty?.bytes ?? 0;
  return dirty > 0 && dirty < 0.8 * o.totals.active_data_bytes;
}

/** Shows the finding of `rule` on the Findings page. */
export function openFinding(rule: string) {
  selectedFinding.set(rule);
  show("findings");
}

/** The sample a calibration reads: 64 MiB, or the whole dataset when smaller. */
export function sampleMb(): number {
  const b = state().dataset?.totals.active_data_bytes ?? 0;
  return Math.max(1, Math.min(64, Math.ceil(b / (1024 * 1024))));
}

/** A plan that fixes `f`, opened in the simulator. */
export function simulateFix(f: Finding) {
  const s = state();
  const lance = isLance();
  const plan: SimPlan = { ...s.plan, order_by: [], curve: "none", codec: null, bloom: [], rewrite: localized() ? "dirty" : "full" };
  if (f.rule === "R3" && !lance) {
    plan.order_by = (f.columns ?? []).filter((c) => s.sortable_columns.includes(c)).slice(0, 2);
    plan.curve = plan.order_by.length >= 2 ? "z_order" : "none";
  }
  if ((f.rule === "R1" || f.rule === "R2") && !lance) plan.codec = { name: "ZSTD", level: 3 };
  setPlan(plan);
  show("simulator");
}

/** A column in the skyline. */
export function openColumn(path: string) {
  act(() => {
    Corecut.selectColumn(path);
    Corecut.setView("skyline");
  });
}

/** A column sorted in the simulator. */
export function sortBy(path: string) {
  if (isLance()) return;
  setPlan({ ...state().plan, order_by: [path], curve: "none" });
  show("simulator");
}

/** A column's chunks, largest first, in the drawer. */
export function inspectChunks(c: ColumnStats) {
  drawerOpen.set(true);
  void run(
    Corecut.query(
      `SELECT file_id, unit_ordinal, codec, encodings, compressed_bytes, uncompressed_bytes, data_page_plain_ratio\nFROM chunks WHERE field_id = ${c.field_id}\nORDER BY compressed_bytes DESC`,
    ),
  );
}

/** Copies `text` and says so. */
export async function copyText(text: string) {
  const r = await Clipboard.writeText(text);
  notify(r === "failed" ? t("toast.copyFailed") : t("toast.copied"));
}

/** Copies the script of a shuffled copy, for the batches among the queries. */
export async function copyTrainingScript() {
  const plan = { order_by: [], curve: "none", codec: null, bloom: [], target_file_mb: 512, shuffle: true };
  try {
    await copyText(await Corecut.scriptOf(JSON.stringify(plan), "training", ""));
  } catch (e) {
    notify(String((e as Error)?.message ?? e));
  }
}

/** A native context menu at the pointer. */
export function contextMenu(items: { label: string; onSelect: () => void }[]) {
  void Menu.popup(items);
}

/** Scans the open dataset again and compares it with how it was. */
export function rescanAndCompare() {
  void run(Corecut.rescanAndDiff(scanOptionsJson()));
}

/** Whether the evidence pane's find bar (mod+F) is open. */
export const findOpen = signal(false);

/** The column the Compare page follows (a column dropped on it), `null` for all. */
export const diffColumn = signal<string | null>(null);

/** What a drag carries, when it is one of the workbench's own (a column or a partition). */
export function asDragItem(v: unknown): DragItem | null {
  if (!v || typeof v !== "object") return null;
  const o = v as Record<string, unknown>;
  if (o.kind === "column" && typeof o.path === "string" && typeof o.field_id === "number") return { kind: "column", path: o.path, field_id: o.field_id };
  if (o.kind === "partition" && typeof o.value === "string") return { kind: "partition", value: o.value, label: typeof o.label === "string" ? o.label : o.value };
  return null;
}

/** A column as a drag carries it. */
export function columnDrag(c: { path: string; field_id: number }): DragItem {
  return { kind: "column", path: c.path, field_id: c.field_id };
}

/** A partition (its JSON) as a drag carries it. */
export function partitionDrag(value: string, label: string): DragItem {
  return { kind: "partition", value, label };
}

/** A drag let go on the Compare page (or its sidebar entry): a column becomes
 *  the one it follows. */
export function dropOnDiff(v: unknown): boolean {
  const item = asDragItem(v);
  if (item?.kind !== "column") return false;
  diffColumn.set(item.path);
  show("diff");
  return true;
}

/** A drag let go on the scope: a partition becomes the part in view. */
export function dropOnScope(v: unknown): boolean {
  const item = asDragItem(v);
  if (item?.kind !== "partition") return false;
  setScope({ kind: "partition", value: item.value });
  return true;
}

/** Whether the quick switcher (mod+K) is open. */
export const switcherOpen = signal(false);

/** The scope's rewrite, simulated. */
export function simulateScope(scope: Scope) {
  setScope(scope);
  setPlan({ ...state().plan, rewrite: "dirty" });
  show("simulator");
}

export function openEvidence(id: string) {
  drawerOpen.set(true);
  void run(Corecut.evidence(id));
}

// Idle: changes that do not come from a TSX call (paths opened on the
// command line, a second window, tests driving the bridge) show within
// 400 ms. The check compares one number: no state is read, nothing drawn.
setInterval(() => {
  if (Corecut.revision() !== state().revision) refresh();
}, 400);
