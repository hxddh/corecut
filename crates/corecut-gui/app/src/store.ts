// The app's single source of truth is the Rust bridge. TSX keeps a parsed
// copy, re-read after every request and whenever the bridge says it changed
// (`follow`), so a stale request can never overwrite a newer view (the
// bridge drops it).

import { announce, Clipboard, computed, resource, signal } from "nsh";
import { Corecut } from "corecut-native";
import { Menu } from "nsh/desktop";
import { t } from "nsh/i18n";
import { saveKeys, savedKeys } from "./prefs";
import type { ColumnPhysics, ColumnStats, Finding, Forensics, FragmentMatrix, ScanRequest, Scope, SimPlan, State, ViewName } from "./types";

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
export const toast = signal<string | null>(null);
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

/** Shows `message` as a toast that dismisses itself after `TOAST_MS`. */
export function notify(message: string) {
  toast.set(message);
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

/** The selected column's physics: loaded off the UI thread again only when
 *  the column, the dataset, the scope or the bucket count changes. */
const physicsResource = resource(
  () => {
    const d = dataset();
    const column = columnKey();
    if (!d || !column) return "none";
    return `${d.dataset.dataset_id}|${scopeKey()}|${column}|${skylineBuckets()}`;
  },
  async (key) => {
    if (key === "none") return null;
    try {
      return JSON.parse(await Corecut.columnView(skylineBuckets())) as ColumnPhysics;
    } catch {
      return null;
    }
  },
  { initialValue: null as ColumnPhysics | null },
);
export const physics = computed<ColumnPhysics | null>(() => (dataset() && columnKey() ? physicsResource() : null));

/** The dataset and scope in view, as a key (`"none"` without a dataset). */
const viewKey = () => (dataset() ? `${dataset()!.dataset.dataset_id}|${scopeKey()}` : "none");

/** Writer cohorts and snapshot anatomy of the scope in view. */
const forensicsResource = resource(
  viewKey,
  async (key) => (key === "none" ? null : (JSON.parse(await Corecut.forensics()) as Forensics)),
  { initialValue: null as Forensics | null },
);
export const forensics = computed<Forensics | null>(() => (dataset() ? forensicsResource() : null));

/** The fragment matrix of the scope in view. */
const matrixResource = resource(
  viewKey,
  async (key) => (key === "none" ? null : (JSON.parse(await Corecut.matrix()) as FragmentMatrix)),
  { initialValue: null as FragmentMatrix | null },
);
export const matrix = computed<FragmentMatrix | null>(() => (dataset() ? matrixResource() : null));

/** The query keys order is judged on. */
export function queryKeys(): string[] {
  return (dataset()?.keys.keys ?? []).map((k) => k.path);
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
  const current = queryKeys();
  setKeys(current.includes(path) ? current.filter((k) => k !== path) : [...current, path]);
}

let keysTried = "";
/** A dataset that opens is judged with the keys declared for it before
 *  (once per dataset and list: a name that matches nothing is not retried). */
export function applySavedKeys() {
  const d = dataset();
  if (!d) {
    keysTried = "";
    return;
  }
  const saved = savedKeys(d.dataset.dataset_id);
  const judged = [...d.keys.keys.filter((k) => k.source === "declared").map((k) => k.path), ...(d.keys.unknown ?? [])];
  const attempt = `${d.dataset.dataset_id}|${JSON.stringify(saved)}`;
  if (saved.length === 0 || [...saved].sort().join("\n") === [...judged].sort().join("\n") || attempt === keysTried) return;
  keysTried = attempt;
  void run(Corecut.setKeys(JSON.stringify(saved)));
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
  const lance = s.dataset?.dataset.format === "lance";
  const plan: SimPlan = { ...s.plan, order_by: [], curve: "none", codec: null, bloom: [], rewrite: localized() ? "dirty" : "full" };
  if (f.rule === "R3") {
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

/** A native context menu at the pointer. */
export function contextMenu(items: { label: string; onSelect: () => void }[]) {
  void Menu.popup(items);
}

/** Scans the open dataset again and compares it with how it was. */
export function rescanAndCompare() {
  void run(Corecut.rescanAndDiff(scanOptionsJson()));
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
