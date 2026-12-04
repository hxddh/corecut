// The app's single source of truth is the Rust bridge. TSX keeps a parsed
// copy, re-read after every request and polled while requests run, so a
// stale request can never overwrite a newer view (the bridge drops it).

import { Clipboard, computed, signal } from "nsh";
import { Corecut } from "corecut-native";
import { Menu } from "nsh/desktop";
import { t } from "nsh/i18n";
import type { ColumnPhysics, ColumnStats, Finding, Forensics, FragmentMatrix, ScanRequest, Scope, SimPlan, State, ViewName } from "./types";

export const state = signal<State>(JSON.parse(Corecut.state()));
export const toast = signal<string | null>(null);
export const drawerOpen = signal(false);

/** The advanced scan options; every scan (URI, folder, menu, drop) uses them. */
export const scanOptions = signal<ScanRequest>({ ...state().scan_options });
/** The address bar's text; kept here so that it survives the empty view being drawn again. */
export const address = signal("");
/** Settings: shown in a sheet where the platform has no windows (the
 *  desktops open a window of their own, `App.tsx`), and the tab. */
export const settingsOpen = signal(false);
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
  if (toastTimer !== undefined) clearTimeout(toastTimer);
  toastTimer = setTimeout(() => {
    toastTimer = undefined;
    toast.set(null);
  }, TOAST_MS);
}

export function refresh() {
  const next: State = JSON.parse(Corecut.state());
  if (next.revision !== state().revision || next.busy.length > 0 || state().busy.length > 0) state.set(next);
}

let timer: number | undefined;

function ensurePolling() {
  if (timer !== undefined) return;
  timer = setInterval(() => {
    refresh();
    if (state().busy.length === 0 && timer !== undefined) {
      clearInterval(timer);
      timer = undefined;
    }
  }, 100);
}

/** An error as a sentence: its known headline, then what the core said. */
export function errorText(code: string, message: string): string {
  const known = (t as unknown as (k: string) => string)(`err.${code}`);
  return known.endsWith(`err.${code}`) ? message : `${known} ${message}`;
}

/** Runs a bridge request, polling progress until it settles. */
export async function run(request: Promise<string>): Promise<void> {
  refresh();
  ensurePolling();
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
export const dataset = computed(() => state().dataset);

export const skylineBuckets = signal(256);

/** The selected column's physics; recomputed when the column or the dataset changes. */
export const physics = computed<ColumnPhysics | null>(() => {
  const s = state();
  if (!s.dataset || !s.column) return null;
  try {
    return JSON.parse(Corecut.columnView(skylineBuckets()));
  } catch {
    return null;
  }
});

/** Writer cohorts and snapshot anatomy of the scope in view. */
export const forensics = computed<Forensics | null>(() => {
  const s = state();
  if (!s.dataset) return null;
  void s.revision;
  return JSON.parse(Corecut.forensics());
});

/** The fragment matrix of the scope in view. */
export const matrix = computed<FragmentMatrix | null>(() => {
  const s = state();
  if (!s.dataset) return null;
  void s.revision;
  return JSON.parse(Corecut.matrix());
});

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

// Changes that do not come from a TSX call (paths opened on the command line,
// a second window, tests driving the bridge) show within 400 ms.
setInterval(() => {
  if (Corecut.revision() !== state().revision) refresh();
}, 400);
