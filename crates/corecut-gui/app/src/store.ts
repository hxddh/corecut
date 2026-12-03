// The app's single source of truth is the Rust bridge. TSX keeps a parsed
// copy, re-read after every request and polled while requests run, so a
// stale request can never overwrite a newer view (the bridge drops it).

import { computed, signal } from "nsh";
import { Corecut } from "corecut-native";
import type { ColumnPhysics, Forensics, FragmentMatrix, ScanRequest, Scope, State, ViewName } from "./types";

export const state = signal<State>(JSON.parse(Corecut.state()));
export const toast = signal<string | null>(null);
export const drawerOpen = signal(false);

/** The advanced scan options; every scan (URI, folder, menu, drop) uses them. */
export const scanOptions = signal<ScanRequest>({ ...state().scan_options });
/** The address bar's text; kept here so that it survives the empty view being drawn again. */
export const address = signal("");
/** Whether the scan options panel is open. */
export const optionsOpen = signal(false);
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

/** Runs a bridge request, polling progress until it settles. */
export async function run(request: Promise<string>): Promise<void> {
  refresh();
  ensurePolling();
  try {
    const outcome = JSON.parse(await request);
    if (outcome.outcome === "failed") notify(`${outcome.error.code}: ${outcome.error.message}`);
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
  act(() => Corecut.setScope(JSON.stringify(scope)));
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

export function openEvidence(id: string) {
  drawerOpen.set(true);
  void run(Corecut.evidence(id));
}

// Changes that do not come from a TSX call (paths opened on the command line,
// a second window, tests driving the bridge) show within 400 ms.
setInterval(() => {
  if (Corecut.revision() !== state().revision) refresh();
}, 400);
