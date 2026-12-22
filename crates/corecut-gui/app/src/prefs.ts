// Preferences and recent sources, kept on the device by nsh's `Storage` (the
// platform's app data directory; memory in tests).
import { setFontScale, signal, Storage } from "nsh";
import type { ScanRequest, SimPlan } from "./types";

export type Appearance = "system" | "light" | "dark" | "paper";
export type Language = "system" | "en" | "zh-CN";

/** A dataset opened before. */
export interface Recent {
  location: string;
  label: string;
  kind: "archive" | "folder" | "uri";
  format: string;
  opened_at_ms: number;
}

export interface Prefs {
  appearance: Appearance;
  language: Language;
  /** The scan options worth keeping (connection and orphan settings). */
  scan: Partial<ScanRequest>;
  recent: Recent[];
  /** Plans saved for each dataset (by its id), at most `MAX_PLANS`. */
  plans: Record<string, SavedPlan[]>;
  /** Query keys declared for each dataset (by its id). */
  keys: Record<string, string[]>;
  /** Queries of each dataset (by its id), one per line. They hold values of
   *  the data, so they stay here: no archive or document gets them. */
  queries: Record<string, string>;
  /** The window's layout as the user left it. */
  layout?: Layout;
  /** The app's text size: the system's, or a scale of its own (Settings). */
  textScale?: number | "system";
}

/** The text sizes Settings offers, as scales of the default. */
export const TEXT_SCALES = [0.9, 1, 1.15, 1.3] as const;

/** The parts of the window the user sizes, shows and hides. */
export interface Layout {
  sidebarWidth: number;
  sidebarOpen: boolean;
  evidenceHeight: number;
}

/** A fix plan kept to compare with others. */
export interface SavedPlan {
  name: string;
  plan: SimPlan;
  saved_at_ms: number;
}

export const MAX_PLANS = 8;

const KEY = "corecut.prefs.v1";
const MAX_RECENT = 10;
/** Scan options kept across launches; budgets and one-off flags are not. */
const KEPT: (keyof ScanRequest)[] = ["endpoint", "region", "path_style", "anonymous", "profile", "orphan_grace_hours", "skip_orphans", "history_dir"];

export const prefs = signal<Prefs>({ appearance: "system", language: "system", scan: {}, recent: [], plans: {}, keys: {}, queries: {} });
/** Set once the stored preferences are read. */
export const prefsLoaded = signal(false);

let loading: Promise<Prefs> | null = null;

/** The stored preferences, read once: later calls share the first read. */
export function loadPrefs(): Promise<Prefs> {
  loading ??= readPrefs();
  return loading;
}

async function readPrefs(): Promise<Prefs> {
  try {
    const raw = await Storage.getItem(KEY);
    if (raw) {
      const p = JSON.parse(raw) as Partial<Prefs>;
      prefs.set({
        appearance: p.appearance ?? "system",
        language: p.language ?? "system",
        scan: p.scan ?? {},
        recent: Array.isArray(p.recent) ? p.recent.slice(0, MAX_RECENT) : [],
        plans: p.plans && typeof p.plans === "object" ? p.plans : {},
        keys: p.keys && typeof p.keys === "object" ? p.keys : {},
        queries: p.queries && typeof p.queries === "object" ? p.queries : {},
        layout: p.layout && typeof p.layout === "object" ? p.layout : undefined,
        textScale: p.textScale === "system" || (typeof p.textScale === "number" && p.textScale > 0 && p.textScale < 3) ? p.textScale : undefined,
      });
    }
  } catch {
    // Unreadable preferences start over.
  }
  prefsLoaded.set(true);
  return prefs();
}

function save() {
  void Storage.setItem(KEY, JSON.stringify(prefs())).catch(() => undefined);
}

export function updatePrefs(change: (p: Prefs) => Prefs) {
  prefs.set(change(prefs()));
  save();
}

/** The kept part of `req`. */
export function keptScan(req: ScanRequest): Partial<ScanRequest> {
  const out: Record<string, unknown> = {};
  for (const k of KEPT) out[k] = req[k];
  return out as Partial<ScanRequest>;
}

function labelOf(location: string): string {
  const parts = location.replace(/[\\/]+$/, "").split(/[\\/]/);
  return parts[parts.length - 1] || location;
}

/** Records a dataset that opened, most recent first. */
export function remember(location: string, kind: Recent["kind"], format: string) {
  updatePrefs((p) => ({
    ...p,
    recent: [
      { location, label: labelOf(location), kind, format, opened_at_ms: Date.now() },
      ...p.recent.filter((r) => r.location !== location),
    ].slice(0, MAX_RECENT),
  }));
}

export function clearRecent() {
  updatePrefs((p) => ({ ...p, recent: [] }));
}

/** The plans saved for `datasetId`. */
export function savedPlans(datasetId: string): SavedPlan[] {
  return prefs().plans[datasetId] ?? [];
}

/** Keeps `plan` for `datasetId` under `name` (replacing one of that name). */
export function savePlan(datasetId: string, name: string, plan: SimPlan) {
  updatePrefs((p) => {
    const kept = (p.plans[datasetId] ?? []).filter((x) => x.name !== name);
    return { ...p, plans: { ...p.plans, [datasetId]: [{ name, plan, saved_at_ms: Date.now() }, ...kept].slice(0, MAX_PLANS) } };
  });
}

export function deletePlan(datasetId: string, name: string) {
  updatePrefs((p) => ({ ...p, plans: { ...p.plans, [datasetId]: (p.plans[datasetId] ?? []).filter((x) => x.name !== name) } }));
}

/** The query keys declared for `datasetId` (empty: none declared). */
export function savedKeys(datasetId: string): string[] {
  return prefs().keys[datasetId] ?? [];
}

/** Keeps the query keys declared for `datasetId` (an empty list forgets them). */
export function saveKeys(datasetId: string, keys: string[]) {
  updatePrefs((p) => {
    const next = { ...p.keys };
    if (keys.length > 0) next[datasetId] = keys;
    else delete next[datasetId];
    return { ...p, keys: next };
  });
}

/** The queries typed for `datasetId`. */
export function savedQueries(datasetId: string): string {
  return prefs().queries[datasetId] ?? "";
}

/** Keeps the queries typed for `datasetId` (an empty text forgets them). */
export function saveQueries(datasetId: string, text: string) {
  if (text === savedQueries(datasetId)) return;
  updatePrefs((p) => {
    const next = { ...p.queries };
    if (text.trim() !== "") next[datasetId] = text;
    else delete next[datasetId];
    return { ...p, queries: next };
  });
}

/** The app's text size: the system's, or a scale of its own (Settings ›
 *  General), at once for every text that allows font scaling. */
export function applyTextScale(scale: number | "system" | undefined) {
  try {
    setFontScale(scale === undefined ? "system" : scale);
  } catch {
    // An invalid scale, or no renderer to tell (tests): the system's.
  }
}

/** Sets the app's text size and keeps it. */
export function setTextScale(scale: number | "system") {
  applyTextScale(scale);
  updatePrefs((p) => ({ ...p, textScale: scale }));
}
