// Preferences and recent sources, kept on the device by nsh's `Storage` (the
// platform's app data directory; memory in tests).
import { signal, Storage } from "nsh";
import type { ScanRequest } from "./types";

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
}

const KEY = "corecut.prefs.v1";
const MAX_RECENT = 10;
/** Scan options kept across launches; budgets and one-off flags are not. */
const KEPT: (keyof ScanRequest)[] = ["endpoint", "region", "path_style", "anonymous", "profile", "orphan_grace_hours", "skip_orphans"];

export const prefs = signal<Prefs>({ appearance: "system", language: "system", scan: {}, recent: [] });
/** Set once the stored preferences are read. */
export const prefsLoaded = signal(false);

export async function loadPrefs(): Promise<Prefs> {
  try {
    const raw = await Storage.getItem(KEY);
    if (raw) {
      const p = JSON.parse(raw) as Partial<Prefs>;
      prefs.set({
        appearance: p.appearance ?? "system",
        language: p.language ?? "system",
        scan: p.scan ?? {},
        recent: Array.isArray(p.recent) ? p.recent.slice(0, MAX_RECENT) : [],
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
