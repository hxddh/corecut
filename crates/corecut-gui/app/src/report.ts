// The diagnosis as a document to hand on (File › Export Report): rendered
// by the core in the app's language, saved where the user says.
import { locale } from "nsh";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { FileDialog } from "nsh/desktop";
import { notify, projection, state } from "./store";
import { revealLabel } from "./ui";
import type { SimPlan } from "./types";

const RULES = ["R1", "R2", "R3", "R4", "R5", "R6", "R7", "R8", "R9", "R10"];
/** The codes of `workload::REASONS` and `prove::INTEGRITY_CODES` in the core. */
const REASONS = ["vector_search", "curve", "no_sort_column", "wide_key", "few_values", "no_min_max", "index_matches", "new_encoding", "shuffled_copy", "unknown_column"];
const INTEGRITY = ["side", "partial_scan", "uncounted_file", "uncounted_deletes", "rows_differ"];
const SEVERITIES = ["low", "medium", "high", "critical"];

/** The report's labels in the app's language: those this language has. */
function labels(): Record<string, string> {
  const tt = t as unknown as (k: string) => string;
  const keys = [
    ...Corecut.reportLabelKeys(),
    ...RULES.flatMap((r) => [`rule.${r}`, `why.${r}`, `fix.${r}`]),
    ...SEVERITIES.map((s) => `severity.${s}`),
    ...REASONS.map((r) => `reason.${r}`),
    ...INTEGRITY.map((r) => `integrity.${r}`),
  ];
  const out: Record<string, string> = { "report.lang": locale() };
  for (const k of keys) {
    const v = tt(k);
    if (!v.endsWith(k)) out[k] = v;
  }
  return out;
}

/** A plan that changes something (the report includes it then). */
function planned(p: SimPlan | undefined): boolean {
  return !!p && (p.order_by.length > 0 || p.codec !== null || p.bloom.length > 0 || p.rewrite === "dirty");
}

const DEFAULT_DIALECT: Record<string, string> = { parquet: "duckdb", iceberg: "iceberg", delta: "spark", lance: "lance-maintenance" };

/** After a file is written: says where, and offers to show it in the file
 *  manager (Finder, File Explorer). */
export function savedToast(message: string, path: string) {
  notify(message, {
    label: revealLabel(),
    run: () => void Corecut.reveal(path).catch((e: unknown) => notify(String((e as Error)?.message ?? e))),
  });
}

/** Asks where with the system's save dialog, `null` when the user cancels. */
export async function askSavePath(fileName: string, filter: { name: string; ext: string }): Promise<string | null> {
  return FileDialog.saveFile({ fileName, filters: [{ name: filter.name, extensions: [filter.ext] }], buttonLabel: t("file.save") });
}

/** Asks where, then writes the comparison as a proof: `html` or `md`. The
 *  queries' values stay out of it. */
export async function exportProof(format: "html" | "md") {
  try {
    const path = await askSavePath(`corecut-proof.${format}`, format === "html" ? { name: "HTML", ext: "html" } : { name: "Markdown", ext: "md" });
    if (!path) return;
    const written = await Corecut.writeProof(path, format, JSON.stringify(labels()));
    savedToast(t("toast.proofSaved", { path: written }), written);
  } catch (e) {
    notify(String((e as Error)?.message ?? e));
  }
}

/** Asks where, then writes the report: `html` or `md`; `scope` the scope in words. */
export async function exportReport(format: "html" | "md", scope: string) {
  const s = state();
  const withPlan = planned(projection()?.plan ?? s.plan);
  const dialect = withPlan ? DEFAULT_DIALECT[s.dataset?.dataset.format ?? "parquet"] ?? "duckdb" : "";
  try {
    const path = await askSavePath(`corecut-report.${format}`, format === "html" ? { name: "HTML", ext: "html" } : { name: "Markdown", ext: "md" });
    if (!path) return;
    const written = await Corecut.writeReport(path, format, JSON.stringify(labels()), scope, withPlan, dialect, "");
    savedToast(t("toast.reportSaved", { path: written }), written);
  } catch (e) {
    notify(String((e as Error)?.message ?? e));
  }
}
