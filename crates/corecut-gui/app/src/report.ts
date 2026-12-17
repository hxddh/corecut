// The diagnosis as a document to hand on (File › Export Report): rendered
// by the core in the app's language, saved where the user says.
import { locale } from "nsh";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { notify, projection, state } from "./store";
import type { SimPlan } from "./types";

const RULES = ["R1", "R2", "R3", "R4", "R5", "R6", "R7", "R8", "R9", "R10"];
const SEVERITIES = ["low", "medium", "high", "critical"];

/** The report's labels in the app's language: those this language has. */
function labels(): Record<string, string> {
  const tt = t as unknown as (k: string) => string;
  const keys = [
    ...Corecut.reportLabelKeys(),
    ...RULES.flatMap((r) => [`rule.${r}`, `why.${r}`, `fix.${r}`]),
    ...SEVERITIES.map((s) => `severity.${s}`),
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

const DEFAULT_DIALECT: Record<string, string> = { parquet: "duckdb", iceberg: "spark", lance: "lance-maintenance" };

/** Asks where, then writes the report: `html` or `md`; `scope` the scope in words. */
export async function exportReport(format: "html" | "md", scope: string) {
  const s = state();
  const withPlan = planned(projection()?.plan ?? s.plan);
  const dialect = withPlan ? DEFAULT_DIALECT[s.dataset?.dataset.format ?? "parquet"] ?? "duckdb" : "";
  try {
    const path = await Corecut.exportReport(format, JSON.stringify(labels()), scope, withPlan, dialect, "");
    if (path) notify(t("toast.reportSaved", { path }));
  } catch (e) {
    notify(String((e as Error)?.message ?? e));
  }
}
