// What the core says in English sentences, in the app's language: warnings,
// reasons, proof notes and the planner's sentences by their
// stable codes. Anything not known shows as the core sent it.
import { locale } from "nsh";
import { t } from "nsh/i18n";
import { tk } from "./i18n";
import { isLance } from "./store";
import type { AutoPlan, Coded, Integrity, QueryView } from "./types";

/** `t(key)`, or `null` when this language has no such key. */
function known(key: string, params: Record<string, string | number> = {}): string | null {
  const v = tk(key, params);
  return v.endsWith(key) ? null : v;
}

/** A rule's name; Lance has fragments where others have row groups. */
export const ruleTitle = (rule: string): string => t(rule === "R4" && isLance() ? "rule.R4.lance" : (`rule.${rule}` as "rule.R1"));

/** A warning's headline by its code (`tests/locales.rs` checks every code
 *  the core emits has one). */
export function warningTitle(code: string): string {
  return known(`warn.${code}`) ?? code;
}

/** What a warning says, by its text's code. One an older version worded has
 *  none: English shows it as sent, another language only its headline. */
export function warningText(message: string, code: Coded | null | undefined): string {
  const params = { ...code?.params };
  if (params.error) params.error = known(`err.${params.error}`)?.replace(/[.。]$/, "") ?? params.error;
  return (code && known(`warning.${code.code}`, params)) || (locale().startsWith("en") ? message : "");
}

/** Why a query has no number. */
export function reasonText(q: Pick<QueryView, "reason" | "reason_code">): string {
  if (!q.reason) return "";
  return (q.reason_code && q.reason_code !== "other" && known(`reason.${q.reason_code}`)) || q.reason;
}

/** What a proof's row and column check has to add. */
export function integrityNotes(i: Integrity): string[] {
  const codes = i.note_codes ?? [];
  if (codes.length === 0) return i.note ? [i.note] : [];
  return codes.map((c) => {
    const side = /^(before|after)\.(.+)$/.exec(c);
    if (!side) return known(`integrity.${c}`) ?? i.note ?? c;
    const why = known(`integrity.${side[2]}`);
    return why ? t("integrity.side", { side: t(`proof.${side[1]}` as "proof.before"), why }) : i.note ?? c;
  });
}

export const basisNote = (n: { code: string; text: string }) => known(`proof.note.${n.code}`) ?? n.text;

/** The planner's query as a condition: `point:id,range:ts:10` is
 *  `id = ? AND ts BETWEEN ? AND ?`. */
function asCondition(q: string): string {
  const parts = q.replace(/\+partition$/, "").split(",").map((p) => /^(point|range):([^:]+)/.exec(p));
  if (parts.some((p) => p === null)) return q;
  return parts.map((p) => (p![1] === "point" ? `${p![2]} = ?` : `${p![2]} BETWEEN ? AND ?`)).join(" AND ");
}

/** What a script cannot do, as `sim/auto.rs` names it. */
const MISSING: Record<string, "note.no_curves" | "note.no_multi_sort" | "note.no_bloom"> = {
  "no space-filling curves": "note.no_curves",
  "no ORDER BY on several columns": "note.no_multi_sort",
  "no Bloom filters": "note.no_bloom",
};

/** Sentences the page already shows in its own words. */
const SHOWN = ["surgical"];

/** A planner's sentence in the app's language, by its code; "" for one the
 *  page already shows. */
export function sentence(text: string | undefined, code: Coded | undefined): string {
  if (!text || (code && SHOWN.includes(code.code))) return "";
  const params = { ...code?.params };
  if (params.query) params.query = asCondition(params.query);
  if (params.missing) params.missing = params.missing.split(", ").map((m) => (MISSING[m] ? t(MISSING[m]) : m)).join(t("common.listSep"));
  return (code && known(`note.${code.code}`, params)) || text;
}

/** Each of `texts` by its code in `codes`, without the empty ones. */
export function sentences(texts: string[], codes: Coded[] | undefined): string[] {
  return texts.map((x, i) => sentence(x, codes?.[i])).filter((x) => x !== "");
}

/** What a recommendation rests on; its sort columns with where each comes
 *  from in the app's language. */
export function assumptionsOf(a: AutoPlan): string[] {
  const columns = a.keys.map((k) => `${k.column} (${tk(`keys.src.${k.source ?? "query"}`)})`).join(t("common.listSep"));
  return sentences(a.assumptions, a.assumption_codes?.map((c) => (c.code === "sort_from" ? { ...c, params: { columns } } : c)));
}
