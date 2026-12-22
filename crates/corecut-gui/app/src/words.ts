// What the core says in English sentences, in the app's language: warnings,
// reasons and proof notes by their stable codes, the planner's notes and
// assumptions by their pattern. Anything not known shows as the core sent it.
import { t } from "nsh/i18n";
import { tk } from "./i18n";
import type { Integrity, QueryView } from "./types";

/** `t(key)`, or `null` when this language has no such key. */
function known(key: string, params: Record<string, string | number> = {}): string | null {
  const v = tk(key, params);
  return v.endsWith(key) ? null : v;
}

/** A warning's headline by its code (`tests/locales.rs` checks every code
 *  the core emits has one); the detail stays as sent. */
export function warningTitle(code: string): string {
  return known(`warn.${code}`) ?? code;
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

const SOURCES: Record<string, string> = {
  "the query": "query",
  declared: "declared",
  "the table's sort order": "sort_order",
  "identifier field": "identifier",
  "a scalar index": "index",
  "the table's clustering": "clustering",
  "the layout": "inferred",
};

/** The planner's query as a condition: `point:id,range:ts:10` is
 *  `id = ? AND ts BETWEEN ? AND ?`. */
function asCondition(q: string): string {
  const parts = q.replace(/\+partition$/, "").split(",").map((p) => /^(point|range|vector):([^:]+)/.exec(p));
  if (parts.some((p) => p === null)) return q;
  return parts.map((p) => (p![1] === "point" ? `${p![2]} = ?` : p![1] === "range" ? `${p![2]} BETWEEN ? AND ?` : `vector(${p![2]})`)).join(" AND ");
}

type Params = (m: string[]) => Record<string, string>;
const by =
  (...names: string[]): Params =>
  (m) =>
    Object.fromEntries(names.map((n, i) => [n, n === "query" ? asCondition(m[i + 1] ?? "") : m[i + 1] ?? ""]));

/** Sentences by pattern: the key that translates one, and what its groups are. */
const SENTENCES: [RegExp, string, Params][] = [
  // Why no plan is recommended.
  [/^no query key is known: .*?(?:, e\.g\. (.+))?$/, "core.noKey", by()],
  [/^the (.+) script cannot sort an? (.+) table: ask for another dialect$/, "core.cannotSort", by("dialect", "format")],
  [/^nothing to maintain: every index covers every row/, "core.nothingToMaintain", by()],
  [/^none of the (\d+) plans tried makes `(.+)` read less: the table is one row group \((.+)\)/, "core.noneOneUnit", by("n", "query", "table")],
  [/^none of the (\d+) plans tried makes `(.+)` read less: the layout already serves it: it reads (.+) of (.+), about one of (\d+) row groups$/, "core.noneServed", by("n", "query", "now", "table", "units")],
  [/^none of the (\d+) plans tried makes `(.+)` read less: the layout already serves it$/, "core.noneServedPlain", by("n", "query")],
  [/^none of the (\d+) plans tried makes `(.+)` read less: the table is too small/, "core.noneSmall", by("n", "query")],
  [/^none of the (\d+) plans tried makes `(.+)` read less: there is nothing to gain: it reads (.+) now and (.+) at best$/, "core.noneGain", by("n", "query", "now", "best")],
  [/^none of the (\d+) plans can be projected for `(.+)`$/, "core.noneProjected", by("n", "query")],
  // What a recommendation assumes.
  [/^the query is `(.+)`: every plan is judged by what it reads/, "core.judgedBy", by("query")],
  [/^sort columns come from (.+)$/, "core.sortFrom", (m) => ({ columns: m[1].replace(/\(([^()]+)\)/g, (all, s: string) => (SOURCES[s] ? `(${tk(`keys.src.${SOURCES[s]}`)})` : all)) })],
  [/^the query's (?:\d+ )?columns are independent/, "core.independent", by()],
  [/^bytes read: whole rows of the data the funnel leaves/, "core.bytesRead", by()],
  [/^ranked by payback .* saving at least (\d+)% of the best saving/, "core.ranked", by("pct")],
  [/^only what the (.+) script carries out: (.+)$/, "core.onlyScript", (m) => ({
    dialect: m[1],
    missing: m[2].replace("no space-filling curves", t("core.noCurves")).replace("no ORDER BY on several columns", t("core.noMultiSort")).replace("no Bloom filters", t("core.noBloom")),
  })],
  [/^Lance is maintained, not sorted/, "core.lanceNotSorted", by()],
  // Notes of a projection.
  [/^the target layout is a single row group/, "sim.n.single", by()],
  [/^every partition ends up as one row group/, "sim.n.singlePartitions", by()],
  [/^not calibrated: how many rows share one value/, "sim.n.skew", by()],
  [/^secondary ORDER BY columns are assumed/, "sim.n.secondary", by()],
  [/^`(.+)` loses the order it has today: .* from (\d+)% to (\d+)% of the data$/, "sim.n.losesOrder", by("column", "before", "after")],
  [/^no --order-by: `(.+)` is the order the data is written in/, "sim.n.keepsOrder", by("column")],
  [/^no --order-by: sorted by the query key `(.+)`, so/, "sim.n.keyOrder", by("column")],
  [/^no --order-by: the selected partitions are sorted by `(.+)`/, "sim.n.autoOrder", by("column")],
  [/^projected as a full rewrite, which is what the script does/, "sim.n.fullRewrite", by()],
  [/^Bloom filters are assumed to have a 1%/, "sim.n.bloomFpp", by()],
  [/^no fragment is small or deleted enough for compact_files/, "sim.n.nothingCompact", by()],
  [/^compact_files rewrites (\d+) of (\d+) fragments/, "sim.n.compacts", by("n", "total")],
  [/^optimize_indices indexes the (\d+) rows an index misses/, "sim.n.optimizes", by("n")],
  [/^an index lookup reads one page of its index/, "sim.n.indexLookup", by()],
  [/^a nearest-neighbour search is counted as/, "sim.n.vectorSearch", by()],
  [/^no index on this column/, "sim.n.noIndex", by()],
  // Assumptions of a projection.
  [/^(.+) → (.+): bytes × ([\d.]+)$/, "asm.codec", by("from", "to", "factor")],
  [/^`(.+)` sorted inside each partition/, "asm.sortPartitions", by("column")],
  [/^`(.+)` sorted/, "asm.sort", by("column")],
  [/^a regained dictionary saves (\d+)% of a PLAIN chunk/, "asm.dictionary", by("pct")],
  [/^rows are spread evenly between/, "asm.rowSpread", by()],
  [/^Bloom filters: 1% false/, "asm.bloomFpp", by()],
];

/** Sentences that only repeat, in the planner's terms, what the page shows
 *  for the queries themselves. */
const SAID = [/^surgical rewrite:/, /^no --order-by column: scans/, /^no sort column:/, /^the target layout scans no fewer/, /^sorting by `.+` does not reduce/, /^Lance compaction does not sort/];

/** A planner's sentence in the app's language; "" for one the page already
 *  answers. */
export function sentence(text: string): string {
  if (SAID.some((r) => r.test(text))) return "";
  for (const [pattern, key, params] of SENTENCES) {
    const m = pattern.exec(text);
    if (m) return tk(key, params(m));
  }
  return text;
}
