// The fix plan: a rewrite planned on the left, what it would change on the
// right (files, row groups, bytes, the bytes a query reads and the pruning
// funnel), and the maintenance script that carries it out below.
import { Clipboard, computed, effect, Scroll, signal, Text, View } from "nsh";
import { FunnelChart, RoiChart } from "../charts";
import { DiffView, Input } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { bytes, count, fixed, num, pct, share } from "../format";
import { tk } from "../i18n";
import * as I from "../icons";
import { act, busy, dataset, isPlan, notify, projection, recommended, rescanAndCompare, run, sampleMb, simulateFix, state } from "../store";
import type { Finding, Funnel, QueryShape, SimPlan } from "../types";
import { deletePlan, savedPlans, savePlan } from "../prefs";
import { Badge, Btn, Card, Field, Icon, INPUT, PageHeader, Picker, Segmented, SwitchRow, tip, spin, TYPE } from "../ui";
import { askSavePath, savedToast } from "../report";
import { ColumnChooser } from "./Columns";
import { FIXABLE } from "./Findings";
import { datasetLine } from "./Overview";
import { scopeTitle } from "./ScopeMenu";

const CODECS: (string | null)[] = [null, "ZSTD:3", "ZSTD:9", "SNAPPY", "GZIP:6", "LZ4_RAW", "UNCOMPRESSED"];
const SIZES = [128, 256, 512, 1024];
/** The script dialects each format can use; the first is the default. */
const DIALECTS: Record<string, string[]> = {
  parquet: ["duckdb", "spark"],
  iceberg: ["iceberg", "spark", "trino"],
  lance: ["lance-maintenance"],
};
const DIALECT_TITLE: Record<string, string> = { duckdb: "DuckDB", spark: "Spark SQL", iceberg: "Iceberg (Spark procedures)", trino: "Trino", "lance-maintenance": "Lance (Python)" };
const dialectsOf = (format: string | undefined) => DIALECTS[format ?? "parquet"] ?? DIALECTS.parquet;

function setPlan(change: (p: SimPlan) => SimPlan) {
  const next = change(JSON.parse(JSON.stringify(state().plan)));
  act(() => Corecut.setPlan(JSON.stringify(next)));
}

function toggle(list: string[], c: string) {
  return list.includes(c) ? list.filter((x) => x !== c) : [...list, c];
}

function codecTitle(c: string | null): string {
  if (c === null) return t("sim.keep");
  const [name, level] = c.split(":");
  return level ? t("sim.codecLevel", { name, level }) : name === "UNCOMPRESSED" ? t("sim.uncompressed") : name;
}

/** A before → after figure: the result large, where it came from small. */
function Compare(props: { label: string; before: number; after: number; fmt: (n: number) => string; testID: string; lowerIsBetter?: boolean }) {
  const delta = () => (props.before ? (props.after - props.before) / props.before : 0);
  const good = () => (props.lowerIsBetter === false ? delta() > 0 : delta() < 0);
  return (
    <View testID={props.testID} class="min-w-[140px] flex-1 gap-1 rounded-lg bg-muted/60 p-3">
      <Text class="text-[12px] text-muted-foreground">{props.label}</Text>
      <Text class="text-[20px] font-semibold tabular-nums text-foreground">{props.fmt(props.after)}</Text>
      <View class="flex-row items-center gap-1.5">
        <Text class="text-[12px] tabular-nums text-muted-foreground">{t("sim.from", { v: props.fmt(props.before) })}</Text>
        <If when={Math.abs(delta()) >= 0.0005}>
          <Text class={`text-[12px] font-medium tabular-nums ${good() ? "text-good" : "text-high"}`}>{`${delta() > 0 ? "+" : ""}${(delta() * 100).toFixed(Math.abs(delta()) >= 0.1 ? 0 : 1)}%`}</Text>
        </If>
      </View>
    </View>
  );
}

/** The projection's notes, translated where known. */
const NOTES: Record<string, string> = {
  "secondary ORDER BY columns are assumed unchanged (conservative)": "sim.n.secondary",
  "Lance compaction does not sort; the script re-writes the dataset sorted": "sim.n.lanceSort",
  "the target layout is a single row group: every lookup reads it, so EBSF is 1.000 whatever the order; sorting pays off once the table spans several row groups": "sim.n.single",
  "no --order-by column: scans do not change": "sim.n.noOrder",
  "the target layout scans no fewer bytes": "sim.n.noGain",
  "the table is not partitioned: the partition filter prunes nothing": "sim.n.unpartitioned",
  "Bloom filters and scalar indexes do not prune ranges": "sim.n.ranges",
  "Bloom filters are assumed to have a 1% false-positive rate": "sim.n.bloomFpp",
};
export const note = (n: string) => {
  if (NOTES[n]) return tk(NOTES[n]);
  const page = /^page indexes cover (\d+)% of the key column's bytes/.exec(n);
  if (page) return t("sim.n.pageIndex", { pct: page[1] });
  const pages = /^scalar indexes are modelled at page granularity \((\d+) rows a page\)$/.exec(n);
  if (pages) return t("sim.n.indexPages", { rows: pages[1] });
  const auto = /^no --order-by: the selected partitions are sorted by `(.+)`/.exec(n);
  if (auto) return t("sim.n.autoOrder", { column: auto[1] });
  const noRead = /^sorting by `(.+)` does not reduce what a query on it reads \(the target layout leaves (\d+)% of it to read\)$/.exec(n);
  if (noRead) return t("sim.n.noRead", { column: noRead[1], pct: noRead[2] });
  const opens = /^no sort column: what a query reads does not change; a full scan opens (\d+) files instead of (\d+)$/.exec(n);
  if (opens) return t("sim.n.opens", { after: opens[1], before: opens[2] });
  if (n === "no sort column: what a query reads does not change") return tk("sim.n.noOrder");
  return n;
};

/** What a lookup on the first sort column reads of it, before and after
 *  (inside partitions when there are two or more). */
function leadRead(p: { columns: { sort_position: number | null; ebsf_before: string | null; ebsf_after: string | null; intra_ebsf_before?: string | null; intra_ebsf_after?: string | null; path: string }[] }) {
  const c = p.columns.find((x) => x.sort_position === 0);
  if (!c) return null;
  const b = num(c.intra_ebsf_before ?? null) ?? num(c.ebsf_before);
  const a = num(c.intra_ebsf_after ?? null) ?? num(c.ebsf_after);
  return b === null || a === null ? null : { key: c.path, before: b, after: a };
}

/** An assumption in the app's language, by its key; the core's text otherwise. */
function assumption(a: { key: string; value: string }): string {
  let m: RegExpExecArray | null;
  switch (a.key) {
    case "codec":
      m = /^(.+) → (.+): bytes × ([\d.]+)$/.exec(a.value);
      return m ? t("asm.codec", { from: m[1], to: m[2], factor: m[3] }) : a.value;
    case "sort":
      m = /^`(.+)` sorted/.exec(a.value);
      return m ? t("asm.sort", { column: m[1] }) : a.value;
    case "dictionary":
      m = /saves (\d+)%/.exec(a.value);
      return m ? t("asm.dictionary", { pct: m[1] }) : a.value;
    case "row_spread":
      return t("asm.rowSpread");
    case "bloom_fpp":
      return t("asm.bloomFpp");
    case "lance_page_rows":
      m = /reads (\d+) rows/.exec(a.value);
      return m ? t("asm.lancePage", { rows: m[1] }) : a.value;
    default:
      return a.value;
  }
}

const QUERIES: { op: "point" | "range"; pct: number }[] = [
  { op: "point", pct: 5 },
  { op: "range", pct: 1 },
  { op: "range", pct: 5 },
  { op: "range", pct: 10 },
];

/** The script pane: folded to its header (its actions stay) until opened. */
const scriptOpen = signal(false);

/** A plan untouched: nothing sorted, recoded or indexed. */
function blank(p: SimPlan) {
  return p.order_by.length === 0 && p.codec === null && p.bloom.length === 0 && p.curve === "none";
}

function Suggestions() {
  const fixable = () => (dataset()?.findings ?? []).filter((f: Finding) => FIXABLE.has(f.rule)).slice(0, 3);
  const auto = () => recommended()?.plan ?? null;
  return (
    <If when={blank(state().plan) && (fixable().length > 0 || auto())}>
      <View testID="suggestions" class="mx-6 mb-3 flex-row flex-wrap items-center gap-2 rounded-xl border border-border bg-card px-3 py-2">
        <Icon icon={I.Wrench} size={14} class="text-muted-foreground" />
        <Text class="text-[12px] text-muted-foreground">{t("sim.startFrom")}</Text>
        <If when={auto()}>
          {(p) => <Btn label={t("sim.useRecommended", { plan: recommended()?.top[0]?.summary ?? "" })} variant="primary" size="sm" testID="suggest-auto" onPress={() => setPlan(() => p())} />}
        </If>
        <Each of={fixable()}>
          {(f) => <Btn label={t(`rule.${f().rule}` as "rule.R1")} size="sm" testID={`suggest-${f().rule}`} onPress={() => simulateFix(f())} />}
        </Each>
      </View>
    </If>
  );
}

/** The query as the CLI spells it (`point:user_id,range:ts:5`): several
 *  columns at once, checked by the bridge before it becomes the plan's. */
function QueryEditor() {
  const current = computed(() => state().query_text);
  const draft = signal(current());
  const error = signal<string | null>(null);
  // Another query in the plan (the buttons above, a plan loaded): the text follows.
  effect(() => {
    draft.set(current());
    error.set(null);
  });
  const apply = () => {
    try {
      const q = JSON.parse(Corecut.parseQuery(draft())) as QueryShape;
      error.set(null);
      setPlan((p) => ({ ...p, query: q }));
    } catch (e) {
      error.set(String((e as Error)?.message ?? e));
    }
  };
  return (
    <Field label={t("sim.queryText")} hint={t("sim.queryTextHint")}>
      <View class="flex-row items-center gap-2">
        <Input testID="query-text" placeholder="point:user_id,range:ts:5" value={draft()} onChange={(e: { value: string }) => draft.set(e.value)} onSubmit={apply} class={`flex-1 ${INPUT} h-7 font-mono text-[12px]`} />
        <Btn label={t("sim.queryApply")} size="sm" testID="query-apply" disabled={draft().trim() === current()} onPress={apply} />
      </View>
      <If when={error()}>{(m) => <Text testID="query-error" class="text-[12px] text-high select-text">{m()}</Text>}</If>
    </Field>
  );
}

/** The funnel's query in words: one predicate on the key column, or each named column. */
function funnelTitle(f: Funnel): string {
  const preds = f.query.predicates ?? [];
  if (preds.length > 1) return t("sim.funnelMulti", { query: preds.map((p) => (p.op === "point" ? `${p.column} =` : `${p.column} ~${p.range_pct}%`)).join(" ∧ ") });
  return f.query.op === "point" ? t("sim.funnelPoint", { column: f.column }) : t("sim.funnelRange", { column: f.column, pct: f.query.range_pct });
}

/** The recommended plan and its two runners-up, each a press away. */
function Recommended() {
  const a = () => recommended();
  return (
    <If when={a() && (a()!.top.length > 0 || a()!.reason)}>
      <View testID="auto-plans" class="gap-1.5">
        <Text class="text-[13px] font-semibold text-foreground">{t("sim.autoTitle", { n: a()!.evaluated })}</Text>
        <If when={a()!.top.length > 0} else={<Text testID="auto-reason" class="text-[12px] text-muted-foreground">{a()!.reason ?? ""}</Text>}>
          <View class="flex-row gap-2 border-b border-border pb-1">
            <Text class="flex-1 text-[11px] font-medium text-muted-foreground">{t("sim.h.plan")}</Text>
            <Text class="w-[96px] text-right text-[11px] font-medium text-muted-foreground">{t("sim.h.saved")}</Text>
            <Text class="w-[88px] text-right text-[11px] font-medium text-muted-foreground">{t("sim.h.rewrite")}</Text>
            <Text class="w-[72px] text-right text-[11px] font-medium text-muted-foreground">{t("sim.h.payback")}</Text>
            <View class="w-[64px]" />
          </View>
          <Each of={a()!.top}>
            {(c, i) => (
              <View testID={`auto-plan-${i()}`} class={`flex-row items-center gap-2 rounded-md py-0.5 ${isPlan(c().plan) ? "bg-accent" : ""}`}>
                <Text class="flex-1 text-[12px] text-foreground line-clamp-1" tooltip={tip(c().summary)}>{c().summary}</Text>
                <Text class="w-[96px] text-right text-[12px] tabular-nums text-good">{bytes(c().read_before - c().read_after)}</Text>
                <Text class="w-[88px] text-right text-[12px] tabular-nums text-muted-foreground">{bytes(c().rewrite_bytes)}</Text>
                <Text class="w-[72px] text-right text-[12px] tabular-nums text-muted-foreground">{c().payback_queries !== null ? count(c().payback_queries) : "–"}</Text>
                <View class="w-[64px] flex-row justify-end">
                  <If when={!isPlan(c().plan)} else={<Badge label={t("sim.inUse")} tone="text-good" />}>
                    <Btn label={t("sim.use")} size="sm" variant="ghost" testID={`auto-use-${i()}`} onPress={() => setPlan(() => c().plan)} />
                  </If>
                </View>
              </View>
            )}
          </Each>
          <View testID="auto-assumptions" class="gap-0.5 pt-1">
            <Each of={a()!.assumptions}>{(s) => <Text class="text-[11px] text-muted-foreground">{`· ${s()}`}</Text>}</Each>
          </View>
        </If>
      </View>
    </If>
  );
}

/** Whether the plan's less common options show. */
const moreOptions = signal(false);

function PlanForm() {
  const lance = () => dataset()?.dataset.format === "lance";
  const plan = () => state().plan;
  // Open when the plan already uses one of them.
  const advanced = () =>
    moreOptions() || plan().bloom.length > 0 || plan().rewrite !== "full" || plan().query.op !== "point" || plan().query.partition_filter || (plan().query.predicates ?? []).length > 0;
  return (
    <Card title={t("sim.plan")} class="w-[340px]" testID="plan" pad={false}>
      <Scroll class="flex-1">
        <View class="gap-5 px-4 pb-4">
          <Field label={t("sim.sortBy")} hint={t("sim.sortByHint")}>
            <ColumnChooser
              prefix="order"
              selected={plan().order_by}
              badge={(c) => (plan().order_by.includes(c) ? String(plan().order_by.indexOf(c) + 1) : undefined)}
              onPick={(c) => setPlan((p) => ({ ...p, order_by: toggle(p.order_by, c) }))}
            />
          </Field>
          <If when={plan().order_by.length >= 2}>
            <Field label={t("sim.clustering")} hint={t("sim.clusteringHint")}>
              <Segmented
                items={(["none", "z_order", "hilbert"] as const).map((c) => ({ value: c, label: c === "none" ? t("sim.lexical") : c === "z_order" ? t("sim.zorder") : t("sim.hilbert"), testID: `curve-${c}` }))}
                value={plan().curve}
                onChange={(c) => setPlan((p) => ({ ...p, curve: c }))}
              />
            </Field>
          </If>
          <If when={!lance()}>
            <Field label={t("sim.codec")}>
              <Picker
                testID="codec"
                label={t("sim.codec")}
                items={CODECS.map((c) => ({ value: c ?? "keep", title: codecTitle(c) }))}
                value={plan().codec ? `${plan().codec!.name}${plan().codec!.level !== null ? `:${plan().codec!.level}` : ""}` : "keep"}
                onChange={(v) =>
                  setPlan((p) => ({
                    ...p,
                    codec: v === "keep" ? null : { name: v.split(":")[0], level: v.includes(":") ? Number(v.split(":")[1]) : null },
                  }))
                }
              />
            </Field>
          </If>
          <Field label={t("sim.size")}>
            <Segmented items={SIZES.map((m) => ({ value: m, label: m >= 1024 ? "1 GiB" : `${m} MiB`, testID: `size-${m}` }))} value={plan().target_file_mb} onChange={(m) => setPlan((p) => ({ ...p, target_file_mb: m }))} />
          </Field>
          <Btn
            label={advanced() ? t("sim.lessOptions") : t("sim.moreOptions")}
            icon={advanced() ? I.ChevronDown : I.ChevronRight}
            variant="ghost"
            size="sm"
            testID="plan-more"
            onPress={() => moreOptions.set(!advanced())}
          />
          <If when={lance()}>
            <Text testID="lance-note" class="text-[12px] text-muted-foreground">{t("sim.lanceNote")}</Text>
          </If>
          <If when={advanced()}>
          <If when={!lance()}>
            <Field label={t("sim.bloom")} hint={t("sim.bloomHint")}>
              <ColumnChooser prefix="bloom" selected={plan().bloom} onPick={(c) => setPlan((p) => ({ ...p, bloom: toggle(p.bloom, c) }))} />
            </Field>
          </If>
          <Field label={t("sim.rewrite")} hintTestID="sim-scope" hint={state().scope.kind !== "all" ? t("sim.scopeNote", { scope: scopeTitle(state().scope) }) : t("sim.rewriteHint")}>
            <Segmented
              items={[
                { value: "full" as const, label: state().scope.kind === "all" ? t("sim.rewriteFull") : t("sim.rewriteScope"), testID: "rewrite-full" },
                { value: "dirty" as const, label: t("sim.rewriteDirty"), testID: "rewrite-dirty" },
              ]}
              value={plan().rewrite}
              onChange={(r) => setPlan((p) => ({ ...p, rewrite: r }))}
            />
          </Field>
          <Field label={t("sim.query")} hint={t("sim.queryHint")}>
            <Segmented
              items={QUERIES.map((q) => ({ value: `${q.op}-${q.pct}`, label: q.op === "point" ? t("sim.queryPoint") : t("sim.queryRange", { pct: q.pct }), testID: `query-${q.op}-${q.pct}` }))}
              value={plan().query.op === "point" ? "point-5" : `range-${plan().query.range_pct}`}
              onChange={(v) => {
                const q = QUERIES.find((x) => `${x.op}-${x.pct}` === v)!;
                setPlan((p) => ({ ...p, query: { ...p.query, op: q.op, range_pct: q.pct } }));
              }}
            />
          </Field>
          <SwitchRow label={t("sim.queryPartition")} hint={t("sim.queryPartitionHint")} testID="query-partition" checked={plan().query.partition_filter} onChange={(on) => setPlan((p) => ({ ...p, query: { ...p.query, partition_filter: on } }))} />
          <QueryEditor />
          </If>
        </View>
      </Scroll>
    </Card>
  );
}

/** A plan in a few words: what it sorts, recodes and rewrites. */
export function planName(p: SimPlan): string {
  const parts: string[] = [];
  if (p.order_by.length > 0) parts.push(`${p.curve === "z_order" ? "Z-order" : p.curve === "hilbert" ? "Hilbert" : t("sim.sortShort")} ${p.order_by.join(", ")}`);
  if (p.codec) parts.push(codecTitle(`${p.codec.name}${p.codec.level !== null ? `:${p.codec.level}` : ""}`));
  if (p.bloom.length > 0) parts.push(`Bloom ${p.bloom.join(", ")}`);
  parts.push(p.target_file_mb >= 1024 ? "1 GiB" : `${p.target_file_mb} MiB`);
  if (p.rewrite === "dirty") parts.push(t("sim.rewriteDirty"));
  return parts.join(" · ");
}

/** The saved plans and the current one, side by side. */
function SavedPlans() {
  const id = () => dataset()?.dataset.dataset_id ?? "";
  const list = () => savedPlans(id());
  // Each saved plan projected on the snapshot in view (the scope too).
  type Row = { saved: ReturnType<typeof list>[number]; p: NonNullable<ReturnType<typeof projection>> | null };
  // Projected off the UI thread, again when the projection in view changes
  // (a new scope or snapshot) or the list does.
  const rows = computed(
    async () => {
      projection();
      const plans = list();
      return Promise.all(
        plans.map(async (x): Promise<Row> => {
          try {
            return { saved: x, p: JSON.parse(await Corecut.projectPlan(JSON.stringify(x.plan))) };
          } catch {
            return { saved: x, p: null };
          }
        }),
      );
    },
    { initialValue: [] as Row[] },
  );
  const cur = () => projection();
  return (
    <If when={list().length > 0}>
      <View testID="saved-plans" class="gap-1.5">
        <Text class="text-[13px] font-semibold text-foreground">{t("sim.compareTitle")}</Text>
        <View class="flex-row gap-2 border-b border-border pb-1">
          <Text class="flex-1 text-[11px] font-medium text-muted-foreground">{t("sim.h.plan")}</Text>
          <Text class="w-[64px] text-right text-[11px] font-medium text-muted-foreground">{t("sim.files")}</Text>
          <Text class="w-[80px] text-right text-[11px] font-medium text-muted-foreground">{t("sim.bytes")}</Text>
          <Text class="w-[96px] text-right text-[11px] font-medium text-muted-foreground">{t("sim.scan")}</Text>
          <Text class="w-[72px] text-right text-[11px] font-medium text-muted-foreground">{t("sim.h.payback")}</Text>
          <View class="w-[64px]" />
        </View>
        <If when={cur()}>
          {(c) => (
            <View class="flex-row items-center gap-2 py-0.5">
              <Text class="flex-1 text-[12px] font-medium text-foreground line-clamp-1">{t("sim.current")}</Text>
              <Text class="w-[64px] text-right text-[12px] tabular-nums text-foreground">{count(c().after.files)}</Text>
              <Text class="w-[80px] text-right text-[12px] tabular-nums text-foreground">{bytes(c().after.data_bytes)}</Text>
              <Text class="w-[96px] text-right text-[12px] tabular-nums text-foreground">{c().scan_bytes_after !== null ? bytes(c().scan_bytes_after) : "–"}</Text>
              <Text class="w-[72px] text-right text-[12px] tabular-nums text-foreground">{c().payback_queries !== null ? count(c().payback_queries) : "–"}</Text>
              <View class="w-[64px]" />
            </View>
          )}
        </If>
        <Each of={rows()}>
          {(r, i) => (
            <View testID={`saved-plan-${i()}`} class="flex-row items-center gap-2 py-0.5">
              <Text class="flex-1 text-[12px] text-foreground line-clamp-1" tooltip={tip(r().saved.name)}>{r().saved.name}</Text>
              <Text class="w-[64px] text-right text-[12px] tabular-nums text-muted-foreground">{r().p ? count(r().p!.after.files) : "–"}</Text>
              <Text class="w-[80px] text-right text-[12px] tabular-nums text-muted-foreground">{r().p ? bytes(r().p!.after.data_bytes) : "–"}</Text>
              <Text class="w-[96px] text-right text-[12px] tabular-nums text-muted-foreground">{r().p && r().p!.scan_bytes_after !== null ? bytes(r().p!.scan_bytes_after) : "–"}</Text>
              <Text class="w-[72px] text-right text-[12px] tabular-nums text-muted-foreground">{r().p && r().p!.payback_queries !== null ? count(r().p!.payback_queries) : "–"}</Text>
              <View class="w-[64px] flex-row justify-end gap-0.5">
                <Btn label={t("sim.usePlan")} icon={I.Check} iconOnly variant="ghost" size="sm" testID={`use-plan-${i()}`} onPress={() => setPlan(() => r().saved.plan)} />
                <Btn label={t("sim.deletePlan")} icon={I.X} iconOnly variant="ghost" size="sm" testID={`delete-plan-${i()}`} onPress={() => deletePlan(id(), r().saved.name)} />
              </View>
            </View>
          )}
        </Each>
      </View>
    </If>
  );
}

function Result() {
  const proj = () => projection();
  return (
    <Card title={t("sim.projection")} class="flex-1" testID="projection" pad={false}>
      <If when={proj()} else={<Text class="px-4 pb-4 text-[13px] text-muted-foreground">{t("sim.choose")}</Text>}>
        {(p) => (
          <Scroll class="flex-1">
            <View class="gap-5 px-4 pb-4">
              <View class="flex-row flex-wrap gap-2">
                <Compare testID="cmp-files" label={t("sim.files")} before={p().before.files} after={p().after.files} fmt={count} />
                <Compare testID="cmp-units" label={t("sim.units")} before={p().before.units} after={p().after.units} fmt={count} />
                <Compare testID="cmp-bytes" label={t("sim.bytes")} before={p().before.data_bytes} after={p().after.data_bytes} fmt={bytes} />
                <If when={leadRead(p())}>
                  {(r) => <Compare testID="cmp-scan" label={t("sim.readShare", { key: r().key })} before={r().before} after={r().after} fmt={(v) => pct(v)} />}
                </If>
              </View>
              <Recommended />
              <SavedPlans />
              <View class="gap-1">
                <Text testID="payback" class="text-[13px] font-medium text-foreground">
                  {p().payback_queries !== null ? t("sim.payback", { n: count(p().payback_queries), bytes: bytes(p().rewrite_bytes) }) : note(p().payback_note ?? "")}
                </Text>
                <If when={p().freed.total_bytes > 0}>
                  <Text class="text-[12px] text-muted-foreground">{t("sim.freed", { total: bytes(p().freed.total_bytes), dead: bytes(p().freed.dead_column_bytes), deleted: bytes(p().freed.deleted_row_bytes), orphans: bytes(p().freed.orphan_bytes), historical: bytes(p().freed.historical_bytes) })}</Text>
                </If>
              </View>
              <If when={p().surgical}>
                {(sg) => (
                  <View testID="surgical" class="gap-1.5 rounded-lg border border-border p-3">
                    <Text class="text-[13px] font-medium text-foreground">
                      {t(sg().partitioned ? "sim.surgicalParts" : "sim.surgicalFiles", { n: count(sg().selected.length), of: count(sg().partitions), files: count(sg().selected_files), share: share(sg().share), overlap: share(sg().overlap_removed), deleted: share(sg().deleted_rows_removed) })}
                    </Text>
                    <If when={sg().ranking.length >= 2}>
                      <RoiChart ranking={sg().ranking} selected={sg().selected.length} />
                      <Text class="text-[11px] text-muted-foreground">{t("chart.roiHint")}</Text>
                    </If>
                    <Each of={sg().selected.slice(0, 5)}>
                      {(r) => (
                        <View class="flex-row items-center gap-2">
                          <Text class="flex-1 font-mono text-[12px] text-foreground line-clamp-1">{r().label}</Text>
                          <Text class="text-[12px] tabular-nums text-muted-foreground">{bytes(r().bytes)}</Text>
                          <Text class="w-[80px] text-right text-[12px] tabular-nums text-good" tooltip={tip(t("sim.roiHint"))}>{t("sim.roi", { v: fixed(r().roi, 2) })}</Text>
                        </View>
                      )}
                    </Each>
                  </View>
                )}
              </If>
              <If when={p().funnel}>
                {(f) => (
                  <View testID="funnel" class="gap-2">
                    <View class="flex-row items-center gap-2">
                      <Text class="flex-1 text-[13px] font-semibold text-foreground">{t("sim.funnel", { query: funnelTitle(f()) })}</Text>
                      <View class="flex-row items-center gap-1"><View class="size-2 rounded-full bg-chart-5" /><Text class="text-[11px] text-muted-foreground">{t("sim.now")}</Text></View>
                      <View class="flex-row items-center gap-1"><View class="size-2 rounded-full bg-chart-2" /><Text class="text-[11px] text-muted-foreground">{t("sim.after")}</Text></View>
                    </View>
                    <FunnelChart stages={f().stages} label={(st) => t(`sim.stage.${st}` as "sim.stage.table")} />
                    <Each of={f().stages}>
                      {(st) => (
                        <View testID={`funnel-${st().stage}`} class="flex-row">
                          <Text class="flex-1 text-[12px] text-foreground">{t(`sim.stage.${st().stage}` as "sim.stage.table")}</Text>
                          <Text class="text-[12px] tabular-nums text-muted-foreground">{`${bytes(st().before)} → ${bytes(st().after)}`}</Text>
                        </View>
                      )}
                    </Each>
                    <If when={f().deletes}>
                      {(d) => (
                        <View testID="funnel-deletes" class="flex-row" tooltip={tip(t("sim.deletesHint", { files: count(d().files), bytes: bytes(d().bytes) }))}>
                          <Text class="flex-1 text-[12px] text-foreground">{t("sim.funnelDeletes", { files: count(d().files) })}</Text>
                          <Text class="text-[12px] tabular-nums text-muted-foreground">{`${bytes(d().before)} → ${bytes(d().after)}`}</Text>
                        </View>
                      )}
                    </If>
                    <If when={(f().predicates ?? []).length > 1}>
                      <View testID="funnel-predicates" class="gap-0.5 pl-3">
                        <Each of={f().predicates ?? []}>
                          {(pp) => (
                            <View testID={`funnel-pred-${pp().column}`} class="flex-row">
                              <Text class="flex-1 font-mono text-[12px] text-muted-foreground line-clamp-1">{pp().op === "point" ? t("sim.predPoint", { column: pp().column }) : t("sim.predRange", { column: pp().column, pct: pp().range_pct })}</Text>
                              <Text class="text-[12px] tabular-nums text-muted-foreground">{t("sim.predLeaves", { before: share(pp().zone_maps_before), after: share(pp().zone_maps_after) })}</Text>
                            </View>
                          )}
                        </Each>
                      </View>
                    </If>
                    <Each of={f().notes}>{(n) => <Text class="text-[12px] text-muted-foreground">{note(n())}</Text>}</Each>
                  </View>
                )}
              </If>
              <If when={p().columns.some((c) => c.sort_position !== null || c.bloom)}>
                <View class="gap-1">
                  <Text class="text-[13px] font-semibold text-foreground">{t("sim.columnEffects")}</Text>
                  <Each of={p().columns.filter((c) => c.sort_position !== null || c.bloom)}>
                    {(c) => (
                      <View class="gap-0.5">
                        <View class="flex-row items-center gap-2">
                          <Text class="flex-1 font-mono text-[12px] text-foreground line-clamp-1">{c().path}</Text>
                          <If when={c().bloom}><Badge label={t("sim.bloomBadge")} /></If>
                          <Text class="text-[12px] tabular-nums text-muted-foreground">{t("sim.overlapChange", { before: fixed(c().ebsf_before), after: fixed(c().ebsf_after) })}</Text>
                        </View>
                        <If when={c().intra_ebsf_before != null}>
                          <Text testID={`sim-intra-${c().path}`} class="pl-3 text-[12px] tabular-nums text-muted-foreground">{t("sim.columnIntra", { before: fixed(c().intra_ebsf_before ?? null), after: fixed(c().intra_ebsf_after ?? null) })}</Text>
                        </If>
                      </View>
                    )}
                  </Each>
                </View>
              </If>
              <If when={state().sample}>
                {(s) => <Text testID="sample-report" class="text-[12px] text-muted-foreground">{t("sim.sampled", { rgs: s().sampled_row_groups, files: s().sampled_files, rows: count(s().sample_rows), bytes: bytes(s().sample_wire_bytes) })}</Text>}
              </If>
              <Each of={p().notes.filter((n) => !n.startsWith("surgical rewrite:"))}>
                {(n) => (
                  <View class="flex-row items-start gap-1.5">
                    <Icon icon={I.Info} size={13} class="mt-0.5 text-muted-foreground" />
                    <Text class="flex-1 text-[12px] text-muted-foreground">{note(n())}</Text>
                  </View>
                )}
              </Each>
              <If when={(p().assumptions ?? []).length > 0}>
                <View testID="assumptions" class="gap-1 rounded-lg border border-border p-3">
                  <Text class="text-[12px] font-semibold text-foreground">{t("sim.assumes")}</Text>
                  <Each of={p().assumptions ?? []}>
                    {(a) => (
                      <View class="flex-row items-start gap-2">
                        <Text class="flex-1 text-[12px] text-muted-foreground">{assumption(a())}</Text>
                        <Badge label={a().measured ? t("sim.assumeMeasured") : t("sim.assumed")} tone={a().measured ? "text-good" : "text-muted-foreground"} />
                      </View>
                    )}
                  </Each>
                </View>
              </If>
            </View>
          </Scroll>
        )}
      </If>
    </Card>
  );
}

function ScriptPanel() {
  const dialects = computed(() => dialectsOf(dataset()?.dataset.format));
  const dialect = signal(dialects()[0]);
  // Another dataset: keep the dialect only if its format can use it.
  effect(() => {
    if (!dialects().includes(dialect())) dialect.set(dialects()[0]);
  });
  const table = signal("");
  // Written off the UI thread, again only when what it depends on changes:
  // the dialect, the table, the projection (plan and scope) in view.
  const scriptLoad = computed(
    async () => {
      const [d, tbl] = [dialect(), table()];
      void [state().plan, state().scope, state().snapshot_at_ms];
      try {
        return await Corecut.script(d, tbl);
      } catch (e) {
        return `-- ${String((e as Error)?.message ?? e)}`;
      }
    },
    { initialValue: "" },
  );
  const script = () => scriptLoad();
  // A saved plan's script beside the current one: what changes between them.
  const id = () => dataset()?.dataset.dataset_id ?? "";
  const against = signal<string>("");
  const saved = () => savedPlans(id()).find((p) => p.name === against()) ?? null;
  effect(() => {
    if (against() && !saved()) against.set("");
  });
  const savedScript = computed(
    async () => {
      const sp = saved();
      const [d, tbl] = [dialect(), table()];
      void [state().scope, state().snapshot_at_ms];
      if (!sp) return null;
      try {
        return await Corecut.scriptOf(JSON.stringify(sp.plan), d, tbl);
      } catch (e) {
        return `-- ${String((e as Error)?.message ?? e)}`;
      }
    },
    { initialValue: null as string | null },
  );
  const stats = computed(() => (savedScript() !== null ? DiffView.stats(savedScript()!, script()) : null));
  const saveScript = async () => {
    const lance = dialect() === "lance-maintenance";
    try {
      const path = await askSavePath(`corecut-maintenance.${lance ? "py" : "sql"}`, lance ? { name: "Python", ext: "py" } : { name: "SQL", ext: "sql" });
      if (!path) return;
      const written = await Corecut.writeScript(path, dialect(), table(), "");
      savedToast(t("toast.scriptSaved", { path: written }), written);
    } catch (e) {
      notify(String((e as Error)?.message ?? e));
    }
  };
  const copy = async (text: string) => {
    const r = await Clipboard.writeText(text);
    notify(r === "failed" ? t("toast.copyFailed") : t("toast.copied"));
  };
  return (
    <Card class="mx-6 mb-4 gap-2" testID="script-card" style={scriptOpen() ? { height: 220 } : {}} pad={false}>
      <View class="flex-row items-center gap-2 px-4 pt-3">
        <Btn label={scriptOpen() ? t("sim.collapse") : t("sim.expand")} icon={scriptOpen() ? I.ChevronDown : I.ChevronRight} iconOnly variant="ghost" size="sm" testID="script-toggle" onPress={() => scriptOpen.update((o) => !o)} />
        <Text class="text-[13px] font-semibold text-foreground">{t("sim.script")}</Text>
        <Picker testID="dialect" label={t("sim.dialect")} items={dialects().map((d) => ({ value: d, title: DIALECT_TITLE[d] ?? d }))} value={dialect()} onChange={(d) => dialect.set(d)} size="sm" width={200} />
        <If when={dialect() === "iceberg" || dialect() === "trino"}>
          <Input testID="table" placeholder="catalog.db.table" value={table()} onChange={(e: { value: string }) => table.set(e.value)} class={`w-[180px] ${INPUT} h-7 text-[12px]`} />
        </If>
        <View class="flex-1" />
        <Btn label={t("sim.copyScript")} icon={I.Copy} size="sm" testID="copy-script" onPress={() => void copy(script())} />
        <Btn label={t("sim.saveScript")} icon={I.Download} size="sm" variant="ghost" testID="save-script" onPress={() => void saveScript()} />
        <Btn label={t("sim.copyCli")} size="sm" variant="ghost" testID="copy-cli" tooltip={t("sim.copyCliHint")} onPress={() => void copy(Corecut.repro())} />
        <If when={state().can_rescan}>
          <Btn label={t("diff.rescan")} icon={I.GitCompareArrows} size="sm" variant="ghost" testID="sim-rescan-diff" tooltip={t("sim.rescanHint")} onPress={rescanAndCompare} />
        </If>
      </View>
      <If when={scriptOpen() && savedPlans(id()).length > 0}>
        <View class="flex-row items-center gap-2 px-4">
          <Text class={`${TYPE.caption} text-muted-foreground`}>{t("sim.scriptAgainst")}</Text>
          <Picker
            testID="script-against"
            label={t("sim.scriptAgainst")}
            items={[{ value: "", title: t("sim.scriptAgainstNone") }, ...savedPlans(id()).map((p) => ({ value: p.name, title: p.name }))]}
            value={against()}
            onChange={(v) => against.set(v)}
            size="sm"
            width={220}
          />
          <If when={stats()}>
            {(st) => (
              <Text testID="script-diff-stats" class={`${TYPE.caption} tabular-nums text-muted-foreground`}>
                {st().added + st().deleted === 0 ? t("sim.scriptSame") : t("sim.scriptStats", { added: st().added, deleted: st().deleted, hunks: st().hunks })}
              </Text>
            )}
          </If>
        </View>
      </If>
      <If when={scriptOpen()}>
        <If
          when={saved() && savedScript() !== null}
          else={
            <Scroll class="mx-4 mb-3 flex-1 rounded-lg bg-muted p-3">
              <Text testID="script" class={`${TYPE.mono} leading-5 text-foreground select-text`}>{script()}</Text>
            </Scroll>
          }
        >
          <View testID="script-diff" class="mx-4 mb-3 flex-1 overflow-hidden rounded-lg border border-border">
            <DiffView oldValue={savedScript() ?? ""} newValue={script()} language={dialect() === "lance-maintenance" ? "python" : "sql"} layout="split" fontSize={12} lineHeight={18} contextLines={2} class="flex-1" />
          </View>
        </If>
      </If>
    </Card>
  );
}

export function Simulator() {
  const lance = () => dataset()?.dataset.format === "lance";
  const proj = () => projection();
  const sampling = computed(() => busy().find((b) => b.kind === "sample"));
  return (
    <View testID="page-simulator" class="flex-1">
      <PageHeader
        title={t("nav.simulator")}
        subtitle={datasetLine()}
        actions={
          <View class="flex-row items-center gap-2">
            <If when={proj() && !blank(state().plan)}>
              <Btn label={t("sim.savePlan")} icon={I.Check} size="sm" testID="save-plan" tooltip={t("sim.savePlanHint")} onPress={() => dataset() && savePlan(dataset()!.dataset.dataset_id, planName(state().plan), state().plan)} />
            </If>
            <If when={proj()}>
              <View testID="basis" class={`rounded-md px-2 py-1 ${proj()!.basis === "measured" ? "bg-good" : "bg-muted"}`} tooltip={tip(proj()!.basis === "measured" ? t("sim.measuredHint") : t("sim.estimatedHint"))}>
                <Text class={`text-[11px] font-semibold ${proj()!.basis === "measured" ? "text-background" : "text-muted-foreground"}`}>{proj()!.basis === "measured" ? t("sim.measured") : t("sim.estimated")}</Text>
              </View>
            </If>
            <If
              when={sampling()}
              else={lance() ? null : <Btn label={t("sim.calibrate", { mb: sampleMb() })} icon={I.Gauge} size="sm" testID="sample" tooltip={t("sim.calibrateHint")} onPress={() => void run(Corecut.sample(sampleMb()))} />}
            >
              {(b) => (
                <View class="flex-row items-center gap-2">
                  <Icon icon={I.RefreshCw} size={13} class={`${spin()} text-muted-foreground`} />
                  <Text testID="sample-progress" class="text-[12px] tabular-nums text-muted-foreground">{t("sim.sampling", { requests: count(b().requests), bytes: bytes(b().wire_bytes), secs: (b().elapsed_ms / 1000).toFixed(1) })}</Text>
                  <Btn label={t("common.cancel")} size="sm" testID="sample-cancel" shortcut="corecut::Cancel" onPress={() => act(() => Corecut.cancel("sample"))} />
                </View>
              )}
            </If>
          </View>
        }
      />
      <Suggestions />
      <View class="flex-1 flex-row gap-4 px-6 pb-4">
        <PlanForm />
        <Result />
      </View>
      <ScriptPanel />
    </View>
  );
}

export { num };
