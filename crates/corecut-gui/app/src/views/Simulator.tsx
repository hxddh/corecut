// The fix plan: a rewrite planned on the left, what each query would read
// and what else it would change on the right, and the maintenance script
// that carries it out below.
import { Clipboard, computed, effect, Scroll, signal, Text, View } from "nsh";
import { DiffView, Input } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { bytes, count, share } from "../format";
import * as I from "../icons";
import { act, busy, dataset, effectOf, hasQueries, isLance, isPlan, notify, planEffect, projection, recommended, rescanAndCompare, run, sampleMb, simulateFix, state } from "../store";
import type { Finding, PlanEffect, SimPlan } from "../types";
import { deletePlan, savedPlans, savePlan } from "../prefs";
import { Badge, Btn, Card, Field, Icon, INPUT, PageHeader, Picker, Segmented, tip, spin, TYPE, PLAIN } from "../ui";
import { askSavePath, savedToast } from "../report";
import { ColumnChooser } from "./Columns";
import { FIXABLE } from "./Findings";
import { datasetLine } from "./Overview";
import { paysNever, PlanReads } from "./Queries";
import { scopeTitle } from "./ScopeMenu";
import { assumptionsOf, sentence, sentences, ruleTitle } from "../words";

const CODECS: (string | null)[] = [null, "ZSTD:3", "ZSTD:9", "SNAPPY", "GZIP:6", "LZ4_RAW", "UNCOMPRESSED"];
const SIZES = [128, 256, 512, 1024];
/** The script dialects each format can use; the first is the default. */
const DIALECTS: Record<string, string[]> = {
  parquet: ["duckdb"],
  iceberg: ["iceberg"],
  delta: ["spark", "duckdb"],
  lance: ["lance-maintenance"],
};
const DIALECT_TITLE: Record<string, string> = { duckdb: "DuckDB", spark: "Spark SQL", iceberg: "Iceberg (Spark procedures)", "lance-maintenance": "Lance (Python)" };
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

/** The script pane: folded to its header (its actions stay) until opened. */
const scriptOpen = signal(false);

/** A plan untouched: nothing sorted, recoded or indexed. */
function blank(p: SimPlan) {
  return p.order_by.length === 0 && p.codec === null && p.bloom.length === 0 && p.curve === "none";
}

function Suggestions() {
  const fixable = () => (dataset()?.findings ?? []).filter((f: Finding) => FIXABLE.has(f.rule)).slice(0, 3);
  const plan = () => recommended()?.plan ?? null;
  const effect = computed(async () => (plan() ? effectOf(plan()!) : null), { initialValue: null as PlanEffect | null });
  // As on the overview: one that gains these queries nothing is no advice.
  const auto = () => (effect() && !paysNever(effect()) ? plan() : null);
  return (
    <If when={hasQueries() && !isLance() && blank(state().plan) && (fixable().length > 0 || auto())}>
      <View testID="suggestions" class="mx-6 mb-3 flex-row flex-wrap items-center gap-2 rounded-xl border border-border bg-card px-3 py-2">
        <Icon icon={I.Wrench} size={14} class="text-muted-foreground" />
        <Text class="text-[12px] text-muted-foreground">{t("sim.startFrom")}</Text>
        <If when={auto()}>
          {(p) => <Btn label={t("sim.useRecommended", { plan: planSummary(p()) })} variant="primary" size="sm" testID="suggest-auto" onPress={() => setPlan(() => p())} />}
        </If>
        <Each of={fixable()}>
          {(f) => <Btn label={ruleTitle(f().rule)} size="sm" testID={`suggest-${f().rule}`} onPress={() => simulateFix(f())} />}
        </Each>
      </View>
    </If>
  );
}

/** What each of `plans` does for the queries, loaded again when they, the
 *  scope or the snapshot change. */
function effectsOf(plans: () => SimPlan[]) {
  return computed(
    async () => {
      const ps = plans();
      void [state().queries, state().scope, state().snapshot_at_ms];
      return Promise.all(ps.map((p) => effectOf(p)));
    },
    { initialValue: [] as (PlanEffect | null)[] },
  );
}

const HEAD = "text-right text-[11px] font-medium text-muted-foreground";
const NUM = "text-right text-[12px] tabular-nums text-muted-foreground";
const rounds = (e: PlanEffect | null | undefined) => (e && e.payback_queries !== null ? count(e.payback_queries) : "–");

/** The recommended plan and its two runners-up, each a press away. */
function Recommended() {
  const a = () => recommended();
  const effects = effectsOf(() => a()?.top.map((c) => c.plan) ?? []);
  return (
    <If when={!isLance() && a() && (a()!.top.length > 1 || (a()!.top.length === 1 && !blank(state().plan) && !isPlan(a()!.top[0].plan)) || (a()!.top.length === 0 && a()!.reason))}>
      <View testID="auto-plans" class="gap-1.5">
        <Text class="text-[13px] font-semibold text-foreground">{t("sim.autoTitle", { n: a()!.evaluated })}</Text>
        <If when={a()!.top.length > 0} else={<Text testID="auto-reason" class="text-[12px] text-muted-foreground">{sentence(a()!.reason, a()!.reason_code)}</Text>}>
          <View class="flex-row gap-2 border-b border-border pb-1">
            <Text class="flex-1 text-[11px] font-medium text-muted-foreground">{t("sim.h.plan")}</Text>
            <Text class={`w-[80px] ${HEAD}`}>{t("sim.h.saved")}</Text>
            <Text class={`w-[80px] ${HEAD}`}>{t("sim.h.rewrite")}</Text>
            <Text class={`w-[72px] ${HEAD}`}>{t("sim.h.payback")}</Text>
            <View class="w-[64px]" />
          </View>
          <Each of={a()!.top}>
            {(c, i) => (
              <View testID={`auto-plan-${i()}`} class={`flex-row items-center gap-2 rounded-md py-0.5 ${isPlan(c().plan) ? "bg-accent" : ""}`}>
                <Text class="flex-1 text-[12px] text-foreground line-clamp-1" tooltip={tip(planSummary(c().plan))}>{planSummary(c().plan)}</Text>
                <Text class={`w-[80px] ${NUM}`}>{effects()[i()] ? bytes(effects()[i()]!.saved_bytes) : "–"}</Text>
                <Text class={`w-[80px] ${NUM}`}>{bytes(c().rewrite_bytes)}</Text>
                <Text class={`w-[72px] ${NUM}`}>{rounds(effects()[i()])}</Text>
                <View class="w-[64px] flex-row justify-end">
                  <If when={!isPlan(c().plan)} else={<Badge label={t("sim.inUse")} tone="text-good" />}>
                    <Btn label={t("sim.use")} size="sm" variant="ghost" testID={`auto-use-${i()}`} onPress={() => setPlan(() => c().plan)} />
                  </If>
                </View>
              </View>
            )}
          </Each>
          <View testID="auto-assumptions" class="gap-0.5 pt-1">
            <Each of={assumptionsOf(a()!)}>{(s) => <Text class="text-[11px] text-muted-foreground">{`· ${s()}`}</Text>}</Each>
          </View>
        </If>
      </View>
    </If>
  );
}

/** Whether the plan's less common options show. */
const moreOptions = signal(false);

/** With no column chosen, the query key the rewrite sorts by, and why in words. */
function defaultOrder(): { columns: string[]; why: string } | null {
  const p = projection();
  const i = state().plan.order_by.length > 0 ? -1 : p?.note_codes?.findIndex((c) => c?.code === "key_order") ?? -1;
  return i >= 0 ? { columns: [p!.note_codes![i].params!.column], why: sentence(p!.notes[i], p!.note_codes![i]) } : null;
}

function PlanForm() {
  const lance = isLance;
  const plan = () => state().plan;
  // Open when the plan already uses one of them.
  const advanced = () => moreOptions() || plan().bloom.length > 0 || plan().rewrite !== "full";
  return (
    <Card title={t("sim.plan")} class="w-[320px]" testID="plan" pad={false}>
      <Scroll class="flex-1">
        <View class="gap-5 px-4 pb-4">
          <If when={lance()}>
            <Text testID="lance-note" class="text-[13px] leading-5 text-foreground">{t("sim.lanceNote")}</Text>
          </If>
          <If when={!lance()}>
          <Field label={t("sim.sortBy")} hint={defaultOrder()?.why ?? t("sim.sortByHint")}>
            <ColumnChooser
              prefix="order"
              selected={defaultOrder()?.columns ?? plan().order_by}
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
          <If when={lance() && state().scope.kind !== "all"}>
            <Text testID="sim-scope" class="text-[12px] text-muted-foreground">{t("sim.scopeNote", { scope: scopeTitle(state().scope) })}</Text>
          </If>
          <If when={!lance()}>
            <Btn
              label={advanced() ? t("sim.lessOptions") : t("sim.moreOptions")}
              icon={advanced() ? I.ChevronDown : I.ChevronRight}
              variant="ghost"
              size="sm"
              testID="plan-more"
              onPress={() => moreOptions.set(!advanced())}
            />
          </If>
          <If when={!lance() && advanced()}>
            <Field label={t("sim.bloom")} hint={t("sim.bloomHint")}>
              <ColumnChooser prefix="bloom" selected={plan().bloom} onPick={(c) => setPlan((p) => ({ ...p, bloom: toggle(p.bloom, c) }))} />
            </Field>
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

/** The plan as the pages name it: Lance has only one kind. */
export const planSummary = (p: SimPlan) => (isLance() ? t("sim.lancePlan") : planName(p));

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
  const effects = effectsOf(() => list().map((x) => x.plan));
  return (
    <If when={list().length > 0}>
      <View testID="saved-plans" class="gap-1.5">
        <Text class="text-[13px] font-semibold text-foreground">{t("sim.compareTitle")}</Text>
        <View class="flex-row gap-2 border-b border-border pb-1">
          <Text class="flex-1 text-[11px] font-medium text-muted-foreground">{t("sim.h.plan")}</Text>
          <Text class="w-[64px] text-right text-[11px] font-medium text-muted-foreground">{t("sim.files")}</Text>
          <Text class="w-[80px] text-right text-[11px] font-medium text-muted-foreground">{t("sim.bytes")}</Text>
          <Text class={`w-[80px] ${HEAD}`}>{t("sim.h.saved")}</Text>
          <Text class="w-[72px] text-right text-[11px] font-medium text-muted-foreground">{t("sim.h.payback")}</Text>
          <View class="w-[64px]" />
        </View>
        <If when={cur()}>
          {(c) => (
            <View class="flex-row items-center gap-2 py-0.5">
              <Text class="flex-1 text-[12px] font-medium text-foreground line-clamp-1">{t("sim.current")}</Text>
              <Text class="w-[64px] text-right text-[12px] tabular-nums text-foreground">{count(c().after.files)}</Text>
              <Text class="w-[80px] text-right text-[12px] tabular-nums text-foreground">{bytes(c().after.data_bytes)}</Text>
              <Text class="w-[80px] text-right text-[12px] tabular-nums text-foreground">{planEffect() ? bytes(planEffect()!.saved_bytes) : "–"}</Text>
              <Text class="w-[72px] text-right text-[12px] tabular-nums text-foreground">{rounds(planEffect())}</Text>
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
              <Text class={`w-[80px] ${NUM}`}>{effects()[i()] ? bytes(effects()[i()]!.saved_bytes) : "–"}</Text>
              <Text class="w-[72px] text-right text-[12px] tabular-nums text-muted-foreground">{rounds(effects()[i()])}</Text>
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
              <PlanReads />
              <View class="flex-row flex-wrap gap-2">
                <Compare testID="cmp-files" label={t("sim.files")} before={p().before.files} after={p().after.files} fmt={count} />
                <If when={!isLance()}>
                  <Compare testID="cmp-units" label={t("sim.units")} before={p().before.units} after={p().after.units} fmt={count} />
                </If>
                <Compare testID="cmp-bytes" label={t("sim.bytes")} before={p().before.data_bytes} after={p().after.data_bytes} fmt={bytes} />
              </View>
              <If when={p().freed.total_bytes > 0}>
                <Text class="text-[12px] text-muted-foreground">{t("sim.freed", { total: bytes(p().freed.total_bytes), dead: bytes(p().freed.dead_column_bytes), deleted: bytes(p().freed.deleted_row_bytes), orphans: bytes(p().freed.orphan_bytes), historical: bytes(p().freed.historical_bytes) })}</Text>
              </If>
              <Recommended />
              <SavedPlans />
              <If when={p().surgical}>
                {(sg) => (
                  <View testID="surgical" class="gap-1.5 rounded-lg border border-border p-3">
                    <Text class="text-[13px] font-medium text-foreground">
                      {t(sg().partitioned ? "sim.surgicalParts" : "sim.surgicalFiles", { n: count(sg().selected.length), of: count(sg().partitions), files: count(sg().selected_files), share: share(sg().share) })}
                    </Text>
                    <Each of={sg().selected.slice(0, 5)}>
                      {(r) => (
                        <View class="flex-row items-center gap-2">
                          <Text class="flex-1 font-mono text-[12px] text-foreground line-clamp-1">{r().label}</Text>
                          <Text class="text-[12px] tabular-nums text-muted-foreground">{bytes(r().bytes)}</Text>
                        </View>
                      )}
                    </Each>
                  </View>
                )}
              </If>
              <If when={state().sample}>
                {(s) => <Text testID="sample-report" class="text-[12px] text-muted-foreground">{t("sim.sampled", { rgs: s().sampled_row_groups, files: s().sampled_files, rows: count(s().sample_rows), bytes: bytes(s().sample_wire_bytes) })}</Text>}
              </If>
              <Each of={sentences(p().notes, p().note_codes).filter((n) => n !== defaultOrder()?.why)}>
                {(n) => (
                  <View class="flex-row items-start gap-1.5">
                    <Icon icon={I.Info} size={13} class="mt-0.5 text-muted-foreground" />
                    <Text class="flex-1 text-[12px] text-muted-foreground">{n()}</Text>
                  </View>
                )}
              </Each>
              <If when={(p().assumptions ?? []).length > 0}>
                <View testID="assumptions" class="gap-1 rounded-lg border border-border p-3">
                  <Text class="text-[12px] font-semibold text-foreground">{t("sim.assumes")}</Text>
                  <Each of={p().assumptions ?? []}>
                    {(a) => (
                      <View class="flex-row items-start gap-2">
                        <Text class="flex-1 text-[12px] text-muted-foreground">{sentence(a().value, a().code)}</Text>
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
      <View class={`flex-row flex-wrap items-center gap-2 px-4 pt-3 ${scriptOpen() ? "" : "pb-3"}`}>
        <Btn label={scriptOpen() ? t("sim.collapse") : t("sim.expand")} icon={scriptOpen() ? I.ChevronDown : I.ChevronRight} iconOnly variant="ghost" size="sm" testID="script-toggle" onPress={() => scriptOpen.update((o) => !o)} />
        <Text class="text-[13px] font-semibold text-foreground">{t("sim.script")}</Text>
        <Picker testID="dialect" label={t("sim.dialect")} items={dialects().map((d) => ({ value: d, title: DIALECT_TITLE[d] ?? d }))} value={dialect()} onChange={(d) => dialect.set(d)} size="sm" width={200} />
        <If when={dialect() === "iceberg"}>
          <Input {...PLAIN} testID="table" placeholder="catalog.db.table" value={table()} onChange={(e: { value: string }) => table.set(e.value)} class={`w-[180px] ${INPUT} h-7 text-[12px]`} />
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
  const lance = isLance;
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
