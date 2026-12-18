// Compare: two snapshots, before and after — the health and bytes that
// changed, the findings resolved or introduced, and each column's change.
import { computed, signal, Text, View } from "nsh";
import { warningTitle } from "./Overview";
import { DeltaBars } from "../charts";
import { DataTable } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { baseName, bytes, count, fixed, num, pct, share, signed, signedBytes } from "../format";
import type { Attribution, Cause, Scope, Share } from "../types";
import * as I from "../icons";
import { act, asDragItem, dataset, diffColumn, diffReport, dropOnDiff, rescanAndCompare, run, setScope, state } from "../store";
import { Badge, Btn, Card, FOCUS_RING, Icon, PageHeader, TABLE_CLASSES, Keyed, stableRows, tip, TYPE } from "../ui";

/** The plan in view, held against the rescan: predicted and actual. */
function PredictionCard() {
  const c = () => state().prediction!;
  const row = (label: string, k: { predicted: number; actual: number; error: string | null; in_points?: boolean }, f: (v: number) => string, testID: string) => (
    <View testID={testID} class="flex-row items-center gap-3">
      <Text class="w-[200px] text-[13px] text-muted-foreground line-clamp-1">{label}</Text>
      <Text class="w-[110px] text-right text-[13px] tabular-nums text-foreground">{f(k.predicted)}</Text>
      <Text class="w-[110px] text-right text-[13px] tabular-nums text-foreground">{f(k.actual)}</Text>
      <Text class="w-[70px] text-right text-[12px] tabular-nums text-muted-foreground">{k.error === null ? "–" : k.in_points ? t("diff.points", { v: `${Number(k.error) >= 0 ? "+" : ""}${(Number(k.error) * 100).toFixed(1)}` }) : signed(Math.round(Number(k.error) * 100)) + "%"}</Text>
    </View>
  );
  return (
    <Card title={t("diff.predTitle")} testID="prediction" action={<Badge label={c().within ? t("diff.predWithin") : t("diff.predOff")} tone={c().within ? "text-good" : "text-high"} testID="prediction-verdict" />}>
      <Text class="text-[12px] text-muted-foreground">{t("diff.predHint")}</Text>
      <View class="flex-row items-center gap-3">
        <Text class="w-[200px] text-[12px] text-muted-foreground" />
        <Text class="w-[110px] text-right text-[12px] text-muted-foreground">{t("diff.predicted")}</Text>
        <Text class="w-[110px] text-right text-[12px] text-muted-foreground">{t("diff.actual")}</Text>
        <Text class="w-[70px]" />
      </View>
      {row(t("diff.files"), c().files, (v) => count(v), "pred-files")}
      {row(t("diff.data"), c().data_bytes, (v) => bytes(v), "pred-bytes")}
      <If when={c().key_read && c().key}>{row(t("diff.predRead", { key: c().key ?? "" }), c().key_read!, (v) => pct(v), "pred-read")}</If>
    </Card>
  );
}

function Delta(props: { label: string; value: string; good: boolean | null; testID: string; sub?: string }) {
  return (
    <View testID={props.testID} class="min-w-[118px] flex-1 gap-1 rounded-xl border border-border bg-card px-3 py-3">
      <Text class="text-[12px] text-muted-foreground">{props.label}</Text>
      <Text class={`text-[18px] font-semibold tabular-nums ${props.good === null ? "text-foreground" : props.good ? "text-good" : "text-high"}`}>{props.value}</Text>
      {props.sub ? <Text class="text-[12px] tabular-nums text-muted-foreground">{props.sub}</Text> : null}
    </View>
  );
}

/** A cause's metric on one side, as it is counted. */
function causeValue(c: Cause, v: string): string {
  switch (c.metric) {
    case "small_files":
      return count(num(v) ?? 0);
    case "wasted_bytes":
      return bytes(num(v) ?? 0);
    default:
      return pct(v);
  }
}

/** The scope a blamed writer or partition opens in the dataset in view, when it has one. */
function scopeOf(kind: "writer" | "partition", name: string): Scope | null {
  const c = state().scope_choices;
  const list = kind === "writer" ? c?.writers : c?.partitions;
  return list?.find((x) => x.label === name)?.scope ?? null;
}

/** A writer's or partition's share of a cause; pressed, the dataset in view is scoped to it. */
function ShareChip(props: { kind: "writer" | "partition"; s: Share; testID: string }) {
  const scope = () => scopeOf(props.kind, props.s.name);
  const label = () => `${props.s.name} · ${share(props.s.share)} · ${t("diff.attrFiles", { n: count(props.s.files) })}`;
  return (
    <If when={scope()} else={<View testID={props.testID} class="rounded-md bg-muted px-2 py-0.5"><Text class="text-[12px] text-foreground line-clamp-1">{label()}</Text></View>}>
      {(sc) => (
        <View role="button" focusable focusVisibleStyle={FOCUS_RING()} testID={props.testID} accessibilityLabel={label()} tooltip={tip(t("diff.attrScope", { name: props.s.name }))} onPress={() => setScope(sc())} class="rounded-md bg-muted px-2 py-0.5 hover:bg-accent">
          <Text class="text-[12px] text-foreground underline line-clamp-1">{label()}</Text>
        </View>
      )}
    </If>
  );
}

/** Who made it worse: each worse metric with the writers and partitions of the files blamed. */
function AttributionCard(props: { a: Attribution }) {
  const metric = (c: Cause) => (c.column ? t("diff.metricOf", { metric: t(`diff.metric.${c.metric}` as "diff.metric.small_files"), column: c.column }) : t(`diff.metric.${c.metric}` as "diff.metric.small_files"));
  return (
    <Card title={t("diff.attrTitle")} testID="attribution">
      <Text testID="attr-added" class="text-[12px] tabular-nums text-muted-foreground">
        {t("diff.attrAdded", { added: count(props.a.added_files), addedBytes: bytes(props.a.added_bytes), removed: count(props.a.removed_files), removedBytes: bytes(props.a.removed_bytes) })}
      </Text>
      <If when={props.a.causes.length > 0} else={<Text testID="attr-none" class="text-[13px] text-good">{t("diff.attrNone")}</Text>}>
        <View class="gap-3">
          <Each of={props.a.causes}>
            {(c) => (
              <View testID={`cause-${c().metric}`} class="gap-1">
                <Text class="text-[13px] font-medium text-foreground">
                  {t("diff.cause", { metric: metric(c()), before: causeValue(c(), c().before), after: causeValue(c(), c().after), files: count(c().files), bytes: bytes(c().bytes) })}
                </Text>
                <If when={c().writers.length > 0}>
                  <View class="flex-row flex-wrap items-center gap-1.5">
                    <Text class="w-[72px] text-[12px] text-muted-foreground">{t("diff.attrWriters")}</Text>
                    <Each of={c().writers.slice(0, 3)}>{(w, i) => <ShareChip kind="writer" s={w()} testID={`cause-${c().metric}-writer-${i()}`} />}</Each>
                  </View>
                </If>
                <If when={c().partitions.length > 0}>
                  <View class="flex-row flex-wrap items-center gap-1.5">
                    <Text class="w-[72px] text-[12px] text-muted-foreground">{t("diff.attrPartitions")}</Text>
                    <Each of={c().partitions.slice(0, 3)}>{(p, i) => <ShareChip kind="partition" s={p()} testID={`cause-${c().metric}-partition-${i()}`} />}</Each>
                  </View>
                </If>
              </View>
            )}
          </Each>
        </View>
      </If>
      <If when={props.a.sampled || props.a.note}>
        <Text class="text-[11px] text-muted-foreground">{props.a.note ?? t("diff.attrSampled")}</Text>
      </If>
    </Card>
  );
}

const better = (n: number, lowerIsBetter = true) => (n === 0 ? null : lowerIsBetter ? n < 0 : n > 0);

/** One side of the comparison before both are chosen. */
function SlotCard(props: { after: boolean }) {
  const side = props.after ? "after" : "before";
  const filled = () => state().diff_paths[props.after ? 1 : 0];
  return (
    <View testID={`slot-${side}`} class="w-[300px] gap-3 rounded-xl border border-border bg-card p-4">
      <Text class="text-[11px] font-semibold uppercase text-muted-foreground">{t(props.after ? "diff.slotAfter" : "diff.slotBefore")}</Text>
      <View class="flex-row items-center gap-2">
        <Icon icon={filled() ? I.FileArchive : I.Database} size={16} class={filled() ? "text-foreground" : "text-muted-foreground"} />
        <Text class={`flex-1 text-[13px] ${filled() ? "font-medium text-foreground" : "text-muted-foreground"} line-clamp-2`}>{filled() ? baseName(filled()!) : t("diff.slotEmpty")}</Text>
      </View>
      <View class="flex-row flex-wrap gap-2">
        <Btn label={t("diff.slotPick")} size="sm" testID={`slot-pick-${side}`} onPress={() => void run(Corecut.pickDiffSlot(props.after))} />
        <If when={dataset()}>
          <Btn label={t("diff.slotCurrent")} size="sm" variant="ghost" testID={`slot-current-${side}`} onPress={() => void run(Corecut.diffSlot(props.after, ""))} />
        </If>
      </View>
    </View>
  );
}

function Findings(props: { title: string; list: string[]; tone: string; testID: string; icon: string }) {
  return (
    <View testID={props.testID} class="flex-1 gap-2">
      <View class="flex-row items-center gap-1.5">
        <Icon icon={props.icon} size={14} class={props.tone} />
        <Text class="text-[12px] font-medium text-foreground">{`${props.title} · ${props.list.length}`}</Text>
      </View>
      <If when={props.list.length > 0} else={<Text class="text-[12px] text-muted-foreground">{t("common.none")}</Text>}>
        <View class="flex-row flex-wrap gap-1.5">
          <Each of={props.list}>{(r) => <Badge label={`${r()} · ${t(`ruleShort.${r()}` as "ruleShort.R1")}`} tone={props.tone} />}</Each>
        </View>
      </If>
    </View>
  );
}

export function Diff() {
  const d = () => diffReport();
  const intra = () => (d()?.columns ?? []).some((c) => c.before_intra_ebsf != null || c.after_intra_ebsf != null);
  // A column dropped here (or on Compare in the sidebar): the page follows it.
  const focus = () => {
    const c = diffColumn();
    return c && (d()?.columns ?? []).some((x) => x.path === c) ? c : null;
  };
  const cols = computed(() => (d()?.columns ?? []).filter((c) => !focus() || c.path === focus()));
  const keep = stableRows<Record<string, string>>();
  const over = signal(false);
  const data = computed(() =>
    keep(cols().map((c) => [c.path, {
      path: c.path,
      bytes: `${bytes(c.before_bytes)} → ${bytes(c.after_bytes)}`,
      delta: signedBytes(c.delta_bytes),
      ebsf: `${fixed(c.before_ebsf)} → ${fixed(c.after_ebsf)}`,
      intra: c.before_intra_ebsf != null || c.after_intra_ebsf != null ? `${fixed(c.before_intra_ebsf ?? null)} → ${fixed(c.after_intra_ebsf ?? null)}` : "–",
    }] as const)),
  );
  const cellClasses = computed(() => {
    const out: { row: number; column: number; class: string }[] = [];
    cols().forEach((c, row) => {
      if (c.delta_bytes !== 0) out.push({ row, column: 2, class: c.delta_bytes < 0 ? "text-good" : "text-high" });
      const e = num(c.ebsf_delta);
      if (e !== null && e !== 0) out.push({ row, column: 3, class: e < 0 ? "text-good" : "text-high" });
      const ie = num(c.intra_ebsf_delta ?? null);
      if (ie !== null && ie !== 0) out.push({ row, column: 4, class: ie < 0 ? "text-good" : "text-high" });
    });
    return out;
  });
  return (
    <View
      testID="page-diff"
      class={`flex-1 ${over() ? "bg-accent/40" : ""}`}
      canDrop={(v: unknown) => asDragItem(v)?.kind === "column"}
      onDragEnter={() => over.set(true)}
      onDragLeave={() => over.set(false)}
      onDrop={(e: { value: unknown }) => {
        over.set(false);
        dropOnDiff(e.value);
      }}
    >
      <If
        when={d()}
        else={
          <View class="flex-1 items-center justify-center gap-5 p-8">
            <View class="items-center gap-1.5">
              <Text class="text-[19px] font-semibold text-foreground">{t("diff.title")}</Text>
              <Text class="max-w-[560px] text-center text-[13px] text-muted-foreground">{t("diff.hint")}</Text>
            </View>
            <View class="flex-row items-center gap-3">
              <SlotCard after={false} />
              <Icon icon={I.ArrowRight} size={18} class="text-muted-foreground" />
              <SlotCard after />
            </View>
            <View class="flex-row gap-2">
              <Btn label={t("diff.choose")} testID="pick-diff" onPress={() => void run(Corecut.pickDiff())} />
              <If when={state().can_rescan}>
                <Btn label={t("diff.rescan")} icon={I.RefreshCw} variant="primary" testID="rescan-diff" tooltip={t("sim.rescanHint")} onPress={rescanAndCompare} />
              </If>
            </View>
          </View>
        }
      >
        {(r) => (
          <View class="flex-1">
            <PageHeader
              title={t("nav.diff")}
              subtitle={`${baseName(state().diff_paths[0] ?? r().before.dataset.location)} → ${baseName(state().diff_paths[1] ?? r().after.dataset.location)}`}
              actions={
                <View class="flex-row items-center gap-2">
                  <If when={state().can_rescan}>
                    <Btn label={t("diff.rescan")} icon={I.RefreshCw} size="sm" testID="rescan-diff" onPress={rescanAndCompare} />
                  </If>
                  <Btn label={t("diff.swap")} size="sm" variant="ghost" testID="swap" onPress={() => act(() => Corecut.swapDiff())} />
                </View>
              }
            />
            <View class="flex-1 gap-4 px-6 pb-4">
              <View class="gap-0.5">
                <Text testID="before-path" class="font-mono text-[11px] text-muted-foreground line-clamp-1" tooltip={tip(state().diff_paths[0] ?? r().before.dataset.location)}>{t("diff.before", { p: state().diff_paths[0] ?? r().before.dataset.location })}</Text>
                <Text testID="after-path" class="font-mono text-[11px] text-muted-foreground line-clamp-1" tooltip={tip(state().diff_paths[1] ?? r().after.dataset.location)}>{t("diff.after", { p: state().diff_paths[1] ?? r().after.dataset.location })}</Text>
              </View>
              <View class="flex-row flex-wrap gap-2">
                <Delta testID="d-health" label={t("diff.health")} value={`${r().before.health_score} → ${r().after.health_score}`} sub={r().delta.health_score !== 0 ? signed(r().delta.health_score) : undefined} good={better(r().delta.health_score, false)} />
                <Delta testID="d-bytes" label={t("diff.data")} value={signedBytes(r().delta.active_data_bytes)} good={better(r().delta.active_data_bytes)} />
                <Delta testID="d-files" label={t("diff.files")} value={signed(r().delta.active_data_files)} good={better(r().delta.active_data_files)} />
                <If when={r().before.totals.orphan_bytes + r().after.totals.orphan_bytes > 0}>
                  <Delta testID="d-orphans" label={t("diff.orphans")} value={signedBytes(r().delta.orphan_bytes)} good={better(r().delta.orphan_bytes)} />
                </If>
                <If when={r().before.totals.historical_bytes + r().after.totals.historical_bytes > 0}>
                  <Delta testID="d-historical" label={t("diff.historical")} value={signedBytes(r().delta.historical_bytes)} good={better(r().delta.historical_bytes)} />
                </If>
                <If when={r().before.totals.dead_column_bytes + r().after.totals.dead_column_bytes > 0}>
                  <Delta testID="d-dead" label={t("diff.dead")} value={signedBytes(r().delta.dead_column_bytes)} good={better(r().delta.dead_column_bytes)} />
                </If>
                <If when={r().before.totals.delete_bytes + r().after.totals.delete_bytes > 0}>
                  <Delta testID="d-deletes" label={t("diff.deletes")} value={signedBytes(r().delta.delete_bytes)} good={better(r().delta.delete_bytes)} />
                </If>
              </View>
              <If when={state().prediction}>
                <PredictionCard />
              </If>
              <Card>
                <View class="flex-row gap-6">
                  <Findings testID="resolved" title={t("diff.resolvedTitle")} list={r().resolved} tone="text-good" icon={I.CircleCheck} />
                  <Findings testID="introduced" title={t("diff.introducedTitle")} list={r().introduced} tone="text-high" icon={I.CircleAlert} />
                  <Findings testID="persisting" title={t("diff.persistingTitle")} list={r().persisting} tone="text-muted-foreground" icon={I.Clock} />
                </View>
              </Card>
              <If when={r().attribution}>{(a) => <AttributionCard a={a()} />}</If>
              <Each of={r().warnings}>
                {(w) => (
                  <View class="flex-row items-center gap-2">
                    <Icon icon={I.Info} size={13} class="text-medium" />
                    <Text class="text-[12px] text-medium select-text">{`${warningTitle(w().code)}: ${w().message}`}</Text>
                  </View>
                )}
              </Each>
              <View class="flex-1 gap-2">
                <View class="flex-row items-center gap-2">
                  <Text class={`flex-1 ${TYPE.headline} text-foreground`}>{t("diff.columns")}</Text>
                  <If when={focus()} else={<Text class={`${TYPE.caption} text-muted-foreground`}>{t("diff.dropHint")}</Text>}>
                    {(c) => (
                      <View testID="diff-focus" class="flex-row items-center gap-1 rounded-md bg-accent py-0.5 pl-2 pr-0.5">
                        <Text class={`${TYPE.mono} text-foreground line-clamp-1`}>{c()}</Text>
                        <Btn label={t("diff.allColumns")} icon={I.X} iconOnly variant="ghost" size="sm" testID="diff-focus-clear" onPress={() => diffColumn.set(null)} />
                      </View>
                    )}
                  </If>
                </View>
                <DeltaBars columns={cols()} />
                <Keyed id={`${t("diff.h.column")}:${intra()}`}>
                  {() => (
                    <DataTable
                      testID="diff-table"
                      accessibilityLabel={t("diff.columns")}
                      columns={[
                        { key: "path", title: t("diff.h.column"), width: 260, fixed: true, grow: 1 },
                        { key: "bytes", title: t("diff.h.bytes"), width: 180, align: "end" },
                        { key: "delta", title: t("diff.h.delta"), width: 110, align: "end" },
                        { key: "ebsf", title: t("diff.h.ebsf"), width: 150, align: "end" },
                        { key: "intra", title: t("diff.h.intra"), width: 150, align: "end", hidden: !intra() },
                      ]}
                      data={data()}
                      rowHeight={30}
                      fontSize={13}
                      stripe
                      columnSelectable={false}
                      cellClasses={cellClasses()}
                      classes={TABLE_CLASSES}
                    />
                  )}
                </Keyed>
              </View>
            </View>
          </View>
        )}
      </If>
    </View>
  );
}
