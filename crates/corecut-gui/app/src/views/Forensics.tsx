// Writers and history: who wrote the data and how well (writer cohorts),
// how the table changed (commits or file times), and refs pinning old
// snapshots.
import { computed, signal, Text, View } from "nsh";
import { DataTable } from "nsh/base";
import { t } from "nsh/i18n";
import { bytes, count, fixed, num, share, when } from "../format";
import * as I from "../icons";
import { forensics, heat, isLance, sameScope, setScope, simulateScope, state, contextMenu, copyText } from "../store";
import type { WriterCohort } from "../types";
import { Btn, Card, EmptyState, PageHeader, Stat, TABLE_CLASSES, Keyed, stableRows, tip, TYPE } from "../ui";
import { datasetLine } from "./Overview";
import { OpsTimeline, PartitionHeatmap } from "../charts";
import { Scroll } from "nsh";


function span(ms: number | null): string {
  if (ms === null) return "–";
  if (ms < 60_000) return t("time.seconds", { n: ms < 1000 ? "<1" : Math.round(ms / 1000) });
  const h = ms / 3_600_000;
  return h >= 48 ? t("time.days", { n: Math.round(h / 24) }) : h >= 1 ? t("time.hours", { n: Math.round(h) }) : t("time.minutes", { n: Math.round(ms / 60_000) });
}

function writerMenu(c: WriterCohort) {
  contextMenu([
    { label: t("ctx.scopeTo"), onSelect: () => setScope({ kind: "writer", value: c.writer }) },
    { label: t("ctx.simulateDirty"), onSelect: () => simulateScope({ kind: "writer", value: c.writer }) },
    { label: t("ctx.copyName"), onSelect: () => void copyText(c.writer) },
  ]);
}

export function Forensics() {
  const f = () => forensics();
  const picked = signal<string | null>(null);
  const cohorts = () => f()?.cohorts ?? [];
  const keep = stableRows<Record<string, string>>();
  const data = computed(() =>
    keep(cohorts().map((c) => [c.writer, {
      writer: c.writer,
      files: count(c.files),
      bytes: bytes(c.bytes),
      unit: bytes(c.median_unit_bytes),
      codecs: c.codecs.join(", ") || "–",
      plain: share(c.plain_ratio),
      pageIndex: share(c.page_index_ratio),
      ebsf: fixed(c.ebsf),
      dirty: c.dirty_bytes > 0 ? bytes(c.dirty_bytes) : "–",
      span: when(c.last_mtime_ms),
    }] as const)),
  );
  const cellClasses = computed(() => {
    const out: { row: number; column: number; class: string }[] = [];
    cohorts().forEach((c, row) => {
      if ((num(c.plain_ratio) ?? 0) >= 0.5) out.push({ row, column: 5, class: "text-high" });
      if (c.page_index_ratio !== null && (num(c.page_index_ratio) ?? 1) < 1) out.push({ row, column: 6, class: "text-medium" });
      if ((num(c.ebsf) ?? 0) > 0.5) out.push({ row, column: 7, class: "text-high" });
      if (c.dirty_bytes > 0) out.push({ row, column: 8, class: "text-high" });
      if (sameScope(state().scope, { kind: "writer", value: c.writer })) out.push({ row, column: 0, class: "font-semibold" });
    });
    return out;
  });
  const current = () => cohorts().find((c) => c.writer === picked()) ?? null;
  const tableHeight = () => Math.min(340, Math.max(2, cohorts().length + 1) * 32 + 4);
  return (
    <View testID="forensics" class="flex-1">
      <PageHeader title={t("nav.forensics")} subtitle={datasetLine()} />
      <If when={f()} else={<EmptyState icon={I.History} title={t("fx.none")} />}>
        <Scroll class="flex-1">
        <View class="flex-1 gap-4 px-6 pb-4">
          {/* Lance names no writer, and has none of what the table compares. */}
          <If when={!isLance()}>
          <View class="gap-2">
            <View class="flex-row items-center gap-2">
              <Text class="flex-1 text-[13px] font-semibold text-foreground" tooltip={tip(t("fx.cohortsHint"))}>
                {f()!.key_column ? t("fx.cohortsOn", { column: f()!.key_column! }) : t("fx.cohorts")}
              </Text>
              <If when={f()!.writers_sampled}>
                <Text testID="writers-sampled" class="text-[12px] text-muted-foreground">{t("fx.sampled")}</Text>
              </If>
              <Btn label={t("fx.scope")} icon={I.ListFilter} size="sm" testID="writer-scope" disabled={!current()} onPress={() => current() && setScope({ kind: "writer", value: current()!.writer })} />
              <Btn label={t("parts.plan")} icon={I.Wrench} size="sm" testID="writer-plan" disabled={!current()} onPress={() => current() && simulateScope({ kind: "writer", value: current()!.writer })} />
            </View>
            <View style={{ height: tableHeight() }}>
              <Keyed id={t("fx.writer")}>
                {() => (
                  <DataTable
                    testID="writers-table"
                    accessibilityLabel={t("fx.cohorts")}
                    columns={[
                  { key: "writer", title: t("fx.writer"), width: 150, grow: 1 },
                  { key: "files", title: t("fx.files"), width: 60, align: "end" },
                  { key: "bytes", title: t("fx.bytes"), width: 84, align: "end" },
                  { key: "unit", title: t("fx.unit"), width: 122, align: "end" },
                  { key: "codecs", title: t("fx.codecs"), width: 76 },
                  { key: "plain", title: t("fx.plain"), width: 94, align: "end" },
                  { key: "pageIndex", title: t("fx.pageIndex"), width: 90, align: "end" },
                  { key: "ebsf", title: t("fx.overlap"), width: 74, align: "end" },
                  { key: "dirty", title: t("fx.dirty"), width: 108, align: "end" },
                  { key: "span", title: t("fx.span"), width: 136 },
                ]}
                    data={data()}
                    rowHeight={32}
                    fontSize={13}
                    columnSelectable={false}
                    cellClasses={cellClasses()}
                    onRowPress={(e: { row: number; clicks: number }) => {
                      const c = cohorts()[e.row];
                      if (!c) return;
                      picked.set(c.writer);
                      if (e.clicks >= 2) setScope({ kind: "writer", value: c.writer });
                    }}
                    onRowActivate={(e: { row: number }) => cohorts()[e.row] && setScope({ kind: "writer", value: cohorts()[e.row].writer })}
                    onContextMenu={(e: { row?: number | null }) => {
                      const c = e.row !== null && e.row !== undefined ? cohorts()[e.row] : null;
                      if (c) writerMenu(c);
                    }}
                    classes={TABLE_CLASSES}
                  />
                )}
              </Keyed>
            </View>
          </View>
          </If>
          <View class="flex-row gap-4">
            <Card title={f()!.timeline_basis === "snapshots" ? t("fx.commits") : t("fx.fileTimes")} class="flex-[3]" testID="fx-history">
              <If when={f()!.commits}>
                {(c) => (
                  <View class="flex-row flex-wrap items-start gap-8">
                    <Stat label={t("fx.snapshots")} value={count(c().snapshots)} testID="fx-snapshots" />
                    <Stat label={t("fx.interval")} value={span(c().median_interval_ms)} />
                    <Stat label={t("fx.peak")} value={count(c().peak_commits_per_hour)} tone={c().micro_commit_storm ? "text-high" : undefined} />
                    <If when={Object.keys(c().operations).length > 0}>
                      <Text testID="fx-operations" class="flex-1 text-[12px] text-muted-foreground line-clamp-2">{Object.entries(c().operations).map(([k, v]) => `${k} ${v}`).join(" · ")}</Text>
                    </If>
                  </View>
                )}
              </If>
              <If when={f()!.commits?.micro_commit_storm}>
                <Text testID="fx-storm" class="text-[12px] text-high">{t("fx.storm")}</Text>
              </If>
              <View class="flex-1" />
              <OpsTimeline buckets={f()!.timeline} when={when} />
            </Card>
            <If when={f()!.timeline_basis === "snapshots" || f()!.pinned.length > 0}>
            <Card title={t("fx.pinned")} class="flex-[2]" testID="fx-pins">
              <If when={f()!.pinned.length > 0} else={<EmptyState compact icon={I.CircleCheck} title={t("fx.noPins")} testID="fx-no-pins" />}>
                <Text class="text-[12px] text-medium">{t("fx.pinnedHint", { bytes: bytes(f()!.historical_bytes) })}</Text>
                <If when={(f()!.ref_pinned_bytes ?? 0) > 0}>
                  <Text testID="fx-ref-pinned" class="text-[12px] text-muted-foreground">{t("fx.refPinned", { bytes: bytes(f()!.ref_pinned_bytes!) })}</Text>
                </If>
                <View class="gap-0.5">
                  <Each of={f()!.pinned}>
                    {(r) => (
                      <View testID={`pin-${r().name}`} class="flex-row items-center gap-2 py-1">
                        <Text class="flex-1 font-mono text-[12px] text-foreground line-clamp-1">{r().name}</Text>
                        <Text class="text-[12px] tabular-nums text-muted-foreground">{when(r().timestamp_ms)}</Text>
                        <Text class="w-[56px] text-right text-[12px] tabular-nums text-muted-foreground">{span(r().age_ms)}</Text>
                      </View>
                    )}
                  </Each>
                </View>
              </If>
            </Card>
            </If>
          </View>
          <If when={(heat()?.buckets.length ?? 0) > 1 ? heat() : null}>
            {(h) => (
              <Card title={t("fx.heat")} testID="fx-heat">
                <Text class={`${TYPE.caption} text-muted-foreground`}>
                  {h().partition_count > h().partitions.length
                    ? t("fx.heatHintTop", { shown: count(h().partitions.length), total: count(h().partition_count), size: bytes(h().small_bytes) })
                    : t("fx.heatHint", { size: bytes(h().small_bytes) })}
                </Text>
                <PartitionHeatmap heat={h()} when={when} onPick={(partition) => setScope({ kind: "partition", value: partition })} />
              </Card>
            )}
          </If>
        </View>
        </Scroll>
      </If>
    </View>
  );
}
