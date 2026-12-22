// Zone maps (or fragments): each row group's [min, max] span of one column in
// file order, and the overlap depth across the value range below. Wide,
// stacked spans are what keep a filter from skipping row groups.
import { computed, effect, Scroll, signal, Text, token, View } from "nsh";
import { Area, Bar, Plot } from "nsh/base/plot";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { tail, bytes, count, fixed, num, share } from "../format";
import * as I from "../icons";
import { act, dataset, isLance, physics, sortable, state } from "../store";
import type { ChunkView } from "../types";
import { Card, EmptyState, Icon, PageHeader, Picker, Segmented, Stat, FOCUS_RING } from "../ui";
import { Matrix } from "./Matrix";
import { ACCENT, ChartTip, MOTION } from "../charts";
import { datasetLine } from "./Overview";

const STRIP_ROWS = 120;
const SKY_HEIGHT = 96;

type Mode = "zones" | "matrix";

/** The mode picked for a dataset; Lance opens on the matrix. */
const modePick = signal<{ id: string; mode: Mode } | null>(null);

/** The column picker: the sortable columns, the out-of-order ones first. */
function ColumnPicker() {
  const items = () => {
    const s = state();
    const r3 = new Set((s.dataset?.findings ?? []).filter((f) => f.rule === "R3").flatMap((f) => f.columns ?? []));
    const flagged = s.sortable_columns.filter((c) => r3.has(c));
    const rest = s.sortable_columns.filter((c) => !r3.has(c));
    return [
      ...flagged.map((c) => ({ value: c, title: c, group: t("sky.outOfOrder") })),
      ...rest.map((c) => ({ value: c, title: c, group: flagged.length > 0 ? t("sky.otherColumns") : undefined })),
    ];
  };
  return (
    <Picker
      testID="zone-column"
      label={t("sky.column")}
      icon={I.Columns3}
      items={items()}
      value={state().column}
      placeholder={t("sky.chooseColumn")}
      searchable={sortable().length > 8}
      width={240}
      size="sm"
      onChange={(c) => act(() => Corecut.selectColumn(c))}
    />
  );
}

export function Skyline() {
  const id = () => dataset()?.dataset.dataset_id ?? "";
  const mode = (): Mode => {
    const p = modePick();
    if (p && p.id === id()) return p.mode;
    return dataset()?.dataset.format === "lance" ? "matrix" : "zones";
  };
  return (
    <View testID="page-skyline" class="flex-1">
      <PageHeader
        title={mode() === "matrix" ? t("nav.fragments") : t("nav.zones")}
        subtitle={datasetLine()}
        actions={
          <View class="flex-row items-center gap-2">
            <If when={mode() === "zones"}>
              <ColumnPicker />
            </If>
            {/* Lance stores no zone maps. */}
            <If when={!isLance()}>
            <Segmented
              label={t("sky.mode")}
              items={[
                { value: "zones" as Mode, label: t("sky.modeZones"), testID: "mode-zones" },
                { value: "matrix" as Mode, label: t("sky.modeMatrix"), testID: "mode-matrix" },
              ]}
              value={mode()}
              onChange={(m) => modePick.set({ id: id(), mode: m })}
            />
            </If>
          </View>
        }
      />
      <If when={mode() === "matrix"} else={<ZoneMaps />}>
        <Matrix />
      </If>
    </View>
  );
}

function ZoneMaps() {
  // The pick belongs to one column of one scan: switching either drops it.
  const pick = signal<{ chunk: ChunkView; column: string | null; revision: number } | null>(null);
  const picked = () => {
    const x = pick();
    return x && x.column === state().column && x.revision === state().revision ? x.chunk : null;
  };
  const choose = (c: ChunkView) => pick.set({ chunk: c, column: state().column, revision: state().revision });
  const isPicked = (c: ChunkView) => {
    const x = picked();
    return x !== null && x.file_id === c.file_id && x.unit_ordinal === c.unit_ordinal;
  };
  const p = () => physics();
  // Spread the strip over at most STRIP_ROWS rows, in file order: each row
  // stands for a run of chunks and shows the widest, so outliers stay.
  const rows = computed(() => {
    const cs = p()?.chunks ?? [];
    if (cs.length <= STRIP_ROWS) return cs;
    const step = cs.length / STRIP_ROWS;
    return Array.from({ length: STRIP_ROWS }, (_, i) => {
      const run = cs.slice(Math.floor(i * step), Math.max(Math.floor((i + 1) * step), Math.floor(i * step) + 1));
      return run.reduce((w, c) => ((c.x1 ?? 0) - (c.x0 ?? 0) > (w.x1 ?? 0) - (w.x0 ?? 0) ? c : w));
    });
  });
  // The axis's ends: values when the archive keeps them, ranks otherwise.
  const ends = computed(() => {
    const cs = p()?.chunks ?? [];
    const lo = cs.reduce<ChunkView | null>((a, c) => (a === null || (c.x0 ?? 1) < (a.x0 ?? 1) ? c : a), null);
    const hi = cs.reduce<ChunkView | null>((a, c) => (a === null || (c.x1 ?? 0) > (a.x1 ?? 0) ? c : a), null);
    const has = lo?.min_display !== undefined && hi?.max_display !== undefined;
    return { lo: has ? String(lo!.min_display) : "0%", hi: has ? String(hi!.max_display) : "100%" };
  });
  // The strip's and the skyline's hover: the chunk under the pointer (or
  // the keyboard's ← →), and the skyline's bucket, which lights the spans
  // that cross it.
  const hoverRow = signal<number | null>(null);
  const hoverBucket = signal<number | null>(null);
  const hovered = () => (hoverRow() === null ? null : rows()[hoverRow()!] ?? null);
  // Another column: the hover belongs to the old one.
  const column = computed(() => state().column);
  effect(() => {
    void column();
    hoverRow.set(null);
    hoverBucket.set(null);
  });
  /** What the Selected card shows: the pinned span, else the one pointed at. */
  const shown = () => picked() ?? hovered();
  const bucketPos = () => {
    const n = p()?.skyline.buckets.length ?? 0;
    return hoverBucket() === null || n === 0 ? null : (hoverBucket()! + 0.5) / n;
  };
  const stripRows = computed(() =>
    rows().map((c, i) => {
      const lo = c.x0 ?? 0;
      const hi = Math.max(c.x1 ?? 0, lo + 0.004);
      const at = bucketPos();
      const tone = isPicked(c) ? "picked" : at !== null && lo <= at && at <= hi ? "hit" : hi - lo > 0.5 ? "wide" : "ok";
      return { i: String(i), lo, hi, tone };
    }),
  );
  const maxDepth = () => Math.max(1, ...(p()?.skyline.buckets ?? [1]));
  return (
    <If when={p()} else={sortable().length > 0 ? <EmptyState testID="zones-choose" icon={I.ChartNoAxesGantt} title={t("sky.chooseColumn")} hint={t("sky.chooseHint")} /> : <EmptyState icon={I.ChartNoAxesGantt} title={t("sky.noStats")} hint={t("sky.intro")} />}>
      <View class="flex-1 gap-4 px-6 pb-4">
        <View class="flex-row flex-wrap items-start gap-x-8 gap-y-2">
          <Stat testID="skyline-ebsf" label={t("sky.overlap")} value={fixed(p()!.overlap.ebsf)} hint={t("sky.overlapHint")} tone={(num(p()!.overlap.ebsf) ?? 0) > 0.5 ? "text-high" : undefined} />
          <If when={p()!.column.intra}>
            {(i) => <Stat testID="skyline-intra" label={t("sky.overlapIntra", { n: count(i().partitions) })} value={fixed(i().ebsf)} sub={t("sky.ideal", { v: fixed(i().ideal_ebsf) })} tone={(num(i().ebsf) ?? 0) > 0.5 ? "text-high" : undefined} />}
          </If>
          <Stat label={t("sky.depth")} value={fixed(p()!.overlap.mean_overlap_depth, 1)} hint={t("sky.depthHint")} />
          <Stat label={t("sky.intervals")} value={count(p()!.overlap.intervals)} />
          <If when={p()!.page_index_ratio !== null && p()!.page_index_ratio !== undefined}>
            <Stat testID="skyline-page-index" label={t("sky.pageIndex")} value={share(p()!.page_index_ratio)} hint={t("sky.pageIndexHint")} tone={(num(p()!.page_index_ratio) ?? 1) < 1 ? "text-medium" : undefined} />
            <Stat testID="skyline-bloom" label={t("sky.bloomCover")} value={share(p()!.bloom_ratio)} />
          </If>
          <Text testID="skyline-shape" class="pb-1 text-[12px] text-muted-foreground">{p()!.skyline.degenerate ? t("sky.single") : p()!.skyline.empty ? t("sky.noBounds") : ""}</Text>
        </View>
        <View class="flex-1 flex-row gap-4">
          <Card title={t("sky.spans")} class="flex-[3]" testID="spans">
            <Text testID="skyline-column" class="-mt-2 font-mono text-[12px] text-muted-foreground">{p()!.column.path}</Text>
            <Plot
              testID="zone-strip"
              data={stripRows()}
              yScale={{ type: "band", paddingInner: 0.25 }}
              xScale={{ type: "linear", domain: [0, 1] }}
              motion={MOTION}
              appearGeneration={p()!.column.path}
              colorScale={{ type: "ordinal", domain: ["ok", "wide", "hit", "picked"], range: [ACCENT(), token("high"), token("chart-4"), token("foreground")] }}
              accessibilityLabel={t("chart.strip", { n: stripRows().length, column: p()!.column.path })}
              accessibilityValue={hovered() ? { text: t("sky.spanLabel", { file: hovered()!.file_id, unit: hovered()!.unit_ordinal }) } : null}
              onHoverChange={(e) => hoverRow.set(e.index)}
              onMouseUp={() => hovered() && choose(hovered()!)}
              crossLineClass="h-full bg-accent/60"
              tooltipPlacement="pointer"
              tooltipContent={hovered() ? <ChartTip title={`${tail(hovered()!.path)} · #${hovered()!.unit_ordinal}`} lines={[t("sky.spanTip", { rows: count(hovered()!.row_count), bytes: bytes(hovered()!.compressed_bytes), share: share((hovered()!.x1 ?? 0) - (hovered()!.x0 ?? 0)) })]} /> : undefined}
              class="flex-1 rounded-md focus-visible:ring-2 focus-visible:ring-ring"
            >
              <Bar base="lo" value="hi" color="tone" cornerRadii={3} inactiveOpacity={0.5} />
            </Plot>
            <View testID="axis" class="gap-0.5 border-t border-border pt-1">
              <View class="flex-row items-center">
                <Text testID="axis-min" class="flex-1 font-mono text-[11px] text-muted-foreground line-clamp-1">{ends().lo}</Text>
                <Text class="flex-1 text-center text-[11px] tabular-nums text-muted-foreground">25%</Text>
                <Text class="flex-1 text-center text-[11px] tabular-nums text-muted-foreground">50%</Text>
                <Text class="flex-1 text-center text-[11px] tabular-nums text-muted-foreground">75%</Text>
                <Text testID="axis-max" class="flex-1 text-right font-mono text-[11px] text-muted-foreground line-clamp-1">{ends().hi}</Text>
              </View>
            </View>
            <Text class="text-[12px] text-muted-foreground">{t("sky.caption")}</Text>
            <Plot
              testID="skyline"
              data={p()!.skyline.buckets.map((v, i) => ({ i, v }))}
              x="i"
              xScale={{ type: "linear", domain: [0, Math.max(1, p()!.skyline.buckets.length - 1)] }}
              yScale={{ type: "linear", domain: [0, maxDepth()] }}
              motion={MOTION}
              appearGeneration={p()!.column.path}
              accessibilityLabel={t("chart.skyline", { depth: maxDepth() })}
              accessibilityValue={hoverBucket() !== null ? { now: p()!.skyline.buckets[hoverBucket()!] ?? 0, text: t("chart.depthAt", { n: p()!.skyline.buckets[hoverBucket()!] ?? 0 }) } : null}
              onHoverChange={(e) => hoverBucket.set(e.index)}
              crossLineClass="w-px bg-foreground/40"
              dotClass="size-2 rounded-full bg-chart-2 border border-background"
              tooltipContent={hoverBucket() !== null ? <ChartTip title={t("chart.depthAt", { n: p()!.skyline.buckets[hoverBucket()!] ?? 0 })} lines={[t("chart.depthHint")]} /> : undefined}
              class="rounded-md focus-visible:ring-2 focus-visible:ring-ring"
              style={{ height: SKY_HEIGHT }}
            >
              <Area y1="v" y0={0} curve="stepAfter" class="fill-chart-2/70 stroke-chart-2" />
            </Plot>
          </Card>
          <View class="flex-[2] gap-4">
            <Card title={t("sky.selected")} testID="picked-card">
              <If when={shown()} else={<Text class="text-[12px] text-muted-foreground">{t("sky.pressSpan")}</Text>}>
                {(c) => (
                  <View testID="picked" class="gap-1.5">
                    <Text class="font-mono text-[12px] text-foreground line-clamp-2 select-text">{c().path}</Text>
                    <Text class="text-[12px] text-muted-foreground">{t("sky.picked", { file: c().file_id, unit: c().unit_ordinal, rows: count(c().row_count), bytes: bytes(c().compressed_bytes) })}</Text>
                    <Text class="text-[12px] text-muted-foreground">{t("sky.writer", { w: c().writer ?? t("sky.unknown") })}</Text>
                    <Text class="text-[12px] text-muted-foreground">{c().min_display !== undefined ? t("sky.valueRange", { lo: String(c().min_display), hi: String(c().max_display) }) : t("sky.rankRange", { lo: String(c().min_rank), hi: String(c().max_rank) })}</Text>
                  </View>
                )}
              </If>
            </Card>
            <Card title={t("sky.widest")} class="flex-1" testID="widest">
              <Text class="-mt-1 text-[12px] text-muted-foreground">{t("sky.widestHint")}</Text>
              <Scroll class="flex-1">
                <View class="gap-0.5">
                  <Each of={p()!.widest}>
                    {(c) => (
                      <View role="button" focusable focusVisibleStyle={FOCUS_RING()} testID={`widest-${c().file_id}-${c().unit_ordinal}`} accessibilityLabel={c().path} onPress={() => choose(c())} class={`h-7 flex-row items-center gap-2 rounded-md px-2 hover:bg-accent ${isPicked(c()) ? "bg-accent" : ""}`}>
                        <Text class="w-[48px] text-[12px] tabular-nums text-high">{share((c().x1 ?? 0) - (c().x0 ?? 0))}</Text>
                        <Text class="flex-1 font-mono text-[12px] text-foreground line-clamp-1">{`${tail(c().path)} · #${c().unit_ordinal}`}</Text>
                        <Text class="text-[12px] tabular-nums text-muted-foreground">{bytes(c().compressed_bytes)}</Text>
                      </View>
                    )}
                  </Each>
                </View>
              </Scroll>
            </Card>
          </View>
        </View>
      </View>
    </If>
  );
}

export { Icon };
