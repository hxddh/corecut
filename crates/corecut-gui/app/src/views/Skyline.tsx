// Zone maps (or fragments): each row group's [min, max] span of one column in
// file order, and the overlap depth across the value range below. Wide,
// stacked spans are what keep a filter from skipping row groups.
import { computed, keymap, Scroll, signal, Text, View } from "nsh";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { tail, bytes, count, fixed, num, share } from "../format";
import * as I from "../icons";
import { act, dataset, physics, sortable, state } from "../store";
import type { ChunkView } from "../types";
import { Card, EmptyState, Icon, PageHeader, Picker, Segmented, Stat } from "../ui";
import { Matrix } from "./Matrix";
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
            <Segmented
              label={t("sky.mode")}
              items={[
                { value: "zones" as Mode, label: t("sky.modeZones"), testID: "mode-zones" },
                { value: "matrix" as Mode, label: t("sky.modeMatrix"), testID: "mode-matrix" },
              ]}
              value={mode()}
              onChange={(m) => modePick.set({ id: id(), mode: m })}
            />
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
  // ↑ / ↓ step through the strip.
  const step = (d: number) => {
    if (state().view !== "skyline") return;
    const rs = rows();
    if (rs.length === 0) return;
    const at = rs.findIndex((c) => isPicked(c));
    choose(rs[Math.max(0, Math.min(rs.length - 1, at < 0 ? (d > 0 ? 0 : rs.length - 1) : at + d))]);
  };
  keymap.bind({ arrowdown: () => step(1), arrowup: () => step(-1) }, { scope: "app", when: "notEditing" });
  const maxDepth = () => Math.max(1, ...(p()?.skyline.buckets ?? [1]));
  return (
    <If when={p()} else={<EmptyState icon={I.ChartNoAxesGantt} title={sortable().length > 0 ? t("sky.chooseColumn") : t("sky.noStats")} hint={t("sky.intro")} />}>
      <View class="flex-1 gap-4 px-6 pb-4">
        <View class="flex-row flex-wrap items-end gap-x-8 gap-y-2">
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
            <Scroll class="flex-1">
              <View testID="zone-strip" class="gap-0.5">
                <Each of={rows()}>
                  {(c) => {
                    const lo = () => c().x0 ?? 0;
                    const hi = () => c().x1 ?? 0;
                    const wide = () => hi() - lo() > 0.5;
                    return (
                      <View
                        role="button"
                        testID={`span-${c().file_id}-${c().unit_ordinal}`}
                        accessibilityLabel={t("sky.spanLabel", { file: c().file_id, unit: c().unit_ordinal })}
                        onPress={() => choose(c())}
                        class={`h-[10px] flex-row items-center rounded-sm px-0.5 hover:bg-accent ${isPicked(c()) ? "bg-accent" : ""}`}
                      >
                        <View style={{ flex: lo() }} />
                        <View class={`h-[6px] rounded-full ${isPicked(c()) ? "bg-foreground" : wide() ? "bg-high" : "bg-chart-1"}`} style={{ flex: Math.max(hi() - lo(), 0.004) }} />
                        <View style={{ flex: Math.max(1 - hi(), 0) }} />
                      </View>
                    );
                  }}
                </Each>
              </View>
            </Scroll>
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
            <View testID="skyline" class="flex-row items-end gap-px" style={{ height: SKY_HEIGHT }}>
              <Each of={p()!.skyline.buckets}>
                {(v) => <View class="rounded-t-sm bg-chart-2" style={{ flex: 1, height: Math.max(1, (v() / maxDepth()) * SKY_HEIGHT) }} />}
              </Each>
            </View>
          </Card>
          <View class="flex-[2] gap-4">
            <Card title={t("sky.selected")} testID="picked-card">
              <If when={picked()} else={<Text class="text-[12px] text-muted-foreground">{t("sky.pressSpan")}</Text>}>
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
                      <View role="button" accessibilityLabel={c().path} onPress={() => choose(c())} class={`h-7 flex-row items-center gap-2 rounded-md px-2 hover:bg-accent ${isPicked(c()) ? "bg-accent" : ""}`}>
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
