// View 2 · Zone maps or fragments: the skyline (per-chunk [min, max] spans
// above, overlap depth below) or the fragment and index matrix.
import { computed, keymap, Scroll, signal, Text, View } from "nsh";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { bytes, count, fixed, num, pct } from "../format";
import { act, physics, state } from "../store";
import type { ChunkView } from "../types";
import { Card, Segmented } from "../ui";
import { ColumnChooser } from "./Columns";
import { Matrix } from "./Matrix";

const STRIP_ROWS = 120;
const SKY_HEIGHT = 120;

type Mode = "zones" | "matrix";

/** The mode picked for a dataset; Lance opens on the matrix. */
const modePick = signal<{ id: string; mode: Mode } | null>(null);

export function Skyline() {
  const id = () => state().dataset?.dataset.dataset_id ?? "";
  const mode = (): Mode => {
    const p = modePick();
    if (p && p.id === id()) return p.mode;
    return state().dataset?.dataset.format === "lance" ? "matrix" : "zones";
  };
  return (
    <View class="flex-1 gap-3 p-4">
      <Segmented
        items={[
          { value: "zones" as Mode, label: t("sky.modeZones"), testID: "mode-zones" },
          { value: "matrix" as Mode, label: t("sky.modeMatrix"), testID: "mode-matrix" },
        ]}
        value={mode()}
        onChange={(m) => modePick.set({ id: id(), mode: m })}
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
  keymap.bind(
    {
      arrowdown: () => step(1),
      arrowup: () => step(-1),
    },
    { scope: "app", when: "notEditing" },
  );
  const step = (d: number) => {
    const rs = rows();
    if (rs.length === 0) return;
    const at = rs.findIndex((c) => isPicked(c));
    choose(rs[Math.max(0, Math.min(rs.length - 1, at < 0 ? (d > 0 ? 0 : rs.length - 1) : at + d))]);
  };
  const maxDepth = () => Math.max(1, ...(p()?.skyline.buckets ?? [1]));
  return (
    <View class="flex-1 gap-3">
      <ColumnChooser prefix="pick" selected={state().column ? [state().column!] : []} onPick={(c) => act(() => Corecut.selectColumn(c))} />
      <If
        when={p()}
        else={<Text class="text-[13px] text-muted-foreground">{t("sky.noStats")}</Text>}
      >
        <View class="flex-row items-end gap-8 px-1">
          <Text testID="skyline-column" class="text-[16px] font-semibold text-foreground">{p()!.column.path}</Text>
          <Text class="text-[12px] text-muted-foreground">{t("sky.intervals", { n: count(p()!.overlap.intervals) })}</Text>
          <Text testID="skyline-ebsf" class="text-[12px] text-muted-foreground">{t("sky.ebsf", { v: fixed(p()!.overlap.ebsf) })}</Text>
          <Text class="text-[12px] text-muted-foreground">{t("sky.depth", { v: fixed(p()!.overlap.mean_overlap_depth, 2) })}</Text>
          <If when={p()!.column.intra}>
            {(i) => <Text testID="skyline-intra" class="text-[12px] text-muted-foreground">{t("sky.intra", { n: count(i().partitions), v: fixed(i().ebsf), ideal: fixed(i().ideal_ebsf) })}</Text>}
          </If>
          <Text testID="skyline-shape" class="text-[12px] text-muted-foreground">{p()!.skyline.degenerate ? t("sky.single") : p()!.skyline.empty ? t("sky.noBounds") : t("sky.range")}</Text>
        </View>
        <If when={p()!.page_index_ratio !== null && p()!.page_index_ratio !== undefined}>
          <View class="flex-row items-center gap-6 px-1">
            <Text testID="skyline-page-index" class={`text-[12px] tabular-nums ${(num(p()!.page_index_ratio) ?? 1) < 1 ? "text-medium" : "text-muted-foreground"}`}>{t("sky.pageIndex", { v: pct(p()!.page_index_ratio, 0) })}</Text>
            <Text testID="skyline-bloom" class="text-[12px] tabular-nums text-muted-foreground">{t("sky.bloomCover", { v: pct(p()!.bloom_ratio, 0) })}</Text>
            <If when={(num(p()!.page_index_ratio) ?? 1) < 1}>
              <Text class="flex-1 text-[12px] text-muted-foreground" numberOfLines={1}>{t("sky.pageIndexHint")}</Text>
            </If>
          </View>
        </If>
        <View class="flex-1 flex-row gap-3">
          <Card title={t("sky.spans")} class="flex-[3]">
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
                        <View class={`h-[6px] rounded-sm ${isPicked(c()) ? "bg-foreground" : wide() ? "bg-high" : "bg-chart-1"}`} style={{ flex: Math.max(hi() - lo(), 0.004) }} />
                        <View style={{ flex: Math.max(1 - hi(), 0) }} />
                      </View>
                    );
                  }}
                </Each>
              </View>
            </Scroll>
            <View testID="axis" class="gap-0.5 border-t border-border pt-1">
              <View class="flex-row">
                <Each of={[0, 1, 2, 3, 4]}>{(i) => <View class={`h-1.5 flex-1 ${i() === 0 ? "" : "border-l border-border"}`} />}</Each>
                <View class="h-1.5 border-l border-border" />
              </View>
              <View class="flex-row items-center">
                <Text testID="axis-min" class="flex-1 font-mono text-[10px] text-muted-foreground" numberOfLines={1}>{ends().lo}</Text>
                <Text class="flex-1 text-center text-[10px] tabular-nums text-muted-foreground">25%</Text>
                <Text class="flex-1 text-center text-[10px] tabular-nums text-muted-foreground">50%</Text>
                <Text class="flex-1 text-center text-[10px] tabular-nums text-muted-foreground">75%</Text>
                <Text testID="axis-max" class="flex-1 text-right font-mono text-[10px] text-muted-foreground" numberOfLines={1}>{ends().hi}</Text>
              </View>
            </View>
            <Text class="text-[11px] text-muted-foreground">{t("sky.caption")}</Text>
            <View testID="skyline" class="flex-row items-end gap-px" style={{ height: SKY_HEIGHT }}>
              <Each of={p()!.skyline.buckets}>
                {(v) => <View class="rounded-t-sm bg-chart-2" style={{ flex: 1, height: Math.max(1, (v() / maxDepth()) * SKY_HEIGHT) }} />}
              </Each>
            </View>
          </Card>
          <View class="flex-[2] gap-3">
            <Card title={t("sky.selected")}>
              <If when={picked()} else={<Text class="text-[12px] text-muted-foreground">{t("sky.pressSpan")}</Text>}>
                {(c) => (
                  <View testID="picked" class="gap-1">
                    <Text class="text-[13px] text-foreground" numberOfLines={2}>{c().path}</Text>
                    <Text class="text-[12px] text-muted-foreground">{t("sky.picked", { file: c().file_id, unit: c().unit_ordinal, rows: count(c().row_count), bytes: bytes(c().compressed_bytes) })}</Text>
                    <Text class="text-[12px] text-muted-foreground">{t("sky.writer", { w: c().writer ?? t("sky.unknown") })}</Text>
                    <Text class="text-[12px] text-muted-foreground">{c().min_display !== undefined ? t("sky.valueRange", { lo: String(c().min_display), hi: String(c().max_display) }) : t("sky.rankRange", { lo: String(c().min_rank), hi: String(c().max_rank) })}</Text>
                  </View>
                )}
              </If>
            </Card>
            <Card title={t("sky.widest")} class="flex-1">
              <Scroll class="flex-1">
                <Each of={p()!.widest}>
                  {(c) => (
                    <View role="button" onPress={() => choose(c())} class={`flex-row gap-2 rounded-md px-1 py-1 hover:bg-accent ${isPicked(c()) ? "bg-accent" : ""}`}>
                      <Text class="w-[64px] text-[12px] tabular-nums text-high">{fixed((c().x1 ?? 0) - (c().x0 ?? 0), 3)}</Text>
                      <Text class="flex-1 text-[12px] text-foreground" numberOfLines={1}>{c().path}</Text>
                      <Text class="text-[12px] text-muted-foreground">{bytes(c().compressed_bytes)}</Text>
                    </View>
                  )}
                </Each>
              </Scroll>
            </Card>
          </View>
        </View>
      </If>
    </View>
  );
}
