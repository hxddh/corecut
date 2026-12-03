// View 2 · Zone-map skyline: per-chunk [min, max] spans above, overlap depth below.
import { computed, Scroll, signal, Text, View } from "nsh";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { bytes, count, fixed } from "../format";
import { act, physics, state } from "../store";
import type { ChunkView } from "../types";
import { Card, Chip } from "../ui";

const STRIP_ROWS = 160;
const SKY_HEIGHT = 120;

export function Skyline() {
  const picked = signal<ChunkView | null>(null);
  const p = () => physics();
  // Spread the strip over at most STRIP_ROWS rows, in file order.
  const rows = computed(() => {
    const cs = p()?.chunks ?? [];
    if (cs.length <= STRIP_ROWS) return cs;
    const step = cs.length / STRIP_ROWS;
    return Array.from({ length: STRIP_ROWS }, (_, i) => cs[Math.floor(i * step)]);
  });
  const maxDepth = () => Math.max(1, ...(p()?.skyline.buckets ?? [1]));
  return (
    <View class="flex-1 gap-3 p-4">
      <Scroll horizontal class="max-h-[40px]">
        <View class="flex-row gap-1.5">
          <Each of={state().sortable_columns}>
            {(c) => (
              <Chip
                label={c()}
                testID={`pick-${c()}`}
                on={state().column === c()}
                onPress={() => act(() => Corecut.selectColumn(c()))}
              />
            )}
          </Each>
        </View>
      </Scroll>
      <If
        when={p()}
        else={<Text class="text-[13px] text-muted-foreground">{t("sky.noStats")}</Text>}
      >
        <View class="flex-row items-end gap-8 px-1">
          <Text testID="skyline-column" class="text-[16px] font-semibold text-foreground">{p()!.column.path}</Text>
          <Text class="text-[12px] text-muted-foreground">{t("sky.intervals", { n: count(p()!.overlap.intervals) })}</Text>
          <Text testID="skyline-ebsf" class="text-[12px] text-muted-foreground">{t("sky.ebsf", { v: fixed(p()!.overlap.ebsf) })}</Text>
          <Text class="text-[12px] text-muted-foreground">{t("sky.depth", { v: fixed(p()!.overlap.mean_overlap_depth, 2) })}</Text>
          <Text testID="skyline-shape" class="text-[12px] text-muted-foreground">{p()!.skyline.degenerate ? t("sky.single") : p()!.skyline.empty ? t("sky.noBounds") : t("sky.range")}</Text>
        </View>
        <View class="flex-1 flex-row gap-3">
          <Card title={t("sky.spans")} class="flex-[3]">
            <Scroll class="flex-1">
              <View testID="zone-strip" class="gap-px">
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
                        onPress={() => picked.set(c())}
                        class="h-[4px] flex-row"
                      >
                        <View style={{ flex: lo() }} />
                        <View class={wide() ? "rounded-sm bg-high" : "rounded-sm bg-chart-1"} style={{ flex: Math.max(hi() - lo(), 0.004) }} />
                        <View style={{ flex: Math.max(1 - hi(), 0) }} />
                      </View>
                    );
                  }}
                </Each>
              </View>
            </Scroll>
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
                    <View role="button" onPress={() => picked.set(c())} class="flex-row gap-2 rounded-md px-1 py-1 hover:bg-accent">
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
