// Native charts (Native Shell's `Plot`): one native node per chart, keyboard
// stepping (← → Home End), a screen-reader description and motion that
// follows the system's reduce-motion setting. They draw only what the core
// computed; pressing a mark scopes the pages to it or opens its evidence.
import { accentColor, computed, signal, Text, token, View } from "nsh";
import { Arc, Area, Bar, Cell, Dot, Grid, Line, Plot, PlotAxis, Treemap } from "nsh/base/plot";
import { t } from "nsh/i18n";
import { bytes, count, num, share } from "./format";
import { DragPill } from "./ui";
import type { ColumnDiff, ColumnStats, DragItem, HistoryEntry, Overview, PartitionHeat, PartitionRoi, ScopeChoice, TimeBucket, WriterCohort } from "./types";

/** At most this many tiles in a treemap: the rest are too small to read. */
const TILES = 120;

/** The charts' main color: the accent the user chose in the system's
 *  settings (macOS, Windows, the desktop portal), else the theme's. */
export const ACCENT = (): string => accentColor() ?? token("chart-1");

/** The motion every chart shares: short, and none with reduced motion. */
export const MOTION = { appear: { duration: 260 }, update: { duration: 200 } };
/** Axis labels. */
export const AXIS = "text-[11px] text-muted-foreground tabular-nums";
/** The hover's cross line on a band scale. */
export const CROSS = "w-full bg-accent/60";

/** A chart's tooltip: a title line and detail lines. */
export function ChartTip(props: { title: string; lines: string[] }) {
  return (
    <View class="gap-0.5 rounded-md border border-border bg-popover px-2 py-1.5 shadow-md">
      <Text class="text-[12px] font-medium text-foreground">{props.title}</Text>
      <Each of={props.lines}>{(l) => <Text class="text-[11px] tabular-nums text-muted-foreground">{l()}</Text>}</Each>
    </View>
  );
}

/** The health score as a half-ring gauge. */
export function HealthGauge(props: { score: number; tone: string }) {
  const end = () => -Math.PI / 2 + Math.PI * Math.max(0, Math.min(100, props.score)) / 100;
  return (
    <Plot
      testID="health-gauge"
      data={[]}
      interactive={false}
      motion={MOTION}
      appearGeneration={0}
      accessibilityLabel={t("chart.health", { score: props.score })}
      class="h-[64px] w-[128px]"
    >
      <Arc startAngle={-Math.PI / 2} endAngle={Math.PI / 2} innerRadius="78%" outerRadius="100%" cornerRadius={3} class="fill-muted" />
      <Arc startAngle={-Math.PI / 2} endAngle={end()} innerRadius="78%" outerRadius="100%" cornerRadius={3} class={props.tone.replace("text-", "fill-")} />
    </Plot>
  );
}

/** Reclaimable bytes as one stacked bar: orphans, historical files, dead columns. */
export function ReclaimBar(props: { r: Overview["reclaimable"] }) {
  const parts = () => [
    { key: "orphans", label: t("chart.orphans"), v: props.r.orphan_bytes, fill: "fill-chart-3" },
    { key: "historical", label: t("chart.historical"), v: props.r.historical_bytes, fill: "fill-chart-2" },
    { key: "dead", label: t("chart.dead"), v: props.r.dead_column_bytes, fill: "fill-dead" },
  ];
  const row = () => [{ row: "r", orphans: props.r.orphan_bytes, historical: props.r.historical_bytes, dead: props.r.dead_column_bytes }];
  return (
    <View class="gap-1">
      <Plot
        testID="reclaim-bar"
        data={row()}
        yScale={{ type: "band", paddingInner: 0, paddingOuter: 0 }}
        xScale={{ type: "linear", domain: [0, Math.max(1, props.r.total_bytes)] }}
        interactive={false}
        motion={MOTION}
        appearGeneration={0}
        accessibilityLabel={t("chart.reclaim", { orphans: bytes(props.r.orphan_bytes), historical: bytes(props.r.historical_bytes), dead: bytes(props.r.dead_column_bytes) })}
        class="h-[8px] w-full overflow-hidden rounded-full bg-muted"
      >
        <Each of={parts()}>{(p) => <Bar value={p().key as "orphans"} stack="r" class={p().fill} />}</Each>
      </Plot>
      <View class="flex-row flex-wrap gap-x-3">
        <Each of={parts().filter((p) => p.v > 0)}>
          {(p) => (
            <View class="flex-row items-center gap-1">
              <View class={`size-1.5 rounded-full ${p().fill.replace("fill-", "bg-")}`} />
              <Text class="text-[11px] tabular-nums text-muted-foreground">{`${p().label} ${bytes(p().v)}`}</Text>
            </View>
          )}
        </Each>
      </View>
    </View>
  );
}

/** What a column's tile says about it: dead, mostly PLAIN, or fine. */
function columnTone(c: ColumnStats): string {
  if (c.is_dead) return "dead";
  if ((num(c.plain_ratio) ?? 0) >= 0.5 && c.dict_present) return "plain";
  return "ok";
}

/** Every column as a tile, its area its compressed bytes. */
export function ColumnTreemap(props: { columns: ColumnStats[]; onPick: (c: ColumnStats) => void }) {
  const rows = () =>
    [...props.columns]
      .filter((c) => c.compressed_bytes > 0)
      .sort((a, b) => b.compressed_bytes - a.compressed_bytes)
      .slice(0, TILES)
      .map((c) => ({ id: c.path, value: c.compressed_bytes, tone: columnTone(c), c }));
  const hover = signal<number | null>(null);
  const at = () => (hover() === null ? null : rows()[hover()!] ?? null);
  // The tile under the pointer drags its column (onto Compare or the evidence pane).
  const drag = (): DragItem | undefined => (at() ? { kind: "column", path: at()!.c.path, field_id: at()!.c.field_id } : undefined);
  return (
    <View dragValue={drag()} dragPreview={at() ? <DragPill label={at()!.id} /> : undefined}>
    <Plot
      testID="column-treemap"
      data={rows()}
      motion={MOTION}
      appearGeneration={0}
      colorScale={{ type: "ordinal", domain: ["ok", "plain", "dead"], range: [ACCENT(), token("high"), token("dead")] }}
      accessibilityLabel={t("chart.columns", { n: rows().length })}
      accessibilityValue={at() ? { text: `${at()!.id} ${bytes(at()!.value)}` } : null}
      onHoverChange={(e) => hover.set(e.index)}
      onMouseUp={() => at() && props.onPick(at()!.c)}
      tooltipPlacement="pointer"
      tooltipContent={at() ? <ChartTip title={at()!.id} lines={[`${bytes(at()!.value)} · ${share(at()!.c.share)}`, at()!.tone === "dead" ? t("chart.deadColumn") : at()!.tone === "plain" ? t("chart.plainColumn") : ""].filter((x) => x)} /> : undefined}
      class="h-[220px] w-full focus-visible:ring-2 focus-visible:ring-ring rounded-md"
    >
      <Treemap
        id="id"
        value="value"
        color="tone"
        paddingInner={1}
        cornerRadii={2}
        inactiveOpacity={0.55}
        label="id"
        valueLabel={(_d, v) => bytes(v)}
        labelClass="text-[11px] text-white"
      />
    </Plot>
    </View>
  );
}

/** Live data files by size (powers of two), the target file size marked. */
export function SizeHistogram(props: { buckets: Overview["file_sizes"]; targetMb: number }) {
  const target = () => props.targetMb * 1024 * 1024;
  const rows = () =>
    (props.buckets ?? []).map((b) => ({
      label: bytes(b.lo),
      files: b.files,
      bytes: b.bytes,
      lo: b.lo,
      hi: b.hi,
      tone: b.lo <= target() && target() < b.hi ? "target" : b.hi <= target() / 8 ? "small" : "ok",
    }));
  const hover = signal<number | null>(null);
  const at = () => (hover() === null ? null : rows()[hover()!] ?? null);
  return (
    <Plot
      testID="size-histogram"
      data={rows()}
      xScale={{ type: "band", paddingInner: 0.2 }}
      y="files"
      motion={MOTION}
      appearGeneration={0}
      colorScale={{ type: "ordinal", domain: ["small", "ok", "target"], range: [token("high"), ACCENT(), token("good")] }}
      accessibilityLabel={t("chart.sizes", { n: rows().length })}
      accessibilityValue={at() ? { text: t("chart.sizeBucket", { from: bytes(at()!.lo), to: bytes(at()!.hi), files: count(at()!.files) }) } : null}
      onHoverChange={(e) => hover.set(e.index)}
      crossLineClass={CROSS}
      tooltipContent={at() ? <ChartTip title={`${bytes(at()!.lo)} – ${bytes(at()!.hi)}`} lines={[t("chart.files", { n: count(at()!.files) }), bytes(at()!.bytes), at()!.tone === "target" ? t("chart.target") : at()!.tone === "small" ? t("chart.small") : ""].filter((x) => x)} /> : undefined}
      class="h-[140px] w-full pb-5 pl-8 focus-visible:ring-2 focus-visible:ring-ring rounded-md"
    >
      <Bar value="files" color="tone" cornerRadii={{ topLeft: 2, topRight: 2 }} inactiveOpacity={0.6} />
      <PlotAxis placement="bottom" ticks={6} labelClass={AXIS} format={(i) => rows()[i]?.label ?? ""} />
      <PlotAxis placement="left" ticks={3} labelClass={AXIS} format={(v) => count(v)} />
    </Plot>
  );
}

const OP_FILLS = ["fill-chart-1", "fill-chart-2", "fill-chart-3", "fill-chart-4", "fill-chart-5"];

/** Commits (or file times) over time: one bar per period, stacked by what
 *  the commits did; files written as a line on the right-hand axis. */
export function OpsTimeline(props: { buckets: TimeBucket[]; when: (ms: number | null) => string }) {
  // The four most frequent operations by name, the rest together.
  const ops = computed(() => {
    const tally: Record<string, number> = {};
    for (const b of props.buckets) for (const [k, v] of Object.entries(b.operations)) tally[k] = (tally[k] ?? 0) + v;
    const names = Object.entries(tally)
      .sort((a, b) => b[1] - a[1])
      .map(([k]) => k);
    return names.length > 4 ? [...names.slice(0, 4), "other"] : names;
  });
  const rows = computed(() => {
    const top = new Set(ops());
    return props.buckets.map((b, i) => {
      const r: Record<string, number> = { i, files: b.files, bytes: b.bytes, commits: b.commits };
      for (const name of ops()) r[`op:${name}`] = 0;
      for (const [k, v] of Object.entries(b.operations)) {
        const key = top.has(k) ? `op:${k}` : "op:other";
        r[key] = (r[key] ?? 0) + v;
      }
      // Without operations (file times), the files written are the bars.
      if (ops().length === 0) r["op:files"] = b.files;
      return r;
    });
  });
  const series = () => (ops().length > 0 ? ops() : ["files"]);
  const hover = signal<number | null>(null);
  const at = () => (hover() === null ? null : props.buckets[hover()!] ?? null);
  return (
    <View class="gap-1">
      <Plot
        testID="fx-timeline"
        data={rows()}
        xScale={{ type: "band", paddingInner: 0.15 }}
        motion={MOTION}
        appearGeneration={0}
        accessibilityLabel={t("chart.timeline", { n: rows().length })}
        accessibilityValue={at() ? { text: t("chart.period", { from: props.when(at()!.start_ms), commits: count(at()!.commits), files: count(at()!.files) }) } : null}
        onHoverChange={(e) => hover.set(e.index)}
        crossLineClass={CROSS}
        dotClass="size-2 rounded-full bg-foreground border border-background"
        tooltipContent={
          at() ? (
            <ChartTip
              title={props.when(at()!.start_ms)}
              lines={[...Object.entries(at()!.operations).map(([k, v]) => `${k} ${count(v)}`), t("chart.filesWritten", { n: count(at()!.files), bytes: bytes(at()!.bytes) })]}
            />
          ) : undefined
        }
        class="h-[150px] w-full rounded-md pb-5 pl-8 pr-8 focus-visible:ring-2 focus-visible:ring-ring"
      >
        <Each of={series()}>{(name, i) => <Bar value={`op:${name()}`} stack="ops" class={OP_FILLS[i() % OP_FILLS.length]} inactiveOpacity={0.6} />}</Each>
        <If when={ops().length > 0}>
          <Line y="files" scale="y2" class="stroke-foreground/60" />
          <PlotAxis placement="right" scale="y2" ticks={3} labelClass={AXIS} format={(v) => count(v)} />
        </If>
        <PlotAxis placement="left" ticks={3} labelClass={AXIS} format={(v) => count(v)} />
        <PlotAxis placement="bottom" ticks={4} labelClass={AXIS} format={(i) => props.when(props.buckets[i]?.start_ms ?? null)} />
      </Plot>
      <View class="flex-row flex-wrap gap-x-3">
        <Each of={series()}>
          {(name, i) => (
            <View class="flex-row items-center gap-1">
              <View class={`size-1.5 rounded-full ${OP_FILLS[i() % OP_FILLS.length].replace("fill-", "bg-")}`} />
              <Text class="text-[11px] text-muted-foreground">{name() === "files" ? t("chart.filesSeries") : name() === "other" ? t("chart.otherOps") : name()}</Text>
            </View>
          )}
        </Each>
        <If when={ops().length > 0}>
          <View class="flex-row items-center gap-1">
            <View class="h-px w-3 bg-foreground/60" />
            <Text class="text-[11px] text-muted-foreground">{t("chart.filesSeries")}</Text>
          </View>
        </If>
      </View>
    </View>
  );
}

/** Writers as bubbles: how large their row groups are (x, log scale), how
 *  much their files overlap on the key (y), how much they wrote (area). */
export function WriterBubbles(props: { cohorts: WriterCohort[]; onPick: (writer: string) => void }) {
  const rows = computed(() =>
    props.cohorts
      .filter((c) => c.median_unit_bytes !== null && c.median_unit_bytes > 0)
      .map((c) => ({ x: Math.log2(c.median_unit_bytes!), y: num(c.ebsf) ?? 0, r: c.bytes, codec: c.codecs[0] ?? "–", c })),
  );
  const codecs = () => [...new Set(rows().map((r) => r.codec))];
  const hover = signal<number | null>(null);
  const at = () => (hover() === null ? null : rows()[hover()!] ?? null);
  return (
    <Plot
      testID="writer-bubbles"
      data={rows()}
      x="x"
      xScale={{ type: "linear" }}
      yScale={{ type: "linear", domain: [0, 1] }}
      motion={MOTION}
      appearGeneration={0}
      colorScale={{ type: "ordinal", domain: codecs(), range: [ACCENT(), token("chart-2"), token("chart-3"), token("chart-4"), token("chart-5")] }}
      accessibilityLabel={t("chart.writers", { n: rows().length })}
      accessibilityValue={at() ? { text: at()!.c.writer } : null}
      onHoverChange={(e) => hover.set(e.index)}
      onMouseUp={() => at() && props.onPick(at()!.c.writer)}
      tooltipPlacement="pointer"
      tooltipContent={at() ? <ChartTip title={at()!.c.writer} lines={[t("chart.writerTip", { unit: bytes(at()!.c.median_unit_bytes ?? 0), overlap: share(at()!.c.ebsf), bytes: bytes(at()!.c.bytes) }), at()!.codec]} /> : undefined}
      class="h-[150px] w-full rounded-md pb-5 pl-8 focus-visible:ring-2 focus-visible:ring-ring"
    >
      <Grid ticks={3} class="stroke-border" />
      <Dot value="y" r="r" rScale={{ type: "sqrt", range: [4, 18] }} color="codec" inactiveOpacity={0.4} hitRadius={6} />
      <PlotAxis placement="left" ticks={3} labelClass={AXIS} format={(v) => share(v)} />
      <PlotAxis placement="bottom" ticks={4} labelClass={AXIS} format={(v) => bytes(2 ** v)} />
    </Plot>
  );
}

/** Snapshots over real time: the data size as an area, the health score as
 *  a line on the right-hand axis, a dot per snapshot (picked ones marked). */
export function HistoryChart(props: { entries: HistoryEntry[]; picked: string[]; onPick: (path: string) => void; when: (ms: number | null) => string }) {
  const rows = computed(() =>
    props.entries.map((e) => ({ x: e.created_at_ms, bytes: e.totals.active_data_bytes, health: e.health_score, tone: props.picked.includes(e.path) ? "picked" : "ok", e })),
  );
  const span = () => {
    const xs = rows().map((r) => r.x);
    const lo = Math.min(...xs);
    const hi = Math.max(...xs);
    return hi > lo ? ([lo, hi] as [number, number]) : ([lo - 3_600_000, hi + 3_600_000] as [number, number]);
  };
  const hover = signal<number | null>(null);
  const at = () => (hover() === null ? null : rows()[hover()!] ?? null);
  return (
    <Plot
      testID="history-chart-plot"
      data={rows()}
      x="x"
      xScale={{ type: "linear", domain: span() }}
      y2Scale={{ type: "linear", domain: [0, 100] }}
      motion={MOTION}
      appearGeneration={0}
      colorScale={{ type: "ordinal", domain: ["ok", "picked"], range: [ACCENT(), token("foreground")] }}
      accessibilityLabel={t("chart.history", { n: rows().length })}
      accessibilityValue={at() ? { text: t("hist.point", { when: props.when(at()!.x), health: at()!.health, size: bytes(at()!.bytes) }) } : null}
      onHoverChange={(e) => hover.set(e.index)}
      onMouseUp={() => at() && props.onPick(at()!.e.path)}
      crossLineClass="w-px bg-foreground/40"
      dotClass="size-2 rounded-full bg-chart-1 border border-background"
      tooltipContent={at() ? <ChartTip title={props.when(at()!.x)} lines={[t("chart.healthLine", { n: at()!.health }), bytes(at()!.bytes), t("chart.pickHint")]} /> : undefined}
      class="h-[160px] w-full rounded-md pb-5 pl-10 pr-8 focus-visible:ring-2 focus-visible:ring-ring"
    >
      <Grid ticks={3} class="stroke-border" />
      <Area y1="bytes" y0={0} curve="linear" class="fill-chart-1/25 stroke-chart-1" />
      <Line y="health" scale="y2" curve="linear" class="stroke-good" />
      <Dot value="bytes" color="tone" r={3.5} hitRadius={8} />
      <PlotAxis placement="left" ticks={3} labelClass={AXIS} format={(v) => bytes(v)} />
      <PlotAxis placement="right" scale="y2" ticks={3} labelClass={AXIS} format={(v) => String(Math.round(v))} />
      <PlotAxis placement="bottom" ticks={4} labelClass={AXIS} format={(v) => props.when(v)} />
    </Plot>
  );
}

/** Partitions as tiles: area their bytes, color the share that needs a
 *  rewrite. Grouped by the first partition field (`dt=…/region=…`). */
export function PartitionTreemap(props: { parts: ScopeChoice[]; picked: string | null; onPick: (p: ScopeChoice) => void }) {
  const rows = computed(() => {
    // The largest TILES partitions: past that, tiles are too small to read
    // and only cost the chart (the table below lists them all).
    const top = [...props.parts].sort((a, b) => b.bytes - a.bytes).slice(0, TILES);
    const groups = new Set<string>();
    const leaves = top.map((p) => {
      const segs = p.label.split("/");
      const group = segs.length > 1 ? segs[0] : "";
      if (group) groups.add(group);
      return { id: `p:${p.label}`, parent: group ? `g:${group}` : "", name: segs.length > 1 ? segs.slice(1).join("/") : p.label, value: p.bytes, dirty: p.bytes > 0 ? p.dirty_bytes / p.bytes : 0, p };
    });
    // Groups only help when they hold several partitions each.
    const grouped = groups.size > 1 && groups.size < leaves.length;
    const gs = grouped ? [...groups].map((g) => ({ id: `g:${g}`, parent: "", name: g, value: 0, dirty: 0, p: null as ScopeChoice | null })) : [];
    return [...gs, ...leaves.map((l) => (grouped ? l : { ...l, parent: "", name: l.p.label }))];
  });
  const hover = signal<number | null>(null);
  const at = () => (hover() === null ? null : rows()[hover()!] ?? null);
  // The tile under the pointer drags its partition (onto the scope or the evidence pane).
  const drag = (): DragItem | undefined => {
    const p = at()?.p;
    return p && p.scope.kind === "partition" ? { kind: "partition", value: p.scope.value, label: p.label } : undefined;
  };
  return (
    <View dragValue={drag()} dragPreview={drag() ? <DragPill label={at()!.p!.label} /> : undefined}>
    <Plot
      testID="partition-treemap"
      data={rows()}
      motion={MOTION}
      appearGeneration={0}
      colorScale={{ type: "sequential", domain: [0, 1], range: [ACCENT(), token("high")] }}
      accessibilityLabel={t("chart.partitions", { n: props.parts.length })}
      accessibilityValue={at() && at()!.p ? { text: `${at()!.p!.label} ${bytes(at()!.p!.bytes)}` } : null}
      onHoverChange={(e) => hover.set(e.index)}
      onMouseUp={() => at()?.p && props.onPick(at()!.p!)}
      tooltipPlacement="pointer"
      tooltipContent={
        at()?.p ? (
          <ChartTip
            title={at()!.p!.label}
            lines={[`${t("chart.files", { n: count(at()!.p!.files) })} · ${bytes(at()!.p!.bytes)}`, at()!.p!.dirty_bytes > 0 ? t("chart.dirtyShare", { bytes: bytes(at()!.p!.dirty_bytes), share: share(at()!.dirty) }) : t("chart.clean")]}
          />
        ) : undefined
      }
      class="h-[200px] w-full rounded-md focus-visible:ring-2 focus-visible:ring-ring"
    >
      <Treemap
        id="id"
        parent="parent"
        value="value"
        colorValue="dirty"
        paddingInner={[2, 1]}
        paddingTop={[14, 0]}
        cornerRadii={2}
        inactiveOpacity={0.55}
        label="name"
        labelClass="text-[11px] text-white"
        leafClass={(d: { id: string; parent: string; name: string; value: number; dirty: number; p: ScopeChoice | null }) => (props.picked && d.p && d.p.label === props.picked ? "border-2 border-foreground" : "")}
        groupClass="fill-muted"
      />
    </Plot>
    </View>
  );
}

/** The pruning funnel: what a lookup reads at each stage, now and after. */
export function FunnelChart(props: { stages: { stage: string; before: number; after: number }[]; label: (stage: string) => string }) {
  const rows = () => props.stages.map((s) => ({ ...s, name: props.label(s.stage) }));
  const hover = signal<number | null>(null);
  const at = () => (hover() === null ? null : rows()[hover()!] ?? null);
  return (
    <Plot
      testID="funnel-chart"
      data={rows()}
      xScale={{ type: "band", paddingInner: 0.3, groupPadding: 0.1 }}
      motion={MOTION}
      appearGeneration={0}
      accessibilityLabel={t("chart.funnel", { n: rows().length })}
      accessibilityValue={at() ? { text: `${at()!.name}: ${bytes(at()!.before)} → ${bytes(at()!.after)}` } : null}
      onHoverChange={(e) => hover.set(e.index)}
      crossLineClass={CROSS}
      tooltipContent={at() ? <ChartTip title={at()!.name} lines={[t("chart.now", { bytes: bytes(at()!.before) }), t("chart.afterPlan", { bytes: bytes(at()!.after) })]} /> : undefined}
      class="h-[140px] w-full rounded-md pb-5 pl-10 focus-visible:ring-2 focus-visible:ring-ring"
    >
      <Bar value="before" class="fill-chart-5" cornerRadii={{ topLeft: 2, topRight: 2 }} inactiveOpacity={0.6} />
      <Bar value="after" class="fill-chart-2" cornerRadii={{ topLeft: 2, topRight: 2 }} inactiveOpacity={0.6} />
      <PlotAxis placement="left" ticks={3} labelClass={AXIS} format={(v) => bytes(v)} />
      <PlotAxis placement="bottom" labelClass={AXIS} format={(i) => rows()[i]?.name ?? ""} />
    </Plot>
  );
}

/** The surgical ranking: each partition's return (bars, best first) and how
 *  much of the whole benefit the first N partitions bring (the line). */
export function RoiChart(props: { ranking: PartitionRoi[]; selected: number }) {
  const rows = computed(() => {
    const total = props.ranking.reduce((s, r) => s + r.excess_scan_bytes + r.reclaim_bytes, 0) || 1;
    let acc = 0;
    return props.ranking.map((r, i) => {
      acc += r.excess_scan_bytes + r.reclaim_bytes;
      return { i, label: r.label, scan: r.excess_scan_bytes, reclaim: r.reclaim_bytes, cum: acc / total, tone: i < props.selected ? "in" : "out", r };
    });
  });
  const hover = signal<number | null>(null);
  const at = () => (hover() === null ? null : rows()[hover()!] ?? null);
  return (
    <Plot
      testID="roi-chart"
      data={rows()}
      xScale={{ type: "band", paddingInner: 0.2 }}
      y2Scale={{ type: "linear", domain: [0, 1] }}
      motion={MOTION}
      appearGeneration={0}
      accessibilityLabel={t("chart.roi", { n: rows().length, selected: props.selected })}
      accessibilityValue={at() ? { text: `${at()!.label}: ${t("chart.cumulative", { share: share(at()!.cum) })}` } : null}
      onHoverChange={(e) => hover.set(e.index)}
      crossLineClass={CROSS}
      dotClass="size-2 rounded-full bg-good border border-background"
      tooltipContent={
        at() ? (
          <ChartTip
            title={at()!.label}
            lines={[t("chart.scanSaved", { bytes: bytes(at()!.scan) }), t("chart.reclaimed", { bytes: bytes(at()!.reclaim) }), t("chart.cumulative", { share: share(at()!.cum) })]}
          />
        ) : undefined
      }
      class="h-[130px] w-full rounded-md pb-1 pl-10 pr-8 focus-visible:ring-2 focus-visible:ring-ring"
    >
      <Bar value="scan" stack="roi" class="fill-chart-1" inactiveOpacity={0.5} />
      <Bar value="reclaim" stack="roi" class="fill-chart-3" inactiveOpacity={0.5} />
      <Line y="cum" scale="y2" curve="linear" class="stroke-good" />
      <PlotAxis placement="left" ticks={3} labelClass={AXIS} format={(v) => bytes(v)} />
      <PlotAxis placement="right" scale="y2" ticks={3} labelClass={AXIS} format={(v) => share(v)} />
    </Plot>
  );
}

/** Per column, what a rewrite changed: bytes saved left (green), grown
 *  right (orange), the largest changes first. */
export function DeltaBars(props: { columns: ColumnDiff[] }) {
  const rows = computed(() =>
    [...props.columns]
      .filter((c) => c.delta_bytes !== 0)
      .sort((a, b) => Math.abs(b.delta_bytes) - Math.abs(a.delta_bytes))
      .slice(0, 16)
      .map((c) => ({ path: c.path, delta: c.delta_bytes, tone: c.delta_bytes < 0 ? "saved" : "grew", c })),
  );
  const hover = signal<number | null>(null);
  const at = () => (hover() === null ? null : rows()[hover()!] ?? null);
  const span = () => Math.max(1, ...rows().map((r) => Math.abs(r.delta)));
  return (
    <If when={rows().length > 0}>
      <Plot
        testID="delta-bars"
        data={rows()}
        yScale={{ type: "band", paddingInner: 0.25 }}
        xScale={{ type: "linear", domain: [-span(), span()] }}
        motion={MOTION}
        appearGeneration={0}
        colorScale={{ type: "ordinal", domain: ["saved", "grew"], range: [token("good"), token("high")] }}
        accessibilityLabel={t("chart.delta", { n: rows().length })}
        accessibilityValue={at() ? { text: `${at()!.path} ${at()!.delta < 0 ? "−" : "+"}${bytes(Math.abs(at()!.delta))}` } : null}
        onHoverChange={(e) => hover.set(e.index)}
        crossLineClass="h-full bg-accent/60"
        tooltipContent={at() ? <ChartTip title={at()!.path} lines={[`${bytes(at()!.c.before_bytes ?? 0)} → ${bytes(at()!.c.after_bytes ?? 0)}`]} /> : undefined}
        class="w-full rounded-md pl-[160px] focus-visible:ring-2 focus-visible:ring-ring"
        style={{ height: Math.max(60, rows().length * 18 + 8) }}
      >
        <Bar base={0} value="delta" color="tone" cornerRadii={2} inactiveOpacity={0.5} />
        <PlotAxis placement="left" labelClass={`${AXIS} font-mono`} format={(i) => rows()[i]?.path ?? ""} />
      </Plot>
    </If>
  );
}

/** At most this many rows in the heat map (the partitions with most small files). */
const HEAT_ROWS = 120;

/** Small files written per partition per time bucket: which partitions
 *  keep getting small files, and when. Each cell's color is its count; a
 *  cell pressed (or the arrow keys and Return) picks its partition. */
export function PartitionHeatmap(props: { heat: PartitionHeat; when: (ms: number | null) => string; onPick: (partition: string, label: string) => void }) {
  const parts = () => props.heat.partitions.slice(0, HEAT_ROWS);
  const xs = () => props.heat.buckets.map((_, i) => String(i));
  const rows = computed(() =>
    props.heat.cells
      .filter((c) => c.p < HEAT_ROWS)
      .map((c) => ({ x: String(c.b), y: props.heat.partitions[c.p].label, files: c.files, bytes: c.bytes, p: props.heat.partitions[c.p], at: props.heat.buckets[c.b] })),
  );
  const max = () => Math.max(1, ...rows().map((r) => r.files));
  const hover = signal<number | null>(null);
  const at = () => (hover() === null ? null : rows()[hover()!] ?? null);
  const drag = (): DragItem | undefined => (at() ? { kind: "partition", value: at()!.p.partition, label: at()!.p.label } : undefined);
  // The cell under the pointer drags its partition (onto the scope or the evidence pane).
  return (
    <View dragValue={drag()} dragPreview={at() ? <DragPill label={at()!.p.label} /> : undefined}>
    <Plot
      testID="partition-heatmap"
      data={rows()}
      xScale={{ type: "band", domain: xs(), paddingInner: 0.08, paddingOuter: 0 }}
      yScale={{ type: "band", domain: parts().map((p) => p.label), paddingInner: 0.08, paddingOuter: 0 }}
      colorScale={{ type: "sequential", domain: [0, max()], range: [token("muted"), ACCENT()] }}
      motion={MOTION}
      appearGeneration={0}
      accessibilityLabel={t("chart.heat", { partitions: parts().length, buckets: xs().length })}
      accessibilityValue={at() ? { text: t("chart.heatCell", { partition: at()!.p.label, from: props.when(at()!.at), n: count(at()!.files) }) } : null}
      onHoverChange={(e) => hover.set(e.index)}
      onMouseUp={() => at() && props.onPick(at()!.p.partition, at()!.p.label)}
      tooltipPlacement="pointer"
      tooltipContent={at() ? <ChartTip title={at()!.p.label} lines={[props.when(at()!.at), t("chart.filesWritten", { n: count(at()!.files), bytes: bytes(at()!.bytes) })]} /> : undefined}
      class="w-full rounded-md pb-5 pl-[132px] focus-visible:ring-2 focus-visible:ring-ring"
      style={{ height: Math.min(420, Math.max(96, parts().length * 14 + 28)) }}
    >
      <Cell x="x" y="y" value="files" cornerRadii={2} inactiveOpacity={0.55} hoverCellClass="rounded-sm outline-2 outline-foreground" />
      <PlotAxis placement="left" labelClass={`${AXIS} font-mono`} ticks={Math.min(parts().length, 12)} />
      <PlotAxis placement="bottom" ticks={Math.min(xs().length, 4)} labelClass={AXIS} format={(i) => props.when(props.heat.buckets[i] ?? null)} />
    </Plot>
    </View>
  );
}
