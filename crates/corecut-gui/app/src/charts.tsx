// Native charts (Native Shell's `Plot`): one native node per chart, keyboard
// stepping (← → Home End), a screen-reader description and motion that
// follows the system's reduce-motion setting. They draw only what the core
// computed; pressing a mark scopes the pages to it or opens its evidence.
import { accentColor, computed, signal, Text, token, View } from "nsh";
import type { JSX } from "nsh";
import { Area, Bar, Cell, Dot, Grid, Plot, PlotAxis, Treemap } from "nsh/base/plot";
import { t } from "nsh/i18n";
import { bytes, count, num, share, whenSecond } from "./format";
import { DragPill, tip } from "./ui";
import type { ColumnDiff, ColumnStats, DragItem, HistoryEntry, Overview, FragmentMatrix, PartitionHeat, ScopeChoice, TimeBucket } from "./types";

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

/** What each color stands for, under or over a chart. */
export function Legend(props: { items: { label: string; swatch: string }[]; testID?: string }) {
  return (
    <View testID={props.testID} class="flex-row flex-wrap gap-x-4 gap-y-1">
      <Each of={props.items}>
        {(x) => (
          <View class="flex-row items-center gap-1.5">
            <View class={`size-2 rounded-sm ${x().swatch}`} />
            <Text class="text-[11px] text-muted-foreground">{x().label}</Text>
          </View>
        )}
      </Each>
    </View>
  );
}

/** One horizontal bar of parts of a whole, 2 px apart; the rest of the
 *  track stays empty. A part that is not nothing is always seen. */
export function PartsBar(props: { parts: { value: number; tone: string; label: string }[]; total: number; testID?: string; height?: number }) {
  const total = () => Math.max(1, props.total);
  const parts = () => props.parts.filter((p) => p.value > 0);
  const rest = () => Math.max(0, total() - parts().reduce((n, p) => n + p.value, 0));
  return (
    <View testID={props.testID} class="flex-1 flex-row gap-0.5 overflow-hidden rounded-[4px] bg-muted" style={{ height: props.height ?? 12 }} accessibilityLabel={parts().map((p) => p.label).join(", ")}>
      <Each of={parts()}>
        {(p) => <View class={p().tone} style={{ flex: p().value / total(), minWidth: 3 }} tooltip={tip(p().label)} />}
      </Each>
      <View style={{ flex: rest() / total() }} />
    </View>
  );
}

/** What one query reads of the table: the bar's length is the share. */
export function ReadBar(props: { bytes: number; total: number; label: string }) {
  return <PartsBar parts={[{ value: props.bytes, tone: "bg-chart-1", label: props.label }]} total={props.total} height={12} />;
}

/** A query before and after its rewrite, on one scale: what was read (grey),
 *  what is read now (solid), and what the plan predicted (outlined around
 *  it). */
export function BeforeAfterBars(props: { before: number | null; predicted: number | null; after: number | null }) {
  const max = () => Math.max(1, props.before ?? 0, props.predicted ?? 0, props.after ?? 0);
  const width = (v: number) => `${Math.max(0.4, (100 * v) / max())}%`;
  const row = (label: string, v: number | null, tone: string, hollow: number | null) => (
    <View class="flex-row items-center gap-3" tooltip={hollow !== null ? tip(`${t("proof.predicted")} ${bytes(hollow)}`) : undefined}>
      <Text class="w-[52px] text-[12px] text-muted-foreground">{label}</Text>
      <View class="h-[18px] flex-1 justify-center">
        {hollow !== null ? <View class="absolute left-0 h-[18px] rounded-[4px] border border-chart-1" style={{ width: width(hollow) as `${number}%` }} /> : null}
        {v !== null ? <View class={`h-[10px] rounded-r-[4px] ${tone}`} style={{ width: width(v) as `${number}%` }} /> : null}
      </View>
      <Text class="w-[84px] text-right text-[12px] tabular-nums text-foreground">{v === null ? "–" : bytes(v)}</Text>
    </View>
  );
  return (
    <View class="gap-1">
      {row(t("proof.before"), props.before, "bg-chart-5", null)}
      {row(t("proof.after"), props.after, "bg-chart-1", props.predicted)}
    </View>
  );
}

/** What an index covers, by rows and by bytes: what it leaves out is scanned
 *  by every query that uses it. */
export function IndexBars(props: { i: FragmentMatrix["indices"][number]; deletedRows: number; totalBytes: number }) {
  const i = () => props.i;
  const rows = () => (i().covered_rows ?? 0) + (i().uncovered_rows ?? 0);
  const all = () => rows() + props.deletedRows;
  const line = (label: string, bar: JSX.Element, value: string, testID: string) => (
    <View class="flex-row items-center gap-3">
      <Text class="w-[44px] text-[12px] text-muted-foreground">{label}</Text>
      {bar}
      <Text testID={testID} class="w-[190px] text-[12px] tabular-nums text-foreground line-clamp-1">{value}</Text>
    </View>
  );
  const part = (key: "ix.indexed" | "ix.unindexed" | "ix.deleted", v: string) => `${t(key)} ${v}`;
  return (
    <View class="gap-1">
      {line(
        t("ix.rows"),
        <PartsBar
          total={all()}
          parts={[
            { value: i().covered_rows ?? 0, tone: "bg-chart-1", label: part("ix.indexed", count(i().covered_rows)) },
            { value: i().uncovered_rows ?? 0, tone: "bg-chart-3", label: part("ix.unindexed", count(i().uncovered_rows)) },
            { value: props.deletedRows, tone: "bg-chart-5", label: part("ix.deleted", count(props.deletedRows)) },
          ]}
        />,
        t("ix.rowsOf", { share: share(rows() > 0 ? (i().covered_rows ?? 0) / rows() : 1), n: count(i().covered_rows), total: count(rows()) }),
        `index-rows-${i().name}`,
      )}
      {i().uncovered_bytes !== null
        ? line(
            t("ix.bytes"),
            <PartsBar
              total={props.totalBytes}
              parts={[
                { value: Math.max(0, props.totalBytes - i().uncovered_bytes!), tone: "bg-chart-1", label: part("ix.indexed", bytes(Math.max(0, props.totalBytes - i().uncovered_bytes!))) },
                { value: i().uncovered_bytes!, tone: "bg-chart-3", label: part("ix.unindexed", bytes(i().uncovered_bytes)) },
              ]}
            />,
            i().uncovered_bytes! > 0 ? t("ix.scanned", { bytes: bytes(i().uncovered_bytes) }) : t("ix.scannedNone"),
            `index-bytes-${i().name}`,
          )
        : null}
    </View>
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
      class="h-[140px] w-full focus-visible:ring-2 focus-visible:ring-ring rounded-md"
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
        labelClass="px-1.5 py-1 text-[11px] text-white"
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
      class="h-[140px] mb-5 ml-12 focus-visible:ring-2 focus-visible:ring-ring rounded-md"
    >
      <Bar value="files" color="tone" cornerRadii={{ topLeft: 2, topRight: 2 }} inactiveOpacity={0.6} />
      <PlotAxis placement="bottom" ticks={6} labelClass={AXIS} format={(i) => rows()[i]?.label ?? ""} />
      <PlotAxis placement="left" ticks={3} labelClass={AXIS} format={(v) => count(v)} />
    </Plot>
  );
}

const OP_FILLS = ["fill-chart-1", "fill-chart-2", "fill-chart-3", "fill-chart-4", "fill-chart-5"];

/** Commits (or file times) over time: one bar per period, stacked by what
 *  the commits did. A log that names no operation draws its commits, one
 *  without commits the files written; with neither it says so. */
export function OpsTimeline(props: { buckets: TimeBucket[]; when: (ms: number | null) => string }) {
  const sum = (f: (b: TimeBucket) => number) => props.buckets.reduce((n, b) => n + f(b), 0);
  // The four most frequent operations by name, the rest together.
  const series = computed(() => {
    const tally: Record<string, number> = {};
    for (const b of props.buckets) for (const [k, v] of Object.entries(b.operations)) tally[k] = (tally[k] ?? 0) + v;
    const names = Object.entries(tally)
      .filter(([, n]) => n > 0)
      .sort((a, b) => b[1] - a[1])
      .map(([k]) => k);
    if (names.length === 0) return sum((b) => b.commits) > 0 ? ["commits"] : sum((b) => b.files) > 0 ? ["files"] : [];
    return names.length > 4 ? [...names.slice(0, 4), "other"] : names;
  });
  const rows = computed(() => {
    const names = series();
    return props.buckets.map((b, i) => {
      const r: Record<string, number> = { i };
      for (const name of names) r[`op:${name}`] = b.operations[name] ?? 0;
      if (names[0] === "commits" && names.length === 1) r["op:commits"] = b.commits;
      if (names[0] === "files" && names.length === 1) r["op:files"] = b.files;
      if (names.includes("other")) r["op:other"] = Object.entries(b.operations).reduce((n, [k, v]) => (names.includes(k) ? n : n + v), 0);
      return r;
    });
  });
  const title = (name: string) => (name === "files" ? t("chart.filesSeries") : name === "commits" ? t("fx.commits") : name === "other" ? t("chart.otherOps") : name);
  // Minutes apart, the ticks need seconds to differ.
  const short = () => (props.buckets[props.buckets.length - 1]?.start_ms ?? 0) - (props.buckets[0]?.start_ms ?? 0) < 600_000;
  const tick = (i: number) => (short() ? whenSecond : props.when)(props.buckets[i]?.start_ms ?? null);
  const hover = signal<number | null>(null);
  const at = () => (hover() === null ? null : props.buckets[hover()!] ?? null);
  const lines = (b: TimeBucket) => {
    const ops = Object.entries(b.operations).map(([k, v]) => `${k} ${count(v)}`);
    if (ops.length === 0 && b.commits > 0) ops.push(`${t("fx.commits")} ${count(b.commits)}`);
    return b.files > 0 ? [...ops, t("chart.filesWritten", { n: count(b.files), bytes: bytes(b.bytes) })] : ops;
  };
  return (
    <If when={series().length > 0} else={<Text testID="fx-timeline-none" class="py-6 text-center text-[12px] text-muted-foreground">{t("chart.timelineNone")}</Text>}>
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
          tooltipContent={at() ? <ChartTip title={props.when(at()!.start_ms)} lines={lines(at()!)} /> : undefined}
          class="h-[150px] mb-5 ml-12 rounded-md focus-visible:ring-2 focus-visible:ring-ring"
        >
          <Each of={series()}>{(name, i) => <Bar value={`op:${name()}`} stack="ops" class={OP_FILLS[i() % OP_FILLS.length]} inactiveOpacity={0.6} />}</Each>
          <PlotAxis placement="left" ticks={3} labelClass={AXIS} format={(v) => (Number.isInteger(v) ? count(v) : "")} />
          <PlotAxis placement="bottom" ticks={3} labelClass={AXIS} format={tick} />
        </Plot>
        <If when={series().length > 1}>
          <Legend items={series().map((name, i) => ({ label: title(name), swatch: OP_FILLS[i % OP_FILLS.length].replace("fill-", "bg-") }))} />
        </If>
      </View>
    </If>
  );
}

/** Snapshots over real time: the data size as an area, a dot per snapshot
 *  (picked ones marked). Its health is in the tooltip and the table. */
export function HistoryChart(props: { entries: HistoryEntry[]; picked: string[]; onPick: (path: string) => void; when: (ms: number | null) => string }) {
  const rows = computed(() =>
    props.entries.map((e) => ({ x: e.created_at_ms, bytes: e.totals.active_data_bytes, health: e.assessed ? String(e.health_score) : t("ov.notAssessed"), tone: props.picked.includes(e.path) ? "picked" : "ok", e })),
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
      class="h-[160px] mb-5 ml-16 mr-2 rounded-md focus-visible:ring-2 focus-visible:ring-ring"
    >
      <Grid ticks={3} class="stroke-border" />
      <Area y1="bytes" y0={0} curve="linear" class="fill-chart-1/25 stroke-chart-1" />
      <Dot value="bytes" color="tone" r={3.5} hitRadius={8} />
      <PlotAxis placement="left" ticks={3} labelClass={AXIS} format={(v) => bytes(v)} />
      <PlotAxis placement="bottom" ticks={3} labelClass={AXIS} format={(v) => props.when(v)} />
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
        labelClass="px-1.5 py-1 text-[11px] text-white"
        leafClass={(d: { id: string; parent: string; name: string; value: number; dirty: number; p: ScopeChoice | null }) => (props.picked && d.p && d.p.label === props.picked ? "border-2 border-foreground" : "")}
        groupClass="fill-muted"
      />
    </Plot>
    </View>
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
        class="ml-[160px] rounded-md focus-visible:ring-2 focus-visible:ring-ring"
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
      class="mb-5 ml-[132px] rounded-md focus-visible:ring-2 focus-visible:ring-ring"
      style={{ height: Math.min(420, Math.max(96, parts().length * 14 + 28)) }}
    >
      <Cell x="x" y="y" value="files" cornerRadii={2} inactiveOpacity={0.55} hoverCellClass="rounded-sm outline-2 outline-foreground" />
      <PlotAxis placement="left" labelClass={`${AXIS} font-mono`} ticks={Math.min(parts().length, 12)} />
      <PlotAxis placement="bottom" ticks={Math.min(xs().length, 4)} labelClass={AXIS} format={(i) => props.when(props.heat.buckets[i] ?? null)} />
    </Plot>
    </View>
  );
}
