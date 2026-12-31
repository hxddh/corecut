// Every column: what it weighs, how it is encoded and compressed, and how
// well its zone maps let a filter skip row groups. A sortable table; the
// selected column opens in Zone maps, in the evidence pane or in a plan.
import { computed, signal, Text, View } from "nsh";
import { DataTable, Input } from "nsh/base";
import { t } from "nsh/i18n";
import { bytes, fixed, num, share } from "../format";
import * as I from "../icons";
import { columnDrag, contextMenu, copyText, dataset, declaredKeys, fromQueries, inspectChunks, isLance, openColumn, sortable, sortBy, state, toggleKey } from "../store";
import type { ColumnStats } from "../types";
import { Btn, DragChip, INPUT, PageHeader, TABLE_CLASSES, Keyed, stableRows, PLAIN } from "../ui";
import { ColumnTreemap } from "../charts";
import { datasetLine } from "./Overview";

type Key = "path" | "key" | "kind" | "bytes" | "share" | "ratio" | "encoding" | "ebsf" | "intra";

function tags(c: ColumnStats): string[] {
  const plain = num(c.plain_ratio);
  return [
    c.is_dead ? t("ov.tag.dead") : null,
    plain !== null && plain >= 0.5 && c.dict_present ? t("ov.tag.plain") : null,
    c.codecs.includes("UNCOMPRESSED") ? t("ov.tag.uncompressed") : null,
    c.is_system_lineage ? t("ov.tag.lineage") : null,
  ].filter((x): x is string => x !== null);
}

/** How `c` is a query key ("" when it is not one). */
function keyLabel(c: ColumnStats): string {
  const k = dataset()?.keys.keys.find((q) => q.field_id === c.field_id);
  if (!k) return "";
  return fromQueries(k) ? t("keys.src.query") : t(`keys.src.${k.source}` as "keys.src.declared");
}

/** What a column's row sorts by, per key. */
function raw(c: ColumnStats, k: Key): number | string {
  switch (k) {
    case "path":
      return c.path.toLowerCase();
    case "key":
      return keyLabel(c) ? 0 : 1;
    case "kind":
      return c.key_kind;
    case "bytes":
    case "share":
      return c.compressed_bytes;
    case "ratio":
      return num(c.compression_ratio) ?? -1;
    case "encoding":
      return tags(c).join(",");
    case "ebsf":
      return num(c.overlap.ebsf) ?? -1;
    case "intra":
      return num(c.intra?.ebsf ?? null) ?? -1;
  }
}

/** The column picked in the table (its path). */
export const pickedColumn = signal<string | null>(null);

export function columnMenu(c: ColumnStats) {
  const canSort = sortable().includes(c.path);
  contextMenu([
    ...(canSort
      ? [
          ...(isLance() ? [] : [{ label: t("ctx.openZones"), onSelect: () => openColumn(c.path) }]),
          ...(isLance() ? [] : [{ label: t("ctx.sortBy"), onSelect: () => sortBy(c.path) }]),
        ]
      : []),
    ...(canSort ? [{ label: declaredKeys().includes(c.path) ? t("keys.unmark") : t("keys.mark"), onSelect: () => toggleKey(c.path) }] : []),
    { label: t("ctx.chunks"), onSelect: () => inspectChunks(c) },
    { label: t("ctx.copyName"), onSelect: () => void copyText(c.path) },
  ]);
}

export function ColumnsPage() {
  const filter = signal("");
  const sort = signal<{ key: Key; direction: "ascending" | "descending" } | null>({ key: "bytes", direction: "descending" });
  const partitioned = () => (dataset()?.columns ?? []).some((c) => c.intra);
  const rows = computed(() => {
    const q = filter().trim().toLowerCase();
    const cs = (dataset()?.columns ?? []).filter((c) => !q || c.path.toLowerCase().includes(q));
    const s = sort();
    if (s) {
      const dir = s.direction === "ascending" ? 1 : -1;
      cs.sort((a, b) => {
        const x = raw(a, s.key);
        const y = raw(b, s.key);
        return (x < y ? -1 : x > y ? 1 : 0) * dir;
      });
    }
    return cs;
  });
  // The same row objects while a column's cells read the same: the table
  // lays out again only the rows that changed.
  const keep = stableRows<Record<string, string>>();
  const data = computed(() =>
    keep(rows().map((c) => [c.path, {
      path: c.path,
      key: keyLabel(c) || "–",
      kind: state().vector_types[c.path] ?? (c.key_kind === "unsupported" ? t("cols.otherType") : c.key_kind),
      bytes: bytes(c.compressed_bytes),
      share: share(c.share),
      ratio: c.compression_ratio === null ? "–" : `${fixed(c.compression_ratio, 2)}×`,
      encoding: tags(c).join(" · ") || "–",
      // What a lookup reads matters on query keys only (as the CLI shows).
      ebsf: keyLabel(c) ? share(c.overlap.ebsf) : "–",
      intra: keyLabel(c) && c.intra ? share(c.intra.ebsf) : "–",
    }] as const)),
  );
  // High overlap and degraded encodings stand out.
  const cellClasses = computed(() => {
    const out: { row: number; column: number; class: string }[] = [];
    rows().forEach((c, row) => {
      // Overlap only matters on query keys.
      const key = !!keyLabel(c);
      if (key) out.push({ row, column: 1, class: "text-foreground font-medium" });
      if (tags(c).length > 0) out.push({ row, column: 6, class: "text-high" });
      if (key && !partitioned() && (num(c.overlap.ebsf) ?? 0) > 0.5) out.push({ row, column: 7, class: "text-high" });
      if (key && (num(c.intra?.ebsf ?? null) ?? 0) > 0.5) out.push({ row, column: 8, class: "text-high" });
      if (c.is_dead) out.push({ row, column: 0, class: "text-dead" });
    });
    return out;
  });
  const picked = () => (dataset()?.columns ?? []).find((c) => c.path === pickedColumn()) ?? null;
  const canSort = () => !!picked() && sortable().includes(picked()!.path);
  const columns = () => [
    { key: "path", title: t("cols.h.column"), width: 160, fixed: true, sortable: true, minWidth: 120, grow: isLance() ? 1 : undefined },
    { key: "key", title: t("cols.h.key"), width: 104, sortable: true },
    { key: "kind", title: t("cols.h.kind"), width: 68, sortable: true },
    { key: "bytes", title: t("cols.h.bytes"), width: 88, align: "end" as const, sortable: true },
    { key: "share", title: t("cols.h.share"), width: 70, align: "end" as const, sortable: true },
    { key: "ratio", title: t("cols.h.ratio"), width: 120, align: "end" as const, sortable: true, hidden: isLance() },
    { key: "encoding", title: t("cols.h.encoding"), width: 112, sortable: true, grow: 1, hidden: isLance() },
    { key: "ebsf", title: partitioned() ? t("cols.h.overlapAll") : t("cols.h.overlap"), width: 126, align: "end" as const, sortable: true, hidden: isLance() },
    { key: "intra", title: t("cols.h.overlapIntra"), width: 146, align: "end" as const, sortable: true, hidden: !partitioned() },
  ];
  return (
    <View testID="page-columns" class="flex-1">
      <PageHeader
        title={t("nav.columns")}
        subtitle={datasetLine()}
        actions={
          <View class="flex-row items-center gap-2">
            <Input {...PLAIN} testID="column-filter" placeholder={t("cols.filter")} value={filter()} onChange={(e: { value: string }) => filter.set(e.value)} class={`w-[220px] ${INPUT} h-7 text-[12px]`} />
          </View>
        }
      />
      <View class="flex-row items-center gap-2 px-6 pb-2">
        <If when={picked()} else={<Text class="flex-1 text-[12px] text-muted-foreground line-clamp-2">{isLance() ? "" : t("cols.hint")}</Text>}>
          {(c) => (
            <View class="flex-1 flex-row items-center gap-2">
              <DragChip testID="col-drag" label={c().path} value={columnDrag(c())} hint={t("drag.columnHint")} />
            </View>
          )}
        </If>
        <If when={!isLance()}>
          <Btn label={t("ctx.openZones")} icon={I.ChartNoAxesGantt} size="sm" testID="col-open" disabled={!canSort()} onPress={() => picked() && openColumn(picked()!.path)} />
        </If>
        <Btn label={t("cols.chunks")} icon={I.SquareTerminal} size="sm" testID="col-chunks" disabled={!picked()} onPress={() => picked() && inspectChunks(picked()!)} />
        <Btn
          label={picked() && declaredKeys().includes(picked()!.path) ? t("keys.unmark") : t("keys.mark")}
          icon={I.ListFilter}
          size="sm"
          testID="col-key"
          disabled={!canSort()}
          tooltip={t("keys.markHint")}
          onPress={() => picked() && toggleKey(picked()!.path)}
        />
        <If when={!isLance()}>
          <Btn label={t("cols.sortBy")} icon={I.Wrench} size="sm" testID="col-sort" disabled={!canSort()} onPress={() => picked() && sortBy(picked()!.path)} />
        </If>
      </View>
      <If when={(dataset()?.keys.unknown ?? []).length > 0}>
        <Text testID="keys-unknown" class="px-6 pb-2 text-[12px] text-high">{t("keys.unknown", { names: (dataset()?.keys.unknown ?? []).join(", ") })}</Text>
      </If>
      <If when={(dataset()?.columns ?? []).length > 1}>
        <View class="gap-1 px-6 pb-3">
          <ColumnTreemap columns={dataset()!.columns} onPick={(c) => pickedColumn.set(c.path)} />
          <Text class="text-[11px] text-muted-foreground">{t("ov.columnsHint")}</Text>
        </View>
      </If>
      <View class="flex-1 px-6 pb-4">
        <Keyed id={JSON.stringify(columns().map((c) => [c.title, c.hidden ?? false]))}>
          {() => (
            <DataTable
              testID="columns-table"
              accessibilityLabel={t("nav.columns")}
              columns={columns()}
              data={data()}
              rowHeight={30}
              fontSize={13}
              stripe
              columnSelectable={false}
              cellClasses={cellClasses()}
              sort={sort()}
              onSortChange={(e: { sort: { key: string; direction?: "ascending" | "descending" } | null }) =>
                sort.set(e.sort ? { key: e.sort.key as Key, direction: e.sort.direction ?? "ascending" } : null)
              }
              onSelectionChange={(e: { selection: unknown }) => {
                const sel = e.selection as { kind?: string; rows?: number[]; row?: number } | null;
                const row = sel?.rows?.[0] ?? sel?.row;
                pickedColumn.set(row !== undefined && rows()[row] ? rows()[row].path : null);
              }}
              onRowPress={(e: { row: number; clicks: number }) => {
                const c = rows()[e.row];
                if (!c) return;
                pickedColumn.set(c.path);
                if (e.clicks >= 2) (sortable().includes(c.path) ? openColumn(c.path) : inspectChunks(c));
              }}
              onRowActivate={(e: { row: number }) => {
                const c = rows()[e.row];
                if (c) (sortable().includes(c.path) ? openColumn(c.path) : inspectChunks(c));
              }}
              onContextMenu={(e: { row?: number | null }) => {
                const c = e.row !== null && e.row !== undefined ? rows()[e.row] : null;
                if (c) {
                  pickedColumn.set(c.path);
                  columnMenu(c);
                }
              }}
              classes={TABLE_CLASSES}
              empty={<Text class="p-6 text-center text-[13px] text-muted-foreground">{t("cols.none")}</Text>}
            />
          )}
        </Keyed>
      </View>
    </View>
  );
}
