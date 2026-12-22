// View 2, matrix mode: how much of the dataset each index covers, and each
// fragment's rows, deletes and dead bytes. Lance's default; one press away
// for Parquet and Iceberg (one fragment per data file).
import { List, Scroll, Text, View } from "nsh";
import { t } from "nsh/i18n";
import { bytes, count, num, pct } from "../format";
import { contextMenu, copyText, dataset, matrix, partitionDrag, setScope, simulateScope } from "../store";
import type { FragmentCell, FragmentMatrix } from "../types";
import { Badge, Card, DragPill, SectionTitle, Stat, FOCUS_RING, tip } from "../ui";
import { IndexBars, Legend } from "../charts";

type Index = FragmentMatrix["indices"][number];


/** Partition labels made so far, by JSON: a list row's label is made
 *  before it scrolls in (`onPrefetch`), not while it binds. */
const labels = new Map<string, string>();

/** `k=v/…` for a partition's JSON. */
export function partitionLabel(json: string): string {
  const known = labels.get(json);
  if (known !== undefined) return known;
  const made = makeLabel(json);
  if (labels.size > 20_000) labels.clear();
  labels.set(json, made);
  return made;
}

function makeLabel(json: string): string {
  try {
    const o = JSON.parse(json) as Record<string, unknown>;
    const parts = Object.entries(o).map(([k, v]) => `${k}=${typeof v === "string" ? v : JSON.stringify(v)}`);
    return parts.length > 0 ? parts.join("/") : json;
  } catch {
    return json;
  }
}

function FragmentRow(props: { f: FragmentCell; maxBytes: number }) {
  // A recycled row gets a new item through the same props: read it each
  // time, never capture it.
  const f = {
    get fragment_id() { return props.f.fragment_id; },
    get partition() { return props.f.partition; },
    get data_bytes() { return props.f.data_bytes; },
    get data_files() { return props.f.data_files; },
    get rows() { return props.f.rows; },
    get delete_ratio() { return props.f.delete_ratio; },
    get tombstoned_bytes() { return props.f.tombstoned_bytes; },
    get index_covered() { return props.f.index_covered; },
    get file_versions() { return props.f.file_versions ?? []; },
  };
  const del = () => num(f.delete_ratio) ?? 0;
  return (
    <View testID={`fragment-${f.fragment_id}`} class="flex-row items-center gap-2 px-1.5 py-0.5">
      <Text class="w-[64px] text-[12px] tabular-nums text-muted-foreground">{`#${f.fragment_id}`}</Text>
      <View class="flex-1 flex-row overflow-hidden rounded-sm bg-muted" style={{ height: 10 }}>
        <View class="bg-chart-1" style={{ flex: Math.max(0, 1 - del()) * (f.data_bytes / props.maxBytes) }} />
        <View class="bg-chart-5" style={{ flex: del() * (f.data_bytes / props.maxBytes) }} />
        <View style={{ flex: Math.max(0, 1 - f.data_bytes / props.maxBytes) }} />
      </View>
      <If when={f.partition}>
        {(p) => (
          <View
            role="button" focusable focusVisibleStyle={FOCUS_RING()}
            testID={`fragment-partition-${f.fragment_id}`}
            accessibilityLabel={t("mx.scopeTo", { partition: partitionLabel(p()) })}
            onPress={() => setScope({ kind: "partition", value: p() })}
            dragValue={partitionDrag(p(), partitionLabel(p()))}
            dragPreview={<DragPill label={partitionLabel(p())} />}
            onContextMenu={() =>
              contextMenu([
                { label: t("ctx.scopeTo"), onSelect: () => setScope({ kind: "partition", value: p() }) },
                { label: t("ctx.simulateDirty"), onSelect: () => simulateScope({ kind: "partition", value: p() }) },
                { label: t("ctx.copyName"), onSelect: () => void copyText(partitionLabel(p())) },
              ])
            }
            class="w-[120px] rounded-sm px-1 hover:bg-accent"
          >
            <Text class="font-mono text-[11px] text-muted-foreground line-clamp-1">{partitionLabel(p())}</Text>
          </View>
        )}
      </If>
      <Text class="w-[40px] text-right text-[12px] tabular-nums text-muted-foreground">{count(f.data_files)}</Text>
      <Text class="w-[72px] text-right text-[12px] tabular-nums text-muted-foreground">{count(f.rows)}</Text>
      <Text class={`w-[56px] text-right text-[12px] tabular-nums ${del() >= 0.1 ? "text-high" : "text-muted-foreground"}`}>{pct(f.delete_ratio, 0)}</Text>
      <Text class="w-[72px] text-right text-[12px] tabular-nums text-muted-foreground">{bytes(f.data_bytes)}</Text>
      <Text class={`w-[72px] text-right text-[12px] tabular-nums ${f.tombstoned_bytes > 0 ? "text-dead" : "text-muted-foreground"}`}>{f.tombstoned_bytes > 0 ? bytes(f.tombstoned_bytes) : "–"}</Text>
      <Text class={`w-[40px] text-right font-mono text-[11px] ${f.file_versions.length > 1 ? "text-high" : "text-muted-foreground"}`} tooltip={f.file_versions.length > 0 ? tip(t("mx.fileVersions", { v: f.file_versions.join(", ") })) : undefined}>{f.file_versions.join("·")}</Text>
      <View class={`size-2 rounded-full ${f.index_covered === false ? "bg-chart-3" : ""}`} tooltip={f.index_covered === false ? tip(t("mx.notIndexed")) : undefined} />
    </View>
  );
}

/** The columns' bytes a vector index stands beside: those of its own column. */
function indexedBytes(i: Index): number {
  const cs = dataset()?.columns ?? [];
  if (i.vector) return cs.filter((c) => i.columns.some((k) => c.path === k || c.path.startsWith(`${k}.`))).reduce((n, c) => n + c.compressed_bytes, 0);
  return dataset()?.totals.active_data_bytes ?? 0;
}

/** An index's kind as Lance spells it in `create_index`: the manifest names
 *  its details' type, which does not say which vector index it is. */
function indexKind(i: Index): string {
  if (/^VectorIndexDetails$|^unknown$/.test(i.kind)) return i.vector ? t("ix.kindVector") : t("ix.kindOther");
  return i.kind.replace(/IndexDetails$/, "").replace(/([a-z])([A-Z])/g, "$1_$2").toUpperCase();
}

function IndexRow(props: { i: Index; deleted: number }) {
  const i = () => props.i;
  return (
    <View testID={`index-${i().name}`} class="gap-1.5">
      <View class="flex-row items-center gap-2">
        <Text class="text-[13px] font-medium text-foreground line-clamp-1">{i().name}</Text>
        <Badge label={indexKind(i())} />
        <Text class="flex-1 text-[12px] text-muted-foreground line-clamp-1">{i().columns.join(", ")}</Text>
        <Text class="text-[12px] tabular-nums text-muted-foreground">
          {t("mx.coverage", { covered: count(i().covered_fragments), total: count(i().covered_fragments + i().uncovered_fragments) })}
        </Text>
      </View>
      <If when={i().covered_rows !== null && i().uncovered_rows !== null} else={<Text class="text-[12px] text-muted-foreground">{t("ix.unknown")}</Text>}>
        <IndexBars i={i()} deletedRows={props.deleted} totalBytes={Math.max(indexedBytes(i()), i().uncovered_bytes ?? 0)} />
      </If>
    </View>
  );
}

/** How much of the table each index covers, in rows and bytes: a fragment
 *  count alone misleads, one large fragment can hold most rows. */
function Indexes(props: { m: FragmentMatrix }) {
  const of = (vector: boolean) => props.m.indices.filter((i) => i.vector === vector);
  const group = (title: string, list: () => Index[]) => (
    <If when={list().length > 0}>
      <View class="gap-3">
        <SectionTitle title={title} />
        <Each of={list()}>{(i) => <IndexRow i={i()} deleted={props.m.deleted_rows} />}</Each>
      </View>
    </If>
  );
  return (
    <If when={props.m.indices.length > 0} else={<Text testID="mx-no-index" class="px-1 text-[12px] text-muted-foreground">{t("mx.noIndex")}</Text>}>
      <Card
        title={t("mx.indexes")}
        testID="indexes"
        action={
          <Legend
            items={[
              { label: t("ix.indexed"), swatch: "bg-chart-1" },
              { label: t("ix.unindexed"), swatch: "bg-chart-3" },
              ...(props.m.deleted_rows > 0 ? [{ label: t("ix.deleted"), swatch: "bg-chart-5" }] : []),
            ]}
          />
        }
      >
        <Scroll class="max-h-[280px]">
          <View class="gap-4">
            {group(t("ix.scalar"), () => of(false))}
            {group(t("ix.vector"), () => of(true))}
          </View>
        </Scroll>
      </Card>
    </If>
  );
}

export function Matrix() {
  const m = () => matrix();
  const maxBytes = () => Math.max(1, ...(m()?.fragments ?? []).map((f) => f.data_bytes));
  const partitioned = () => (m()?.fragments ?? []).some((f) => !!f.partition);
  return (
    <View testID="matrix" class="flex-1 gap-4 px-6 pb-4">
      <If when={m()}>
        <View class="flex-row flex-wrap items-start gap-8 px-1">
          <Stat label={t("mx.fragments")} value={count(m()!.fragment_count)} testID="mx-fragments" />
          <Stat label={t("mx.rows")} value={count(m()!.rows - m()!.deleted_rows)} />
          <Stat label={t("mx.deleted")} value={`${count(m()!.deleted_rows)} (${pct(m()!.rows ? m()!.deleted_rows / m()!.rows : 0)})`} tone={m()!.rows && m()!.deleted_rows / m()!.rows >= 0.1 ? "text-high" : undefined} />
          <Stat label={t("mx.dead")} value={bytes(m()!.tombstoned_bytes)} tone={m()!.tombstoned_bytes > 0 ? "text-dead" : undefined} />
        </View>
        <Indexes m={m()!} />
        <View class="min-h-[180px] flex-1">
          <Card
            title={t("mx.title")}
            class="flex-1"
            action={m()!.fragments.some((f) => f.index_covered === false) ? <Legend testID="mx-not-indexed" items={[{ label: t("mx.notIndexed"), swatch: "bg-chart-3" }]} /> : undefined}
          >
            <View class="flex-row items-center gap-2 px-1.5">
              <Text class="w-[64px] text-[11px] text-muted-foreground">{t("mx.fragment")}</Text>
              <Text class="flex-1 text-[11px] text-muted-foreground">{t("mx.bar")}</Text>
              <If when={partitioned()}>
                <Text class="w-[120px] text-[11px] text-muted-foreground">{t("mx.partition")}</Text>
              </If>
              <Text class="w-[40px] text-right text-[11px] text-muted-foreground">{t("mx.files")}</Text>
              <Text class="w-[72px] text-right text-[11px] text-muted-foreground">{t("mx.rows")}</Text>
              <Text class="w-[56px] text-right text-[11px] text-muted-foreground">{t("mx.del")}</Text>
              <Text class="w-[72px] text-right text-[11px] text-muted-foreground">{t("mx.bytes")}</Text>
              <Text class="w-[72px] text-right text-[11px] text-muted-foreground">{t("mx.dead")}</Text>
              <Text class="w-[40px] text-right text-[11px] text-muted-foreground">{t("mx.version")}</Text>
              <View class="size-2" />
            </View>
            <List
              each={m()!.fragments}
              keyExtractor={(f) => String(f.fragment_id)}
              estimatedItemSize={18}
              onPrefetch={(e: { first: number; last: number }) => {
                const fs = m()?.fragments ?? [];
                for (let i = e.first; i <= e.last && i < fs.length; i++) {
                  const p = fs[i].partition;
                  if (p) partitionLabel(p);
                }
              }}
              class="flex-1"
            >
              {(f) => <FragmentRow f={f()} maxBytes={maxBytes()} />}
            </List>
            <If when={m()!.fragment_count > m()!.fragments.length}>
              <Text class="px-1.5 py-1 text-[11px] text-muted-foreground">{t("mx.more", { n: count(m()!.fragment_count - m()!.fragments.length) })}</Text>
            </If>
          </Card>
        </View>
      </If>
    </View>
  );
}
