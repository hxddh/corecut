// View 2, matrix mode: each fragment's rows, deletes and dead bytes, and how
// much of the dataset each index covers. Lance's default; one press away
// for Parquet and Iceberg (one fragment per data file).
import { List, Scroll, Text, View } from "nsh";
import { t } from "nsh/i18n";
import { bytes, count, num, pct } from "../format";
import { contextMenu, copyText, matrix, partitionDrag, setScope, simulateScope } from "../store";
import type { FragmentCell } from "../types";
import { Bar, Card, DragPill, EmptyState, Stat, FOCUS_RING, tip } from "../ui";
import * as I from "../icons";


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
        <View class="bg-high" style={{ flex: del() * (f.data_bytes / props.maxBytes) }} />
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
      <View class={`size-2 rounded-full ${f.index_covered === null ? "bg-muted" : f.index_covered ? "bg-good" : "bg-critical"}`} />
    </View>
  );
}

export function Matrix() {
  const m = () => matrix();
  const maxBytes = () => Math.max(1, ...(m()?.fragments ?? []).map((f) => f.data_bytes));
  const partitioned = () => (m()?.fragments ?? []).some((f) => !!f.partition);
  return (
    <View testID="matrix" class="flex-1 gap-4 px-6 pb-4">
      <If when={m()}>
        <View class="flex-row flex-wrap items-end gap-8 px-1">
          <Stat label={t("mx.fragments")} value={count(m()!.fragment_count)} testID="mx-fragments" />
          <Stat label={t("mx.rows")} value={count(m()!.rows)} />
          <Stat label={t("mx.deleted")} value={`${count(m()!.deleted_rows)} (${pct(m()!.rows ? m()!.deleted_rows / m()!.rows : 0)})`} tone={m()!.rows && m()!.deleted_rows / m()!.rows >= 0.1 ? "text-high" : undefined} />
          <Stat label={t("mx.dead")} value={bytes(m()!.tombstoned_bytes)} tone={m()!.tombstoned_bytes > 0 ? "text-dead" : undefined} />
        </View>
        <View class="flex-1 flex-row gap-4">
          <Card title={t("mx.title")} class="flex-[3]">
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
          <Card title={t("mx.indexes")} class="flex-[2]">
            <If when={m()!.indices.length > 0} else={<EmptyState compact icon={I.Layers} title={t("mx.noIndex")} testID="mx-no-index" />}>
              <Scroll class="flex-1">
                <View class="gap-3">
                  <Each of={m()!.indices}>
                    {(i) => (
                      <View testID={`index-${i().name}`} class="gap-1">
                        <View class="flex-row items-center gap-2">
                          <Text class="flex-1 text-[13px] font-medium text-foreground line-clamp-1">{i().name}</Text>
                          <Text class="rounded-md bg-muted px-1.5 py-0.5 text-[11px] text-muted-foreground">{i().kind}</Text>
                        </View>
                        <Text class="text-[12px] text-muted-foreground line-clamp-1">{i().columns.join(", ")}</Text>
                        <Bar value={num(i().coverage) ?? 0} tone={(num(i().coverage) ?? 0) < 1 ? "bg-medium" : "bg-good"} />
                        <Text class={`text-[12px] tabular-nums ${i().uncovered_fragments > 0 ? "text-medium" : "text-muted-foreground"}`}>
                          {t("mx.coverage", { covered: count(i().covered_fragments), total: count(i().covered_fragments + i().uncovered_fragments), gap: count(i().uncovered_fragments) })}
                        </Text>
                      </View>
                    )}
                  </Each>
                </View>
              </Scroll>
            </If>
          </Card>
        </View>
      </If>
    </View>
  );
}
