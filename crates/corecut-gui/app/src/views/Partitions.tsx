// Every partition: its files and bytes, what of it needs a rewrite and the
// rules that fire inside it. Pick one to look at it alone or plan its rewrite.
import { computed, signal, Text, View } from "nsh";
import { DataTable, Input } from "nsh/base";
import { t } from "nsh/i18n";
import { bytes, count } from "../format";
import * as I from "../icons";
import { choices, partitionDrag, sameScope, setScope, simulateScope, state } from "../store";
import type { ScopeChoice } from "../types";
import { Btn, DragChip, INPUT, PageHeader, TABLE_CLASSES, Keyed, stableRows, PLAIN } from "../ui";
import { datasetLine } from "./Overview";
import { scopeMenu } from "./ScopeMenu";
import { PartitionTreemap } from "../charts";

type Key = "label" | "files" | "bytes" | "dirty" | "rules";

function raw(p: ScopeChoice, k: Key): number | string {
  switch (k) {
    case "label":
      return p.label;
    case "files":
      return p.files;
    case "bytes":
      return p.bytes;
    case "dirty":
      return p.dirty_bytes;
    case "rules":
      return (p.rules ?? []).length;
  }
}

export function Partitions() {
  const filter = signal("");
  const sort = signal<{ key: Key; direction: "ascending" | "descending" } | null>(null);
  const picked = signal<string | null>(null);
  const all = () => choices()?.partitions ?? [];
  const rows = computed(() => {
    const q = filter().trim().toLowerCase();
    const ps = all().filter((p) => !q || p.label.toLowerCase().includes(q));
    const s = sort();
    if (s) {
      const dir = s.direction === "ascending" ? 1 : -1;
      ps.sort((a, b) => {
        const x = raw(a, s.key);
        const y = raw(b, s.key);
        return (x < y ? -1 : x > y ? 1 : 0) * dir;
      });
    }
    return ps;
  });
  const keep = stableRows<Record<string, string>>();
  const data = computed(() =>
    keep(rows().map((p) => [p.label, {
      label: p.label,
      files: count(p.files),
      bytes: bytes(p.bytes),
      dirty: p.dirty_bytes > 0 ? bytes(p.dirty_bytes) : "–",
      rules: (p.rules ?? []).map((r) => t(`ruleShort.${r}` as "ruleShort.R1")).join(", ") || "–",
    }] as const)),
  );
  const cellClasses = computed(() => {
    const out: { row: number; column: number; class: string }[] = [];
    rows().forEach((p, row) => {
      if (p.dirty_bytes > 0) out.push({ row, column: 3, class: "text-high" });
      if ((p.rules ?? []).length > 0) out.push({ row, column: 4, class: "text-high" });
      if (sameScope(state().scope, p.scope)) out.push({ row, column: 0, class: "font-semibold" });
    });
    return out;
  });
  const current = () => all().find((p) => p.label === picked()) ?? null;
  const total = () => choices()?.partition_count ?? 0;
  return (
    <View testID="page-partitions" class="flex-1">
      <PageHeader
        title={t("nav.partitions")}
        subtitle={all().length < total() ? t("scope.partitionsShown", { shown: count(all().length), total: count(total()) }) : datasetLine()}
        actions={<Input {...PLAIN} testID="partition-filter" placeholder={t("scope.filter")} value={filter()} onChange={(e: { value: string }) => filter.set(e.value)} class={`w-[220px] ${INPUT} h-7 text-[12px]`} />}
      />
      <View class="flex-row items-center gap-2 px-6 pb-2">
        <If when={current()} else={<Text class="flex-1 text-[12px] text-muted-foreground line-clamp-2">{t("parts.hint")}</Text>}>
          {(p) => (
            <View class="flex-1 flex-row items-center gap-2">
              <DragChip testID="part-drag" label={p().label} value={p().scope.kind === "partition" ? partitionDrag((p().scope as { value: string }).value, p().label) : null} hint={t("drag.partitionHint")} />
            </View>
          )}
        </If>
        <Btn label={t("parts.scope")} icon={I.ListFilter} size="sm" testID="part-scope" disabled={!current()} onPress={() => current() && setScope(current()!.scope)} />
        <Btn label={t("parts.plan")} icon={I.Wrench} size="sm" testID="part-plan" disabled={!current()} onPress={() => current() && simulateScope(current()!.scope)} />
      </View>
      <If when={all().length >= 2}>
        <View class="px-6 pb-3">
          <PartitionTreemap parts={rows()} picked={picked()} onPick={(p) => picked.set(p.label)} />
        </View>
      </If>
      <View class="flex-1 px-6 pb-4">
        <Keyed id={t("parts.h.partition")}>
          {() => (
            <DataTable
              testID="partitions-table"
              accessibilityLabel={t("nav.partitions")}
              columns={[
                { key: "label", title: t("parts.h.partition"), width: 280, fixed: true, sortable: true, grow: 1 },
                { key: "files", title: t("parts.h.files"), width: 80, align: "end", sortable: true },
                { key: "bytes", title: t("parts.h.bytes"), width: 100, align: "end", sortable: true },
                { key: "dirty", title: t("parts.h.dirty"), width: 130, align: "end", sortable: true },
                { key: "rules", title: t("parts.h.rules"), width: 220, sortable: true },
              ]}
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
              onRowPress={(e: { row: number; clicks: number }) => {
                const p = rows()[e.row];
                if (!p) return;
                picked.set(p.label);
                if (e.clicks >= 2) setScope(p.scope);
              }}
              onRowActivate={(e: { row: number }) => rows()[e.row] && setScope(rows()[e.row].scope)}
              onContextMenu={(e: { row?: number | null }) => {
                const p = e.row !== null && e.row !== undefined ? rows()[e.row] : null;
                if (p) {
                  picked.set(p.label);
                  scopeMenu(p);
                }
              }}
              classes={TABLE_CLASSES}
              empty={<Text class="p-6 text-center text-[13px] text-muted-foreground">{t("scope.noMatch")}</Text>}
            />
          )}
        </Keyed>
      </View>
    </View>
  );
}
