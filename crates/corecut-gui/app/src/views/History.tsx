// History: the snapshots kept of this dataset (Settings › Scanning keeps one
// per scan in a folder), its health and bytes over time, and any two of
// them compared — plus an "All datasets" view ranking every dataset in the
// same folder by reclaimable waste.
import { computed, signal, Text, View } from "nsh";
import { DataTable } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { bytes, count, when, whenExact } from "../format";
import * as I from "../icons";
import { openSettings, run, scanOptions, state } from "../store";
import type { HistoryEntry, RankedDataset } from "../types";
import { Btn, Card, EmptyState, Keyed, PageHeader, Segmented, TABLE_CLASSES, tip } from "../ui";
import { healthTone } from "./Overview";

const CHART = 120;

type HistMode = "this" | "all";

/** Asks for a folder and keeps a snapshot of every scan there. */
export function chooseHistoryFolder() {
  void Corecut.pickDir(t("hist.choose")).then((dir: string) => {
    if (dir) scanOptions.update((o) => ({ ...o, history_dir: dir }));
  });
}

export function History() {
  const dir = () => scanOptions().history_dir ?? "";
  const mode = signal<HistMode>("this");
  const effectiveMode = (): HistMode => (state().dataset ? mode() : "all");

  // Read again when the folder or the dataset changes, or after a scan.
  const entries = computed<HistoryEntry[]>(() => {
    const d = dir();
    void state().revision;
    if (!d || effectiveMode() !== "this") return [];
    try {
      return JSON.parse(Corecut.history(d)) as HistoryEntry[];
    } catch {
      return [];
    }
  });
  const ranked = computed<RankedDataset[]>(() => {
    const d = dir();
    void state().revision;
    if (!d || effectiveMode() !== "all") return [];
    try {
      return JSON.parse(Corecut.historyAll(d)) as RankedDataset[];
    } catch {
      return [];
    }
  });

  // Track picks by snapshot path so switching datasets or scanning never indexes stale rows.
  const pickedPaths = signal<string[]>([]);
  const listDesc = computed(() => [...entries()].reverse());
  const validPicked = computed(() => {
    const valid = new Set(listDesc().map((e) => e.path));
    return pickedPaths().filter((p) => valid.has(p));
  });
  const maxBytes = () => Math.max(1, ...entries().map((e) => e.totals.active_data_bytes));
  const rows = computed(() =>
    listDesc().map((e) => ({
      when: whenExact(e.created_at_ms),
      health: String(e.health_score),
      size: bytes(e.totals.active_data_bytes),
      files: count(e.totals.active_data_files),
      findings: e.findings.length ? e.findings.map(([r]) => r).join(", ") : "–",
    })),
  );
  const allRows = computed(() =>
    ranked().map((r) => ({
      dataset: r.label || r.dataset_id,
      health: String(r.health_score),
      reclaim: bytes(r.reclaimable_bytes),
      affected: bytes(r.affected_bytes),
      surplus: count(r.surplus_files),
      top: r.top_title ?? "–",
    })),
  );
  const compare = () => {
    const byPath = new Map(listDesc().map((e) => [e.path, e]));
    const pair = validPicked()
      .map((p) => byPath.get(p))
      .filter((e): e is HistoryEntry => e !== undefined)
      .sort((x, y) => x.created_at_ms - y.created_at_ms);
    if (pair.length === 2) void run(Corecut.compare(pair[0].path, pair[1].path));
  };
  return (
    <View testID="page-history" class="flex-1">
      <PageHeader
        title={t("nav.history")}
        subtitle={dir() ? t("hist.folder", { dir: dir() }) : t("hist.off")}
        actions={
          <View class="flex-row items-center gap-2">
            <If when={dir() && state().dataset}>
              <Segmented
                label={t("hist.mode")}
                items={[
                  { value: "this" as HistMode, label: t("hist.modeThis"), testID: "history-mode-this" },
                  { value: "all" as HistMode, label: t("hist.modeAll"), testID: "history-mode-all" },
                ]}
                value={mode()}
                onChange={(m) => mode.set(m)}
              />
            </If>
            <Btn label={dir() ? t("hist.change") : t("hist.choose")} icon={I.FolderOpen} size="sm" testID="history-folder" onPress={chooseHistoryFolder} />
            <Btn label={t("hist.settings")} variant="ghost" size="sm" testID="history-settings" onPress={() => openSettings("scanning")} />
          </View>
        }
      />
      <If when={dir()} else={<EmptyState icon={I.History} title={t("hist.emptyTitle")} hint={t("hist.emptyHint")} testID="history-off" action={<Btn label={t("hist.choose")} variant="primary" testID="history-choose" onPress={chooseHistoryFolder} />} />}>
        <If
          when={effectiveMode() === "this"}
          else={
            <If when={ranked().length > 0} else={<EmptyState icon={I.Clock} title={t("hist.allEmpty")} hint={t("hist.noneHint")} testID="history-all-none" />}>
              <View class="flex-1 gap-3 px-6 pb-4">
                <Text class="text-[12px] text-muted-foreground">{t("hist.allHint")}</Text>
                <View class="flex-1">
                  <Keyed id={t("hist.h.dataset")}>
                    {() => (
                      <DataTable
                        testID="history-all-table"
                        accessibilityLabel={t("hist.modeAll")}
                        columns={[
                          { key: "dataset", title: t("hist.h.dataset"), width: 220, grow: 1 },
                          { key: "health", title: t("hist.h.health"), width: 90, align: "end" },
                          { key: "reclaim", title: t("hist.h.reclaim"), width: 110, align: "end" },
                          { key: "affected", title: t("hist.h.affected"), width: 110, align: "end" },
                          { key: "surplus", title: t("hist.h.surplus"), width: 90, align: "end" },
                          { key: "top", title: t("hist.h.top"), width: 200, grow: 1 },
                        ]}
                        data={allRows()}
                        rowHeight={30}
                        fontSize={13}
                        columnSelectable={false}
                        onRowPress={(e: { row: number }) => {
                          const target = ranked()[e.row];
                          if (target) void run(Corecut.open(target.path));
                        }}
                        selectOnModifierPress={false}
                        classes={TABLE_CLASSES}
                      />
                    )}
                  </Keyed>
                </View>
              </View>
            </If>
          }
        >
          <If when={entries().length > 0} else={<EmptyState icon={I.Clock} title={t("hist.none")} hint={t("hist.noneHint")} testID="history-none" />}>
            <View class="flex-1 gap-4 px-6 pb-4">
              <Card title={t("hist.chart")} testID="history-chart">
                <View class="flex-row items-end gap-1" style={{ height: CHART }}>
                  <Each of={entries()}>
                    {(e) => (
                      <View class="flex-1 items-center gap-1" tooltip={tip(t("hist.point", { when: when(e().created_at_ms), health: e().health_score, size: bytes(e().totals.active_data_bytes) }))}>
                        <Text class={`text-[11px] font-medium tabular-nums ${healthTone(e().health_score)}`}>{String(e().health_score)}</Text>
                        <View class="w-full max-w-[36px] rounded-t-sm bg-chart-1" style={{ height: Math.max(2, (e().totals.active_data_bytes / maxBytes()) * (CHART - 20)) }} />
                      </View>
                    )}
                  </Each>
                </View>
                <View class="flex-row">
                  <Text class="flex-1 text-[11px] tabular-nums text-muted-foreground">{when(entries()[0]?.created_at_ms)}</Text>
                  <Text class="text-[11px] tabular-nums text-muted-foreground">{when(entries()[entries().length - 1]?.created_at_ms)}</Text>
                </View>
                <Text class="text-[12px] text-muted-foreground">{t("hist.chartHint")}</Text>
              </Card>
              <View class="flex-row items-center gap-2">
                <Text class="flex-1 text-[12px] text-muted-foreground">{t("hist.pickTwo")}</Text>
                <Btn label={t("hist.compare")} icon={I.GitCompareArrows} size="sm" variant="primary" testID="history-compare" disabled={validPicked().length !== 2} onPress={compare} />
              </View>
              <View class="flex-1">
                <Keyed id={t("hist.h.when")}>
                  {() => (
                    <DataTable
                      testID="history-table"
                      accessibilityLabel={t("nav.history")}
                      columns={[
                        { key: "when", title: t("hist.h.when"), width: 170 },
                        { key: "health", title: t("hist.h.health"), width: 110, align: "end" },
                        { key: "size", title: t("hist.h.size"), width: 110, align: "end" },
                        { key: "files", title: t("hist.h.files"), width: 90, align: "end" },
                        { key: "findings", title: t("hist.h.findings"), width: 200, grow: 1 },
                      ]}
                      data={rows()}
                      rowHeight={30}
                      fontSize={13}
                      columnSelectable={false}
                      onRowPress={(e: { row: number; control: boolean; platform: boolean; shift: boolean }) => {
                        const entry = listDesc()[e.row];
                        if (!entry) return;
                        // Two snapshots at most: a third replaces the older pick.
                        pickedPaths.update((p) => {
                          const cur = p.filter((x) => listDesc().some((d) => d.path === x));
                          return cur.includes(entry.path) ? cur.filter((x) => x !== entry.path) : [...cur, entry.path].slice(-2);
                        });
                      }}
                      selectOnModifierPress={false}
                      rowClasses={listDesc().map((e) => (validPicked().includes(e.path) ? "bg-accent" : ""))}
                      classes={TABLE_CLASSES}
                    />
                  )}
                </Keyed>
              </View>
            </View>
          </If>
        </If>
      </If>
    </View>
  );
}
