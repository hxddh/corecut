// History: the snapshots kept of this dataset (Settings › Scanning keeps one
// per scan in a folder), its health and bytes over time, and any two of
// them compared — plus an "All datasets" view ranking every dataset in the
// same folder by reclaimable waste.
import { computed, resource, signal, Text, View } from "nsh";
import { DataTable } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { bytes, count, when, whenExact } from "../format";
import * as I from "../icons";
import { openSettings, run, scanOptions, state } from "../store";
import type { HistoryEntry, RankedDataset } from "../types";
import { Btn, Card, EmptyState, Keyed, PageHeader, Segmented, TABLE_CLASSES, tip } from "../ui";
import { healthTone } from "./Overview";
import { HistoryChart } from "../charts";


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

  // Loaded off the UI thread, again when the folder, the mode, the dataset
  // or the snapshot changes (a scan with keep-history writes a new one).
  const histKey = () => `${dir()}|${effectiveMode()}|${state().dataset?.dataset.dataset_id ?? ""}|${state().snapshot_at_ms ?? ""}`;
  const entriesResource = resource(
    histKey,
    async () => {
      const d = dir();
      if (!d || effectiveMode() !== "this") return [] as HistoryEntry[];
      try {
        return JSON.parse(await Corecut.history(d)) as HistoryEntry[];
      } catch {
        return [] as HistoryEntry[];
      }
    },
    { initialValue: [] as HistoryEntry[] },
  );
  const rankedResource = resource(
    histKey,
    async () => {
      const d = dir();
      if (!d || effectiveMode() !== "all") return [] as RankedDataset[];
      try {
        return JSON.parse(await Corecut.historyAll(d)) as RankedDataset[];
      } catch {
        return [] as RankedDataset[];
      }
    },
    { initialValue: [] as RankedDataset[] },
  );
  const entries = () => entriesResource();
  const ranked = () => rankedResource();

  // Track picks by snapshot path so switching datasets or scanning never indexes stale rows.
  const pickedPaths = signal<string[]>([]);
  const listDesc = computed(() => [...entries()].reverse());
  const validPicked = computed(() => {
    const valid = new Set(listDesc().map((e) => e.path));
    return pickedPaths().filter((p) => valid.has(p));
  });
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
  // Two snapshots at most: a third replaces the older pick.
  const togglePick = (path: string) =>
    pickedPaths.update((p) => {
      const cur = p.filter((x) => listDesc().some((d) => d.path === x));
      return cur.includes(path) ? cur.filter((x) => x !== path) : [...cur, path].slice(-2);
    });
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
                <HistoryChart entries={entries()} picked={validPicked()} onPick={togglePick} when={when} />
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
                        if (entry) togglePick(entry.path);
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
