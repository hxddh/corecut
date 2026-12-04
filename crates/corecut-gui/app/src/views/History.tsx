// History: the snapshots kept of this dataset (Settings › Scanning keeps one
// per scan in a folder), its health and bytes over time, and any two of
// them compared.
import { computed, signal, Text, View } from "nsh";
import { DataTable } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { bytes, count, when, whenExact } from "../format";
import * as I from "../icons";
import { openSettings, run, scanOptions, state } from "../store";
import type { HistoryEntry } from "../types";
import { Btn, Card, EmptyState, Keyed, PageHeader, TABLE_CLASSES, tip } from "../ui";
import { healthTone } from "./Overview";

const CHART = 120;

/** Asks for a folder and keeps a snapshot of every scan there. */
export function chooseHistoryFolder() {
  void Corecut.pickDir(t("hist.choose")).then((dir: string) => {
    if (dir) scanOptions.update((o) => ({ ...o, history_dir: dir }));
  });
}

export function History() {
  const dir = () => scanOptions().history_dir ?? "";
  // Read again when the folder or the dataset changes, or after a scan.
  const entries = computed<HistoryEntry[]>(() => {
    const d = dir();
    void state().revision;
    if (!d) return [];
    try {
      return JSON.parse(Corecut.history(d)) as HistoryEntry[];
    } catch {
      return [];
    }
  });
  const picked = signal<number[]>([]);
  const maxBytes = () => Math.max(1, ...entries().map((e) => e.totals.active_data_bytes));
  const rows = computed(() =>
    [...entries()].reverse().map((e) => ({
      when: whenExact(e.created_at_ms),
      health: String(e.health_score),
      size: bytes(e.totals.active_data_bytes),
      files: count(e.totals.active_data_files),
      findings: e.findings.length ? e.findings.map(([r]) => r).join(", ") : "–",
    })),
  );
  const compare = () => {
    const list = [...entries()].reverse();
    const [a, b] = picked().map((i) => list[i]).sort((x, y) => x.created_at_ms - y.created_at_ms);
    if (a && b) void run(Corecut.compare(a.path, b.path));
  };
  return (
    <View testID="page-history" class="flex-1">
      <PageHeader
        title={t("nav.history")}
        subtitle={dir() ? t("hist.folder", { dir: dir() }) : t("hist.off")}
        actions={
          <View class="flex-row items-center gap-2">
            <Btn label={dir() ? t("hist.change") : t("hist.choose")} icon={I.FolderOpen} size="sm" testID="history-folder" onPress={chooseHistoryFolder} />
            <Btn label={t("hist.settings")} variant="ghost" size="sm" testID="history-settings" onPress={() => openSettings("scanning")} />
          </View>
        }
      />
      <If when={dir()} else={<EmptyState icon={I.History} title={t("hist.emptyTitle")} hint={t("hist.emptyHint")} testID="history-off" action={<Btn label={t("hist.choose")} variant="primary" testID="history-choose" onPress={chooseHistoryFolder} />} />}>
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
              <Btn label={t("hist.compare")} icon={I.GitCompareArrows} size="sm" variant="primary" testID="history-compare" disabled={picked().length !== 2} onPress={compare} />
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
                      // Two snapshots at most: a third replaces the older pick.
                      picked.update((p) => (p.includes(e.row) ? p.filter((x) => x !== e.row) : [...p, e.row].slice(-2)));
                    }}
                    selectOnModifierPress={false}
                    rowClasses={rows().map((_, i) => (picked().includes(i) ? "bg-accent" : ""))}
                    classes={TABLE_CLASSES}
                  />
                )}
              </Keyed>
            </View>
          </View>
        </If>
      </If>
    </View>
  );
}
