// History: the snapshots kept of this dataset (Settings › Scanning keeps one
// per scan in a folder), its health and bytes over time, and any two of
// them compared — plus an "All datasets" view ranking every dataset in the
// same folder by reclaimable waste.
import { computed, Loading, signal, Text, View } from "nsh";
import { AlertDialog } from "nsh/base";
import { DataTable } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { bytes, count, when, whenExact } from "../format";
import * as I from "../icons";
import { contextMenu, notify, openSettings, run, scanOptions, setScope, state } from "../store";
import type { HistoryEntry, HistoryTrend, RankedDataset, Trend } from "../types";
import { Btn, Card, EmptyState, FOCUS_RING, Icon, Keyed, PageHeader, Segmented, spin, stableRows, TABLE_CLASSES, tip, TYPE } from "../ui";
import { healthText } from "./Overview";
import { HistoryChart } from "../charts";


type HistMode = "this" | "all";

/** A trend's small files over the snapshots that know it: `2 → 4 → 6`. */
function series(tr: Trend): string {
  return tr.small_files.filter((v): v is number => v !== null).map((v) => count(v)).join(" → ");
}

/** The writers whose small files keep growing, snapshot after snapshot;
 *  pressed, the dataset in view is scoped to one. */
function GrowingWriters(props: { trend: HistoryTrend }) {
  const growing = () => props.trend.writers.filter((w) => w.growing);
  const scopeOf = (name: string) => state().scope_choices?.writers.find((c) => c.label === name)?.scope ?? null;
  return (
    <If when={growing().length > 0}>
      <Card title={t("hist.growingTitle")} testID="history-growing">
        <Text class="text-[12px] text-muted-foreground">{t("hist.growingHint", { n: props.trend.summarized })}</Text>
        <Each of={growing()}>
          {(w) => (
            <View
              role="button"
              focusable
              focusVisibleStyle={FOCUS_RING()}
              testID={`growing-${w().name}`}
              accessibilityLabel={w().name}
              tooltip={tip(t("diff.attrScope", { name: w().name }))}
              onPress={() => {
                const sc = scopeOf(w().name);
                if (sc) setScope(sc);
              }}
              class="h-8 flex-row items-center gap-2 rounded-md px-2 hover:bg-accent"
            >
              <Icon icon={I.CircleAlert} size={13} class="text-high" />
              <Text class="flex-1 text-[12px] font-medium text-foreground line-clamp-1">{w().name}</Text>
              <Text class="text-[12px] tabular-nums text-muted-foreground">{t("hist.growingSeries", { series: series(w()) })}</Text>
            </View>
          )}
        </Each>
      </Card>
    </If>
  );
}

/** Asks for a folder and keeps a snapshot of every scan there. */
export function chooseHistoryFolder() {
  void Corecut.pickDir(t("hist.choose")).then((dir: string) => {
    if (dir) scanOptions.update((o) => ({ ...o, history_dir: dir }));
  });
}

/** The History page; its lists load off the UI thread, a spinner until the first does. */
export function History() {
  return (
    <Loading
      fallback={
        <View testID="history-loading" class="flex-1 items-center justify-center">
          <Icon icon={I.RefreshCw} size={16} class={`${spin()} text-muted-foreground`} />
        </View>
      }
    >
      <HistoryPage />
    </Loading>
  );
}

/** Moves a kept snapshot to the trash (the user can put it back), once they confirm. */
async function trashSnapshot(path: string, label: string, done: () => void) {
  const r = await AlertDialog.show({
    title: t("hist.trashTitle"),
    description: t("hist.trashText", { when: label }),
    actions: [
      { label: t("common.cancel"), id: "cancel", role: "cancel" },
      { label: t("hist.trash"), id: "trash", role: "destructive" },
    ],
  });
  if (r.action !== "trash") return;
  try {
    await Corecut.trashSnapshot(path);
    notify(t("toast.trashed", { when: label }));
  } catch (e) {
    notify(String((e as Error)?.message ?? e));
  }
  done();
}

function HistoryPage() {
  const dir = () => scanOptions().history_dir ?? "";
  const mode = signal<HistMode>("this");
  const effectiveMode = (): HistMode => (state().dataset ? mode() : "all");

  // Loaded off the UI thread, again when the folder, the mode, the dataset
  // or the snapshot changes (a scan with keep-history writes a new one).
  // A snapshot moved to the trash reloads the lists.
  const reload = signal(0);
  const histKey = computed(() => `${dir()}|${effectiveMode()}|${state().dataset?.dataset.dataset_id ?? ""}|${state().snapshot_at_ms ?? ""}|${reload()}`);
  const entries = computed(
    async () => {
      histKey();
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
  const trend = computed(
    async () => {
      histKey();
      const d = dir();
      if (!d || effectiveMode() !== "this") return null;
      try {
        return JSON.parse(await Corecut.historyTrend(d)) as HistoryTrend;
      } catch {
        return null;
      }
    },
    { initialValue: null as HistoryTrend | null },
  );
  const ranked = computed(
    async () => {
      histKey();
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

  // Track picks by snapshot path so switching datasets or scanning never indexes stale rows.
  const pickedPaths = signal<string[]>([]);
  const listDesc = computed(() => [...entries()].reverse());
  const validPicked = computed(() => {
    const valid = new Set(listDesc().map((e) => e.path));
    return pickedPaths().filter((p) => valid.has(p));
  });
  const keepRows = stableRows<Record<string, string>>();
  const keepAll = stableRows<Record<string, string>>();
  const rows = computed(() =>
    keepRows(listDesc().map((e) => [e.path, {
      when: whenExact(e.created_at_ms),
      health: healthText(e) + (e.partial ? ` · ${t("ov.partial")}` : ""),
      size: bytes(e.totals.active_data_bytes),
      files: count(e.totals.active_data_files),
      findings: e.findings.length ? e.findings.map(([r]) => r).join(", ") : "–",
    }] as const)),
  );
  const allRows = computed(() =>
    keepAll(ranked().map((r) => [r.path, {
      dataset: r.label || r.dataset_id,
      health: healthText(r) + (r.partial ? ` · ${t("ov.partial")}` : ""),
      reclaim: bytes(r.reclaimable_bytes),
      affected: bytes(r.affected_bytes),
      surplus: count(r.surplus_files),
      top: r.top_title ?? "–",
    }] as const)),
  );
  // The picked snapshots, to the trash.
  const trashPicked = () => {
    const byPath = new Map(listDesc().map((e) => [e.path, e]));
    const e = validPicked().map((p) => byPath.get(p)).find((x) => x !== undefined);
    if (e) void trashSnapshot(e.path, whenExact(e.created_at_ms), () => {
      pickedPaths.update((p) => p.filter((x) => x !== e.path));
      reload.update((n) => n + 1);
    });
  };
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
                          { key: "health", title: t("hist.h.health"), width: 130, align: "end" },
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
              <If when={trend()}>{(tr) => <GrowingWriters trend={tr()} />}</If>
              <View class="flex-row items-center gap-2">
                <Text class={`flex-1 ${TYPE.caption} text-muted-foreground`}>{t("hist.pickTwo")}</Text>
                <Btn label={t("hist.trash")} icon={I.Trash2} size="sm" variant="ghost" testID="history-trash" disabled={validPicked().length !== 1} tooltip={t("hist.trashHint")} onPress={trashPicked} />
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
                        { key: "health", title: t("hist.h.health"), width: 150, align: "end" },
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
                      onContextMenu={(e: { row?: number | null }) => {
                        const entry = e.row !== null && e.row !== undefined ? listDesc()[e.row] : null;
                        if (entry)
                          contextMenu([
                            { label: t("hist.trash"), onSelect: () => void trashSnapshot(entry.path, whenExact(entry.created_at_ms), () => reload.update((n) => n + 1)) },
                          ]);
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
