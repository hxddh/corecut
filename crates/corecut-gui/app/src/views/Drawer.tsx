// The evidence pane: the SQL behind a number, editable and run in the
// read-only sandbox, with its rows in a table.
import { computed, effect, signal, Text, View } from "nsh";
import { DataTable, Input } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { plural } from "../i18n";
import * as I from "../icons";
import { busy, copyText, drawerOpen, errorText, run, state } from "../store";
import type { QueryResult } from "../types";
import { Btn, Icon, TABLE_CLASSES } from "../ui";

/** Runs the pane's query (mod+Enter). */
export const runDrawerQuery = signal<(() => void) | null>(null);

/** A value as a cell shows it: floats to six significant digits. */
function cell(v: unknown): string {
  if (v === null || v === undefined) return "NULL";
  if (typeof v === "number") return Number.isInteger(v) ? String(v) : String(Number(v.toPrecision(6)));
  if (typeof v === "object") return JSON.stringify(v);
  return String(v);
}

/** Column widths from the longest value in the first rows: 72‥420 points. */
function widths(r: QueryResult): number[] {
  return r.columns.map((c, i) => {
    const longest = r.rows.slice(0, 200).reduce((n, row) => Math.max(n, cell(row[i]).length), c.length);
    return Math.min(420, Math.max(72, longest * 7.5 + 20));
  });
}

export function Drawer() {
  const typed = signal("");
  const d = () => state().drawer;
  // Whatever the pane shows is the editable query: tweak it and run.
  let shown = "";
  effect(() => {
    const sql = d()?.sql ?? "";
    if (sql !== shown) {
      shown = sql;
      typed.set(sql);
    }
  });
  const runTyped = () => void run(Corecut.query(typed()));
  runDrawerQuery.set(runTyped);
  const running = () => busy().some((b) => b.kind === "sql");
  const result = () => d()?.result ?? null;
  // One object per distinct result: a new one mounts a new table (a table
  // keeps the columns it was made with).
  let lastKey = "";
  let last: QueryResult | null = null;
  const stable = computed(() => {
    const r = result();
    if (!r) {
      lastKey = "";
      last = null;
      return null;
    }
    const key = JSON.stringify([r.columns, r.types, r.rows.length, r.elapsed_ms, d()?.sql ?? ""]);
    if (key !== lastKey) {
      lastKey = key;
      last = r;
    }
    return last;
  });
  return (
    <View testID="drawer" class="flex-1 bg-background">
      <View class="h-9 flex-row items-center gap-2 border-b border-border px-3">
        <Icon icon={I.SquareTerminal} size={14} class="text-muted-foreground" />
        <Text class="text-[12px] font-semibold text-foreground">{t("drawer.title")}</Text>
        <Text testID="drawer-title" class="flex-1 text-[12px] text-muted-foreground line-clamp-1">{d() ? `${d()!.title}${d()!.id ? ` · ${d()!.id}` : ""}` : t("drawer.hint")}</Text>
        <Text testID="drawer-stats" class="text-[11px] tabular-nums text-muted-foreground">{running() ? t("drawer.running") : result() ? plural("drawer.rows", result()!.rows.length, { ms: result()!.elapsed_ms }) : ""}</Text>
        <Btn label={t("drawer.copy")} icon={I.Copy} iconOnly variant="ghost" size="sm" testID="sql-copy" disabled={typed().trim() === ""} onPress={() => void copyText(typed())} />
        <Btn label={t("drawer.run")} icon={I.Play} variant="primary" size="sm" shortcut="mod+enter" testID="sql-run" disabled={typed().trim() === "" || running()} onPress={runTyped} />
        <Btn
          label={t("drawer.close")}
          icon={I.X}
          iconOnly
          variant="ghost"
          size="sm"
          shortcut="mod+e"
          testID="drawer-close"
          onPress={() => {
            Corecut.closeDrawer();
            drawerOpen.set(false);
          }}
        />
      </View>
      <View class="flex-1 flex-row">
        <View class="w-[42%] max-w-[560px] border-r border-border p-2">
          <Input
            testID="sql-input"
            multiline
            selectTextOnFocus
            placeholder="SELECT … FROM chunks"
            value={typed()}
            onChange={(e: { value: string }) => typed.set(e.value)}
            class="flex-1 rounded-md border border-input bg-card px-2 py-1.5 font-mono text-[12px] leading-5 text-foreground focus:border-ring"
          />
        </View>
        <View class="flex-1 p-2">
          <If when={state().last_error && !result()}>
            <View testID="drawer-error" class="flex-row items-start gap-2 p-2">
              <Icon icon={I.CircleAlert} size={14} class="mt-0.5 text-critical" />
              <Text class="flex-1 text-[12px] text-critical select-text">{errorText(state().last_error!.code, state().last_error!.message)}</Text>
            </View>
          </If>
          <If when={result()} else={<Text class="p-2 text-[12px] text-muted-foreground">{state().last_error ? "" : t("drawer.empty")}</Text>}>
            <View testID="drawer-result" class="flex-1 gap-1">
              <Each of={stable() ? [stable()!] : []}>
                {(r) => {
                  // Widths and cells once per result, not once per column.
                  const cols = computed(() => {
                    const w = widths(r());
                    return r().columns.map((c, i) => ({ key: `${i}:${c}`, title: c, width: w[i], align: (r().types[i] ?? "").match(/INT|DOUBLE|FLOAT|DECIMAL/i) ? ("end" as const) : ("start" as const) }));
                  });
                  const rows = computed(() => r().rows.map((row) => row.map(cell)));
                  return (
              <DataTable
                testID="result-table"
                accessibilityLabel={t("drawer.title")}
                columns={cols()}
                data={rows()}
                rowHeight={26}
                fontSize={12}
                fontFamily="monospace"
                cellSelectable
                cellRangeSelectable
                stripe
                classes={TABLE_CLASSES}
                empty={<Text class="p-4 text-[12px] text-muted-foreground">{t("drawer.noRows")}</Text>}
              />
                  );
                }}
              </Each>
              <If when={result()!.truncated}>
                <Text class="text-[11px] text-muted-foreground">{t("drawer.truncated")}</Text>
              </If>
            </View>
          </If>
        </View>
      </View>
    </View>
  );
}
