// The evidence pane: the SQL behind a number, editable and run in the
// read-only sandbox, with its rows in a table.
import { cleanup, computed, effect, keymap, signal, Text, View } from "nsh";
import { DataTable, Input, TextView } from "nsh/base";
import type { TextViewDocument, TextViewRange, TextViewRef } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { plural } from "../i18n";
import * as I from "../icons";
import { asDragItem, busy, copyText, drawerOpen, errorText, findOpen, run, state } from "../store";
import type { DragItem, QueryResult } from "../types";
import { Btn, Icon, stableRows, TABLE_CLASSES, TYPE, PLAIN } from "../ui";

/** Runs the pane's query (mod+Enter). */
export const runDrawerQuery = signal<(() => void) | null>(null);

/** `'…'` as SQL writes a string. */
const quote = (s: string) => `'${s.replace(/'/g, "''")}'`;

/** Where a clause of `sql` starts at the top level (not inside parentheses or quotes), -1 when none. */
function clauseAt(sql: string, re: RegExp): number {
  let depth = 0;
  let inQuote = false;
  for (let i = 0; i < sql.length; i++) {
    const c = sql[i];
    if (c === "'") inQuote = !inQuote;
    if (inQuote) continue;
    if (c === "(") depth++;
    else if (c === ")") depth--;
    else if (depth === 0 && /\s/.test(sql[i - 1] ?? " ") && re.test(sql.slice(i))) return i;
  }
  return -1;
}

/** The filter that keeps `item` in the rows of `sql`'s table: a column's
 *  chunks, a partition's files, chunks or fragments. */
export function filterFor(item: DragItem, sql: string): string {
  if (item.kind === "column") return `field_id = ${item.field_id}`;
  const p = `SELECT fragment_id FROM fragments WHERE partition = ${quote(item.value)}`;
  if (/\bfrom\s+fragments\b/i.test(sql)) return `partition = ${quote(item.value)}`;
  if (/\bfrom\s+files\b/i.test(sql)) return `fragment_id IN (${p})`;
  return `file_id IN (SELECT file_id FROM files WHERE fragment_id IN (${p}))`;
}

/** `sql` with `filter` added to its WHERE clause (made when it has none),
 *  before its GROUP BY, ORDER BY or LIMIT; a query of its own when `sql`
 *  is empty. */
export function insertFilter(sql: string, filter: string, table: string): string {
  const body = sql.trim().replace(/;\s*$/, "");
  if (!body) return `SELECT *\nFROM ${table}\nWHERE ${filter}`;
  const tail = clauseAt(body, /^(GROUP\s+BY|ORDER\s+BY|LIMIT|HAVING)\b/i);
  const head = (tail < 0 ? body : body.slice(0, tail)).trimEnd();
  const rest = tail < 0 ? "" : `\n${body.slice(tail)}`;
  const where = clauseAt(head, /^WHERE\b/i) >= 0 ? `${head}\n  AND ${filter}` : `${head}\nWHERE ${filter}`;
  return `${where}${rest}`;
}

/** Every place `query` occurs in `text`, case aside (UTF-16 offsets). */
export function findAll(text: string, query: string): TextViewRange[] {
  const q = query.toLowerCase();
  if (!q) return [];
  const hay = text.toLowerCase();
  const out: TextViewRange[] = [];
  for (let at = hay.indexOf(q); at >= 0 && out.length < 1000; at = hay.indexOf(q, at + q.length)) out.push({ start: at, end: at + q.length });
  return out;
}

/** The find bar over the query and its rows (mod+F): every match of the
 *  query text highlighted, Enter and Shift+Enter step through them, Esc
 *  closes it. */
function FindBar(props: { count: number; current: number; rows: number; query: string; onQuery: (q: string) => void; onStep: (by: number) => void }) {
  let unbind: (() => void) | null = null;
  const close = () => findOpen.set(false);
  const bindKeys = () => {
    unbind?.();
    // Taken before the input's own Return and Esc while it has the focus.
    unbind = keymap.bind(
      { enter: () => props.onStep(1), "shift+enter": () => props.onStep(-1), escape: close },
      { when: "always", overFocused: true },
    );
  };
  const unbindKeys = () => {
    unbind?.();
    unbind = null;
  };
  // The bar closing with the focus in it (Esc) takes its keys along.
  cleanup(unbindKeys);
  return (
    <View testID="find-bar" role="search" class="h-9 flex-row items-center gap-2 border-b border-border bg-card px-3">
      <Icon icon={I.Search} size={13} class="text-muted-foreground" />
      <Input
        {...PLAIN}
        testID="find-input"
        autoFocus
        placeholder={t("find.placeholder")}
        accessibilityLabel={t("find.placeholder")}
        value={props.query}
        onChange={(e: { value: string }) => props.onQuery(e.value)}
        onFocus={bindKeys}
        onBlur={unbindKeys}
        class={`h-7 flex-1 rounded-md border border-input bg-background px-2 ${TYPE.caption} text-foreground focus:border-ring`}
      />
      <Text testID="find-count" class={`${TYPE.micro} tabular-nums text-muted-foreground`}>
        {props.query === "" ? "" : props.count === 0 ? t("find.none") : t("find.count", { n: props.current + 1, total: props.count })}
      </Text>
      <If when={props.query !== "" && props.rows > 0}>
        <Text testID="find-rows" class={`${TYPE.micro} tabular-nums text-muted-foreground`}>{plural("find.rows", props.rows)}</Text>
      </If>
      <Btn label={t("find.prev")} icon={I.ChevronUp} iconOnly variant="ghost" size="sm" testID="find-prev" disabled={props.count === 0} onPress={() => props.onStep(-1)} />
      <Btn label={t("find.next")} icon={I.ChevronDown} iconOnly variant="ghost" size="sm" testID="find-next" disabled={props.count === 0} onPress={() => props.onStep(1)} />
      <Btn label={t("find.close")} icon={I.X} iconOnly variant="ghost" size="sm" testID="find-close" onPress={close} />
    </View>
  );
}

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
  // Find: the query as a document whose plain text the matches index.
  const query = signal("");
  const current = signal(0);
  let view: TextViewRef | null = null;
  const doc = computed<TextViewDocument>(() => ({
    blocks: [{ type: "paragraph" as const, content: typed().split("\n").flatMap((line, i) => (i === 0 ? [{ type: "text" as const, text: line }] : [{ type: "break" as const }, { type: "text" as const, text: line }])) }],
  }));
  const matches = computed(() => (findOpen() ? findAll(TextView.plainText(doc()), query()) : []));
  const step = (by: number) => {
    const n = matches().length;
    if (n === 0) return;
    const next = (current() + by + n) % n;
    current.set(next);
    view?.revealRange(matches()[next]);
  };
  effect(() => {
    query();
    current.set(0);
  });
  effect(() => {
    if (!findOpen()) query.set("");
  });
  const running = () => busy().some((b) => b.kind === "sql");
  const result = () => d()?.result ?? null;
  // The result rows the find's text is in.
  const foundRows = computed(() => {
    const q = query().toLowerCase();
    const r = result();
    if (!findOpen() || !q || !r) return [] as number[];
    const out: number[] = [];
    r.rows.forEach((row, i) => {
      if (row.some((v) => cell(v).toLowerCase().includes(q))) out.push(i);
    });
    return out;
  });
  // A column or a partition dropped here filters the query on it.
  const dropOver = signal(false);
  const drop = (v: unknown) => {
    const item = asDragItem(v);
    if (!item) return;
    const sql = typed();
    typed.set(insertFilter(sql, filterFor(item, sql), item.kind === "column" ? "chunks" : "files"));
  };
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
    <View
      testID="drawer"
      class={`flex-1 bg-background ${dropOver() ? "border-2 border-primary" : ""}`}
      canDrop={(v: unknown) => asDragItem(v) !== null}
      onDragEnter={() => dropOver.set(true)}
      onDragLeave={() => dropOver.set(false)}
      onDrop={(e: { value: unknown }) => {
        dropOver.set(false);
        drop(e.value);
      }}
    >
      <View class="h-9 flex-row items-center gap-2 border-b border-border px-3">
        <Icon icon={I.SquareTerminal} size={14} class="text-muted-foreground" />
        <Text class="text-[12px] font-semibold text-foreground">{t("drawer.title")}</Text>
        <Text testID="drawer-title" class="flex-1 text-[12px] text-muted-foreground line-clamp-1">{d() ? `${d()!.title}${d()!.id ? ` · ${d()!.id}` : ""}` : t("drawer.hint")}</Text>
        <Text testID="drawer-stats" class="text-[11px] tabular-nums text-muted-foreground">{running() ? t("drawer.running") : result() ? plural("drawer.rows", result()!.rows.length, { ms: result()!.elapsed_ms }) : ""}</Text>
        <Btn label={t("find.title")} icon={I.Search} iconOnly variant="ghost" size="sm" testID="find-toggle" shortcut="corecut::Find" selected={findOpen()} onPress={() => findOpen.update((o) => !o)} />
        <Btn label={t("drawer.copy")} icon={I.Copy} iconOnly variant="ghost" size="sm" testID="sql-copy" disabled={typed().trim() === ""} onPress={() => void copyText(typed())} />
        <Btn label={t("drawer.run")} icon={I.Play} variant="primary" size="sm" shortcut="corecut::RunQuery" testID="sql-run" disabled={typed().trim() === "" || running()} onPress={runTyped} />
        <Btn
          label={t("drawer.close")}
          icon={I.X}
          iconOnly
          variant="ghost"
          size="sm"
          shortcut="corecut::ToggleEvidence"
          testID="drawer-close"
          onPress={() => {
            Corecut.closeDrawer();
            drawerOpen.set(false);
          }}
        />
      </View>
      <If when={findOpen()}>
        <FindBar count={matches().length} current={current()} rows={foundRows().length} query={query()} onQuery={(q) => query.set(q)} onStep={step} />
      </If>
      <View class="flex-1 flex-row">
        <View class="w-[42%] max-w-[560px] border-r border-border p-2">
          <If when={findOpen()}>
            <View testID="sql-found" class="flex-1 overflow-hidden rounded-md border border-input bg-card px-2 py-1.5">
              <TextView
                ref={(r: TextViewRef) => (view = r)}
                document={doc()}
                selectable
                searchMatches={matches()}
                currentSearchMatch={matches().length > 0 ? current() : null}
                classes={{ root: `${TYPE.mono} leading-5 text-foreground`, searchMatch: "bg-amber-400/30", currentSearchMatch: "bg-amber-400/80" }}
              />
            </View>
          </If>
          <Input
            {...PLAIN}
            testID="sql-input"
            multiline
            selectTextOnFocus
            placeholder="SELECT … FROM chunks"
            value={typed()}
            onChange={(e: { value: string }) => typed.set(e.value)}
            class={`${findOpen() ? "hidden" : "flex-1"} rounded-md border border-input bg-card px-2 py-1.5 ${TYPE.mono} leading-5 text-foreground focus:border-ring`}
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
                  const keep = stableRows<string[]>();
                  const rows = computed(() => keep(r().rows.map((row, i) => [String(i), row.map(cell)] as const)));
                  const found = computed(() => {
                    const on = new Set(foundRows());
                    return on.size === 0 ? undefined : r().rows.map((_, i) => (on.has(i) ? "bg-amber-400/20" : ""));
                  });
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
                rowClasses={found()}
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
