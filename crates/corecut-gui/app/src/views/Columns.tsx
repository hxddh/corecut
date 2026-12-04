// Column choice that stays usable on wide tables: every column as a chip up
// to ten, past that the likeliest six and a searchable list of all.
import { Scroll, signal, Text, View } from "nsh";
import { Input, Popover } from "nsh/base";
import { t } from "nsh/i18n";
import { state } from "../store";
import { Chip } from "../ui";

/** Past this many sortable columns, chips give way to a list. */
export const INLINE_MAX = 10;
const PRIORITY = 6;

/** Out-of-order columns, the chosen ones, then the largest. */
function priority(selected: string[]): string[] {
  const s = state();
  const sortable = new Set(s.sortable_columns);
  const r3 = (s.dataset?.findings ?? []).filter((f) => f.rule === "R3").flatMap((f) => f.columns ?? []);
  const largest = (s.dataset?.columns ?? []).map((c) => c.path);
  const out: string[] = [];
  for (const c of [...selected, ...r3, ...largest]) {
    if (sortable.has(c) && !out.includes(c)) out.push(c);
  }
  return out.slice(0, Math.max(PRIORITY, selected.length));
}

export function ColumnChooser(props: {
  /** testID prefix: chips are `<prefix>-<column>`, list rows `<prefix>-pick-<column>`. */
  prefix: string;
  selected: string[];
  onPick: (c: string) => void;
  badge?: (c: string) => string | undefined;
}) {
  const all = () => state().sortable_columns;
  const wide = () => all().length > INLINE_MAX;
  const shown = () => (wide() ? priority(props.selected) : all());
  const open = signal(false);
  const filter = signal("");
  const matches = () => {
    const q = filter().trim().toLowerCase();
    return q ? all().filter((c) => c.toLowerCase().includes(q)) : all();
  };
  return (
    <View class="flex-row flex-wrap gap-1.5">
      <Each of={shown()}>
        {(c) => <Chip label={c()} testID={`${props.prefix}-${c()}`} on={props.selected.includes(c())} badge={props.badge?.(c())} onPress={() => props.onPick(c())} />}
      </Each>
      <If when={wide()}>
        <Popover
          open={open()}
          onOpenChange={({ open: o }: { open: boolean }) => {
            open.set(o);
            if (!o) filter.set("");
          }}
          align="start"
          offset={4}
          popupClass="w-[320px] gap-1 rounded-lg border border-border bg-popover p-1 shadow-lg"
          trigger={
            <View role="button" testID={`${props.prefix}-columns`} accessibilityLabel={t("cols.all", { n: all().length })} class="h-7 flex-row items-center gap-1 rounded-full bg-secondary px-3 hover:bg-accent">
              <Text class="text-[12px] tabular-nums text-secondary-foreground">{`${t("cols.all", { n: all().length })} ▾`}</Text>
            </View>
          }
        >
          <Input testID={`${props.prefix}-filter`} placeholder={t("cols.filter")} value={filter()} onChange={(e: { value: string }) => filter.set(e.value)} class="h-7 rounded-md border border-input px-2 text-[12px]" />
          <Scroll class="max-h-[300px]">
            <Each of={matches()}>
              {(c) => (
                <View
                  role="button"
                  testID={`${props.prefix}-pick-${c()}`}
                  aria-selected={props.selected.includes(c())}
                  onPress={() => props.onPick(c())}
                  class={`h-7 flex-row items-center gap-2 rounded-md px-2 ${props.selected.includes(c()) ? "bg-accent" : "hover:bg-accent"}`}
                >
                  <Text class="w-4 text-[11px] tabular-nums text-muted-foreground">{props.badge?.(c()) ?? (props.selected.includes(c()) ? "✓" : "")}</Text>
                  <Text class="flex-1 font-mono text-[12px] text-foreground" numberOfLines={1}>{c()}</Text>
                </View>
              )}
            </Each>
          </Scroll>
        </Popover>
      </If>
    </View>
  );
}
