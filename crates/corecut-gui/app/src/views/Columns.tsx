// Picking columns for a plan (sort order, Bloom filters): every column as a
// toggle up to ten; past that the likeliest six and a searchable list of all.
import { List, signal, Text, View } from "nsh";
import { Input, Popover, Toggle } from "nsh/base";
import { t } from "nsh/i18n";
import * as I from "../icons";
import { sortable, state } from "../store";
import { Icon, INPUT, FOCUS_RING, PLAIN } from "../ui";

/** Past this many sortable columns, toggles give way to a list. */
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

function Chip(props: { label: string; on: boolean; badge?: string; testID: string; onPress: () => void }) {
  return (
    <Toggle
      testID={props.testID}
      accessibilityLabel={props.label}
      pressed={props.on}
      onChange={props.onPress}
      class={`h-7 max-w-[300px] flex-row items-center gap-1.5 rounded-md border px-2 transition-colors focus-visible:ring-2 focus-visible:ring-ring ${props.on ? "border-primary bg-primary" : "border-border bg-background hover:bg-accent"}`}
    >
      {props.badge ? <Text class={`text-[11px] font-semibold tabular-nums ${props.on ? "text-primary-foreground" : "text-muted-foreground"}`}>{props.badge}</Text> : null}
      <Text class={`font-mono text-[12px] ${props.on ? "text-primary-foreground" : "text-foreground"} line-clamp-1`}>{props.label}</Text>
    </Toggle>
  );
}

export function ColumnChooser(props: {
  /** testID prefix: toggles are `<prefix>-<column>`, list rows `<prefix>-pick-<column>`. */
  prefix: string;
  selected: string[];
  onPick: (c: string) => void;
  badge?: (c: string) => string | undefined;
}) {
  const all = () => sortable();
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
          popupClass="w-[320px] gap-1 rounded-xl border border-border bg-popover p-1.5 shadow-xl"
          trigger={
            <View role="button" focusable focusVisibleStyle={FOCUS_RING()} testID={`${props.prefix}-columns`} accessibilityLabel={t("cols.all", { n: all().length })} class="h-7 flex-row items-center gap-1 rounded-md px-2 hover:bg-accent">
              <Text class="text-[12px] tabular-nums text-muted-foreground">{t("cols.all", { n: all().length })}</Text>
              <Icon icon={I.ChevronDown} size={12} class="text-muted-foreground" />
            </View>
          }
        >
          <Input {...PLAIN} testID={`${props.prefix}-filter`} placeholder={t("cols.filter")} value={filter()} onChange={(e: { value: string }) => filter.set(e.value)} class={`${INPUT} h-7 text-[12px]`} />
          <List each={matches()} keyExtractor={(c) => c} estimatedItemSize={28} style={{ height: Math.min(300, Math.max(28, matches().length * 30)) }}>
            {(c) => (
              <View
                role="button" focusable focusVisibleStyle={FOCUS_RING()}
                testID={`${props.prefix}-pick-${c()}`}
                accessibilityState={{ selected: props.selected.includes(c()) }}
                onPress={() => props.onPick(c())}
                class={`h-7 flex-row items-center gap-2 rounded-md px-2 ${props.selected.includes(c()) ? "bg-accent" : "hover:bg-accent"}`}
              >
                <View class="w-4 items-center">
                  {props.badge?.(c()) ? <Text class="text-[11px] font-semibold tabular-nums text-foreground">{props.badge?.(c())}</Text> : props.selected.includes(c()) ? <Icon icon={I.Check} size={12} class="text-foreground" /> : null}
                </View>
                <Text class="flex-1 font-mono text-[12px] text-foreground line-clamp-1">{c()}</Text>
              </View>
            )}
          </List>
        </Popover>
      </If>
    </View>
  );
}
