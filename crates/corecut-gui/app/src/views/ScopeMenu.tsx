// The scope: which part of the dataset every page shows. One button in the
// title bar; its popover lists the whole table, the files that need a
// rewrite, recent files, every partition and every writer, filterable.
import { Scroll, signal, Text, View } from "nsh";
import { Input, Popover } from "nsh/base";
import { t } from "nsh/i18n";
import { bytes, count } from "../format";
import * as I from "../icons";
import { contextMenu, copyText, sameScope, setScope, simulateScope, state } from "../store";
import type { Scope, ScopeChoice } from "../types";
import { Badge, Btn, Icon, INPUT, tip } from "../ui";

/** Scope to it, plan its rewrite, copy its name. */
export function scopeMenu(c: ScopeChoice) {
  contextMenu([
    { label: t("ctx.scopeTo"), onSelect: () => setScope(c.scope) },
    { label: t("ctx.simulateDirty"), onSelect: () => simulateScope(c.scope) },
    { label: t("ctx.copyName"), onSelect: () => void copyText(c.label) },
  ]);
}

/** The scope in words: "Whole table", "dt=2026-11-04", "Writer parquet-rs", … */
export function scopeTitle(sc: Scope): string {
  switch (sc.kind) {
    case "all":
      return t("scope.all");
    case "dirty":
      return t("scope.dirtyShort");
    case "partition": {
      const c = state().scope_choices?.partitions.find((p) => sameScope(p.scope, sc));
      return c ? c.label : sc.value;
    }
    case "writer":
      return sc.value;
    case "recent_hours":
      return sc.value >= 48 && sc.value % 24 === 0 ? t("scope.lastDays", { n: sc.value / 24 }) : t("scope.lastHours", { n: sc.value });
  }
}

const all: Scope = { kind: "all" };

function Row(props: { c: ScopeChoice; label: string; testID: string; mono?: boolean; pick: (c: ScopeChoice) => void; detail?: boolean }) {
  const on = () => sameScope(state().scope, props.c.scope);
  return (
    <View
      role="button"
      testID={props.testID}
      accessibilityLabel={props.label}
      accessibilityState={{ selected: on() }}
      onPress={() => props.pick(props.c)}
      onContextMenu={() => scopeMenu(props.c)}
      class={`h-7 flex-row items-center gap-2 rounded-md px-2 ${on() ? "bg-accent" : "hover:bg-accent"}`}
    >
      <View class="w-3.5 items-center">{on() ? <Icon icon={I.Check} size={13} class="text-foreground" /> : props.c.dirty_bytes > 0 && props.detail ? <View class="size-1.5 rounded-full bg-high" /> : null}</View>
      <Text class={`flex-1 text-[12px] text-foreground ${props.mono ? "font-mono" : ""}`} numberOfLines={1}>{props.label}</Text>
      <If when={props.detail}>
        <Each of={(props.c.rules ?? []).slice(0, 2)}>{(r) => <Badge label={t(`ruleShort.${r()}` as "ruleShort.R1")} tone="text-high" />}</Each>
        <Text class="w-[44px] text-right text-[11px] tabular-nums text-muted-foreground">{count(props.c.files)}</Text>
        <Text class="w-[64px] text-right text-[11px] tabular-nums text-muted-foreground">{bytes(props.c.bytes)}</Text>
      </If>
    </View>
  );
}

function Heading(props: { label: string }) {
  return <Text class="px-2 pb-0.5 pt-2 text-[11px] font-semibold text-muted-foreground">{props.label}</Text>;
}

export function ScopeMenu() {
  const open = signal(false);
  const filter = signal("");
  const choices = () => state().scope_choices;
  const q = () => filter().trim().toLowerCase();
  const match = (c: ScopeChoice) => !q() || c.label.toLowerCase().includes(q());
  const parts = () => (choices()?.partitions ?? []).filter(match);
  const writers = () => ((choices()?.writers.length ?? 0) >= 2 ? choices()!.writers.filter(match) : []);
  const recent = () => (q() ? [] : choices()?.recent ?? []);
  const pick = (c: ScopeChoice) => {
    open.set(false);
    filter.set("");
    setScope(c.scope);
  };
  const scoped = () => state().scope.kind !== "all";
  return (
    <View class="flex-row items-center">
      <Popover
        open={open()}
        onOpenChange={({ open: o }: { open: boolean }) => {
          open.set(o);
          if (!o) filter.set("");
        }}
        align="start"
        offset={6}
        popupClass="w-[460px] gap-0.5 rounded-xl border border-border bg-popover p-1.5 shadow-xl"
        trigger={
          <View
            role="button"
            testID="scope"
            accessibilityLabel={t("scope.title")}
            tooltip={tip(t("scope.hint"))}
            class={`h-7 max-w-[300px] flex-row items-center gap-1.5 rounded-md px-2 ${scoped() ? "bg-accent" : "hover:bg-accent"}`}
          >
            <Icon icon={I.ListFilter} size={14} class={scoped() ? "text-foreground" : "text-muted-foreground"} />
            <Text testID="scope-title" class={`shrink text-[12px] ${scoped() ? "font-medium text-foreground" : "text-muted-foreground"}`} numberOfLines={1}>{scopeTitle(state().scope)}</Text>
            <Icon icon={I.ChevronDown} size={12} class="text-muted-foreground" />
          </View>
        }
      >
        <If when={(choices()?.partitions.length ?? 0) + (choices()?.writers.length ?? 0) > 8}>
          <Input testID="scope-filter" placeholder={t("scope.filter")} value={filter()} onChange={(e: { value: string }) => filter.set(e.value)} onSubmit={() => parts().length === 1 && pick(parts()[0])} class={`mx-0.5 mb-1 ${INPUT} h-7 text-[12px]`} />
        </If>
        <Scroll class="max-h-[420px]">
          <View class="gap-0.5">
            <If when={!q()}>
              <Row c={{ scope: all, label: t("scope.all"), files: state().dataset?.totals.active_data_files ?? 0, bytes: state().dataset?.totals.active_data_bytes ?? 0, dirty_bytes: 0 }} label={t("scope.all")} testID="scope-all" pick={pick} />
              <If when={choices()?.dirty}>{(d) => <Row c={d()} label={t("scope.dirty", { bytes: bytes(d().bytes) })} testID="scope-dirty" pick={pick} />}</If>
            </If>
            <If when={recent().length > 0}>
              <Heading label={t("scope.recentTitle")} />
              <Each of={recent()}>{(r) => <Row c={r()} label={scopeTitle(r().scope)} testID={`scope-recent-${r().label}`} pick={pick} />}</Each>
            </If>
            <If when={parts().length > 0}>
              <Heading label={t("scope.partitions", { n: count(choices()?.partition_count ?? 0) })} />
              <Each of={parts()}>{(p) => <Row c={p()} label={p().label} testID={`partition-${p().label}`} mono detail pick={pick} />}</Each>
              <If when={!q() && (choices()?.partitions.length ?? 0) < (choices()?.partition_count ?? 0)}>
                <Text class="px-2 py-1 text-[11px] tabular-nums text-muted-foreground">{t("scope.partitionsShown", { shown: count(choices()?.partitions.length ?? 0), total: count(choices()?.partition_count ?? 0) })}</Text>
              </If>
            </If>
            <If when={writers().length > 0}>
              <Heading label={t("scope.writers", { n: count(choices()?.writers.length ?? 0) })} />
              <Each of={writers()}>{(w) => <Row c={w()} label={w().label} testID={`writer-${w().label}`} mono detail pick={pick} />}</Each>
            </If>
            <If when={q() && parts().length === 0 && writers().length === 0}>
              <Text class="px-2 py-3 text-center text-[12px] text-muted-foreground">{t("scope.noMatch")}</Text>
            </If>
          </View>
        </Scroll>
      </Popover>
      <If when={scoped()}>
        <Btn label={t("scope.reset")} icon={I.X} iconOnly variant="ghost" size="sm" testID="scope-reset" onPress={() => setScope(all)} />
      </If>
      <If when={state().reconciling}>
        <View testID="reconciling" class="ml-1 flex-row items-center gap-1" tooltip={tip(t("scope.reconcilingHint"))}>
          <Icon icon={I.RefreshCw} size={12} class="animate-spin text-muted-foreground" />
          <Text class="text-[11px] text-muted-foreground">{t("scope.reconciling")}</Text>
        </View>
      </If>
    </View>
  );
}
