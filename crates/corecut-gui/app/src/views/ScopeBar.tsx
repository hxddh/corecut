// The scope bar: which part of the dataset the views show, and one-press
// slices — dirty files, the dirtiest partitions, writers, recent files.
import { Scroll, signal, Text, View } from "nsh";
import { Input, Popover } from "nsh/base";
import { t } from "nsh/i18n";
import { bytes, count, pct } from "../format";
import { contextMenu, copyText, sameScope, setScope, simulateScope, state } from "../store";
import type { Scope, ScopeChoice } from "../types";
import { Chip } from "../ui";

function ScopeChip(props: { c: ScopeChoice; label: string; testID: string }) {
  return (
    <View onContextMenu={() => scopeMenu(props.c)}>
      <Chip label={props.label} testID={props.testID} on={sameScope(state().scope, props.c.scope)} onPress={() => setScope(props.c.scope)} />
    </View>
  );
}

/** Scope to it, simulate it, copy its name. */
export function scopeMenu(c: ScopeChoice) {
  contextMenu([
    { label: t("ctx.scopeTo"), onSelect: () => setScope(c.scope) },
    { label: t("ctx.simulateDirty"), onSelect: () => simulateScope(c.scope) },
    { label: t("ctx.copyName"), onSelect: () => void copyText(c.label) },
  ]);
}

const Divider = () => <View class="h-4 w-px bg-border" />;

/** Every partition (up to the bridge's limit) or writer, filterable: the
 *  quick chips hold the first few only. */
function ChoicePicker(props: { quick: ScopeChoice[]; kind: "partitions" | "writers" }) {
  const open = signal(false);
  const filter = signal("");
  const parts = () => (props.kind === "partitions" ? state().scope_choices?.partitions : state().scope_choices?.writers) ?? [];
  const total = () => (props.kind === "partitions" ? state().scope_choices?.partition_count ?? 0 : parts().length);
  const word = props.kind === "partitions" ? "scope.partitions" : "scope.writers";
  const kindOf = props.kind === "partitions" ? "partition" : "writer";
  const shown = () => {
    const q = filter().trim().toLowerCase();
    return q ? parts().filter((p) => p.label.toLowerCase().includes(q)) : parts();
  };
  // The partition in scope, when no quick chip shows it.
  const active = () => {
    const sc = state().scope;
    if (sc.kind !== kindOf || props.quick.some((p) => sameScope(p.scope, sc))) return null;
    return parts().find((p) => sameScope(p.scope, sc))?.label ?? null;
  };
  const pick = (c: ScopeChoice) => {
    open.set(false);
    filter.set("");
    setScope(c.scope);
  };
  return (
    <Popover
      open={open()}
      onOpenChange={({ open: o }: { open: boolean }) => {
        open.set(o);
        if (!o) filter.set("");
      }}
      align="start"
      offset={4}
      popupClass="w-[440px] gap-1 rounded-lg border border-border bg-popover p-1 shadow-lg"
      trigger={
        <View
          role="button"
          testID={`scope-${props.kind}`}
          accessibilityLabel={t(word, { n: total() })}
          class={`h-7 flex-row items-center gap-1 rounded-full px-3 ${active() ? "bg-primary" : "bg-secondary hover:bg-accent"}`}
        >
          <Text class={`text-[12px] tabular-nums ${active() ? "text-primary-foreground" : "text-secondary-foreground"}`} numberOfLines={1}>
            {active() ?? t(word, { n: count(total()) })}
          </Text>
        </View>
      }
    >
      <If when={parts().length > 8}>
        <Input
          testID={props.kind === "partitions" ? "partition-filter" : "writer-filter"}
          placeholder={t("scope.partitionFilter")}
          value={filter()}
          onChange={(e: { value: string }) => filter.set(e.value)}
          onSubmit={() => shown().length === 1 && pick(shown()[0])}
          class="h-7 rounded-md border border-input px-2 text-[12px]"
        />
      </If>
      <Scroll class="max-h-[320px]">
        <Each of={shown()}>
          {(p) => (
            <View
              role="button"
              testID={`${kindOf}-${p().label}`}
              aria-selected={sameScope(state().scope, p().scope)}
              onPress={() => pick(p())}
              onContextMenu={() => scopeMenu(p())}
              class={`h-7 flex-row items-center gap-2 rounded-md px-2 ${sameScope(state().scope, p().scope) ? "bg-accent" : "hover:bg-accent"}`}
            >
              <View class={`size-2 rounded-full ${p().dirty_bytes > 0 ? "bg-high" : "bg-muted"}`} />
              <Text class="flex-1 font-mono text-[12px] text-foreground" numberOfLines={1}>{p().label}</Text>
              <Text class="text-[10px] font-medium text-high">{(p().rules ?? []).join(" ")}</Text>
              <Text class="w-[56px] text-right text-[12px] tabular-nums text-muted-foreground">{count(p().files)}</Text>
              <Text class="w-[72px] text-right text-[12px] tabular-nums text-muted-foreground">{bytes(p().bytes)}</Text>
              <Text class={`w-[72px] text-right text-[12px] tabular-nums ${p().dirty_bytes > 0 ? "text-high" : "text-muted-foreground"}`}>{p().dirty_bytes > 0 ? bytes(p().dirty_bytes) : "–"}</Text>
            </View>
          )}
        </Each>
      </Scroll>
      <If when={parts().length < total()}>
        <Text class="px-2 text-[11px] tabular-nums text-muted-foreground">{t("scope.partitionsShown", { shown: count(parts().length), total: count(total()) })}</Text>
      </If>
    </Popover>
  );
}

export function ScopeBar() {
  const choices = () => state().scope_choices;
  const sum = () => state().scope_summary;
  const all: Scope = { kind: "all" };
  const dirtyParts = () => (choices()?.partitions ?? []).filter((p) => p.dirty_bytes > 0).slice(0, 3);
  const writers = () => ((choices()?.writers.length ?? 0) >= 2 ? choices()!.writers.slice(0, 2) : []);
  const hasParts = () => (choices()?.partitions.length ?? 0) > 0;
  return (
    <View testID="scope-bar" class="h-9 flex-row items-center gap-3 border-b border-border bg-background px-4">
      <Text class="text-[11px] font-semibold text-muted-foreground">{t("scope.title")}</Text>
      <Text testID="scope-summary" class="text-[12px] tabular-nums text-foreground" numberOfLines={1}>
        {sum() ? t("scope.summary", { files: count(sum()!.files), bytes: bytes(sum()!.bytes), share: pct(sum()!.share, 0) }) : ""}
      </Text>
      <Scroll horizontal class="flex-1">
        <View class="flex-row items-center gap-1.5">
          <Chip label={t("scope.all")} testID="scope-all" on={state().scope.kind === "all"} onPress={() => setScope(all)} />
          <If when={choices()?.dirty}>{(d) => <ScopeChip c={d()} label={t("scope.dirty", { bytes: bytes(d().bytes) })} testID="scope-dirty" />}</If>
          <If when={hasParts()}>
            <Divider />
            <Each of={dirtyParts()}>{(p, i) => <ScopeChip c={p()} label={p().label} testID={`scope-partition-${i()}`} />}</Each>
            <ChoicePicker quick={dirtyParts()} kind="partitions" />
          </If>
          <If when={writers().length > 0}>
            <Divider />
            <Each of={writers()}>{(w, i) => <ScopeChip c={w()} label={w().label} testID={`scope-writer-${i()}`} />}</Each>
            <If when={(choices()?.writers.length ?? 0) > 2}>
              <ChoicePicker quick={writers()} kind="writers" />
            </If>
          </If>
          <If when={(choices()?.recent.length ?? 0) > 0}>
            <Divider />
            <Each of={choices()?.recent ?? []}>{(r) => <ScopeChip c={r()} label={t("scope.recent", { span: r().label })} testID={`scope-recent-${r().label}`} />}</Each>
          </If>
        </View>
      </Scroll>
      <If when={state().reconciling}>
        <Text testID="reconciling" class="text-[11px] text-muted-foreground">{t("scope.reconciling")}</Text>
      </If>
      <If when={state().scope.kind !== "all"}>
        <View role="button" testID="scope-reset" onPress={() => setScope(all)} class="h-6 justify-center rounded-md border border-border px-2 hover:bg-accent">
          <Text class="text-[11px] text-foreground">{t("scope.reset")}</Text>
        </View>
      </If>
    </View>
  );
}
