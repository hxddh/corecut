// The scope bar: which part of the dataset the views show, and one-press
// slices — dirty files, the dirtiest partitions, writers, recent files.
import { Scroll, Text, View } from "nsh";
import { t } from "nsh/i18n";
import { bytes, count, pct } from "../format";
import { sameScope, setScope, state } from "../store";
import type { Scope, ScopeChoice } from "../types";
import { Chip } from "../ui";

function ScopeChip(props: { c: ScopeChoice; label: string; testID: string }) {
  return <Chip label={props.label} testID={props.testID} on={sameScope(state().scope, props.c.scope)} onPress={() => setScope(props.c.scope)} />;
}

export function ScopeBar() {
  const choices = () => state().scope_choices;
  const sum = () => state().scope_summary;
  const all: Scope = { kind: "all" };
  const dirtyParts = () => (choices()?.partitions ?? []).filter((p) => p.dirty_bytes > 0).slice(0, 3);
  const writers = () => ((choices()?.writers.length ?? 0) >= 2 ? choices()!.writers.slice(0, 3) : []);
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
          <Each of={dirtyParts()}>{(p, i) => <ScopeChip c={p()} label={p().label} testID={`scope-partition-${i()}`} />}</Each>
          <Each of={writers()}>{(w, i) => <ScopeChip c={w()} label={w().label} testID={`scope-writer-${i()}`} />}</Each>
          <Each of={choices()?.recent ?? []}>{(r) => <ScopeChip c={r()} label={t("scope.recent", { span: r().label })} testID={`scope-recent-${r().label}`} />}</Each>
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
