// View 5 · Before / after: two snapshots in the order the user gave them.
import { Scroll, Text, View } from "nsh";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { bytes, fixed, num, signed, signedBytes } from "../format";
import { act, rescanAndCompare, run, state } from "../store";
import { Btn, Card } from "../ui";

function Delta(props: { label: string; value: string; good: boolean | null; testID: string }) {
  return (
    <View testID={props.testID} class="min-w-[150px] gap-0.5 rounded-lg border border-border bg-card px-3 py-2">
      <Text class="text-[12px] text-muted-foreground">{props.label}</Text>
      <Text class={`text-[18px] font-semibold tabular-nums ${props.good === null ? "text-foreground" : props.good ? "text-good" : "text-high"}`}>{props.value}</Text>
    </View>
  );
}

const better = (n: number, lowerIsBetter = true) => (n === 0 ? null : lowerIsBetter ? n < 0 : n > 0);

/** One side of the comparison before both are chosen. */
function SlotCard(props: { after: boolean }) {
  const side = props.after ? "after" : "before";
  const filled = () => state().diff_paths[props.after ? 1 : 0];
  return (
    <View testID={`slot-${side}`} class="w-[300px] gap-2 rounded-lg border border-border bg-card p-4">
      <Text class="text-[12px] font-semibold text-muted-foreground">{t(props.after ? "diff.slotAfter" : "diff.slotBefore")}</Text>
      <Text class={`text-[13px] ${filled() ? "text-foreground" : "text-muted-foreground"}`} numberOfLines={2}>{filled() ?? t("diff.slotEmpty")}</Text>
      <View class="flex-row flex-wrap gap-2 pt-1">
        <Btn label={t("diff.slotPick")} testID={`slot-pick-${side}`} onPress={() => void run(Corecut.pickDiffSlot(props.after))} />
        <If when={state().dataset}>
          <Btn label={t("diff.slotCurrent")} testID={`slot-current-${side}`} onPress={() => void run(Corecut.diffSlot(props.after, ""))} />
        </If>
      </View>
    </View>
  );
}

export function Diff() {
  const d = () => state().diff;
  return (
    <View class="flex-1 gap-3 p-4">
      <If
        when={d()}
        else={
          <View class="flex-1 items-center justify-center gap-4">
            <Text class="text-[15px] font-semibold text-foreground">{t("diff.title")}</Text>
            <Text class="max-w-[560px] text-center text-[12px] text-muted-foreground">{t("diff.hint")}</Text>
            <View class="flex-row items-center gap-3">
              <SlotCard after={false} />
              <Text class="text-[16px] text-muted-foreground">→</Text>
              <SlotCard after />
            </View>
            <View class="flex-row gap-2">
              <Btn label={t("diff.choose")} testID="pick-diff" onPress={() => void run(Corecut.pickDiff())} />
              <If when={state().can_rescan}>
                <Btn label={t("diff.rescan")} primary testID="rescan-diff" onPress={rescanAndCompare} />
              </If>
            </View>
          </View>
        }
      >
        {(r) => (
          <View class="flex-1 gap-3">
            <View class="flex-row items-center gap-3">
              <View class="flex-1 gap-0.5">
                <Text testID="before-path" class="text-[12px] text-muted-foreground" numberOfLines={1}>{t("diff.before", { p: state().diff_paths[0] ?? r().before.dataset.location })}</Text>
                <Text testID="after-path" class="text-[12px] text-muted-foreground" numberOfLines={1}>{t("diff.after", { p: state().diff_paths[1] ?? r().after.dataset.location })}</Text>
              </View>
              <If when={state().can_rescan}>
                <Btn label={t("diff.rescan")} testID="rescan-diff" onPress={rescanAndCompare} />
              </If>
              <Btn label={t("diff.swap")} testID="swap" onPress={() => act(() => Corecut.swapDiff())} />
            </View>
            <View class="flex-row flex-wrap gap-2">
              <Delta testID="d-health" label={t("diff.health")} value={`${r().before.health_score} → ${r().after.health_score} (${signed(r().delta.health_score)})`} good={better(r().delta.health_score, false)} />
              <Delta testID="d-bytes" label={t("diff.data")} value={signedBytes(r().delta.active_data_bytes)} good={better(r().delta.active_data_bytes)} />
              <Delta testID="d-files" label={t("diff.files")} value={signed(r().delta.active_data_files)} good={better(r().delta.active_data_files)} />
              <Delta testID="d-orphans" label={t("diff.orphans")} value={signedBytes(r().delta.orphan_bytes)} good={better(r().delta.orphan_bytes)} />
              <Delta testID="d-historical" label={t("diff.historical")} value={signedBytes(r().delta.historical_bytes)} good={better(r().delta.historical_bytes)} />
              <Delta testID="d-dead" label={t("diff.dead")} value={signedBytes(r().delta.dead_column_bytes)} good={better(r().delta.dead_column_bytes)} />
              <Delta testID="d-deletes" label={t("diff.deletes")} value={signedBytes(r().delta.delete_bytes)} good={better(r().delta.delete_bytes)} />
            </View>
            <View class="flex-row gap-3">
              <Text testID="resolved" class="text-[12px] text-good">{t("diff.resolved", { list: r().resolved.join(", ") || t("common.none") })}</Text>
              <Text testID="introduced" class="text-[12px] text-high">{t("diff.introduced", { list: r().introduced.join(", ") || t("common.none") })}</Text>
              <Text class="text-[12px] text-muted-foreground">{t("diff.persisting", { list: r().persisting.join(", ") || t("common.none") })}</Text>
            </View>
            <Each of={r().warnings}>{(w) => <Text class="text-[12px] text-medium">{`${w().code}: ${w().message}`}</Text>}</Each>
            <Card title={t("diff.columns")} class="flex-1">
              <View class="flex-row items-center gap-3 border-b border-border pb-1">
                <Text class="flex-1 text-[11px] text-muted-foreground">{t("diff.h.column")}</Text>
                <Text class="w-[140px] text-right text-[11px] text-muted-foreground">{t("diff.h.bytes")}</Text>
                <Text class="w-[90px] text-right text-[11px] text-muted-foreground">{t("diff.h.delta")}</Text>
                <Text class="w-[150px] text-right text-[11px] text-muted-foreground">{t("diff.h.ebsf")}</Text>
                <If when={r().columns.some((c) => c.before_intra_ebsf != null || c.after_intra_ebsf != null)}>
                  <Text class="w-[190px] text-right text-[11px] text-muted-foreground">{t("diff.h.intra")}</Text>
                </If>
              </View>
              <Scroll class="flex-1">
                <Each of={r().columns}>
                  {(c) => {
                    const e = () => num(c().ebsf_delta);
                    const ie = () => num(c().intra_ebsf_delta ?? null);
                    const intra = () => c().before_intra_ebsf != null || c().after_intra_ebsf != null;
                    return (
                      <View testID={`diff-${c().path}`} class="flex-row items-center gap-3 py-1">
                        <Text class="flex-1 text-[13px] text-foreground" numberOfLines={1}>{c().path}</Text>
                        <Text class="w-[140px] text-right text-[12px] tabular-nums text-muted-foreground">{`${bytes(c().before_bytes)} → ${bytes(c().after_bytes)}`}</Text>
                        <Text class={`w-[90px] text-right text-[12px] tabular-nums ${c().delta_bytes < 0 ? "text-good" : c().delta_bytes > 0 ? "text-high" : "text-muted-foreground"}`}>{signedBytes(c().delta_bytes)}</Text>
                        <Text class={`w-[150px] text-right text-[12px] tabular-nums ${e() !== null && e()! < 0 ? "text-good" : e() !== null && e()! > 0 ? "text-high" : "text-muted-foreground"}`}>{`EBSF ${fixed(c().before_ebsf)} → ${fixed(c().after_ebsf)}`}</Text>
                        <If when={intra()}>
                          <Text testID={`diff-intra-${c().path}`} class={`w-[190px] text-right text-[12px] tabular-nums ${ie() !== null && ie()! < 0 ? "text-good" : ie() !== null && ie()! > 0 ? "text-high" : "text-muted-foreground"}`}>{t("diff.intra", { before: fixed(c().before_intra_ebsf ?? null), after: fixed(c().after_intra_ebsf ?? null) })}</Text>
                        </If>
                      </View>
                    );
                  }}
                </Each>
              </Scroll>
            </Card>
          </View>
        )}
      </If>
    </View>
  );
}
