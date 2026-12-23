// Findings, one at a time: what is wrong, why it costs, where it is, and the
// fix — planned in the simulator or shown as the SQL behind the number.
import { Scroll, Text, View } from "nsh";
import { t } from "nsh/i18n";
import { bytes, count, share } from "../format";
import { plural, tk } from "../i18n";
import * as I from "../icons";
import { choices, dataset, openEvidence, partitionDrag, selectedFinding, setScope, simulateFix, state } from "../store";
import type { Finding } from "../types";
import { Badge, Bar, Btn, Card, DragPill, EmptyState, Icon, PageHeader, SectionTitle, severityText, severityTone, FOCUS_RING } from "../ui";
import { ReclaimBar, SizeHistogram } from "../charts";
import { datasetLine, impact } from "./Overview";
import { ruleTitle } from "../words";

/** Rules a rewrite fixes: these findings offer "Plan a fix". */
export const FIXABLE = new Set(["R1", "R2", "R3", "R4", "R5", "R6", "R7"]);

function ListRow(props: { f: Finding; on: boolean }) {
  const f = () => props.f;
  return (
    <View
      role="button" focusable focusVisibleStyle={FOCUS_RING()}
      testID={`finding-${f().rule}`}
      accessibilityLabel={`${f().rule} ${ruleTitle(f().rule)}`}
      accessibilityState={{ selected: props.on }}
      onPress={() => selectedFinding.set(f().rule)}
      class={`gap-1 rounded-lg px-3 py-2.5 ${props.on ? "bg-accent" : "hover:bg-accent"}`}
    >
      <View class="flex-row items-center gap-2">
        <View class={`size-2 rounded-full ${severityTone[f().severity]}`} />
        <Text class="flex-1 text-[13px] font-medium text-foreground line-clamp-1">{ruleTitle(f().rule)}</Text>
      </View>
      <Text class="pl-4 text-[12px] tabular-nums text-muted-foreground line-clamp-1">{impact(f())}</Text>
    </View>
  );
}

function Detail(props: { f: Finding }) {
  const f = () => props.f;
  const where = () => (dataset()?.hotspots ?? []).filter((h) => h.rules.includes(f().rule)).slice(0, 8);
  return (
    <Scroll class="flex-1">
      <View testID="finding-detail" class="gap-5 px-6 py-5">
        <View class="gap-2">
          <View class="flex-row items-center gap-2">
            <Badge label={t(`severity.${f().severity}` as "severity.low")} tone={severityText[f().severity]} />
            <Badge label={f().rule} mono />
          </View>
          <Text testID="finding-title" class="text-[18px] font-semibold text-foreground">{ruleTitle(f().rule)}</Text>
          <Text class="text-[13px] leading-5 text-foreground">{tk(`why.${f().rule}`)}</Text>
        </View>

        <View class="gap-2">
          <SectionTitle title={t("fd.impact")} />
          <View class="flex-row flex-wrap gap-x-8 gap-y-2">
            <View class="gap-0.5">
              <Text class="text-[12px] text-muted-foreground">{t("fd.affected")}</Text>
              <Text testID="finding-affected" class="text-[16px] font-semibold tabular-nums text-foreground">{`${bytes(f().affected_bytes)} · ${share(f().ratio)}`}</Text>
              <Text class="text-[12px] text-muted-foreground">{t("fd.ofBase", { base: bytes(f().base_bytes) })}</Text>
            </View>
            <If when={f().file_count > 0}>
              <View class="gap-0.5">
                <Text class="text-[12px] text-muted-foreground">{t("fd.files")}</Text>
                <Text class="text-[16px] font-semibold tabular-nums text-foreground">{count(f().file_count)}</Text>
              </View>
            </If>
            <If when={f().reclaimable_bytes}>
              <View class="gap-0.5">
                <Text class="text-[12px] text-muted-foreground">{t("fd.reclaim")}</Text>
                <Text class="text-[16px] font-semibold tabular-nums text-good">{bytes(f().reclaimable_bytes)}</Text>
              </View>
            </If>
          </View>
          <View class="w-[360px]"><Bar value={Number(f().ratio)} tone={severityTone[f().severity]} height={5} /></View>
        </View>

        <If when={f().rule === "R4" && (dataset()?.file_sizes ?? []).length > 1}>
          <View testID="file-sizes" class="gap-2">
            <SectionTitle title={t("ov.sizesTitle")} hint={t("ov.sizesHint")} />
            <SizeHistogram buckets={dataset()?.file_sizes ?? []} targetMb={state().plan.target_file_mb} />
          </View>
        </If>
        <If when={["R7", "R8", "R9"].includes(f().rule) && (dataset()?.reclaimable.total_bytes ?? 0) > 0}>
          <View testID="reclaim" class="gap-2">
            <SectionTitle title={t("ov.reclaimable")} hint={t("ov.reclaimableHint")} />
            <ReclaimBar r={dataset()!.reclaimable} />
          </View>
        </If>

        <If when={(f().columns ?? []).length > 0 || where().length > 0}>
          <View class="gap-2">
            <SectionTitle title={t("fd.where")} />
            <If when={(f().columns ?? []).length > 0}>
              <View testID={`finding-columns-${f().rule}`} class="flex-row flex-wrap gap-1.5">
                <Each of={(f().columns ?? []).slice(0, 12)}>{(c) => <Badge label={c()} mono tone="text-foreground" />}</Each>
                <If when={(f().columns ?? []).length > 12}>
                  <Text class="text-[12px] text-muted-foreground">{t("fd.more", { n: (f().columns ?? []).length - 12 })}</Text>
                </If>
              </View>
            </If>
            <If when={where().length > 0}>
              <View class="gap-0.5">
                <Text class="text-[12px] text-muted-foreground">{t("fd.partitions")}</Text>
                <Each of={where()}>
                  {(h) => (
                    <View role="button" focusable focusVisibleStyle={FOCUS_RING()} testID={`finding-partition-${h().label}`} accessibilityLabel={t("mx.scopeTo", { partition: h().label })} onPress={() => setScope({ kind: "partition", value: h().partition })} dragValue={partitionDrag(h().partition, h().label)} dragPreview={<DragPill label={h().label} />} class="h-7 w-full max-w-[420px] flex-row items-center gap-2 rounded-md px-2 hover:bg-accent">
                      <Icon icon={I.ListFilter} size={13} class="text-muted-foreground" />
                      <Text class="flex-1 font-mono text-[12px] text-foreground line-clamp-1">{h().label}</Text>
                      <Text class="text-[12px] tabular-nums text-muted-foreground">{`${plural("ov.files", h().files)} · ${bytes(h().bytes)}`}</Text>
                    </View>
                  )}
                </Each>
              </View>
            </If>
          </View>
        </If>

        <View class="gap-2">
          <SectionTitle title={t("fd.fix")} />
          <Text class="text-[13px] leading-5 text-foreground">{tk(`fix.${f().rule}`)}</Text>
          <View class="flex-row flex-wrap gap-2 pt-1">
            <If when={FIXABLE.has(f().rule)}>
              <Btn label={t("fd.plan")} icon={I.Wrench} variant="primary" testID={`sim-finding-${f().rule}`} onPress={() => simulateFix(f())} />
            </If>
            <Btn label={t("fd.evidence")} icon={I.SquareTerminal} testID={`evidence-${f().rule}`} onPress={() => openEvidence(f().evidence_sql_id)} />
            <If when={(choices()?.dirty?.bytes ?? 0) > 0 && state().scope.kind !== "dirty"}>
              <Btn label={t("fd.scopeDirty")} icon={I.ListFilter} variant="ghost" testID={`scope-finding-${f().rule}`} onPress={() => setScope({ kind: "dirty" })} />
            </If>
          </View>
        </View>
      </View>
    </Scroll>
  );
}

export function Findings() {
  const list = () => dataset()?.findings ?? [];
  const current = () => list().find((f) => f.rule === selectedFinding()) ?? list()[0] ?? null;
  return (
    <View testID="page-findings" class="flex-1">
      <PageHeader title={t("nav.findings")} subtitle={datasetLine()} />
      <If when={list().length > 0} else={dataset()?.unscored === "unread" ? <EmptyState icon={I.CircleHelp} title={t("ov.notAssessed")} hint={t("ov.notAssessedHint")} testID="not-assessed" /> : <EmptyState icon={I.CircleCheck} title={t("ov.noFindings")} hint={t("ov.noFindingsHint")} testID="no-findings" />}>
        <View class="flex-1 flex-row border-t border-border">
          <Scroll class="w-[320px] border-r border-border">
            <View class="gap-0.5 p-2">
              <Each of={list()}>{(f) => <ListRow f={f()} on={current()?.rule === f().rule} />}</Each>
            </View>
          </Scroll>
          <If when={current()}>{(f) => <Detail f={f()} />}</If>
        </View>
      </If>
    </View>
  );
}

export { Card };
