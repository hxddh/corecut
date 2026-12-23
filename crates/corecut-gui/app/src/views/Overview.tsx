// The summary, in the order of the work: the queries, what each reads for
// nothing, the first thing to fix, and the table's few facts.
import { computed, Scroll, Text, View } from "nsh";
import { t } from "nsh/i18n";
import { bytes, count, pct, share } from "../format";
import { plural } from "../i18n";
import * as I from "../icons";
import { contextMenu, copyText, dataset, effectOf, hasQueries, isLance, openFinding, recommended, show, simulateFix, state, useRecommended } from "../store";
import type { Finding, PlanEffect } from "../types";
import { Btn, Card, EmptyState, Icon, PageHeader, severityText, severityTone, tip, FOCUS_RING, TYPE } from "../ui";
import { sentence, warningText, warningTitle, ruleTitle } from "../words";
import { scopeTitle } from "./ScopeMenu";
import { exportReport } from "../report";
import { paybackText, paysNever, QueryBox, WastedReads } from "./Queries";
import { FIXABLE } from "./Findings";
import { planSummary } from "./Simulator";

/** What a finding costs, in one line: the bytes it touches and the files. */
export function impact(f: Finding): string {
  const base = t("ov.impact", { affected: bytes(f.affected_bytes), pct: share(f.ratio) });
  return f.file_count ? `${base} · ${plural("ov.files", f.file_count)}` : base;
}

/** Whether to offer a rewrite for `f` here: one can fix it, a query says
 *  what it is for, and no better plan is on offer. */
function canPlan(f: Finding): boolean {
  return FIXABLE.has(f.rule) && hasQueries() && !recommended()?.plan;
}

/** The subtitle of a page: the dataset's format and the scope in view. */
export function datasetLine(): string {
  const s = state();
  const o = s.dataset;
  if (!o) return "";
  const sum = s.scope_summary;
  const scope = s.scope.kind === "all" ? "" : ` · ${t("ov.inScope", { scope: scopeTitle(s.scope), share: share(sum?.share ?? null) })}`;
  return `${o.dataset.format} · ${plural("ov.files", sum?.files ?? o.totals.active_data_files)} · ${bytes(sum?.bytes ?? o.totals.active_data_bytes)}${scope}`;
}

function FindingRow(props: { f: Finding }) {
  // Read where it is used: the row stays when another finding becomes first.
  const f = () => props.f;
  return (
    <View
      role="button" focusable focusVisibleStyle={FOCUS_RING()}
      testID={`finding-${f().rule}`}
      accessibilityLabel={`${f().rule} ${ruleTitle(f().rule)}`}
      onPress={() => openFinding(f().rule)}
      onContextMenu={() =>
        contextMenu([
          { label: t("ctx.openFinding"), onSelect: () => openFinding(f().rule) },
          ...(canPlan(f()) ? [{ label: t("ctx.planFix"), onSelect: () => simulateFix(f()) }] : []),
          { label: t("ctx.copyName"), onSelect: () => void copyText(`${f().rule} ${ruleTitle(f().rule)}`) },
        ])
      }
      class="flex-row items-center gap-3 rounded-lg px-2 py-2 hover:bg-accent"
    >
      <View class={`size-2 rounded-full ${severityTone[f().severity]}`} />
      <View class="flex-1 gap-0.5">
        <Text class="text-[13px] font-medium text-foreground line-clamp-1">{ruleTitle(f().rule)}</Text>
        <Text class="text-[12px] tabular-nums text-muted-foreground line-clamp-1">{impact(f())}</Text>
      </View>
      <If when={canPlan(f())}>
        <Btn label={t("fd.plan")} size="sm" testID={`plan-${f().rule}`} onPress={() => simulateFix(f())} />
      </If>
      <Text class={`text-[11px] font-medium ${severityText[f().severity]}`}>{t(`severity.${f().severity}` as "severity.low")}</Text>
      <Icon icon={I.ChevronRight} size={14} class="text-muted-foreground" />
    </View>
  );
}

/** The best plan for the queries, a press from the Fix Plan page; or why
 *  there is none. */
function Recommended() {
  const a = () => recommended();
  const plan = () => a()?.plan ?? null;
  const effect = computed(async () => (plan() ? effectOf(plan()) : null), { initialValue: null as PlanEffect | null });
  // A plan that gains these queries nothing is not recommended to them.
  const worth = () => (paysNever(effect()) ? null : plan());
  const none = () => (plan() ? t("ov.recommendedNever") : t("ov.recommendedNone", { reason: sentence(a()!.reason, a()!.reason_code) }));
  return (
    <If when={a() && (plan() ? effect() : a()!.reason)}>
      <View testID="recommended" class="flex-row items-center gap-3 border-t border-border pt-3">
        <Icon icon={I.Wrench} size={14} class="text-muted-foreground" />
        <If when={worth()} else={<Text testID="recommended-none" class={`flex-1 ${TYPE.caption} text-muted-foreground`}>{none()}</Text>}>
          {(p) => (
            <View class="flex-1 flex-row items-center gap-3">
              <View class="flex-1 gap-0.5">
                <Text testID="recommended-plan" class="text-[13px] font-medium text-foreground line-clamp-1">{t("ov.recommended", { plan: planSummary(a()!.top[0]?.plan ?? p()) })}</Text>
                <Text testID="recommended-gain" class={`${TYPE.caption} tabular-nums text-muted-foreground`}>{paybackText(effect())}</Text>
              </View>
              <Btn label={t("ov.recommendedOpen")} size="sm" variant="primary" testID="recommended-open" onPress={() => useRecommended(p())} />
            </View>
          )}
        </If>
      </View>
    </If>
  );
}

/** One fact of the table: small, on one line with the others. */
function Fact(props: { label: string; value: string; testID?: string; hint?: string }) {
  return (
    <View class="flex-row items-center gap-1.5" tooltip={props.hint ? tip(props.hint) : undefined}>
      <Text class={`${TYPE.caption} text-muted-foreground`}>{props.label}</Text>
      <Text testID={props.testID} class={`${TYPE.caption} font-medium tabular-nums text-foreground`}>{props.value}</Text>
    </View>
  );
}

/** A health score in words: the number, or that there is none. */
export const healthText = (h: { health_score: number; assessed: boolean }) => (h.assessed ? String(h.health_score) : t("ov.notAssessed"));

/** Why there is no score. */
export const unscoredHint = (o: { unscored?: string }) => t(o.unscored === "partial" ? "ov.unscoredPartial" : o.unscored === "no_queries" ? "ov.unscoredQueries" : "ov.notAssessedHint");

export function Overview() {
  const o = () => dataset()!;
  const totals = () => o().totals;
  const top = () => o().findings[0] ?? null;
  return (
    <View testID="page-overview" class="flex-1">
      <PageHeader
        title={t("nav.overview")}
        subtitle={datasetLine()}
        actions={<Btn label={t("ov.exportReport")} icon={I.Download} size="sm" testID="export-report" tooltip={t("ov.exportReportHint")} onPress={() => void exportReport("html", state().scope.kind === "all" ? "" : scopeTitle(state().scope))} />}
      />
      <Scroll class="flex-1">
        <View class="gap-4 px-6 pb-6">
          <QueryBox />
          <WastedReads />
          <Card
            title={t("ov.attention")}
            testID="attention"
            action={o().findings.length > 1 ? <Btn label={t("ov.allFindings", { n: o().findings.length })} variant="ghost" size="sm" testID="all-findings" onPress={() => show("findings")} /> : undefined}
          >
            <If
              when={top()}
              else={
                o().unscored !== "unread" ? (
                  <EmptyState compact icon={I.CircleCheck} title={t("ov.noFindings")} hint={t("ov.noFindingsHint")} testID="no-findings" />
                ) : (
                  <EmptyState compact icon={I.CircleHelp} title={t("ov.notAssessed")} hint={t("ov.notAssessedHint")} testID="not-assessed" />
                )
              }
            >
              {(f) => <FindingRow f={f()} />}
            </If>
            <Recommended />
          </Card>

          <View testID="telemetry" class="flex-row flex-wrap items-center gap-x-6 gap-y-1.5 px-1">
            <Fact label={t("ov.health")} testID="health" value={healthText(o())} hint={o().assessed ? t("ov.healthHint") : unscoredHint(o())} />
            <Fact label={t("ov.size")} value={bytes(totals().active_data_bytes)} hint={t("ov.sizeHint")} />
            <Fact label={t("ov.rows")} value={count(totals().rows)} />
            <Fact label={t("ov.files")} value={count(totals().active_data_files)} />
            <If when={totals().units > 0 && !isLance()}>
              <Fact label={t("ov.rowGroups")} value={count(totals().units)} />
            </If>
            <If when={o().reclaimable.total_bytes > 0}>
              <Fact label={t("ov.reclaimable")} testID="reclaimable" value={bytes(o().reclaimable.total_bytes)} hint={t("ov.reclaimableHint")} />
            </If>
            <If when={o().dataset.partial}>
              <View testID="ov-partial" class="flex-row items-center gap-1.5" tooltip={tip(t("banner.partial"))}>
                <Icon icon={I.CircleAlert} size={12} class="text-medium" />
                <Text class={`${TYPE.caption} text-foreground`}>{t("ov.partial")}</Text>
              </View>
            </If>
          </View>

          <If when={o().warnings.length > 0}>
            <Card title={t("ov.notes", { n: o().warnings.length })} testID="warnings">
              <Each of={o().warnings}>
                {(w, i) => (
                  <View class="flex-row items-start gap-2">
                    <Icon icon={I.Info} size={14} class="mt-0.5 text-muted-foreground" />
                    <View class="flex-1 gap-0.5">
                      <Text class="text-[12px] font-medium text-foreground">{warningTitle(w().code)}</Text>
                      <If when={warningText(w().message, o().warning_codes?.[i()])}>{(text) => <Text class="text-[12px] text-muted-foreground select-text">{text()}</Text>}</If>
                    </View>
                  </View>
                )}
              </Each>
            </Card>
          </If>

          <Text testID="probe" class="text-[12px] text-muted-foreground">{t("ov.probeNote", { pct: pct(totals().probe_ratio, 1), bytes: bytes(totals().probe_wire_bytes) })}</Text>
        </View>
      </Scroll>
    </View>
  );
}
