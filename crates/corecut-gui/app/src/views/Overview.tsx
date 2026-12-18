// The summary: how healthy the layout is, what needs attention first, where
// it concentrates and what takes the space.
import { Scroll, Text, View } from "nsh";
import { t } from "nsh/i18n";
import { bytes, count, num, pct, share } from "../format";
import { plural } from "../i18n";
import * as I from "../icons";
import { contextMenu, copyText, dataset, openColumn, openFinding, recommended, setKeys, setScope, show, simulateFix, simulateScope, sortable, state, useRecommended } from "../store";
import type { Finding } from "../types";
import { Badge, Btn, Card, EmptyState, Icon, PageHeader, severityText, severityTone, Stat, tip, FOCUS_RING } from "../ui";
import { ColumnTreemap, HealthGauge, ReclaimBar, SizeHistogram } from "../charts";
import { scopeTitle } from "./ScopeMenu";
import { exportReport } from "../report";

export function healthTone(score: number) {
  return score >= 85 ? "text-good" : score >= 60 ? "text-medium" : "text-critical";
}
function verdict(score: number) {
  return score >= 85 ? t("ov.verdict.good") : score >= 60 ? t("ov.verdict.fair") : t("ov.verdict.poor");
}

/** Known warning codes get a translated headline; the detail stays as sent. */
const WARNINGS = new Set(["W_ANONYMOUS_S3", "W_DIFF_FORMAT_CHANGED", "W_DIFF_UNMATCHED_IDENTIFIERS", "W_ENCRYPTED_FILE", "W_EXTERNAL_DATA_LOCATION", "W_FILE_PROBE_FAILED", "W_FOOTER_SAMPLE", "W_FOREIGN_TABLE_FORMAT", "W_LANCE_FEATURE_FUSE", "W_LANCE_UNKNOWN_FEATURE", "W_METADATA_HEURISTIC", "W_MIXED_DELETES", "W_MIXED_FILE_VERSIONS", "W_NEWER_ENCODING", "W_ORPHAN_ANALYSIS_DISABLED", "W_PARTIAL_RESULT", "W_RANGE_IGNORED", "W_UNSUPPORTED_DATA_FILE_FORMAT"]);
export function warningTitle(code: string): string {
  return WARNINGS.has(code) ? t(`warn.${code}` as "warn.W_PARTIAL_RESULT") : code;
}

/** What a finding costs, in one line: the bytes it touches and the files. */
export function impact(f: Finding): string {
  const base = t("ov.impact", { affected: bytes(f.affected_bytes), pct: share(f.ratio) });
  return f.file_count ? `${base} · ${plural("ov.files", f.file_count)}` : base;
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
  const f = props.f;
  return (
    <View
      role="button" focusable focusVisibleStyle={FOCUS_RING()}
      testID={`finding-${f.rule}`}
      accessibilityLabel={`${f.rule} ${t(`rule.${f.rule}` as "rule.R1")}`}
      onPress={() => openFinding(f.rule)}
      onContextMenu={() =>
        contextMenu([
          { label: t("ctx.openFinding"), onSelect: () => openFinding(f.rule) },
          { label: t("ctx.planFix"), onSelect: () => simulateFix(f) },
          { label: t("ctx.copyName"), onSelect: () => void copyText(`${f.rule} ${t(`rule.${f.rule}` as "rule.R1")}`) },
        ])
      }
      class="flex-row items-center gap-3 rounded-lg px-2 py-2 hover:bg-accent"
    >
      <View class={`size-2 rounded-full ${severityTone[f.severity]}`} />
      <View class="flex-1 gap-0.5">
        <Text class="text-[13px] font-medium text-foreground line-clamp-1">{t(`rule.${f.rule}` as "rule.R1")}</Text>
        <Text class="text-[12px] tabular-nums text-muted-foreground line-clamp-1">{impact(f)}</Text>
      </View>
      <Text class={`text-[11px] font-medium ${severityText[f.severity]}`}>{t(`severity.${f.severity}` as "severity.low")}</Text>
      <Icon icon={I.ChevronRight} size={14} class="text-muted-foreground" />
    </View>
  );
}

/** Which columns order is judged on; with none known, a way to say. */
function KeysCard() {
  const k = () => dataset()?.keys ?? { keys: [] };
  const sourceLabel = (src: string) => t(`keys.src.${src}` as "keys.src.declared");
  return (
    <View testID="query-keys" class="flex-row flex-wrap items-center gap-2 rounded-md border border-border px-3 py-2">
      <Icon icon={I.ListFilter} size={14} class="text-muted-foreground" />
      <If
        when={k().keys.length > 0}
        else={
          <View class="flex-1 flex-row flex-wrap items-center gap-2">
            <Text testID="keys-none" class="text-[13px] text-foreground">{t("keys.none")}</Text>
            <Each of={k().candidates ?? []}>
              {(c) => <Btn label={c()} size="sm" testID={`key-candidate-${c()}`} onPress={() => setKeys([c()])} />}
            </Each>
            <Btn label={t("keys.choose")} size="sm" variant="ghost" testID="keys-choose" onPress={() => show("columns")} />
          </View>
        }
      >
        <View class="flex-1 flex-row flex-wrap items-center gap-2">
        <Text class="text-[13px] text-muted-foreground">{t("keys.judgedOn")}</Text>
        <Each of={k().keys}>
          {(q) => (
            <View class="flex-row items-center gap-1" tooltip={tip(sourceLabel(q().source))}>
              <Text testID={`key-${q().path}`} class="text-[13px] font-medium text-foreground">{q().path}</Text>
              <Text class="text-[11px] text-muted-foreground">{sourceLabel(q().source)}</Text>
            </View>
          )}
        </Each>
        <View class="flex-1" />
        <Btn label={t("keys.change")} size="sm" variant="ghost" testID="keys-change" onPress={() => show("columns")} />
        </View>
      </If>
      <If when={(k().unknown ?? []).length > 0}>
        <Text testID="keys-unknown" class="text-[12px] text-high">{t("keys.unknown", { names: (k().unknown ?? []).join(", ") })}</Text>
      </If>
    </View>
  );
}

/** The recommended plan in one line, a press from the Fix Plan page; or
 *  why there is none. */
function RecommendedCard() {
  const a = () => recommended();
  const best = () => a()?.top[0] ?? null;
  return (
    <If when={a() && (a()!.plan || a()!.reason)}>
      <View testID="recommended" class="flex-row flex-wrap items-center gap-2 rounded-md border border-border px-3 py-2">
        <Icon icon={I.Wrench} size={14} class="text-muted-foreground" />
        <If
          when={a()!.plan && best()}
          else={<Text testID="recommended-none" class="flex-1 text-[13px] text-muted-foreground">{t("ov.recommendedNone", { reason: a()!.reason ?? "" })}</Text>}
        >
          {(c) => (
            <View class="flex-1 flex-row flex-wrap items-center gap-x-2 gap-y-0.5">
              <Text testID="recommended-plan" class="text-[13px] font-medium text-foreground">{t("ov.recommended", { plan: c().summary })}</Text>
              <Text testID="recommended-gain" class="text-[12px] tabular-nums text-muted-foreground">
                {t("ov.recommendedGain", { bytes: bytes(c().read_before - c().read_after), n: count(c().payback_queries ?? 0) })}
              </Text>
            </View>
          )}
        </If>
        <If when={a()!.plan}>
          {(p) => <Btn label={t("ov.recommendedOpen")} size="sm" testID="recommended-open" onPress={() => useRecommended(p())} />}
        </If>
      </View>
    </If>
  );
}

export function Overview() {
  const o = () => dataset()!;
  const totals = () => o().totals;
  const bySeverity = () => {
    const out: Record<string, number> = {};
    for (const f of o().findings) out[f.severity] = (out[f.severity] ?? 0) + 1;
    return (["critical", "high", "medium", "low"] as const).filter((s) => out[s]).map((s) => ({ s, n: out[s] }));
  };
  const avgFile = () => (totals().active_data_files ? totals().active_data_bytes / totals().active_data_files : 0);
  return (
    <View testID="page-overview" class="flex-1">
      <PageHeader
        title={t("nav.overview")}
        subtitle={datasetLine()}
        actions={<Btn label={t("ov.exportReport")} icon={I.Download} size="sm" testID="export-report" tooltip={t("ov.exportReportHint")} onPress={() => void exportReport("html", state().scope.kind === "all" ? "" : scopeTitle(state().scope))} />}
      />
      <Scroll class="flex-1">
        <View class="gap-4 px-6 pb-6">
          <View class="flex-row gap-4">
            <Card testID="health-card" class="w-[300px]">
              <View class="flex-row items-center gap-1" tooltip={tip(t("ov.healthHint"))}>
                <Text class="text-[12px] text-muted-foreground">{t("ov.health")}</Text>
                <Icon icon={I.CircleHelp} size={12} class="text-muted-foreground" />
              </View>
              <View class="flex-row items-end gap-3">
                <View class="gap-0.5">
                  <View class="flex-row items-end gap-1.5">
                    <Text testID="health" class={`text-[34px] font-semibold tabular-nums ${healthTone(o().health_score)}`}>{String(o().health_score)}</Text>
                    <Text class="pb-2 text-[13px] text-muted-foreground">/ 100</Text>
                  </View>
                  <Text testID="verdict" class={`text-[13px] font-medium ${healthTone(o().health_score)}`}>{verdict(o().health_score)}</Text>
                </View>
                <View class="flex-1" />
                <HealthGauge score={o().health_score} tone={healthTone(o().health_score)} />
              </View>
              <View class="flex-row flex-wrap gap-x-3 gap-y-1">
                <If when={o().findings.length > 0} else={<Text class="text-[12px] text-muted-foreground">{t("ov.noProblems")}</Text>}>
                  <Each of={bySeverity()}>
                    {(x) => (
                      <View class="flex-row items-center gap-1.5">
                        <View class={`size-1.5 rounded-full ${severityTone[x().s]}`} />
                        <Text class="text-[12px] text-muted-foreground">{t("ov.sevCount", { n: x().n, sev: t(`severity.${x().s}` as "severity.low") })}</Text>
                      </View>
                    )}
                  </Each>
                </If>
              </View>
            </Card>
            <Card testID="telemetry" class="flex-1">
              <View class="flex-row flex-wrap gap-x-8 gap-y-4">
                <Stat label={t("ov.size")} value={bytes(totals().active_data_bytes)} hint={t("ov.sizeHint")} />
                <Stat label={t("ov.rows")} value={count(totals().rows)} />
                <Stat label={t("ov.files")} value={count(totals().active_data_files)} sub={t("ov.avgFile", { bytes: bytes(avgFile()) })} />
                <Stat label={t("ov.rowGroups")} value={count(totals().units)} sub={totals().units ? t("ov.avgGroup", { bytes: bytes(totals().active_data_bytes / totals().units) }) : undefined} />
                <Stat testID="reclaimable" label={t("ov.reclaimable")} value={bytes(o().reclaimable.total_bytes)} tone={o().reclaimable.total_bytes > 0 ? "text-good" : "text-foreground"} hint={t("ov.reclaimableHint")} sub={o().reclaimable.total_bytes > 0 ? undefined : t("ov.nothingToReclaim")} />
              </View>
              <If when={o().reclaimable.total_bytes > 0}>
                <ReclaimBar r={o().reclaimable} />
              </If>
            </Card>
          </View>

          <KeysCard />
          <RecommendedCard />

          <Card
            title={t("ov.attention")}
            testID="attention"
            action={o().findings.length > 3 ? <Btn label={t("ov.allFindings", { n: o().findings.length })} variant="ghost" size="sm" testID="all-findings" onPress={() => show("findings")} /> : undefined}
          >
            <If when={o().findings.length > 0} else={<EmptyState compact icon={I.CircleCheck} title={t("ov.noFindings")} hint={t("ov.noFindingsHint")} testID="no-findings" />}>
              <View class="gap-0.5">
                <Each of={o().findings.slice(0, 5)}>{(f) => <FindingRow f={f()} />}</Each>
              </View>
            </If>
          </Card>

          <View class="flex-row gap-4">
            <If when={o().hotspots && o().hotspots!.length > 0}>
              <Card title={t("ov.hotspots")} testID="hotspots" class="flex-1">
                <Text class="text-[12px] text-muted-foreground">{t("ov.hotspotsHint")}</Text>
                <View class="gap-0.5">
                  <Each of={o().hotspots!.slice(0, 6)}>
                    {(h) => (
                      <View
                        role="button" focusable focusVisibleStyle={FOCUS_RING()}
                        testID={`hotspot-${h().label}`}
                        accessibilityLabel={t("mx.scopeTo", { partition: h().label })}
                        tooltip={tip(t("mx.scopeTo", { partition: h().label }))}
                        onPress={() => setScope({ kind: "partition", value: h().partition })}
                        onContextMenu={() =>
                          contextMenu([
                            { label: t("ctx.scopeTo"), onSelect: () => setScope({ kind: "partition", value: h().partition }) },
                            { label: t("ctx.simulateDirty"), onSelect: () => simulateScope({ kind: "partition", value: h().partition }) },
                            { label: t("ctx.copyName"), onSelect: () => void copyText(h().label) },
                          ])
                        }
                        class="h-8 flex-row items-center gap-2 rounded-md px-2 hover:bg-accent"
                      >
                        <Text class="flex-1 font-mono text-[12px] text-foreground line-clamp-1">{h().label}</Text>
                        <Each of={h().rules}>{(r) => <Badge label={t(`ruleShort.${r()}` as "ruleShort.R1")} tone="text-high" />}</Each>
                        <Text class="w-[72px] text-right text-[12px] tabular-nums text-muted-foreground">{bytes(h().bytes)}</Text>
                      </View>
                    )}
                  </Each>
                </View>
              </Card>
            </If>
            <Card
              title={t("ov.columnsTitle")}
              testID="largest"
              class="flex-1"
              action={<Btn label={t("ov.allColumns", { n: count(o().columns.length) })} variant="ghost" size="sm" testID="all-columns" onPress={() => show("columns")} />}
            >
              <Text class="text-[12px] text-muted-foreground">{t("ov.columnsHint")}</Text>
              <ColumnTreemap columns={o().columns} onPick={(c) => (sortable().includes(c.path) ? openColumn(c.path) : show("columns"))} />
            </Card>
          </View>

          <If when={(o().file_sizes ?? []).length > 1}>
            <Card title={t("ov.sizesTitle")} testID="file-sizes">
              <Text class="text-[12px] text-muted-foreground">{t("ov.sizesHint")}</Text>
              <SizeHistogram buckets={o().file_sizes ?? []} targetMb={state().plan.target_file_mb} />
            </Card>
          </If>

          <If when={o().warnings.length > 0}>
            <Card title={t("ov.notes", { n: o().warnings.length })} testID="warnings">
              <Each of={o().warnings}>
                {(w) => (
                  <View class="flex-row items-start gap-2">
                    <Icon icon={I.Info} size={14} class="mt-0.5 text-muted-foreground" />
                    <View class="flex-1 gap-0.5">
                      <Text class="text-[12px] font-medium text-foreground">{warningTitle(w().code)}</Text>
                      <Text class="text-[12px] text-muted-foreground select-text">{w().message}</Text>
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
