// View 1 · X-Ray overview: telemetry strip, column bytes and degradation, findings.
import { List, Scroll, Text, View } from "nsh";
import { t } from "nsh/i18n";
import { bytes, count, fixed, num, pct } from "../format";
import { contextMenu, copyText, inspectChunks, openColumn, openEvidence, setScope, simulateFix, sortBy, state } from "../store";
import type { ColumnStats, Finding } from "../types";
import { Badge, Bar, Card, Stat, severityTone } from "../ui";

function healthTone(score: number) {
  return score >= 85 ? "text-good" : score >= 60 ? "text-medium" : "text-critical";
}

/** Rules a rewrite fixes: these findings offer "Simulate fix". */
const FIXABLE = new Set(["R1", "R2", "R3", "R4", "R5", "R6", "R7"]);

/** Up to three column names, then how many more. */
function columnList(cols: string[]): string {
  return cols.length > 3 ? `${cols.slice(0, 3).join(", ")} +${cols.length - 3}` : cols.join(", ");
}

/** Known warning codes get a translated headline; the detail stays as sent. */
const WARNINGS = new Set(["W_DIFF_FORMAT_CHANGED", "W_DIFF_UNMATCHED_IDENTIFIERS", "W_ENCRYPTED_FILE", "W_EXTERNAL_DATA_LOCATION", "W_FILE_PROBE_FAILED", "W_FOREIGN_TABLE_FORMAT", "W_LANCE_FEATURE_FUSE", "W_LANCE_UNKNOWN_FEATURE", "W_METADATA_HEURISTIC", "W_ORPHAN_ANALYSIS_DISABLED", "W_PARTIAL_RESULT", "W_RANGE_IGNORED", "W_UNSUPPORTED_DATA_FILE_FORMAT"]);
export function warningTitle(code: string): string {
  return WARNINGS.has(code) ? t(`warn.${code}`) : code;
}

function ColumnRow(props: { c: ColumnStats; max: number; partitioned: boolean }) {
  const c = props.c;
  const share = (num(c.share) ?? 0) / (props.max || 1);
  const plain = num(c.plain_ratio);
  const sortable = state().sortable_columns.includes(c.path);
  const tags = [
    c.is_dead ? t("ov.tag.dead") : null,
    plain !== null && plain >= 0.5 && c.dict_present ? t("ov.tag.plain") : null,
    c.codecs.includes("UNCOMPRESSED") ? t("ov.tag.uncompressed") : null,
    c.is_system_lineage ? t("ov.tag.lineage") : null,
  ].filter((x): x is string => x !== null);
  // Sortable columns open in the skyline; the others show their chunks.
  const menu = () =>
    contextMenu([
      ...(sortable
        ? [
            { label: t("ctx.openZones"), onSelect: () => openColumn(c.path) },
            { label: t("ctx.sortBy"), onSelect: () => sortBy(c.path) },
          ]
        : []),
      { label: t("ctx.chunks"), onSelect: () => inspectChunks(c) },
      { label: t("ctx.copyName"), onSelect: () => void copyText(c.path) },
    ]);
  return (
    <View
      testID={`column-${c.path}`}
      role="button"
      accessibilityLabel={sortable ? t("ov.col.open", { column: c.path }) : t("ov.col.chunks", { column: c.path })}
      onPress={() => (sortable ? openColumn(c.path) : inspectChunks(c))}
      onContextMenu={menu}
      class="gap-1 border-b border-border px-1.5 py-1.5 hover:bg-accent"
    >
      <View class="flex-row items-center gap-2">
        <Text class={`flex-1 text-[13px] ${c.is_dead ? "text-dead" : "text-foreground"}`} numberOfLines={1}>{c.path}</Text>
        <Each of={tags}>{(x) => <Badge label={x()} />}</Each>
        <Text class="w-[72px] text-right text-[12px] tabular-nums text-muted-foreground">{bytes(c.compressed_bytes)}</Text>
        <Text class="w-[52px] text-right text-[12px] tabular-nums text-muted-foreground">{pct(c.share)}</Text>
        <Text class="w-[52px] text-right text-[12px] tabular-nums text-muted-foreground">{`${fixed(c.compression_ratio, 2)}×`}</Text>
        <Text testID={`ebsf-${c.path}`} class={`w-[56px] text-right text-[12px] tabular-nums ${!props.partitioned && (num(c.overlap.ebsf) ?? 0) > 0.5 ? "text-high" : "text-muted-foreground"}`}>{fixed(c.overlap.ebsf)}</Text>
        <If when={props.partitioned}>
          <Text testID={`intra-${c.path}`} class={`w-[64px] text-right text-[12px] tabular-nums ${(num(c.intra?.ebsf) ?? 0) > 0.5 ? "text-high" : "text-muted-foreground"}`}>{fixed(c.intra?.ebsf ?? null)}</Text>
        </If>
      </View>
      <Bar value={share} tone={c.is_dead ? "bg-dead" : plain !== null && plain >= 0.5 ? "bg-high" : "bg-chart-1"} height={2} />
    </View>
  );
}

function FindingCard(props: { f: Finding }) {
  const f = props.f;
  return (
    <View
      role="button"
      testID={`finding-${f.rule}`}
      accessibilityLabel={`${f.rule} ${t(`rule.${f.rule}`)}`}
      onPress={() => openEvidence(f.evidence_sql_id)}
      class="gap-1.5 rounded-lg border border-border bg-card p-3 hover:bg-accent"
    >
      <View class="flex-row items-center gap-2">
        <View class={`size-2 rounded-full ${severityTone[f.severity]}`} />
        <Text class="text-[11px] font-semibold text-muted-foreground">{`${f.rule} · ${t(`severity.${f.severity}`)}`}</Text>
        <View class="flex-1" />
        <Text class="text-[11px] text-muted-foreground">{t("ov.sql")}</Text>
      </View>
      <Text class="text-[14px] font-medium text-foreground">{t(`rule.${f.rule}`)}</Text>
      {f.columns?.length ? <Text testID={`finding-columns-${f.rule}`} class="font-mono text-[12px] text-foreground" numberOfLines={1}>{columnList(f.columns)}</Text> : null}
      <Text class="text-[12px] tabular-nums text-muted-foreground">
        {f.file_count
          ? t("ov.affectedFiles", { affected: bytes(f.affected_bytes), base: bytes(f.base_bytes), pct: pct(f.ratio), n: count(f.file_count) })
          : t("ov.affected", { affected: bytes(f.affected_bytes), base: bytes(f.base_bytes), pct: pct(f.ratio) })}
      </Text>
      {f.reclaimable_bytes ? <Text class="text-[12px] font-medium text-good">{t("ov.reclaim1", { bytes: bytes(f.reclaimable_bytes) })}</Text> : null}
      <Bar value={num(f.ratio) ?? 0} tone={severityTone[f.severity]} height={4} />
      <If when={FIXABLE.has(f.rule)}>
        <View
          role="button"
          testID={`sim-finding-${f.rule}`}
          accessibilityLabel={t("ov.simulateFix")}
          onPress={() => simulateFix(f)}
          class="h-7 flex-row items-center self-start rounded-md border border-border bg-background px-2.5 hover:bg-accent"
        >
          <Text class="text-[12px] font-medium text-foreground">{t("ov.simulateFix")}</Text>
        </View>
      </If>
    </View>
  );
}

export function Overview() {
  const o = () => state().dataset!;
  const totals = () => o().totals;
  const maxShare = () => Math.max(0.0001, ...o().columns.map((c) => num(c.share) ?? 0));
  const partitioned = () => o().columns.some((c) => c.intra);
  return (
    <View class="flex-1 gap-3 p-4">
      <View testID="telemetry" class="flex-row flex-wrap items-end gap-8 rounded-lg border border-border bg-card px-4 py-3">
        <Stat label={t("ov.health")} value={`${o().health_score}/100`} tone={healthTone(o().health_score)} testID="health" />
        <Stat label={t("ov.size")} value={bytes(totals().active_data_bytes)} />
        <Stat label={t("ov.rows")} value={count(totals().rows)} />
        <Stat label={t("ov.files")} value={count(totals().active_data_files)} />
        <Stat label={t("ov.probe")} value={pct(totals().probe_ratio, 3)} />
        <Stat label={t("ov.reclaimable")} value={bytes(o().reclaimable.total_bytes)} tone="text-good" />
        <View class="flex-1" />
        <View class="items-end gap-1">
          <Text class="text-[12px] text-muted-foreground">{`${o().dataset.format} ${o().dataset.format_version}${o().dataset.partial ? ` · ${t("ov.partial")}` : ""}`}</Text>
          <Text testID="reclaim" class="text-[12px] tabular-nums text-muted-foreground">
            {t("ov.reclaim", { orphans: bytes(o().reclaimable.orphan_bytes), historical: bytes(o().reclaimable.historical_bytes), dead: bytes(o().reclaimable.dead_column_bytes) })}
          </Text>
        </View>
      </View>
      <View class="flex-1 flex-row gap-3">
        <Card title={t("ov.columns")} class="flex-[3]">
          <View class="flex-row gap-2 px-1.5">
            <Text class="flex-1 text-[11px] text-muted-foreground">{t("ov.col.column")}</Text>
            <Text class="w-[72px] text-right text-[11px] text-muted-foreground">{t("ov.col.bytes")}</Text>
            <Text class="w-[52px] text-right text-[11px] text-muted-foreground">{t("ov.col.share")}</Text>
            <Text class="w-[52px] text-right text-[11px] text-muted-foreground">{t("ov.col.ratio")}</Text>
            <Text class="w-[56px] text-right text-[11px] text-muted-foreground">{partitioned() ? t("ov.col.globalEbsf") : t("ov.col.ebsf")}</Text>
            <If when={partitioned()}>
              <Text class="w-[64px] text-right text-[11px] text-muted-foreground">{t("ov.col.intraEbsf")}</Text>
            </If>
          </View>
          <List each={o().columns} estimatedItemSize={34} class="flex-1">
            {(c) => <ColumnRow c={c()} max={maxShare()} partitioned={partitioned()} />}
          </List>
        </Card>
        <View class="flex-[2] gap-3">
          <If when={o().hotspots && o().hotspots!.length > 0}>
            <Card title={t("ov.hotspots")} testID="hotspots">
              <Text class="text-[11px] text-muted-foreground">{t("ov.hotspotsHint")}</Text>
              <Each of={o().hotspots!.slice(0, 5)}>
                {(h) => (
                  <View
                    role="button"
                    testID={`hotspot-${h().label}`}
                    accessibilityLabel={t("mx.scopeTo", { partition: h().label })}
                    onPress={() => setScope({ kind: "partition", value: h().partition })}
                    class="flex-row items-center gap-2 rounded-md px-1.5 py-1 hover:bg-accent"
                  >
                    <Text class="flex-1 font-mono text-[12px] text-foreground" numberOfLines={1}>{h().label}</Text>
                    <Each of={h().rules}>{(r) => <Badge label={r()} tone="text-high" />}</Each>
                    <Text class="w-[72px] text-right text-[12px] tabular-nums text-muted-foreground">{bytes(h().bytes)}</Text>
                  </View>
                )}
              </Each>
            </Card>
          </If>
          <Text class="text-[12px] font-semibold text-muted-foreground">{t("ov.findings")}</Text>
          <Scroll class="flex-1">
            <View class="gap-2">
              <If when={o().findings.length > 0} else={<Text class="text-[13px] text-muted-foreground">{t("ov.noFindings")}</Text>}>
                <Each of={o().findings}>{(f) => <FindingCard f={f()} />}</Each>
              </If>
              <Each of={o().warnings}>{(w) => <Text class="text-[11px] text-muted-foreground" selectable>{`${warningTitle(w().code)} · ${w().message}`}</Text>}</Each>
            </View>
          </Scroll>
        </View>
      </View>
    </View>
  );
}
