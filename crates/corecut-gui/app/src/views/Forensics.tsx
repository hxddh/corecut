// View 3 · Forensics: who wrote the data (writer cohorts) and how the table
// evolved (commit timeline, refs pinning old snapshots).
import { keymap, List, Scroll, Text, View } from "nsh";
import { t } from "nsh/i18n";
import { bytes, count, fixed, num, pct } from "../format";
import { contextMenu, copyText, forensics, setScope, simulateScope, state } from "../store";
import type { WriterCohort } from "../types";
import { Bar, Card, Stat } from "../ui";

const TIMELINE = 96;

function when(ms: number | null): string {
  if (ms === null) return "–";
  const d = new Date(ms);
  return `${d.getUTCFullYear()}-${String(d.getUTCMonth() + 1).padStart(2, "0")}-${String(d.getUTCDate()).padStart(2, "0")} ${String(d.getUTCHours()).padStart(2, "0")}:${String(d.getUTCMinutes()).padStart(2, "0")}`;
}

function span(ms: number | null): string {
  if (ms === null) return "–";
  const h = ms / 3_600_000;
  return h >= 48 ? t("time.days", { n: Math.round(h / 24) }) : h >= 1 ? t("time.hours", { n: Math.round(h) }) : t("time.minutes", { n: Math.max(0, Math.round(ms / 60_000)) });
}

function CohortRow(props: { c: WriterCohort }) {
  const c = props.c;
  const ebsf = num(c.ebsf);
  // Every writer stays listed; the one in scope is marked, and pressing it
  // again returns to the whole dataset.
  const active = () => {
    const sc = state().scope;
    return sc.kind === "writer" && sc.value === c.writer;
  };
  return (
    <View
      role="button"
      testID={`cohort-${c.writer}`}
      accessibilityLabel={t("fx.scopeTo", { writer: c.writer })}
      aria-selected={active()}
      onPress={() => setScope(active() ? { kind: "all" } : { kind: "writer", value: c.writer })}
      onContextMenu={() =>
        contextMenu([
          { label: t("ctx.scopeTo"), onSelect: () => setScope({ kind: "writer", value: c.writer }) },
          { label: t("ctx.simulateDirty"), onSelect: () => simulateScope({ kind: "writer", value: c.writer }) },
          { label: t("ctx.copyName"), onSelect: () => void copyText(c.writer) },
        ])
      }
      class={`gap-1 rounded-md px-1.5 py-1.5 ${active() ? "bg-accent" : "hover:bg-accent"}`}
    >
      <View class="flex-row items-center gap-2">
        <Text class="flex-1 font-mono text-[12px] text-foreground" numberOfLines={1}>{c.writer}</Text>
        <Text class="w-[52px] text-right text-[12px] tabular-nums text-muted-foreground">{count(c.files)}</Text>
        <Text class="w-[72px] text-right text-[12px] tabular-nums text-muted-foreground">{bytes(c.bytes)}</Text>
        <Text class="w-[72px] text-right text-[12px] tabular-nums text-muted-foreground">{bytes(c.median_unit_bytes)}</Text>
        <Text class={`w-[52px] text-right text-[12px] tabular-nums ${(num(c.plain_ratio) ?? 0) >= 0.5 ? "text-high" : "text-muted-foreground"}`}>{pct(c.plain_ratio, 0)}</Text>
        <Text class={`w-[52px] text-right text-[12px] tabular-nums ${c.page_index_ratio !== null && (num(c.page_index_ratio) ?? 1) < 1 ? "text-medium" : "text-muted-foreground"}`}>{pct(c.page_index_ratio, 0)}</Text>
        <Text class={`w-[52px] text-right text-[12px] tabular-nums ${(ebsf ?? 0) > 0.5 ? "text-high" : "text-muted-foreground"}`}>{fixed(c.ebsf)}</Text>
        <Text class={`w-[64px] text-right text-[12px] tabular-nums ${c.dirty_bytes > 0 ? "text-high" : "text-muted-foreground"}`}>{bytes(c.dirty_bytes)}</Text>
      </View>
      <Bar value={num(c.share) ?? 0} tone={c.dirty_bytes > 0 ? "bg-high" : "bg-chart-1"} height={3} />
      <Text class="text-[11px] text-muted-foreground" numberOfLines={1}>{`${c.codecs.join(", ")} · ${when(c.first_mtime_ms)} … ${when(c.last_mtime_ms)}`}</Text>
    </View>
  );
}

export function Forensics() {
  const f = () => forensics();
  // ↑ / ↓ step through the writers, scoping to each.
  const step = (d: number) => {
    const cs = f()?.cohorts ?? [];
    if (cs.length === 0) return;
    const sc = state().scope;
    const at = sc.kind === "writer" ? cs.findIndex((c) => c.writer === sc.value) : -1;
    const next = cs[Math.max(0, Math.min(cs.length - 1, at < 0 ? (d > 0 ? 0 : cs.length - 1) : at + d))];
    setScope({ kind: "writer", value: next.writer });
  };
  keymap.bind({ arrowdown: () => step(1), arrowup: () => step(-1) }, { scope: "app", when: "notEditing" });
  const maxBucket = () => Math.max(1, ...(f()?.timeline ?? []).map((b) => Math.max(b.commits, b.files)));
  return (
    <View testID="forensics" class="flex-1 gap-3 p-4">
      <If when={f()} else={<Text class="text-[13px] text-muted-foreground">{t("fx.none")}</Text>}>
        <Card title={f()!.key_column ? t("fx.cohortsOn", { column: f()!.key_column! }) : t("fx.cohorts")} class="flex-[3]">
          <View class="flex-row gap-2 px-1.5">
            <Text class="flex-1 text-[11px] text-muted-foreground">{t("fx.writer")}</Text>
            <Text class="w-[52px] text-right text-[11px] text-muted-foreground">{t("fx.files")}</Text>
            <Text class="w-[72px] text-right text-[11px] text-muted-foreground">{t("fx.bytes")}</Text>
            <Text class="w-[72px] text-right text-[11px] text-muted-foreground">{t("fx.unit")}</Text>
            <Text class="w-[52px] text-right text-[11px] text-muted-foreground">{t("fx.plain")}</Text>
            <Text class="w-[52px] text-right text-[11px] text-muted-foreground">{t("fx.pageIndex")}</Text>
            <Text class="w-[52px] text-right text-[11px] text-muted-foreground">EBSF</Text>
            <Text class="w-[64px] text-right text-[11px] text-muted-foreground">{t("fx.dirty")}</Text>
          </View>
          <List each={f()!.cohorts} estimatedItemSize={58} class="flex-1">
            {(c) => <CohortRow c={c()} />}
          </List>
        </Card>
        <View class="flex-[2] flex-row gap-3">
          <Card title={f()!.timeline_basis === "snapshots" ? t("fx.commits") : t("fx.fileTimes")} class="flex-[3]">
            <If when={f()!.commits}>
              {(c) => (
                <View class="flex-row flex-wrap items-end gap-6">
                  <Stat label={t("fx.snapshots")} value={count(c().snapshots)} testID="fx-snapshots" />
                  <Stat label={t("fx.interval")} value={span(c().median_interval_ms)} />
                  <Stat label={t("fx.peak")} value={count(c().peak_commits_per_hour)} tone={c().micro_commit_storm ? "text-high" : undefined} />
                  <If when={Object.keys(c().operations).length > 0}>
                    <Text testID="fx-operations" class="flex-1 text-[12px] text-muted-foreground" numberOfLines={2}>{Object.entries(c().operations).map(([k, v]) => `${k} ${v}`).join(" · ")}</Text>
                  </If>
                </View>
              )}
            </If>
            <If when={f()!.commits?.micro_commit_storm}>
              <Text testID="fx-storm" class="text-[12px] text-high">{t("fx.storm")}</Text>
            </If>
            <View class="flex-1" />
            <View testID="fx-timeline" class="flex-row items-end gap-px" style={{ height: TIMELINE }}>
              <Each of={f()!.timeline}>
                {(b) => <View class="rounded-t-sm bg-chart-4" style={{ flex: 1, height: Math.max(2, (Math.max(b().commits, b().files) / maxBucket()) * TIMELINE) }} />}
              </Each>
            </View>
            <View class="flex-row">
              <Text class="flex-1 text-[11px] text-muted-foreground">{when(f()!.timeline[0]?.start_ms ?? null)}</Text>
              <Text class="text-[11px] text-muted-foreground">{when(f()!.timeline[f()!.timeline.length - 1]?.end_ms ?? null)}</Text>
            </View>
          </Card>
          <Card title={t("fx.pinned")} class="flex-[2]">
            <If when={f()!.pinned.length > 0} else={<Text testID="fx-no-pins" class="text-[12px] text-muted-foreground">{t("fx.noPins")}</Text>}>
              <Text class="text-[12px] text-medium">{t("fx.pinnedHint", { bytes: bytes(f()!.historical_bytes) })}</Text>
              <Scroll class="flex-1">
                <Each of={f()!.pinned}>
                  {(r) => (
                    <View testID={`pin-${r().name}`} class="flex-row gap-2 py-1">
                      <Text class="flex-1 font-mono text-[12px] text-foreground" numberOfLines={1}>{r().name}</Text>
                      <Text class="text-[12px] tabular-nums text-muted-foreground">{when(r().timestamp_ms)}</Text>
                      <Text class="w-[64px] text-right text-[12px] tabular-nums text-muted-foreground">{span(r().age_ms)}</Text>
                    </View>
                  )}
                </Each>
              </Scroll>
            </If>
          </Card>
        </View>
      </If>
    </View>
  );
}
