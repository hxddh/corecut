// View 3 · Layout simulator: plan on the left, stage-1 before/after on the right,
// sampling calibration with cancel, scripts and the CLI command below.
import { Clipboard, computed, effect, Scroll, signal, Text, View } from "nsh";
import { Input } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { bytes, count, fixed, signed } from "../format";
import { act, busy, notify, run, state } from "../store";
import type { SimPlan } from "../types";
import { Btn, Card, Chip } from "../ui";

const CODECS: (string | null)[] = [null, "ZSTD:3", "ZSTD:9", "SNAPPY", "GZIP:6", "LZ4_RAW", "UNCOMPRESSED"];
const SIZES = [128, 256, 512, 1024];
/** The script dialects each format can use; the first is the default. */
const DIALECTS: Record<string, string[]> = {
  parquet: ["duckdb", "spark"],
  iceberg: ["iceberg", "spark", "trino"],
  lance: ["lance-maintenance"],
};
const dialectsOf = (format: string | undefined) => DIALECTS[format ?? "parquet"] ?? DIALECTS.parquet;

function setPlan(change: (p: SimPlan) => SimPlan) {
  const next = change(JSON.parse(JSON.stringify(state().plan)));
  act(() => Corecut.setPlan(JSON.stringify(next)));
}

function toggle(list: string[], c: string) {
  return list.includes(c) ? list.filter((x) => x !== c) : [...list, c];
}

function Compare(props: { label: string; before: number; after: number; fmt: (n: number) => string; testID: string }) {
  const max = () => Math.max(1, props.before, props.after);
  const delta = () => (props.before ? (props.after - props.before) / props.before : 0);
  return (
    <View testID={props.testID} class="gap-1">
      <View class="flex-row">
        <Text class="flex-1 text-[12px] text-muted-foreground">{props.label}</Text>
        <Text class={`text-[12px] tabular-nums ${delta() < 0 ? "text-good" : delta() > 0 ? "text-high" : "text-muted-foreground"}`}>
          {`${props.fmt(props.before)} → ${props.fmt(props.after)} (${delta() >= 0 ? "+" : ""}${(delta() * 100).toFixed(1)}%)`}
        </Text>
      </View>
      <View class="h-2 flex-row rounded-sm bg-muted"><View class="rounded-sm bg-chart-5" style={{ flex: props.before / max() }} /><View style={{ flex: 1 - props.before / max() }} /></View>
      <View class="h-2 flex-row rounded-sm bg-muted"><View class="rounded-sm bg-chart-2" style={{ flex: props.after / max() }} /><View style={{ flex: 1 - props.after / max() }} /></View>
    </View>
  );
}

/** The projection's notes, translated where known. */
const NOTES: Record<string, string> = {
  "secondary ORDER BY columns are assumed unchanged (conservative)": "sim.n.secondary",
  "Lance compaction does not sort; the script re-writes the dataset sorted": "sim.n.lanceSort",
  "the target layout is a single row group: every lookup reads it, so EBSF is 1.000 whatever the order; sorting pays off once the table spans several row groups": "sim.n.single",
  "no --order-by column: scans do not change": "sim.n.noOrder",
  "the target layout scans no fewer bytes": "sim.n.noGain",
};
const note = (n: string) => (NOTES[n] ? t(NOTES[n]) : n);

export function Simulator() {
  const dialects = computed(() => dialectsOf(state().dataset?.dataset.format));
  const dialect = signal(dialects()[0]);
  // Another dataset: keep the dialect only if its format can use it.
  effect(() => {
    if (!dialects().includes(dialect())) dialect.set(dialects()[0]);
  });
  const table = signal("");
  // Codecs, Bloom filters and sampling are Parquet's; Lance compacts.
  const lance = () => state().dataset?.dataset.format === "lance";
  const plan = () => state().plan;
  const proj = () => state().projection;
  const sampling = computed(() => busy().find((b) => b.kind === "sample"));
  const codecLabel = () => (plan().codec ? `${plan().codec!.name}:${plan().codec!.level ?? ""}`.replace(/:$/, "") : null);
  const script = computed(() => {
    state();
    try {
      return Corecut.script(dialect(), table());
    } catch (e) {
      return `-- ${String((e as Error)?.message ?? e)}`;
    }
  });
  const copy = async (text: string) => {
    const r = await Clipboard.writeText(text);
    notify(r === "failed" ? t("toast.copyFailed") : t("toast.copied"));
  };
  return (
    <View class="flex-1 gap-3 p-4">
      <View class="flex-1 flex-row gap-3">
        <Card title={t("sim.plan")} class="w-[380px]">
          <Scroll class="flex-1">
            <View class="gap-3">
              <Text class="text-[12px] text-muted-foreground">{t("sim.sortBy")}</Text>
              <View class="flex-row flex-wrap gap-1.5">
                <Each of={state().sortable_columns}>
                  {(c) => (
                    <Chip
                      label={c()}
                      testID={`order-${c()}`}
                      on={plan().order_by.includes(c())}
                      badge={plan().order_by.includes(c()) ? String(plan().order_by.indexOf(c()) + 1) : undefined}
                      onPress={() => setPlan((p) => ({ ...p, order_by: toggle(p.order_by, c()) }))}
                    />
                  )}
                </Each>
              </View>
              <Text class="text-[12px] text-muted-foreground">{t("sim.clustering")}</Text>
              <View class="flex-row gap-1.5">
                <Each of={["none", "z_order", "hilbert"] as const}>
                  {(c) => (
                    <Chip
                      label={c() === "none" ? "ORDER BY" : c() === "z_order" ? t("sim.zorder") : t("sim.hilbert")}
                      testID={`curve-${c()}`}
                      on={plan().curve === c()}
                      onPress={() => setPlan((p) => ({ ...p, curve: c() }))}
                    />
                  )}
                </Each>
              </View>
              <If when={!lance()}>
              <Text class="text-[12px] text-muted-foreground">{t("sim.codec")}</Text>
              <View class="flex-row flex-wrap gap-1.5">
                <Each of={CODECS}>
                  {(c) => (
                    <Chip
                      label={c() ?? t("sim.keep")}
                      testID={`codec-${c() ?? "keep"}`}
                      on={codecLabel() === c()}
                      onPress={() =>
                        setPlan((p) => ({
                          ...p,
                          codec: c() ? { name: c()!.split(":")[0], level: c()!.includes(":") ? Number(c()!.split(":")[1]) : null } : null,
                        }))
                      }
                    />
                  )}
                </Each>
              </View>
              </If>
              <Text class="text-[12px] text-muted-foreground">{t("sim.size")}</Text>
              <View class="flex-row gap-1.5">
                <Each of={SIZES}>
                  {(m) => <Chip label={`${m()} MiB`} testID={`size-${m()}`} on={plan().target_file_mb === m()} onPress={() => setPlan((p) => ({ ...p, target_file_mb: m() }))} />}
                </Each>
              </View>
              <If when={!lance()} else={<Text testID="lance-note" class="text-[12px] text-muted-foreground">{t("sim.lanceNote")}</Text>}>
              <Text class="text-[12px] text-muted-foreground">{t("sim.bloom")}</Text>
              <View class="flex-row flex-wrap gap-1.5">
                <Each of={state().sortable_columns}>
                  {(c) => <Chip label={c()} testID={`bloom-${c()}`} on={plan().bloom.includes(c())} onPress={() => setPlan((p) => ({ ...p, bloom: toggle(p.bloom, c()) }))} />}
                </Each>
              </View>
              </If>
            </View>
          </Scroll>
        </Card>
        <Card title={t("sim.projection")} class="flex-1">
          <If when={proj()} else={<Text class="text-[13px] text-muted-foreground">{t("sim.choose")}</Text>}>
            {(p) => (
              <View class="flex-1 gap-3">
                <View class="flex-row items-center gap-2">
                  <Text testID="basis" class={`rounded px-2 py-0.5 text-[11px] font-semibold ${p().basis === "measured" ? "bg-good text-background" : "bg-muted text-muted-foreground"}`}>
                    {p().basis === "measured" ? t("sim.measured") : t("sim.estimated")}
                  </Text>
                  <View class="flex-1" />
                  <If
                    when={sampling()}
                    else={lance() ? null : <Btn label={t("sim.calibrate")} hint="64 MiB" testID="sample" onPress={() => void run(Corecut.sample(64))} />}
                  >
                    {(b) => (
                      <View class="flex-row items-center gap-2">
                        <Text testID="sample-progress" class="text-[12px] text-muted-foreground">{t("sim.sampling", { requests: count(b().requests), bytes: bytes(b().wire_bytes), secs: (b().elapsed_ms / 1000).toFixed(1) })}</Text>
                        <Btn label={t("common.cancel")} hint="Esc" testID="sample-cancel" onPress={() => act(() => Corecut.cancel("sample"))} />
                      </View>
                    )}
                  </If>
                </View>
                <Compare testID="cmp-files" label={t("sim.files")} before={p().before.files} after={p().after.files} fmt={count} />
                <Compare testID="cmp-units" label={t("sim.units")} before={p().before.units} after={p().after.units} fmt={count} />
                <Compare testID="cmp-bytes" label={t("sim.bytes")} before={p().before.data_bytes} after={p().after.data_bytes} fmt={bytes} />
                <If when={p().scan_bytes_before !== null}>
                  <Compare testID="cmp-scan" label={t("sim.scan")} before={p().scan_bytes_before ?? 0} after={p().scan_bytes_after ?? 0} fmt={bytes} />
                </If>
                <Text testID="payback" class="text-[13px] text-foreground">
                  {p().payback_queries !== null ? t("sim.payback", { n: count(p().payback_queries), bytes: bytes(p().rewrite_bytes) }) : note(p().payback_note ?? "")}
                </Text>
                <Text class="text-[12px] text-muted-foreground">{t("sim.freed", { total: bytes(p().freed.total_bytes), dead: bytes(p().freed.dead_column_bytes), deleted: bytes(p().freed.deleted_row_bytes), orphans: bytes(p().freed.orphan_bytes), historical: bytes(p().freed.historical_bytes) })}</Text>
                <Each of={p().columns.filter((c) => c.sort_position !== null || c.bloom)}>
                  {(c) => <Text class="text-[12px] tabular-nums text-muted-foreground">{t(c().bloom ? "sim.columnBloom" : "sim.column", { path: c().path, before: fixed(c().ebsf_before), after: fixed(c().ebsf_after), gamma: fixed(c().gamma, 2) })}</Text>}
                </Each>
                <If when={state().sample}>
                  {(s) => <Text testID="sample-report" class="text-[12px] text-muted-foreground">{t("sim.sampled", { rgs: s().sampled_row_groups, files: s().sampled_files, rows: count(s().sample_rows), bytes: bytes(s().sample_wire_bytes) })}</Text>}
                </If>
                <Each of={p().notes}>{(n) => <Text class="text-[11px] text-muted-foreground">{t("sim.note", { text: note(n()) })}</Text>}</Each>
                <Text class="text-[11px] text-muted-foreground">{t("sim.changes", { n: signed(p().after.files - p().before.files) })}</Text>
              </View>
            )}
          </If>
        </Card>
      </View>
      <Card title={t("sim.script")} class="h-[230px]">
        <View class="flex-row items-center gap-1.5">
          <Each of={dialects()}>{(d) => <Chip label={d()} testID={`dialect-${d()}`} on={dialect() === d()} onPress={() => dialect.set(d())} />}</Each>
          <If when={dialect() === "iceberg" || dialect() === "trino"}>
            <Input testID="table" placeholder="catalog.db.table" value={table()} onChange={(e: { value: string }) => table.set(e.value)} class="h-7 w-[200px] rounded-md border border-input px-2 text-[12px]" />
          </If>
          <View class="flex-1" />
          <Btn label={t("sim.copyScript")} testID="copy-script" onPress={() => void copy(script())} />
          <Btn label={t("sim.copyCli")} testID="copy-cli" onPress={() => void copy(Corecut.repro())} />
        </View>
        <Scroll class="flex-1 rounded-md bg-muted p-2">
          <Text testID="script" selectable class="font-mono text-[11px] text-foreground">{script()}</Text>
        </Scroll>
      </Card>
    </View>
  );
}
