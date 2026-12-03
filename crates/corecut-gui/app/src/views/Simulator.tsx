// View 3 · Layout simulator: plan on the left, stage-1 before/after on the right,
// sampling calibration with cancel, scripts and the CLI command below.
import { Clipboard, computed, Scroll, signal, Text, View } from "nsh";
import { Input } from "nsh/base";
import { Corecut } from "corecut-native";
import { bytes, count, fixed, signed } from "../format";
import { act, busy, run, state, toast } from "../store";
import type { SimPlan } from "../types";
import { Btn, Card, Chip } from "../ui";

const CODECS: (string | null)[] = [null, "ZSTD:3", "ZSTD:9", "SNAPPY", "GZIP:6", "LZ4_RAW", "UNCOMPRESSED"];
const SIZES = [128, 256, 512, 1024];
const DIALECTS = ["duckdb", "spark", "iceberg", "trino", "lance-maintenance"];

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
        <Text class={`text-[12px] ${delta() < 0 ? "text-good" : delta() > 0 ? "text-high" : "text-muted-foreground"}`}>
          {`${props.fmt(props.before)} → ${props.fmt(props.after)} (${delta() >= 0 ? "+" : ""}${(delta() * 100).toFixed(1)}%)`}
        </Text>
      </View>
      <View class="h-2 flex-row rounded-sm bg-muted"><View class="rounded-sm bg-chart-5" style={{ flex: props.before / max() }} /><View style={{ flex: 1 - props.before / max() }} /></View>
      <View class="h-2 flex-row rounded-sm bg-muted"><View class="rounded-sm bg-chart-2" style={{ flex: props.after / max() }} /><View style={{ flex: 1 - props.after / max() }} /></View>
    </View>
  );
}

export function Simulator() {
  const dialect = signal(state().dataset?.dataset.format === "lance" ? "lance-maintenance" : state().dataset?.dataset.format === "iceberg" ? "iceberg" : "duckdb");
  const table = signal("");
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
    toast.set(r === "failed" ? "Copy failed: select the text and copy it by hand" : "Copied");
  };
  return (
    <View class="flex-1 gap-3 p-4">
      <View class="flex-1 flex-row gap-3">
        <Card title="Plan" class="w-[380px]">
          <Scroll class="flex-1">
            <View class="gap-3">
              <Text class="text-[12px] text-muted-foreground">Sort by (press in order)</Text>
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
              <Text class="text-[12px] text-muted-foreground">Clustering</Text>
              <View class="flex-row gap-1.5">
                <Each of={["none", "z_order", "hilbert"] as const}>
                  {(c) => (
                    <Chip
                      label={c() === "none" ? "ORDER BY" : c() === "z_order" ? "Z-order" : "Hilbert"}
                      testID={`curve-${c()}`}
                      on={plan().curve === c()}
                      onPress={() => setPlan((p) => ({ ...p, curve: c() }))}
                    />
                  )}
                </Each>
              </View>
              <Text class="text-[12px] text-muted-foreground">Codec</Text>
              <View class="flex-row flex-wrap gap-1.5">
                <Each of={CODECS}>
                  {(c) => (
                    <Chip
                      label={c() ?? "keep"}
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
              <Text class="text-[12px] text-muted-foreground">Target file size</Text>
              <View class="flex-row gap-1.5">
                <Each of={SIZES}>
                  {(m) => <Chip label={`${m()} MiB`} testID={`size-${m()}`} on={plan().target_file_mb === m()} onPress={() => setPlan((p) => ({ ...p, target_file_mb: m() }))} />}
                </Each>
              </View>
              <Text class="text-[12px] text-muted-foreground">Bloom filters</Text>
              <View class="flex-row flex-wrap gap-1.5">
                <Each of={state().sortable_columns}>
                  {(c) => <Chip label={c()} testID={`bloom-${c()}`} on={plan().bloom.includes(c())} onPress={() => setPlan((p) => ({ ...p, bloom: toggle(p.bloom, c()) }))} />}
                </Each>
              </View>
            </View>
          </Scroll>
        </Card>
        <Card title="Projection" class="flex-1">
          <If when={proj()} else={<Text class="text-[13px] text-muted-foreground">Choose a plan.</Text>}>
            {(p) => (
              <View class="flex-1 gap-3">
                <View class="flex-row items-center gap-2">
                  <Text testID="basis" class={`rounded px-2 py-0.5 text-[11px] font-semibold ${p().basis === "measured" ? "bg-good text-background" : "bg-muted text-muted-foreground"}`}>
                    {p().basis === "measured" ? "MEASURED" : "ESTIMATED"}
                  </Text>
                  <View class="flex-1" />
                  <If
                    when={sampling()}
                    else={<Btn label="Calibrate by sampling" hint="64 MiB" testID="sample" onPress={() => void run(Corecut.sample(64))} />}
                  >
                    {(b) => (
                      <View class="flex-row items-center gap-2">
                        <Text testID="sample-progress" class="text-[12px] text-muted-foreground">{`Sampling · ${count(b().requests)} requests · ${bytes(b().wire_bytes)} · ${(b().elapsed_ms / 1000).toFixed(1)} s`}</Text>
                        <Btn label="Cancel" hint="Esc" testID="sample-cancel" onPress={() => act(() => Corecut.cancel("sample"))} />
                      </View>
                    )}
                  </If>
                </View>
                <Compare testID="cmp-files" label="Files" before={p().before.files} after={p().after.files} fmt={count} />
                <Compare testID="cmp-units" label="Row groups" before={p().before.units} after={p().after.units} fmt={count} />
                <Compare testID="cmp-bytes" label="Data bytes" before={p().before.data_bytes} after={p().after.data_bytes} fmt={bytes} />
                <If when={p().scan_bytes_before !== null}>
                  <Compare testID="cmp-scan" label="Point lookup scan" before={p().scan_bytes_before ?? 0} after={p().scan_bytes_after ?? 0} fmt={bytes} />
                </If>
                <Text testID="payback" class="text-[13px] text-foreground">
                  {p().payback_queries !== null ? `Pays back after ~${count(p().payback_queries)} queries (rewrite ${bytes(p().rewrite_bytes)})` : (p().payback_note ?? "")}
                </Text>
                <Text class="text-[12px] text-muted-foreground">{`Freed ${bytes(p().freed.total_bytes)}: dead columns ${bytes(p().freed.dead_column_bytes)}, deleted rows ${bytes(p().freed.deleted_row_bytes)}, orphans ${bytes(p().freed.orphan_bytes)}, historical ${bytes(p().freed.historical_bytes)}`}</Text>
                <Each of={p().columns.filter((c) => c.sort_position !== null || c.bloom)}>
                  {(c) => <Text class="text-[12px] text-muted-foreground">{`${c().path}: EBSF ${fixed(c().ebsf_before)} → ${fixed(c().ebsf_after)}, γ ${fixed(c().gamma, 2)}${c().bloom ? ", bloom" : ""}`}</Text>}
                </Each>
                <If when={state().sample}>
                  {(s) => <Text testID="sample-report" class="text-[12px] text-muted-foreground">{`Sampled ${s().sampled_row_groups} row groups from ${s().sampled_files} files (${count(s().sample_rows)} rows, ${bytes(s().sample_wire_bytes)} read)`}</Text>}
                </If>
                <Each of={p().notes}>{(n) => <Text class="text-[11px] text-muted-foreground">{`Note: ${n()}`}</Text>}</Each>
                <Text class="text-[11px] text-muted-foreground">{`Changes: files ${signed(p().after.files - p().before.files)}`}</Text>
              </View>
            )}
          </If>
        </Card>
      </View>
      <Card title="Maintenance script" class="h-[230px]">
        <View class="flex-row items-center gap-1.5">
          <Each of={DIALECTS}>{(d) => <Chip label={d()} testID={`dialect-${d()}`} on={dialect() === d()} onPress={() => dialect.set(d())} />}</Each>
          <If when={dialect() === "iceberg" || dialect() === "trino"}>
            <Input testID="table" placeholder="catalog.db.table" value={table()} onChange={(e: { value: string }) => table.set(e.value)} class="h-7 w-[200px] rounded-md border border-input px-2 text-[12px]" />
          </If>
          <View class="flex-1" />
          <Btn label="Copy script" testID="copy-script" onPress={() => void copy(script())} />
          <Btn label="Copy CLI command" testID="copy-cli" onPress={() => void copy(Corecut.repro())} />
        </View>
        <Scroll class="flex-1 rounded-md bg-muted p-2">
          <Text testID="script" selectable class="font-mono text-[11px] text-foreground">{script()}</Text>
        </Scroll>
      </Card>
    </View>
  );
}
