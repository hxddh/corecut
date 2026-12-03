// What the workbench shows before a dataset is open.
import { Text, View } from "nsh";
import { Input } from "nsh/base";
import { Corecut } from "corecut-native";
import { address, optionsOpen, run, scanOptionsJson, scanUri, state } from "../store";
import { bytes, count } from "../format";
import { Btn } from "../ui";

export function Empty(props: { dragging: boolean }) {
  const uri = address;
  return (
    <View testID="empty" class={`m-6 flex-1 items-center justify-center gap-4 rounded-xl border-2 border-dashed ${props.dragging ? "border-primary bg-accent" : "border-border"}`}>
      <Text class="text-[20px] font-semibold text-foreground">Drop a dataset or a .corecut snapshot</Text>
      <Text class="text-[13px] text-muted-foreground">Parquet folders, Iceberg tables and Lance datasets are probed read-only: footers and metadata only. Two snapshots open the comparison.</Text>
      <View class="flex-row gap-2">
        <Btn label="Open snapshot…" primary hint="Ctrl/⌘ O" testID="open" onPress={() => void run(Corecut.pickArchive())} />
        <Btn label="Scan folder…" hint="Ctrl/⌘ ⇧ O" testID="scan-folder" onPress={() => void run(Corecut.pickFolder(scanOptionsJson()))} />
        <Btn label="Compare snapshots…" hint="Ctrl/⌘ D" testID="compare" onPress={() => void run(Corecut.pickDiff())} />
      </View>
      <View class="flex-row items-center gap-2">
        <Input testID="uri" placeholder="s3://bucket/warehouse/table" value={uri()} onChange={(e: { value: string }) => uri.set(e.value)} onSubmit={() => void scanUri(uri())} class="h-8 w-[360px] rounded-md border border-input px-2 text-[13px]" />
        <Btn label="Scan" testID="scan-uri" onPress={() => void scanUri(uri())} />
        <Btn label="Estimate" testID="estimate-uri" onPress={() => void scanUri(uri(), true)} />
        <Btn label="Options…" testID="options" hint="Ctrl/⌘ ," onPress={() => optionsOpen.update((v) => !v)} />
      </View>
      <If when={state().dry_run}>
        {(d: () => { source: string; estimate: { objects_listed: number; files_to_probe: number; metadata_objects: number; estimated_requests: number; estimated_wire_bytes: number } }) => (
          <View testID="dry-run" class="w-[560px] gap-1 rounded-lg border border-border bg-card p-3">
            <Text class="text-[11px] font-semibold uppercase tracking-wide text-muted-foreground">Estimate · nothing was read but listings</Text>
            <Text class="text-[12px] text-foreground" numberOfLines={1}>{d().source}</Text>
            <Text testID="dry-run-numbers" class="text-[13px] text-foreground">
              {`${count(d().estimate.files_to_probe)} files to probe · ${count(d().estimate.metadata_objects)} metadata objects · ${count(d().estimate.objects_listed)} listed · ~${count(d().estimate.estimated_requests)} requests · ~${bytes(d().estimate.estimated_wire_bytes)}`}
            </Text>
            <View class="flex-row gap-2 pt-1">
              <Btn label="Scan now" primary testID="dry-run-scan" onPress={() => void scanUri(d().source)} />
            </View>
          </View>
        )}
      </If>
    </View>
  );
}
