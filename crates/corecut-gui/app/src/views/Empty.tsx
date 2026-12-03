// What the workbench shows before a dataset is open.
import { Text, View } from "nsh";
import { Input } from "nsh/base";
import { Corecut } from "corecut-native";
import { address, run } from "../store";
import { Btn } from "../ui";

export function Empty(props: { dragging: boolean }) {
  const uri = address;
  return (
    <View testID="empty" class={`m-6 flex-1 items-center justify-center gap-4 rounded-xl border-2 border-dashed ${props.dragging ? "border-primary bg-accent" : "border-border"}`}>
      <Text class="text-[20px] font-semibold text-foreground">Drop a dataset or a .corecut snapshot</Text>
      <Text class="text-[13px] text-muted-foreground">Parquet folders, Iceberg tables and Lance datasets are probed read-only: footers and metadata only. Two snapshots open the comparison.</Text>
      <View class="flex-row gap-2">
        <Btn label="Open snapshot…" primary hint="Ctrl/⌘ O" testID="open" onPress={() => void run(Corecut.pickArchive())} />
        <Btn label="Scan folder…" hint="Ctrl/⌘ ⇧ O" testID="scan-folder" onPress={() => void run(Corecut.pickFolder())} />
        <Btn label="Compare snapshots…" hint="Ctrl/⌘ D" testID="compare" onPress={() => void run(Corecut.pickDiff())} />
      </View>
      <View class="flex-row items-center gap-2">
        <Input testID="uri" placeholder="s3://bucket/warehouse/table" value={uri()} onChange={(e: { value: string }) => uri.set(e.value)} onSubmit={() => void run(Corecut.scan(uri()))} class="h-8 w-[360px] rounded-md border border-input px-2 text-[13px]" />
        <Btn label="Scan" testID="scan-uri" onPress={() => void run(Corecut.scan(uri()))} />
      </View>
    </View>
  );
}
