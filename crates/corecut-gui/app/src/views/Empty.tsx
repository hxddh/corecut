// What the workbench shows before a dataset is open.
import { Text, View } from "nsh";
import { Input } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { address, optionsOpen, run, scanOptionsJson, scanUri, state } from "../store";
import { bytes, count } from "../format";
import { Btn, keys } from "../ui";
import { RecentList } from "./Recent";

/** A quiet local action: label and shortcut. */
function Action(props: { label: string; hint: string; testID: string; onPress: () => void }) {
  return (
    <View role="button" testID={props.testID} accessibilityLabel={props.label} onPress={props.onPress} class="h-8 flex-row items-center gap-2 rounded-md px-2.5 hover:bg-accent">
      <Text class="text-[13px] text-foreground">{props.label}</Text>
      <Text class="text-[11px] text-muted-foreground">{props.hint}</Text>
    </View>
  );
}

export function Empty(props: { dragging: boolean }) {
  const uri = address;
  return (
    <View testID="empty" class={`m-6 flex-1 items-center justify-center gap-4 rounded-xl border-2 border-dashed ${props.dragging ? "border-primary bg-accent" : "border-border"}`}>
      <Text class="text-[20px] font-semibold text-foreground">{t("empty.title")}</Text>
      <Text class="max-w-[560px] text-center text-[13px] text-muted-foreground">{t("empty.subtitle")}</Text>
      <View class="w-[640px] gap-2 rounded-xl border border-border bg-card p-3">
        <View class="flex-row items-center gap-2">
          <Input testID="uri" placeholder={t("empty.placeholder")} value={uri()} onChange={(e: { value: string }) => uri.set(e.value)} onSubmit={() => void scanUri(uri())} class="h-9 flex-1 rounded-md border border-input bg-background px-2.5 text-[13px]" />
          <Btn label={t("empty.scan")} primary testID="scan-uri" onPress={() => void scanUri(uri())} />
          <Btn label={t("empty.estimate")} testID="estimate-uri" onPress={() => void scanUri(uri(), true)} />
        </View>
        <View class="flex-row items-center gap-1">
          <Action label={t("empty.open")} hint={keys("mod+o")} testID="open" onPress={() => void run(Corecut.pickArchive())} />
          <Action label={t("empty.scanFolder")} hint={keys("mod+shift+o")} testID="scan-folder" onPress={() => void run(Corecut.pickFolder(scanOptionsJson()))} />
          <Action label={t("empty.compare")} hint={keys("mod+d")} testID="compare" onPress={() => void run(Corecut.pickDiff())} />
          <View class="flex-1" />
          <Action label={t("empty.options")} hint={keys("mod+,")} testID="options" onPress={() => optionsOpen.update((v) => !v)} />
        </View>
      </View>
      <View class="w-[640px]">
        <RecentList />
      </View>
      <If when={state().dry_run}>
        {(d: () => { source: string; estimate: { objects_listed: number; files_to_probe: number; metadata_objects: number; estimated_requests: number; estimated_wire_bytes: number } }) => (
          <View testID="dry-run" class="w-[560px] gap-1 rounded-lg border border-border bg-card p-3">
            <Text class="text-[12px] font-semibold text-muted-foreground">{t("dry.title")}</Text>
            <Text class="text-[12px] text-foreground" numberOfLines={1}>{d().source}</Text>
            <Text testID="dry-run-numbers" class="text-[13px] text-foreground">
              {t("dry.numbers", { files: count(d().estimate.files_to_probe), meta: count(d().estimate.metadata_objects), listed: count(d().estimate.objects_listed), requests: count(d().estimate.estimated_requests), bytes: bytes(d().estimate.estimated_wire_bytes) })}
            </Text>
            <View class="flex-row gap-2 pt-1">
              <Btn label={t("dry.scanNow")} primary testID="dry-run-scan" onPress={() => void scanUri(d().source)} />
            </View>
          </View>
        )}
      </If>
    </View>
  );
}
