// The welcome screen: what Corecut does, where to point it, and what was
// opened before. The whole window takes drops.
import { Text, View } from "nsh";
import { Input } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { bytes, count } from "../format";
import * as I from "../icons";
import { address, openSettings, run, scanOptionsJson, scanUri, state } from "../store";
import { Btn, Icon, INPUT, FOCUS_RING, PLAIN } from "../ui";
import { shortcutLabel, type ActionName } from "../keys";
import { RecentList } from "./Recent";

/** One way in: an icon, a title, what it opens and its shortcut. */
function Way(props: { icon: string; title: string; hint: string; shortcut: ActionName; testID: string; onPress: () => void }) {
  return (
    <View
      role="button" focusable focusVisibleStyle={FOCUS_RING()}
      testID={props.testID}
      accessibilityLabel={props.title}
      onPress={props.onPress}
      class="flex-1 gap-1.5 rounded-xl border border-border bg-card p-3 hover:bg-accent"
    >
      <View class="flex-row items-center gap-2">
        <Icon icon={props.icon} size={16} class="text-foreground" />
        <Text class="flex-1 text-[13px] font-medium text-foreground line-clamp-1">{props.title}</Text>
      </View>
      <Text class="flex-1 text-[12px] text-muted-foreground line-clamp-3">{props.hint}</Text>
      <Text class="text-[11px] text-muted-foreground">{shortcutLabel(props.shortcut)}</Text>
    </View>
  );
}

export function Empty(props: { dragging: boolean }) {
  const uri = address;
  return (
    <View testID="empty" class={`flex-1 items-center justify-center p-8 ${props.dragging ? "bg-accent" : ""}`}>
      <View class="w-[600px] gap-6">
        <View class="gap-1.5">
          <Text class="text-[22px] font-semibold text-foreground">{t("empty.title")}</Text>
          <Text class="text-[13px] text-muted-foreground">{t("empty.subtitle")}</Text>
        </View>
        <View class="gap-2">
          <View class="flex-row items-center gap-2">
            <Input
              {...PLAIN}
              testID="uri"
              placeholder={t("empty.placeholder")}
              value={uri()}
              onChange={(e: { value: string }) => uri.set(e.value)}
              onSubmit={() => void scanUri(uri())}
              class={`flex-1 ${INPUT} h-9`}
            />
            <Btn label={t("empty.scan")} variant="primary" testID="scan-uri" disabled={uri().trim() === ""} onPress={() => void scanUri(uri())} />
            <Btn label={t("empty.estimate")} testID="estimate-uri" tooltip={t("empty.estimateHint")} disabled={uri().trim() === ""} onPress={() => void scanUri(uri(), true)} />
          </View>
          <View class="flex-row items-center gap-1">
            <Text class="flex-1 text-[12px] text-muted-foreground">{t("empty.dropHint")}</Text>
            <Btn label={t("empty.options")} icon={I.Settings} variant="ghost" size="sm" testID="options" onPress={() => openSettings("connections")} />
          </View>
        </View>
        <View class="flex-row gap-2">
          <Way icon={I.FileArchive} title={t("empty.open")} hint={t("empty.openHint")} shortcut="corecut::Open" testID="open" onPress={() => void run(Corecut.pickArchive())} />
          <Way icon={I.FolderOpen} title={t("empty.scanFolder")} hint={t("empty.scanFolderHint")} shortcut="corecut::ScanFolder" testID="scan-folder" onPress={() => void run(Corecut.pickFolder(scanOptionsJson()))} />
          <Way icon={I.GitCompareArrows} title={t("empty.compare")} hint={t("empty.compareHint")} shortcut="corecut::Compare" testID="compare" onPress={() => void run(Corecut.pickDiff())} />
        </View>
        <If when={state().dry_run}>
          {(d: () => { source: string; estimate: { objects_listed: number; files_to_probe: number; metadata_objects: number; estimated_requests: number; estimated_wire_bytes: number } }) => (
            <View testID="dry-run" class="gap-2 rounded-xl border border-border bg-card p-4">
              <View class="flex-row items-center gap-2">
                <Icon icon={I.Gauge} size={15} class="text-muted-foreground" />
                <Text class="flex-1 text-[13px] font-semibold text-foreground">{t("dry.title")}</Text>
              </View>
              <Text class="font-mono text-[12px] text-muted-foreground line-clamp-1">{d().source}</Text>
              <Text testID="dry-run-numbers" class="text-[13px] text-foreground">
                {t("dry.numbers", { files: count(d().estimate.files_to_probe), meta: count(d().estimate.metadata_objects), listed: count(d().estimate.objects_listed), requests: count(d().estimate.estimated_requests), bytes: bytes(d().estimate.estimated_wire_bytes) })}
              </Text>
              <View class="flex-row gap-2">
                <Btn label={t("dry.scanNow")} variant="primary" testID="dry-run-scan" onPress={() => void scanUri(d().source)} />
              </View>
            </View>
          )}
        </If>
        <RecentList />
      </View>
    </View>
  );
}
