// Datasets opened before: one press opens or scans them again.
import { Text, View } from "nsh";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import * as I from "../icons";
import { clearRecent, prefs, type Recent } from "../prefs";
import { run, scanOptionsJson, scanUri } from "../store";
import { Btn, Icon, FOCUS_RING } from "../ui";

/** Opens or scans `location`, as its text says: a URI, a snapshot or a folder. */
export function openLocation(location: string) {
  const l = location.trim();
  if (!l) return;
  if (/^[a-z][a-z0-9+.-]*:\/\//i.test(l) && !l.toLowerCase().startsWith("file://")) void scanUri(l);
  else void run(Corecut.openPaths([l], scanOptionsJson()));
}

export function reopen(r: Recent) {
  openLocation(r.location);
}

const KIND_ICON: Record<Recent["kind"], string> = { archive: I.FileArchive, folder: I.FolderOpen, uri: I.Cloud };

export function RecentList(props: { onPick?: () => void; limit?: number }) {
  const items = () => prefs().recent.slice(0, props.limit ?? 10);
  return (
    <If when={items().length > 0}>
      <View testID="recent" class="gap-1">
        <View class="flex-row items-center pl-2">
          <Text class="flex-1 text-[11px] font-semibold text-muted-foreground">{t("recent.title")}</Text>
          <Btn label={t("recent.clear")} variant="ghost" size="sm" testID="recent-clear" onPress={clearRecent} />
        </View>
        <Each of={items()}>
          {(r, i) => (
            <View
              role="button" focusable focusVisibleStyle={FOCUS_RING()}
              testID={`recent-${i()}`}
              accessibilityLabel={r().location}
              onPress={() => {
                props.onPick?.();
                reopen(r());
              }}
              class="h-9 flex-row items-center gap-2.5 rounded-md px-2 hover:bg-accent"
            >
              <Icon icon={KIND_ICON[r().kind] ?? I.Database} size={15} class="text-muted-foreground" />
              <Text class="max-w-[180px] text-[13px] font-medium text-foreground line-clamp-1">{r().label}</Text>
              <Text class="text-[11px] text-muted-foreground">{r().format || t(`recent.kind.${r().kind}`)}</Text>
              <Text class="flex-1 text-right font-mono text-[11px] text-muted-foreground line-clamp-1">{r().location}</Text>
            </View>
          )}
        </Each>
      </View>
    </If>
  );
}
