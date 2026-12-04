// Datasets opened before: one press opens or scans them again.
import { Text, View } from "nsh";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { clearRecent, prefs, type Recent } from "../prefs";
import { run, scanOptionsJson, scanUri } from "../store";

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

export function RecentList(props: { onPick?: () => void; limit?: number }) {
  const items = () => prefs().recent.slice(0, props.limit ?? 10);
  return (
    <If when={items().length > 0}>
      <View testID="recent" class="gap-1">
        <View class="flex-row items-center px-1">
          <Text class="flex-1 text-[11px] font-semibold text-muted-foreground">{t("recent.title")}</Text>
          <View role="button" testID="recent-clear" accessibilityLabel={t("recent.clear")} onPress={clearRecent} class="rounded px-1.5 hover:bg-accent">
            <Text class="text-[11px] text-muted-foreground">{t("recent.clear")}</Text>
          </View>
        </View>
        <Each of={items()}>
          {(r, i) => (
            <View
              role="button"
              testID={`recent-${i()}`}
              accessibilityLabel={r().location}
              onPress={() => {
                props.onPick?.();
                reopen(r());
              }}
              class="h-8 flex-row items-center gap-2 rounded-md px-2 hover:bg-accent"
            >
              <Text class="w-[140px] text-[13px] font-medium text-foreground" numberOfLines={1}>{r().label}</Text>
              <View class="rounded border border-border bg-muted px-1.5 py-0.5">
                <Text class="text-[10px] font-medium text-muted-foreground">{r().format || t(`recent.kind.${r().kind}`)}</Text>
              </View>
              <Text class="flex-1 font-mono text-[11px] text-muted-foreground" numberOfLines={1}>{r().location}</Text>
            </View>
          )}
        </Each>
      </View>
    </If>
  );
}
