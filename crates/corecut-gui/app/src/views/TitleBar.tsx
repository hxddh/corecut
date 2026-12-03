// The window's own title bar: views, progress with cancel, the menu bar.
import { Text, View } from "nsh";
import { MenuBar } from "nsh/base";
import { currentWindow } from "nsh/desktop";
import { t } from "nsh/i18n";
import { cancelAll, busy, show, state } from "../store";
import type { ViewName } from "../types";

// The order of an investigation: what is wrong, where, who wrote it, what a
// rewrite buys, then the before/after check.
const VIEWS: ViewName[] = ["overview", "skyline", "forensics", "simulator", "diff"];

export function TitleBar() {
  const win = currentWindow();
  const bar = () => win.titleBar();
  return (
    <View
      desktop={{ windowDrag: true }}
      class="flex-row items-center gap-3 border-b border-border bg-background"
      style={{ height: bar().height || 40, paddingLeft: bar().left + 12, paddingRight: bar().right + 8 }}
    >
      <Text class="text-[13px] font-semibold text-foreground">Corecut</Text>
      <Text testID="source" class="max-w-[320px] text-[12px] text-muted-foreground" numberOfLines={1}>{state().source ?? ""}</Text>
      <View class="flex-row gap-1">
        <Each of={VIEWS}>
          {(v, i) => (
            <View
              role="tab"
              testID={`tab-${v()}`}
              accessibilityLabel={t(`tab.${v()}`)}
              aria-selected={state().view === v()}
              onPress={() => show(v())}
              class={`h-7 flex-row items-center gap-1.5 rounded-md px-2.5 ${state().view === v() ? "bg-accent" : "hover:bg-accent"}`}
            >
              <Text class={`text-[12px] ${state().view === v() ? "font-medium text-foreground" : "text-muted-foreground"}`}>{t(`tab.${v()}`)}</Text>
              <Text class="text-[10px] text-muted-foreground">{`${i() + 1}`}</Text>
            </View>
          )}
        </Each>
      </View>
      <View class="flex-1" />
      <If when={busy().length > 0}>
        <View testID="busy" class="flex-row items-center gap-2">
          <Text class="text-[12px] text-muted-foreground" numberOfLines={1}>{busy().map((b) => t("busy.requests", { label: t(`busy.${b.phase ?? b.kind}`), n: b.requests })).join(" · ")}</Text>
          <View role="button" testID="cancel" accessibilityLabel={t("common.cancel")} onPress={cancelAll} class="h-6 justify-center rounded-md border border-border px-2 hover:bg-accent">
            <Text class="text-[11px] text-foreground">{t("common.cancel")}</Text>
          </View>
        </View>
      </If>
      <MenuBar
        titleClass="h-7 justify-center rounded-md px-2.5 text-[13px] hover:bg-accent aria-expanded:bg-accent"
        popupClass="min-w-[220px] rounded-lg border border-border bg-popover p-1 shadow-lg"
        itemClass="h-[26px] gap-2 rounded-md px-2 text-[13px] hover:bg-accent focus:bg-accent disabled:opacity-50"
        checkClass="w-3.5"
        shortcutClass="text-xs text-muted-foreground"
        separatorClass="mx-1 my-1 h-px bg-border"
      />
    </View>
  );
}
