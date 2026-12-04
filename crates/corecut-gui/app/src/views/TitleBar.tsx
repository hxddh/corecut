// The window's own title bar: views, progress with cancel, the menu bar.
import { Text, View } from "nsh";
import { signal } from "nsh";
import { Input, MenuBar, Popover } from "nsh/base";
import { currentWindow } from "nsh/desktop";
import { t } from "nsh/i18n";
import { cancelAll, busy, copyText, show, state, switcherOpen } from "../store";
import type { ViewName } from "../types";
import { IS_MAC, keys, Segmented } from "../ui";
import { openLocation, RecentList } from "./Recent";

// The order of an investigation: what is wrong, where, who wrote it, what a
// rewrite buys, then the before/after check.
const VIEWS: ViewName[] = ["overview", "skyline", "forensics", "simulator", "diff"];

/** The source, pressed (or mod+K): open another dataset from anywhere. */
function QuickSwitch() {
  const typed = signal("");
  const go = () => {
    const l = typed();
    switcherOpen.set(false);
    typed.set("");
    openLocation(l);
  };
  return (
    <Popover
      open={switcherOpen()}
      onOpenChange={({ open }: { open: boolean }) => switcherOpen.set(open)}
      align="start"
      offset={4}
      popupClass="w-[560px] gap-2 rounded-lg border border-border bg-popover p-2 shadow-lg"
      trigger={
        <View role="button" testID="source" accessibilityLabel={t("switch.title")} class="h-7 max-w-[360px] flex-row items-center gap-1.5 rounded-md px-2 hover:bg-accent">
          <Text class="text-[12px] text-muted-foreground" numberOfLines={1}>{state().source ?? t("switch.open")}</Text>
          <Text class="text-[10px] text-muted-foreground">{keys("mod+k")}</Text>
        </View>
      }
    >
      <View class="flex-row items-center gap-2">
        <Input
          testID="switch-input"
          placeholder={t("switch.placeholder")}
          value={typed()}
          onChange={(e: { value: string }) => typed.set(e.value)}
          onSubmit={go}
          class="h-8 flex-1 rounded-md border border-input bg-background px-2 text-[13px]"
        />
        <If when={state().source}>
          <View role="button" testID="switch-copy" onPress={() => void copyText(state().source ?? "")} class="h-8 justify-center rounded-md border border-border px-2.5 hover:bg-accent">
            <Text class="text-[12px] text-foreground">{t("switch.copy")}</Text>
          </View>
        </If>
      </View>
      <RecentList onPick={() => switcherOpen.set(false)} />
    </Popover>
  );
}

export function TitleBar() {
  const win = currentWindow();
  const bar = () => win.titleBar();
  return (
    <View
      desktop={{ windowDrag: true }}
      class="flex-row items-center gap-3 border-b border-border bg-background"
      style={{ height: bar().height || 40, paddingLeft: bar().left + 12, paddingRight: bar().right + 8 }}
    >
      <View class="flex-1 flex-row items-center gap-2">
        <Text class="text-[13px] font-semibold text-foreground">Corecut</Text>
        <QuickSwitch />
      </View>
      <Segmented
        testID="views"
        items={VIEWS.map((v) => ({ value: v, label: t(`tab.${v}`), testID: `tab-${v}` }))}
        value={state().view}
        onChange={(v) => show(v)}
      />
      <View class="flex-1 flex-row items-center justify-end gap-3">
      <If when={busy().length > 0}>
        <View testID="busy" class="flex-row items-center gap-2">
          <Text class="text-[12px] text-muted-foreground" numberOfLines={1}>{busy().map((b) => t("busy.requests", { label: t(`busy.${b.phase ?? b.kind}`), n: b.requests })).join(" · ")}</Text>
          <View role="button" testID="cancel" accessibilityLabel={t("common.cancel")} onPress={cancelAll} class="h-6 justify-center rounded-md border border-border px-2 hover:bg-accent">
            <Text class="text-[11px] text-foreground">{t("common.cancel")}</Text>
          </View>
        </View>
      </If>
      <If when={!IS_MAC}>
      <MenuBar
        titleClass="h-7 justify-center rounded-md px-2.5 text-[13px] hover:bg-accent aria-expanded:bg-accent"
        popupClass="min-w-[220px] rounded-lg border border-border bg-popover p-1 shadow-lg"
        itemClass="h-[26px] gap-2 rounded-md px-2 text-[13px] hover:bg-accent focus:bg-accent disabled:opacity-50"
        checkClass="w-3.5"
        shortcutClass="text-xs text-muted-foreground"
        separatorClass="mx-1 my-1 h-px bg-border"
      />
      </If>
      </View>
    </View>
  );
}
