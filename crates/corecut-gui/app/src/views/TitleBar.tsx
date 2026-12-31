// The window's title bar: the dataset (a switcher), the scope, what runs,
// the toolbar's actions and, off macOS, the menu bar.
import { signal, Text, View } from "nsh";
import { Input, MenuBar, Popover, TitleBar as Bar } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { baseName } from "../format";
import * as I from "../icons";
import { busy, cancelAll, copyText, dataset, diffReport, drawerOpen, rescanAndCompare, run, scanOptionsJson, sidebarOpen, state, switcherOpen } from "../store";
import { Btn, IS_MAC, Icon, INPUT, tip, spin, FOCUS_RING, PLAIN } from "../ui";
import { openLocation, RecentList } from "./Recent";
import { ScopeMenu } from "./ScopeMenu";

/** The icon of a source: a snapshot, a folder, an object store. */
export function sourceIcon(source: string | null, canRescan: boolean): string {
  if (!source) return I.Database;
  if (!canRescan) return I.FileArchive;
  return /^[a-z][a-z0-9+.-]*:\/\//i.test(source) && !source.toLowerCase().startsWith("file:") ? I.Cloud : I.FolderOpen;
}

/** The dataset's name, pressed (or mod+K): open another one from anywhere. */
function DatasetSwitch() {
  const typed = signal("");
  const go = () => {
    const l = typed();
    switcherOpen.set(false);
    typed.set("");
    openLocation(l);
  };
  const title = () => {
    const s = state();
    if (s.source) return baseName(s.source);
    if (s.diff) return t("bar.comparison");
    return "Corecut";
  };
  return (
    <Popover
      open={switcherOpen()}
      onOpenChange={({ open }: { open: boolean }) => switcherOpen.set(open)}
      align="start"
      offset={6}
      popupClass="w-[560px] gap-2 rounded-xl border border-border bg-popover p-3 shadow-xl"
      trigger={
        <View
          role="button" focusable focusVisibleStyle={FOCUS_RING()}
          testID="source"
          accessibilityLabel={t("switch.title")}
          tooltip={tip(state().source ?? t("switch.title"), "corecut::OpenLocation")}
          class="h-7 max-w-[340px] flex-row items-center gap-2 rounded-md px-2 hover:bg-accent"
        >
          <Icon icon={sourceIcon(state().source, state().can_rescan)} size={15} class="text-muted-foreground" />
          <Text testID="source-name" class="shrink text-[13px] font-semibold text-foreground line-clamp-1">{title()}</Text>
          <Icon icon={I.ChevronDown} size={13} class="text-muted-foreground" />
        </View>
      }
    >
      <View class="flex-row items-center gap-2">
        <Input
          {...PLAIN}
          testID="switch-input"
          placeholder={t("switch.placeholder")}
          value={typed()}
          onChange={(e: { value: string }) => typed.set(e.value)}
          onSubmit={go}
          class={`flex-1 ${INPUT}`}
        />
        <Btn label={t("switch.go")} variant="primary" testID="switch-go" disabled={typed().trim() === ""} onPress={go} />
      </View>
      <View class="flex-row flex-wrap items-center gap-1">
        <Btn label={t("menu.open")} icon={I.FileArchive} variant="ghost" size="sm" testID="switch-open" onPress={() => { switcherOpen.set(false); void run(Corecut.pickArchive()); }} />
        <Btn label={t("menu.scanFolder")} icon={I.FolderOpen} variant="ghost" size="sm" testID="switch-folder" onPress={() => { switcherOpen.set(false); void run(Corecut.pickFolder(scanOptionsJson())); }} />
        <View class="flex-1" />
        <If when={state().source}>
          <Btn label={t("switch.copy")} icon={I.Copy} variant="ghost" size="sm" testID="switch-copy" onPress={() => void copyText(state().source ?? "")} />
        </If>
      </View>
      <RecentList onPick={() => switcherOpen.set(false)} />
    </Popover>
  );
}

/** What runs, with Cancel (Esc). */
function Activity() {
  const label = () => busy().map((b) => t("busy.requests", { label: t(`busy.${b.phase ?? b.kind}` as "busy.load"), n: b.requests })).join(" · ");
  return (
    <If when={busy().length > 0}>
      <View testID="busy" role="status" accessibilityLabel={label()} class="flex-row items-center gap-2 rounded-md bg-muted py-0.5 pl-2 pr-0.5">
        <Icon icon={I.RefreshCw} size={13} class={`${spin()} text-muted-foreground`} />
        <Text class="max-w-[260px] text-[12px] text-muted-foreground line-clamp-1">{label()}</Text>
        <Btn label={t("common.cancel")} size="sm" variant="ghost" testID="cancel" shortcut="corecut::Cancel" onPress={cancelAll} />
      </View>
    </If>
  );
}

export function WindowBar() {
  const has = () => dataset() !== null;
  const content = () => has() || diffReport() !== null || state().view === "diff";
  return (
    <Bar testID="titlebar" class="border-b border-border bg-titlebar">
      <View class="flex-1 flex-row items-center gap-1.5 px-2">
      {/* Windows and Linux: the menus at the left, where their apps keep them. */}
      <If when={!IS_MAC}>
        <MenuBar
          titleClass="h-7 justify-center rounded-md px-2.5 text-[13px] text-foreground hover:bg-accent aria-expanded:bg-accent"
          popupClass="min-w-[240px] rounded-lg border border-border bg-popover p-1 shadow-lg"
          itemClass="h-[26px] gap-2 rounded-md px-2 text-[13px] text-foreground hover:bg-accent focus:bg-accent disabled:opacity-40"
          checkClass="w-3.5 text-foreground"
          shortcutClass="text-[12px] text-muted-foreground"
          separatorClass="mx-1 my-1 h-px bg-border"
        />
        <View class="mx-1 h-5 w-px bg-border" />
      </If>
      <If when={content()}>
        <Btn label={t("bar.sidebar")} icon={I.PanelLeft} iconOnly variant="ghost" size="sm" testID="sidebar-toggle" shortcut="corecut::ToggleSidebar" selected={false} onPress={() => sidebarOpen.update((o) => !o)} />
      </If>
      <DatasetSwitch />
      <If when={has()}>
        <ScopeMenu />
      </If>
      <View class="flex-1" />
      <Activity />
      <If when={has()}>
        <View class="flex-row items-center gap-0.5">
          <Btn label={t("menu.rescan")} icon={I.RefreshCw} iconOnly variant="ghost" size="sm" testID="rescan" shortcut="corecut::Rescan" disabled={!state().can_rescan || busy().length > 0} onPress={() => void run(Corecut.rescan(scanOptionsJson()))} />
          <Btn label={t("menu.rescanCompare")} icon={I.GitCompareArrows} iconOnly variant="ghost" size="sm" testID="rescan-compare" shortcut="corecut::RescanCompare" disabled={!state().can_rescan || busy().length > 0} onPress={rescanAndCompare} />
          <Btn label={t("menu.drawer")} icon={I.SquareTerminal} iconOnly variant="ghost" size="sm" testID="evidence-toggle" shortcut="corecut::ToggleEvidence" selected={drawerOpen()} onPress={() => drawerOpen.update((o) => !o)} />
        </View>
      </If>
      </View>
    </Bar>
  );
}

