// Corecut workbench: one window, five views, a scope bar, an evidence drawer.
import { effect, keymap, mount, setColorScheme, setTheme, signal, Text, View } from "nsh";
import { Menu } from "nsh/desktop";
import { setLocale, t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { loadPrefs, keptScan, prefs, remember, updatePrefs, type Appearance, type Language } from "./src/prefs";
import { cancelAll, drawerOpen, optionsOpen, refresh, rescanAndCompare, run, saltPath, scanOptions, scanOptionsJson, show, state, switcherOpen, toast } from "./src/store";
import { runDrawerQuery } from "./src/views/Drawer";
import { PAPER } from "./src/themes";
import { Diff } from "./src/views/Diff";
import { Drawer } from "./src/views/Drawer";
import { Empty } from "./src/views/Empty";
import { Forensics } from "./src/views/Forensics";
import { Overview } from "./src/views/Overview";
import { ScanOptionsPanel } from "./src/views/ScanOptions";
import { ScopeBar } from "./src/views/ScopeBar";
import { Simulator } from "./src/views/Simulator";
import { Skyline } from "./src/views/Skyline";
import { TitleBar } from "./src/views/TitleBar";

const appearance = signal<Appearance>("system");

function setAppearance(a: Appearance, keep = true) {
  appearance.set(a);
  setTheme(a === "paper" ? PAPER : null);
  setColorScheme(a === "paper" ? "light" : a);
  if (keep) updatePrefs((p) => ({ ...p, appearance: a }));
}

const language = signal<Language>("system");

function setLanguage(l: Language, keep = true) {
  language.set(l);
  setLocale(l === "system" ? null : l);
  if (keep) updatePrefs((p) => ({ ...p, language: l }));
}

/** Preferences from the last launch: appearance, language, connection. */
function restorePrefs() {
  void loadPrefs().then((p) => {
    if (p.appearance !== "system") setAppearance(p.appearance, false);
    if (p.language !== "system") setLanguage(p.language, false);
    if (Object.keys(p.scan).length > 0) scanOptions.set({ ...scanOptions(), ...p.scan });
  });
  // Keep the connection settings of every scan.
  effect(() => {
    const kept = keptScan(scanOptions());
    if (JSON.stringify(kept) !== JSON.stringify(prefs().scan)) updatePrefs((p) => ({ ...p, scan: kept }));
  });
  // Remember every dataset that opens.
  let last = "";
  effect(() => {
    const s = state();
    const src = s.source;
    if (!src || !s.dataset || src === last) return;
    last = src;
    const kind = !s.can_rescan ? "archive" : /^[a-z][a-z0-9+.-]*:\/\//i.test(src) ? "uri" : "folder";
    remember(src, kind, s.dataset.dataset.format);
  });
}
const LANGUAGES: [Language, () => string][] = [
  ["system", () => t("language.system")],
  ["en", () => "English"],
  ["zh-CN", () => "简体中文"],
];

const open = () => void run(Corecut.pickArchive());
const rescan = () => void run(Corecut.rescan(scanOptionsJson()));
const close = () => {
  Corecut.close();
  drawerOpen.set(false);
  refresh();
};
const scanFolder = () => void run(Corecut.pickFolder(scanOptionsJson()));
const compare = () => void run(Corecut.pickDiff());

function menus() {
  effect(() => {
    const has = state().dataset !== null;
    const open_ = has || state().diff !== null;
    Menu.setApplicationMenu([
      {
        label: t("menu.file"),
        submenu: [
          { label: t("menu.open"), shortcut: "mod+o", onSelect: open },
          { label: t("menu.openLocation"), shortcut: "mod+k", onSelect: () => switcherOpen.set(true) },
          { label: t("menu.scanFolder"), shortcut: "mod+shift+o", onSelect: scanFolder },
          { label: t("menu.compare"), shortcut: "mod+d", onSelect: compare },
          { label: t("menu.rescan"), shortcut: "mod+r", disabled: !state().can_rescan, onSelect: rescan },
          { label: t("menu.rescanCompare"), shortcut: "mod+shift+r", disabled: !state().can_rescan, onSelect: rescanAndCompare },
          { label: t("menu.scanOptions"), shortcut: "mod+,", checked: optionsOpen(), onSelect: () => optionsOpen.update((v) => !v) },
          { type: "separator" },
          { label: t("menu.export"), disabled: !has, onSelect: () => void run(Corecut.export(false, "")) },
          { label: t("menu.exportRedacted"), disabled: !has, onSelect: () => void run(Corecut.export(true, saltPath())) },
          { type: "separator" },
          { label: t("menu.close"), shortcut: "mod+w", disabled: !open_, onSelect: close },
        ],
      },
      {
        label: t("menu.edit"),
        submenu: [{ role: "undo" }, { role: "redo" }, { type: "separator" }, { role: "cut" }, { role: "copy" }, { role: "paste" }, { role: "selectAll" }],
      },
      {
        label: t("menu.view"),
        submenu: [
          { label: t("view.overview"), shortcut: "mod+1", checked: state().view === "overview", onSelect: () => show("overview") },
          { label: t("view.skyline"), shortcut: "mod+2", checked: state().view === "skyline", onSelect: () => show("skyline") },
          { label: t("view.forensics"), shortcut: "mod+3", checked: state().view === "forensics", onSelect: () => show("forensics") },
          { label: t("view.simulator"), shortcut: "mod+4", checked: state().view === "simulator", onSelect: () => show("simulator") },
          { label: t("view.diff"), shortcut: "mod+5", checked: state().view === "diff", onSelect: () => show("diff") },
          { type: "separator" },
          { label: t("menu.drawer"), shortcut: "mod+e", checked: drawerOpen(), onSelect: () => drawerOpen.update((o) => !o) },
          {
            label: t("menu.appearance"),
            submenu: (["system", "light", "dark", "paper"] as Appearance[]).map((a) => ({
              label: t(`appearance.${a}`),
              checked: appearance() === a,
              onSelect: () => setAppearance(a),
            })),
          },
          {
            label: t("menu.language"),
            submenu: LANGUAGES.map(([l, label]) => ({
              label: label(),
              checked: language() === l,
              onSelect: () => setLanguage(l),
            })),
          },
          { role: "toggleFullScreen" },
        ],
      },
      {
        label: t("menu.window"),
        submenu: [{ role: "minimize" }, { role: "zoom" }],
      },
    ]);
  });
}

function shortcuts() {
  keymap.bind(
    {
      "mod+1": () => show("overview"),
      "mod+2": () => show("skyline"),
      "mod+3": () => show("forensics"),
      "mod+4": () => show("simulator"),
      "mod+5": () => show("diff"),
      "mod+e": () => drawerOpen.update((o) => !o),
      "mod+,": () => optionsOpen.update((v) => !v),
      "mod+r": () => state().can_rescan && rescan(),
      "mod+shift+r": () => state().can_rescan && rescanAndCompare(),
      "mod+k": () => switcherOpen.set(true),
      "mod+enter": () => drawerOpen() && runDrawerQuery()?.(),
      "mod+w": () => (state().dataset !== null || state().diff !== null) && close(),
    },
    { scope: "app" },
  );
  // Esc cancels what runs (sampling first); with nothing running it closes the drawer.
  keymap.bind(
    "escape",
    () => {
      if (state().busy.length > 0) cancelAll();
      else if (optionsOpen()) optionsOpen.set(false);
      else drawerOpen.set(false);
    },
    { scope: "app", when: "notEditing" },
  );
}

/** The error banner hidden by its ×, until another error comes. */
const dismissed = signal("");
const errorKey = () => (state().last_error ? `${state().last_error!.code}:${state().last_error!.message}` : "");

function Workbench() {
  const dragging = signal(false);
  menus();
  shortcuts();
  restorePrefs();
  const initial = Corecut.initialPaths();
  if (initial.length > 0) void run(Corecut.openPaths(initial, scanOptionsJson()));
  refresh();
  return (
    <View
      testID="workbench"
      class="flex-1 bg-background"
      onFileDragEnter={() => dragging.set(true)}
      onFileDragLeave={() => dragging.set(false)}
      onFileDrop={(e: { uris: string[] }) => {
        dragging.set(false);
        void run(Corecut.openPaths(e.uris, scanOptionsJson()));
      }}
    >
      <TitleBar />
      <If when={state().last_error && !state().drawer && dismissed() !== errorKey()}>
        <View testID="error" class="flex-row items-center gap-3 border-b border-border bg-card py-1.5 pl-0 pr-2">
          <View class="w-1 self-stretch bg-critical" />
          <Text class="flex-1 text-[12px] text-foreground" selectable>{`${state().last_error?.code}: ${state().last_error?.message}`}</Text>
          <View role="button" testID="error-dismiss" accessibilityLabel={t("banner.dismiss")} onPress={() => dismissed.set(errorKey())} class="h-6 w-6 items-center justify-center rounded-md hover:bg-accent">
            <Text class="text-[13px] text-muted-foreground">×</Text>
          </View>
        </View>
      </If>
      <If when={state().partial && state().dataset}>
        <View testID="partial" class="flex-row items-center gap-3 border-b border-border bg-card py-1.5 pl-0 pr-4">
          <View class="w-1 self-stretch bg-medium" />
          <Text class="flex-1 text-[12px] text-foreground">{t("banner.partial")}</Text>
        </View>
      </If>
      <If when={state().dry_run && state().dataset}>
        <View testID="dry-run-banner" class="flex-row items-center gap-2 bg-secondary px-4 py-1.5">
          <Text class="flex-1 text-[12px] text-secondary-foreground" numberOfLines={1}>{t("banner.dryRun", { source: state().dry_run?.source ?? "", files: state().dry_run?.estimate.files_to_probe ?? 0, requests: state().dry_run?.estimate.estimated_requests ?? 0 })}</Text>
        </View>
      </If>
      <If when={state().dataset && state().view !== "diff"}>
        <ScopeBar />
      </If>
      <View class="flex-1">
        <If when={state().dataset || state().view === "diff"} else={<Empty dragging={dragging()} />}>
          <If when={state().view === "overview"}><Overview /></If>
          <If when={state().view === "skyline"}><Skyline /></If>
          <If when={state().view === "simulator"}><Simulator /></If>
          <If when={state().view === "diff"}><Diff /></If>
          <If when={state().view === "forensics"}><Forensics /></If>
        </If>
      </View>
      <If when={toast()}>
        {(message) => (
          <View testID="toast" role="button" onPress={() => toast.set(null)} class="absolute bottom-12 right-4 max-w-[420px] rounded-lg bg-foreground px-3 py-2 shadow-lg">
            <Text class="text-[12px] text-background">{message()}</Text>
          </View>
        )}
      </If>
      <Drawer />
      <ScanOptionsPanel />
    </View>
  );
}

// A plain root: the implicit main window nsh.json's `window` describes,
// which needs no `capabilities.windows` grant.
mount(() => <Workbench />);
