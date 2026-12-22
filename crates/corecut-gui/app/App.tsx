// Corecut workbench: one window — a title bar with the dataset, its scope and
// the toolbar; a sidebar of pages in the order of an investigation; the page;
// and the evidence pane below it. Settings live in a window of their own.
import { computed, effect, keymap, mount, Notifications, setColorScheme, setTheme, signal, Text, untracked, View } from "nsh";
import type { JSX } from "nsh";
import { AlertDialog, ResizablePanel, ResizablePanelGroup, SplitView } from "nsh/base";
import { Application, currentWindow, focusedWindow, Menu } from "nsh/desktop";
import { setLocale, t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import * as I from "./src/icons";
import { applyTextScale, clearRecent, keptScan, loadPrefs, prefs, remember, updatePrefs, type Appearance, type Language } from "./src/prefs";
import { exportReport } from "./src/report";
import { History } from "./src/views/History";
import { reopen } from "./src/views/Recent";
import { openRules } from "./src/views/Rules";
import { scopeTitle } from "./src/views/ScopeMenu";
import { applySaved, cancelAll, scanUri, copyText, drawerOpen, errorText, findOpen, openSettings, refresh, rescanAndCompare, run, saltPath, scanOptions, scanOptionsJson, settingsRequest, show, sidebarOpen, state, switcherOpen, toast } from "./src/store";
import { PAPER } from "./src/themes";
import { Btn, Icon, IS_MAC, TYPE } from "./src/ui";
import { loadKeymap, onAction, pageAction, shortcutOf, type ActionName } from "./src/keys";
import type { ViewName } from "./src/types";
import { ColumnsPage } from "./src/views/ColumnsPage";
import { Diff } from "./src/views/Diff";
import { Drawer, runDrawerQuery } from "./src/views/Drawer";
import { Empty } from "./src/views/Empty";
import { Findings } from "./src/views/Findings";
import { Forensics } from "./src/views/Forensics";
import { Overview } from "./src/views/Overview";
import { Partitions } from "./src/views/Partitions";
import { openSettingsWindow } from "./src/views/Settings";
import { Sheet } from "./src/windows";
import { Sidebar, visiblePages } from "./src/views/Sidebar";
import { Simulator } from "./src/views/Simulator";
import { Skyline } from "./src/views/Skyline";
import { WindowBar } from "./src/views/TitleBar";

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

let layoutTimer: number | undefined;

/** Set once the stored preferences are applied. */
const restored = signal(false);
let prefsReady: Promise<void> = Promise.resolve();

/**
 * Preferences from the last launch: appearance, language, connection. What
 * changes is kept only once they are applied, so that defaults never
 * overwrite them; datasets opened at launch wait for them too.
 */
function restorePrefs() {
  prefsReady = loadPrefs().then((p) => {
    if (p.appearance !== "system") setAppearance(p.appearance, false);
    if (p.language !== "system") setLanguage(p.language, false);
    applyTextScale(p.textScale);
    if (Object.keys(p.scan).length > 0) scanOptions.set({ ...scanOptions(), ...p.scan });
    if (p.layout) {
      sidebarWidth.set(Math.min(320, Math.max(176, p.layout.sidebarWidth)));
      sidebarOpen.set(p.layout.sidebarOpen);
      evidenceHeight.set(Math.max(140, p.layout.evidenceHeight));
    }
    restored.set(true);
  });
  // Keep the layout as the user leaves it (a drag ends in one change).
  effect(() => {
    if (!restored()) return;
    const layout = { sidebarWidth: Math.round(sidebarWidth()), sidebarOpen: sidebarOpen(), evidenceHeight: Math.round(evidenceHeight()) };
    if (JSON.stringify(layout) === JSON.stringify(prefs().layout)) return;
    // Written once the drag settles, not at every step of it.
    if (layoutTimer !== undefined) clearTimeout(layoutTimer);
    layoutTimer = setTimeout(() => {
      layoutTimer = undefined;
      updatePrefs((p) => ({ ...p, layout }));
    }, 400);
  });
  // Keep the connection settings of every scan.
  effect(() => {
    if (!restored()) return;
    const kept = keptScan(scanOptions());
    if (JSON.stringify(kept) !== JSON.stringify(prefs().scan)) updatePrefs((p) => ({ ...p, scan: kept }));
  });
  // Remember every dataset that opens.
  let last = "";
  effect(() => {
    if (!restored()) return;
    const s = state();
    const src = s.source;
    if (!src || !s.dataset || src === last) return;
    last = src;
    const kind = !s.can_rescan ? "archive" : /^[a-z][a-z0-9+.-]*:\/\//i.test(src) ? "uri" : "folder";
    remember(src, kind, s.dataset.dataset.format);
  });
  // Judge every table that opens by the queries and query keys kept for it.
  effect(() => {
    if (!restored() || (!state().dataset && !state().diff)) return;
    untracked(() => applySaved());
  });
}

/** Opens `paths` with the stored scan settings (once they are applied). */
const openWithPrefs = (paths: string[]) => void prefsReady.then(() => run(Corecut.openPaths(paths, scanOptionsJson())));

const open = () => void run(Corecut.pickArchive());
const rescan = () => void run(Corecut.rescan(scanOptionsJson()));
const close = () => {
  Corecut.close();
  drawerOpen.set(false);
  refresh();
};
const scanFolder = () => void run(Corecut.pickFolder(scanOptionsJson()));
const compare = () => void run(Corecut.pickDiff());
const hasContent = () => state().dataset !== null || state().diff !== null || state().view === "diff";

/** About Corecut, where the platform has no panel of its own. */
function about() {
  void AlertDialog.show({
    title: `Corecut ${Corecut.version()}`,
    description: t("about.text"),
    actions: [{ label: t("common.ok"), id: "ok", role: "default" }],
  });
}

/** Close the dataset only when the main window has the focus (or none does):
 * from Settings, the shortcut closes Settings, not the dataset behind it. */
function closeInMain() {
  const w = focusedWindow();
  if (w === null || w.main) close();
}

function menus() {
  // What the menus show of the state, each apart: setting the menus closes an
  // open submenu, so a job's progress alone must not.
  const hasData = computed(() => state().dataset !== null);
  const hasAny = computed(() => hasData() || state().diff !== null);
  const content = computed(hasContent);
  const canRescan = computed(() => state().can_rescan);
  const view = computed(() => state().view);
  const pages = computed(() => JSON.stringify(visiblePages().map((p) => [p.view, p.label()])));
  const recent = computed(() => prefs().recent);
  effect(() => {
    const has = hasData();
    const open_ = hasAny();
    const settings = { label: t("menu.settings"), shortcut: shortcutOf("corecut::Settings"), onSelect: () => openSettings() };
    Menu.setApplicationMenu([
      IS_MAC && {
        label: "Corecut",
        submenu: [{ role: "about" }, { type: "separator" }, settings, { type: "separator" }, { role: "hide" }, { role: "hideOthers" }, { role: "showAll" }, { type: "separator" }, { role: "quit" }],
      },
      {
        label: t("menu.file"),
        submenu: [
          { label: t("menu.open"), shortcut: shortcutOf("corecut::Open"), onSelect: open },
          { label: t("menu.openLocation"), shortcut: shortcutOf("corecut::OpenLocation"), onSelect: () => switcherOpen.set(true) },
          {
            label: t("menu.openRecent"),
            submenu: [
              ...recent().map((r) => ({ label: r.label, onSelect: () => reopen(r) })),
              recent().length > 0 && { type: "separator" as const },
              { label: t("menu.clearRecent"), disabled: recent().length === 0, onSelect: clearRecent },
            ],
          },
          { label: t("menu.scanFolder"), shortcut: shortcutOf("corecut::ScanFolder"), onSelect: scanFolder },
          { type: "separator" },
          { label: t("menu.compare"), shortcut: shortcutOf("corecut::Compare"), onSelect: compare },
          { label: t("menu.rescan"), shortcut: shortcutOf("corecut::Rescan"), disabled: !canRescan(), onSelect: rescan },
          { label: t("menu.rescanCompare"), shortcut: shortcutOf("corecut::RescanCompare"), disabled: !canRescan(), onSelect: rescanAndCompare },
          { type: "separator" },
          { label: t("menu.export"), disabled: !has, onSelect: () => void run(Corecut.export(false, "")) },
          { label: t("menu.exportRedacted"), disabled: !has, onSelect: () => void run(Corecut.export(true, saltPath())) },
          {
            label: t("menu.exportReport"),
            disabled: !has,
            submenu: [
              { label: t("menu.reportHtml"), onSelect: () => void exportReport("html", scopeLabel()) },
              { label: t("menu.reportMd"), onSelect: () => void exportReport("md", scopeLabel()) },
            ],
          },
          { type: "separator" },
          { label: t("menu.close"), shortcut: shortcutOf("corecut::Close"), disabled: !open_, onSelect: closeInMain },
          { role: "close" },
          !IS_MAC && { type: "separator" },
          !IS_MAC && settings,
          !IS_MAC && { type: "separator" },
          !IS_MAC && { role: "quit" },
        ],
      },
      {
        label: t("menu.edit"),
        submenu: [
          { role: "undo" },
          { role: "redo" },
          { type: "separator" },
          { role: "cut" },
          { role: "copy" },
          { role: "paste" },
          { role: "selectAll" },
          { type: "separator" },
          { label: t("menu.find"), shortcut: shortcutOf("corecut::Find"), disabled: !has, onSelect: openFind },
        ],
      },
      {
        label: t("menu.view"),
        submenu: [
          ...(JSON.parse(pages()) as [ReturnType<typeof view>, string][]).map(([v, label], i) => ({
            label,
            shortcut: pageAction(i) ? shortcutOf(pageAction(i)!) : undefined,
            checked: view() === v,
            disabled: !has && v !== "diff",
            onSelect: () => show(v),
          })),
          { type: "separator" },
          { label: sidebarOpen() ? t("menu.hideSidebar") : t("menu.showSidebar"), shortcut: shortcutOf("corecut::ToggleSidebar"), disabled: !content(), onSelect: () => sidebarOpen.update((o) => !o) },
          { label: t("menu.drawer"), shortcut: shortcutOf("corecut::ToggleEvidence"), checked: drawerOpen(), disabled: !has, onSelect: () => drawerOpen.update((o) => !o) },
          { type: "separator" },
          { role: "toggleFullScreen" },
        ],
      },
      {
        label: t("menu.window"),
        submenu: [{ role: "minimize" }, { role: "zoom" }],
      },
      {
        label: t("menu.help"),
        submenu: [{ label: t("menu.rules"), onSelect: openRules }, !IS_MAC && { type: "separator" as const }, !IS_MAC && { label: t("menu.about"), onSelect: about }],
      },
    ]);
  });
}

/** Find in the evidence pane (mod+F): opens it when a dataset is open. */
function openFind() {
  if (state().dataset === null) return;
  drawerOpen.set(true);
  findOpen.set(true);
}

/** The Dock's menu on macOS: the datasets opened last, reopened in one choice. */
function dockMenu() {
  effect(() => {
    const recent = prefs().recent.slice(0, 8);
    try {
      Menu.setDockMenu(recent.length > 0 ? recent.map((r) => ({ label: r.label, onSelect: () => reopen(r) })) : null);
    } catch {
      // No Dock (other platforms do nothing; tests).
    }
  });
}

function shortcuts() {
  // The keys come from the action keymap (`keys.ts`): menus and tooltips
  // read them back from it, so they show what runs.
  loadKeymap();
  for (let i = 0; i < 9; i++)
    onAction(pageAction(i)!, () => {
      const p = visiblePages()[i];
      if (p && (state().dataset !== null || p.view === "diff")) show(p.view);
    });
  const actions: [ActionName, () => unknown][] = [
    ["corecut::ToggleEvidence", () => state().dataset !== null && drawerOpen.update((o) => !o)],
    ["corecut::Settings", () => openSettings()],
    ["corecut::ToggleSidebar", () => hasContent() && sidebarOpen.update((o) => !o)],
    ["corecut::Rescan", () => state().can_rescan && rescan()],
    ["corecut::RescanCompare", () => state().can_rescan && rescanAndCompare()],
    ["corecut::OpenLocation", () => switcherOpen.set(true)],
    ["corecut::RunQuery", () => drawerOpen() && runDrawerQuery()?.()],
    ["corecut::Close", () => (state().dataset !== null || state().diff !== null) && closeInMain()],
    ["corecut::Find", openFind],
  ];
  for (const [name, run_] of actions) onAction(name, () => void run_());
  // Esc cancels what runs; with nothing running it closes the find bar,
  // then the evidence pane.
  keymap.bind(
    "escape",
    () => {
      if (state().busy.length > 0) cancelAll();
      else if (findOpen()) findOpen.set(false);
      else drawerOpen.set(false);
    },
    { scope: "app", when: "notEditing" },
  );
  // While a job runs, Esc cancels it wherever the focus is: a focused chart
  // takes Esc to clear its hover, and would otherwise keep the job running.
  const running = computed(() => state().busy.length > 0);
  effect(() => {
    if (!running()) return;
    const unbind = keymap.bind("escape", () => cancelAll(), { scope: "app", when: "notEditing", overFocused: true });
    return unbind;
  });
}

/** The pages seen, most recent last: the mouse's back button returns
 *  through them, its forward button undoes that. */
const backStack: ViewName[] = [];
const forwardStack: ViewName[] = [];
/** The page a back or forward press is going to: reaching it is no new visit. */
let arriving: ViewName | null = null;
function followViews() {
  let last: ViewName | null = null;
  effect(() => {
    const v = state().view;
    if (last !== null && v !== last) {
      if (v === arriving) {
        arriving = null;
      } else {
        backStack.push(last);
        if (backStack.length > 50) backStack.shift();
        forwardStack.length = 0;
      }
    }
    last = v;
  });
}
function goBack(forward = false) {
  const from = forward ? forwardStack : backStack;
  const to = forward ? backStack : forwardStack;
  while (from.length > 0) {
    const v = from.pop()!;
    if (v === state().view || (state().dataset === null && v !== "diff")) continue;
    to.push(state().view);
    arriving = v;
    show(v);
    return;
  }
}

/** The error banner hidden by its ×, until another error comes. */
const dismissed = signal("");
const errorKey = () => (state().last_error ? `${state().last_error!.code}:${state().last_error!.message}` : "");

function Banners() {
  return (
    <View>
      <If when={state().last_error && !(drawerOpen() && state().drawer && !state().drawer?.result) && dismissed() !== errorKey()}>
        <View testID="error" class="flex-row items-center gap-2.5 border-b border-border bg-card px-4 py-2">
          <Icon icon={I.CircleAlert} size={15} class="text-critical" />
          <Text class="flex-1 text-[12px] text-foreground line-clamp-3 select-text">{errorText(state().last_error?.code ?? "", state().last_error?.message ?? "")}</Text>
          <Btn label={t("banner.copy")} variant="ghost" size="sm" testID="error-copy" onPress={() => void copyText(`${state().last_error?.code}: ${state().last_error?.message}`)} />
          <Btn label={t("banner.dismiss")} icon={I.X} iconOnly variant="ghost" size="sm" testID="error-dismiss" onPress={() => dismissed.set(errorKey())} />
        </View>
      </If>
      <If when={state().partial && state().dataset}>
        <View testID="partial" class="flex-row items-center gap-2.5 border-b border-border bg-card px-4 py-2">
          <Icon icon={I.Info} size={15} class="text-medium" />
          <Text class="flex-1 text-[12px] text-foreground">{t("banner.partial")}</Text>
          <Btn label={t("banner.budget")} variant="ghost" size="sm" testID="partial-settings" onPress={() => openSettings("scanning")} />
        </View>
      </If>
      <If when={state().dry_run && state().dataset}>
        <View testID="dry-run-banner" class="flex-row items-center gap-2.5 border-b border-border bg-card px-4 py-2">
          <Icon icon={I.Gauge} size={15} class="text-muted-foreground" />
          <Text class="flex-1 text-[12px] text-foreground line-clamp-1">{t("banner.dryRun", { source: state().dry_run?.source ?? "", files: state().dry_run?.estimate.files_to_probe ?? 0, requests: state().dry_run?.estimate.estimated_requests ?? 0 })}</Text>
        </View>
      </If>
    </View>
  );
}

function Page() {
  return (
    <View class="flex-1 bg-background">
      <If when={state().view === "overview" && state().dataset}><Overview /></If>
      <If when={state().view === "findings" && state().dataset}><Findings /></If>
      <If when={state().view === "columns" && state().dataset}><ColumnsPage /></If>
      <If when={state().view === "partitions" && state().dataset}><Partitions /></If>
      <If when={state().view === "skyline" && state().dataset}><Skyline /></If>
      <If when={state().view === "forensics" && state().dataset}><Forensics /></If>
      <If when={state().view === "simulator" && state().dataset}><Simulator /></If>
      <If when={state().view === "diff"}><Diff /></If>
      <If when={state().view === "history" && state().dataset}><History /></If>
    </View>
  );
}

/** The page over the evidence pane. */
function MainColumn() {
  return (
    <ResizablePanelGroup axis="vertical" class="flex-1" handleClass="h-px bg-border" handleAccessibilityLabel={t("drawer.resize")}>
      <ResizablePanel minSize={240}>
        <Page />
      </ResizablePanel>
      <ResizablePanel size={evidenceHeight()} minSize={140} fixed visible={drawerOpen() && state().dataset !== null} onResize={(e: { size: number }) => evidenceHeight.set(e.size)}>
        <Drawer />
      </ResizablePanel>
    </ResizablePanelGroup>
  );
}

/** Windows and Linux: the sidebar a panel the user resizes, in the app's own colors. */
function PanelLayout(props: { main: JSX.Element }) {
  return (
    <ResizablePanelGroup axis="horizontal" class="flex-1" handleClass="w-px bg-border" handleAccessibilityLabel={t("bar.sidebarResize")}>
      <ResizablePanel size={sidebarWidth()} minSize={176} maxSize={320} fixed visible={sidebarOpen()} onResize={(e: { size: number }) => sidebarWidth.set(e.size)}>
        <Sidebar />
      </ResizablePanel>
      <ResizablePanel minSize={600}>{props.main}</ResizablePanel>
    </ResizablePanelGroup>
  );
}

/** macOS: a source list, the split view's sidebar column between its
 *  minimum, ideal and maximum widths, drawn in the system's sidebar
 *  material (the desktop shows through it, as in Finder and Mail). */
function SourceListLayout(props: { main: JSX.Element }) {
  return (
    <SplitView
      testID="split"
      class="flex-1"
      sidebarWidth={{ min: 176, ideal: sidebarWidth(), max: 320 }}
      columnVisibility={sidebarOpen() ? "all" : "detailOnly"}
      onColumnVisibilityChange={(e: { columnVisibility: string }) => sidebarOpen.set(e.columnVisibility !== "detailOnly")}
      sidebar={
        <View class="flex-1" macos={{ backdrop: { material: "sidebar", blending: "behindWindow", state: "followsWindowActiveState" } }}>
          <Sidebar sourceList />
        </View>
      }
      detail={<View class="flex-1 bg-background">{props.main}</View>}
    />
  );
}

/** The evidence pane's height and the sidebar's width, as the user dragged them. */
const evidenceHeight = signal(300);
const sidebarWidth = signal(208);

/** The scope in words, for a report ("" for the whole table). */
const scopeLabel = () => (state().scope.kind === "all" ? "" : scopeTitle(state().scope));

/** What runs shows on the taskbar button or the Dock's icon; a long job
 *  that ends while the app is in the background says so. */
function progress() {
  const win = currentWindow();
  const started = new Map<string, { label: string; at: number }>();
  effect(() => {
    const running = state().busy.filter((b) => b.kind !== "scope" && b.kind !== "sql");
    try {
      win.set({ progress: running.length > 0 ? { state: "indeterminate" } : null });
    } catch {
      // No taskbar (tests, the web).
    }
    const now = Date.now();
    for (const b of running) if (!started.has(b.kind)) started.set(b.kind, { label: b.label, at: now });
    for (const [kind, job] of [...started]) {
      if (running.some((b) => b.kind === kind)) continue;
      started.delete(kind);
      if (now - job.at < LONG_JOB_MS || focusedWindow() !== null) continue;
      const failed = state().last_error !== null;
      void notifyDone(failed ? t("notify.failed") : t("notify.done"), job.label);
      try {
        win.requestAttention({ critical: failed });
      } catch {
        // No Dock or taskbar.
      }
    }
  });
}

/** One app on Windows and Linux too: a second launch (a .corecut opened
 *  from a file manager) hands its files to this window and brings it
 *  forward; the Dock's reopen shows the window; quitting while a scan runs
 *  asks first. */
function lifecycle() {
  const win = currentWindow();
  Application.on("secondInstance", (e: { args: string[]; cwd: string }) => {
    // Untrusted arguments: only paths, never options.
    const paths = e.args.filter((a) => a && !a.startsWith("-")).map((a) => (/^([a-z]:[\\/]|[\\/])/i.test(a) || !e.cwd ? a : `${e.cwd.replace(/[\\/]$/, "")}/${a}`));
    if (paths.length > 0) openWithPrefs(paths);
    try {
      win.focus();
    } catch {
      // No window to bring forward (tests).
    }
  });
  Application.on("reopen", () => {
    try {
      win.focus();
    } catch {
      // Headless.
    }
  });
  Application.on("quitRequest", () => {
    const scanning = state().busy.some((b) => b.kind !== "scope" && b.kind !== "sql");
    if (!scanning) {
      Application.quit();
      return;
    }
    void AlertDialog.show({
      title: t("quit.title"),
      description: t("quit.busy"),
      actions: [
        { label: t("quit.keep"), id: "keep", role: "cancel" },
        { label: t("quit.quit"), id: "quit", role: "destructive" },
      ],
    }).then((r) => {
      if (r.action === "quit") Application.quit();
      else Application.cancelQuitRequest();
    });
  });
}

/** A job longer than this is worth a notification when it ends unseen. */
const LONG_JOB_MS = 10_000;

async function notifyDone(title: string, body: string) {
  try {
    let p = await Notifications.permission();
    if (p === "default") p = await Notifications.requestPermission();
    if (p === "granted") await Notifications.show({ id: "corecut-job", title, body });
  } catch {
    // Notifications are optional.
  }
}

function Workbench() {
  const dragging = signal(false);
  const settings = { appearance, setAppearance: (a: Appearance) => setAppearance(a), language, setLanguage: (l: Language) => setLanguage(l) };
  // Settings: a window of their own on the desktops, a sheet elsewhere.
  let seen = settingsRequest();
  effect(() => {
    const n = settingsRequest();
    if (n === seen) return;
    seen = n;
    openSettingsWindow(settings);
  });
  menus();
  dockMenu();
  shortcuts();
  followViews();
  progress();
  restorePrefs();
  // .corecut files opened from the Finder, Explorer or a file manager.
  Application.on("openFiles", (files: { paths: string[] }) => openWithPrefs(files.paths));
  lifecycle();
  const initial = Corecut.initialPaths();
  if (initial.length > 0) openWithPrefs(initial);
  refresh();
  return (
    <View
      testID="workbench"
      class="flex-1 bg-background"
      onAuxClick={(e: { button: string }) => {
        if (e.button === "back") goBack();
        else if (e.button === "forward") goBack(true);
      }}
      onFileDragEnter={() => dragging.set(true)}
      onFileDragLeave={() => dragging.set(false)}
      onFileDrop={(e: { uris: string[]; links?: string[] }) => {
        dragging.set(false);
        if (e.uris.length > 0) {
          void run(Corecut.openPaths(e.uris, scanOptionsJson()));
        } else if (e.links && e.links.length > 0) {
          // A link dragged from a browser (an object store's console, a
          // catalog's table page): scanned as a location, as if typed.
          void scanUri(e.links[0]);
        }
      }}
    >
      <WindowBar />
      <Banners />
      <If when={hasContent()} else={<Empty dragging={dragging()} />}>
        <If when={IS_MAC} else={<PanelLayout main={<MainColumn />} />}>
          <SourceListLayout main={<MainColumn />} />
        </If>
        <If when={dragging()}>
          <View class="absolute inset-0 items-center justify-center bg-background/80">
            <View class="items-center gap-2 rounded-2xl border-2 border-dashed border-primary px-10 py-8">
              <Icon icon={I.FolderOpen} size={24} class="text-foreground" />
              <Text class="text-[14px] font-medium text-foreground">{t("empty.dropNow")}</Text>
            </View>
          </View>
        </If>
      </If>
      <If when={toast()}>
        {(tst) => (
          <View testID="toast" role="status" accessibilityLabel={tst().message} class="absolute bottom-6 self-center max-w-[560px] flex-row items-center gap-2 rounded-full bg-foreground py-1.5 pl-4 pr-1.5 shadow-xl">
            <Text class={`flex-1 ${TYPE.caption} text-background line-clamp-2`}>{tst().message}</Text>
            <If when={tst().action}>
              {(a) => (
                <View role="button" focusable testID="toast-action" accessibilityLabel={a().label} onPress={() => { toast.set(null); a().run(); }} class="h-6 justify-center rounded-full bg-background/15 px-2.5 hover:bg-background/25">
                  <Text class={`${TYPE.caption} font-medium text-background`}>{a().label}</Text>
                </View>
              )}
            </If>
            <View role="button" focusable testID="toast-dismiss" accessibilityLabel={t("banner.dismiss")} onPress={() => toast.set(null)} class="size-6 items-center justify-center rounded-full hover:bg-background/15">
              <Icon icon={I.X} size={12} class="text-background" />
            </View>
          </View>
        )}
      </If>
      <Sheet />
    </View>
  );
}

// A plain root: the implicit main window nsh.json's `window` describes (a
// root declaring `<Window>`s would not get it). Settings open with
// `Window.open` (`capabilities.windows`).
// The stored appearance and language apply before the first paint (no flash
// of the wrong theme); a slow or broken store never holds the window back.
void Promise.race([loadPrefs(), new Promise((r) => setTimeout(r, 150))]).then(() => {
  const p = prefs();
  if (p.appearance !== "system") setAppearance(p.appearance, false);
  if (p.language !== "system") setLanguage(p.language, false);
  applyTextScale(p.textScale);
  mount(() => <Workbench />);
});
