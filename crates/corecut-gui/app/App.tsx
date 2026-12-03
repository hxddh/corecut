// Corecut workbench: one window, four views, an evidence drawer.
import { effect, keymap, mount, setColorScheme, setTheme, signal, Text, View } from "nsh";
import { Menu } from "nsh/desktop";
import { Corecut } from "corecut-native";
import { cancelAll, drawerOpen, optionsOpen, refresh, run, saltPath, scanOptionsJson, show, state, toast } from "./src/store";
import { PAPER } from "./src/themes";
import { Diff } from "./src/views/Diff";
import { Drawer } from "./src/views/Drawer";
import { Empty } from "./src/views/Empty";
import { Overview } from "./src/views/Overview";
import { ScanOptionsPanel } from "./src/views/ScanOptions";
import { Simulator } from "./src/views/Simulator";
import { Skyline } from "./src/views/Skyline";
import { TitleBar } from "./src/views/TitleBar";

type Appearance = "system" | "light" | "dark" | "paper";
const appearance = signal<Appearance>("system");

function setAppearance(a: Appearance) {
  appearance.set(a);
  setTheme(a === "paper" ? PAPER : null);
  setColorScheme(a === "paper" ? "light" : a);
}

const open = () => void run(Corecut.pickArchive());
const scanFolder = () => void run(Corecut.pickFolder(scanOptionsJson()));
const compare = () => void run(Corecut.pickDiff());

function menus() {
  effect(() => {
    const has = state().dataset !== null;
    Menu.setApplicationMenu([
      {
        label: "File",
        submenu: [
          { label: "Open Snapshot…", shortcut: "mod+o", onSelect: open },
          { label: "Scan Folder…", shortcut: "mod+shift+o", onSelect: scanFolder },
          { label: "Compare Snapshots…", shortcut: "mod+d", onSelect: compare },
          { label: "Scan Options…", shortcut: "mod+,", checked: optionsOpen(), onSelect: () => optionsOpen.update((v) => !v) },
          { type: "separator" },
          { label: "Export Snapshot…", disabled: !has, onSelect: () => void run(Corecut.export(false, "")) },
          { label: "Export Redacted Snapshot…", disabled: !has, onSelect: () => void run(Corecut.export(true, saltPath())) },
        ],
      },
      {
        label: "View",
        submenu: [
          { label: "X-Ray Overview", shortcut: "mod+1", checked: state().view === "overview", onSelect: () => show("overview") },
          { label: "Zone-Map Skyline", shortcut: "mod+2", checked: state().view === "skyline", onSelect: () => show("skyline") },
          { label: "Layout Simulator", shortcut: "mod+3", checked: state().view === "simulator", onSelect: () => show("simulator") },
          { label: "Before / After", shortcut: "mod+4", checked: state().view === "diff", onSelect: () => show("diff") },
          { type: "separator" },
          { label: "Evidence Drawer", shortcut: "mod+e", checked: drawerOpen(), onSelect: () => drawerOpen.update((o) => !o) },
          {
            label: "Appearance",
            submenu: (["system", "light", "dark", "paper"] as Appearance[]).map((a) => ({
              label: a[0].toUpperCase() + a.slice(1),
              checked: appearance() === a,
              onSelect: () => setAppearance(a),
            })),
          },
          { role: "toggleFullScreen" },
        ],
      },
    ]);
  });
}

function shortcuts() {
  keymap.bind(
    {
      "mod+1": () => show("overview"),
      "mod+2": () => show("skyline"),
      "mod+3": () => show("simulator"),
      "mod+4": () => show("diff"),
      "mod+e": () => drawerOpen.update((o) => !o),
      "mod+,": () => optionsOpen.update((v) => !v),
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

function Workbench() {
  const dragging = signal(false);
  menus();
  shortcuts();
  const initial = Corecut.initialPaths();
  if (initial.length > 0) void run(Corecut.openPaths(initial));
  refresh();
  return (
    <View
      testID="workbench"
      class="flex-1 bg-background"
      onFileDragEnter={() => dragging.set(true)}
      onFileDragLeave={() => dragging.set(false)}
      onFileDrop={(e: { uris: string[] }) => {
        dragging.set(false);
        void run(Corecut.openPaths(e.uris));
      }}
    >
      <TitleBar />
      <If when={state().last_error && !state().drawer}>
        <View testID="error" class="flex-row items-center gap-2 bg-critical px-4 py-1.5">
          <Text class="flex-1 text-[12px] text-background">{`${state().last_error?.code}: ${state().last_error?.message}`}</Text>
        </View>
      </If>
      <If when={state().partial && state().dataset}>
        <View testID="partial" class="flex-row items-center gap-2 bg-medium px-4 py-1.5">
          <Text class="flex-1 text-[12px] text-background">Partial snapshot: the scan budget stopped probing early, so metrics and findings cover only the files that were read.</Text>
        </View>
      </If>
      <If when={state().dry_run && state().dataset}>
        <View testID="dry-run-banner" class="flex-row items-center gap-2 bg-secondary px-4 py-1.5">
          <Text class="flex-1 text-[12px] text-secondary-foreground" numberOfLines={1}>{`Estimate for ${state().dry_run?.source}: ${state().dry_run?.estimate.files_to_probe} files, ~${state().dry_run?.estimate.estimated_requests} requests`}</Text>
        </View>
      </If>
      <View class="flex-1">
        <If when={state().dataset || state().view === "diff"} else={<Empty dragging={dragging()} />}>
          <If when={state().view === "overview"}><Overview /></If>
          <If when={state().view === "skyline"}><Skyline /></If>
          <If when={state().view === "simulator"}><Simulator /></If>
          <If when={state().view === "diff"}><Diff /></If>
        </If>
      </View>
      <If when={toast()}>
        {(t) => (
          <View testID="toast" role="button" onPress={() => toast.set(null)} class="absolute bottom-12 right-4 rounded-lg bg-foreground px-3 py-2">
            <Text class="text-[12px] text-background">{t()}</Text>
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
