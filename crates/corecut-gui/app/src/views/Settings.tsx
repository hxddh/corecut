// Settings, in a window of their own (mod+,): General (appearance, language),
// Scanning (budget, table metadata, orphans), Connections (S3) and Privacy
// (redacted exports). Changes apply at once; every scan uses them.
import { Scroll, signal, Text, View } from "nsh";
import { Input, Tab, Tabs } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { plural } from "../i18n";
import * as I from "../icons";
import { prefs, setTextScale, TEXT_SCALES, type Appearance, type Language } from "../prefs";
import { ACTIONS, shortcutLabel, type ActionName } from "../keys";
import { saltPath, scanOptions, settingsTab, type SettingsTab } from "../store";
import { openWindow } from "../windows";
import type { ScanRequest } from "../types";
import { Btn, Field, Icon, INPUT, Picker, Segmented, SwitchRow, TYPE, PLAIN } from "../ui";
import { chooseHistoryFolder } from "./History";

function set<K extends keyof ScanRequest>(key: K, value: ScanRequest[K]) {
  scanOptions.update((o) => ({ ...o, [key]: value }));
}

/** A whole number, or null for blank or invalid input. */
function wholeOrNull(text: string): number | null {
  const n = Number(text.trim());
  return text.trim() === "" || !Number.isFinite(n) || n < 0 ? null : Math.floor(n);
}

const textOrNull = (s: string) => (s.trim() === "" ? null : s);

function Text1(props: { testID: string; value: string; placeholder?: string; onChange: (v: string) => void; mono?: boolean }) {
  return (
    <Input
      {...PLAIN}
      testID={props.testID}
      value={props.value}
      placeholder={props.placeholder ?? ""}
      onChange={(e: { value: string }) => props.onChange(e.value)}
      class={`${INPUT} ${props.mono ? "font-mono text-[12px]" : ""}`}
    />
  );
}

function Number1(props: { testID: string; value: number | null; placeholder?: string; onChange: (v: number | null) => void; unit?: string }) {
  return (
    <View class="flex-row items-center gap-2">
      <Input
        {...PLAIN}
        testID={props.testID}
        value={props.value?.toString() ?? ""}
        placeholder={props.placeholder ?? ""}
        onChange={(e: { value: string }) => props.onChange(wholeOrNull(e.value))}
        class={`w-[160px] ${INPUT} tabular-nums`}
      />
      {props.unit ? <Text class="text-[12px] text-muted-foreground">{props.unit}</Text> : null}
    </View>
  );
}

const TABS: { id: SettingsTab; icon: string }[] = [
  { id: "general", icon: I.Settings },
  { id: "scanning", icon: I.Gauge },
  { id: "connections", icon: I.Cloud },
  { id: "privacy", icon: I.FileArchive },
];

function General(props: { appearance: () => Appearance; setAppearance: (a: Appearance) => void; language: () => Language; setLanguage: (l: Language) => void }) {
  return (
    <View class="gap-6">
      <Field label={t("settings.appearance")} hint={t("settings.appearanceHint")}>
        <Segmented
          items={(["system", "light", "dark", "paper"] as Appearance[]).map((a) => ({ value: a, label: t(`appearance.${a}` as "appearance.system"), testID: `appearance-${a}` }))}
          value={props.appearance()}
          onChange={props.setAppearance}
        />
      </Field>
      <Field label={t("settings.language")}>
        <Picker
          testID="language"
          label={t("settings.language")}
          width={220}
          items={[
            { value: "system", title: t("language.system") },
            { value: "en", title: "English" },
            { value: "zh-CN", title: "简体中文" },
          ]}
          value={props.language()}
          onChange={(l) => props.setLanguage(l as Language)}
        />
      </Field>
      <Field label={t("settings.textSize")} hint={t("settings.textSizeHint")}>
        <Segmented
          testID="text-size"
          items={[
            { value: "system", label: t("textSize.system"), testID: "text-size-system" },
            ...TEXT_SCALES.filter((x) => x !== 1).map((x) => ({ value: String(x), label: `${Math.round(x * 100)}%`, testID: `text-size-${Math.round(x * 100)}` })),
          ]}
          value={String(prefs().textScale ?? "system")}
          onChange={(v) => setTextScale(v === "system" ? "system" : Number(v))}
        />
      </Field>
      <Shortcuts />
      <Text class={`${TYPE.caption} text-muted-foreground`}>{plural("settings.recent", prefs().recent.length)}</Text>
    </View>
  );
}

/** What each shortcut does and its key, read from the keymap (what runs). */
const SHORTCUTS: [ActionName, string][] = [
  ["corecut::Open", "menu.open"],
  ["corecut::OpenLocation", "menu.openLocation"],
  ["corecut::ScanFolder", "menu.scanFolder"],
  ["corecut::Compare", "menu.compare"],
  ["corecut::Rescan", "menu.rescan"],
  ["corecut::RescanCompare", "menu.rescanCompare"],
  ["corecut::ToggleSidebar", "bar.sidebar"],
  ["corecut::ToggleEvidence", "menu.drawer"],
  ["corecut::RunQuery", "drawer.run"],
  ["corecut::Find", "find.title"],
  ["corecut::Close", "menu.close"],
  ["corecut::Settings", "menu.settings"],
];

function Shortcuts() {
  const tt = t as unknown as (k: string) => string;
  return (
    <Field label={t("settings.shortcuts")}>
      <View testID="shortcuts" class="gap-0.5 rounded-lg border border-border px-3 py-1.5">
        <Each of={SHORTCUTS.filter(([a]) => a in ACTIONS)}>
          {(row) => (
            <View testID={`shortcut-${row()[0].slice("corecut::".length)}`} class="h-6 flex-row items-center gap-3">
              <Text class={`flex-1 ${TYPE.caption} text-foreground line-clamp-1`}>{tt(row()[1]).replace(/…$/, "")}</Text>
              <Text class={`${TYPE.caption} tabular-nums text-muted-foreground`}>{shortcutLabel(row()[0]) || "–"}</Text>
            </View>
          )}
        </Each>
        <View class="h-6 flex-row items-center gap-3">
          <Text class={`flex-1 ${TYPE.caption} text-foreground`}>{t("settings.pagesShortcut")}</Text>
          <Text class={`${TYPE.caption} tabular-nums text-muted-foreground`}>{`${shortcutLabel("corecut::Page1")} – ${shortcutLabel("corecut::Page9")}`}</Text>
        </View>
      </View>
    </Field>
  );
}

function Scanning() {
  const o = () => scanOptions();
  const rewritesDraft = signal(o().rewrite_prefixes.join(", "));
  const parseRewrites = (v: string) =>
    v
      .split(",")
      .map((x) => x.trim())
      .filter((x) => x !== "");
  const rewritesValue = () => {
    const joined = o().rewrite_prefixes.join(", ");
    if (parseRewrites(rewritesDraft()).join(", ") !== joined) {
      rewritesDraft.set(joined);
    }
    return rewritesDraft();
  };
  return (
    <View class="gap-6">
      <Field label={t("opt.budget")} hint={t("opt.budgetHint")}>
        <View class="flex-row gap-4">
          <View class="gap-1">
            <Text class="text-[12px] text-muted-foreground">{t("opt.maxRequests")}</Text>
            <Number1 testID="opt-max-requests" placeholder={t("opt.unlimited")} value={o().max_requests} onChange={(v) => set("max_requests", v)} />
          </View>
          <View class="gap-1">
            <Text class="text-[12px] text-muted-foreground">{t("opt.maxMb")}</Text>
            <Number1 testID="opt-max-mb" placeholder={t("opt.unlimited")} value={o().max_transfer_mb} onChange={(v) => set("max_transfer_mb", v)} unit="MiB" />
          </View>
        </View>
      </Field>
      <Field label={t("opt.history")} hint={t("opt.historyHint")}>
        <View class="flex-row items-center gap-2">
          <View class="h-8 flex-1 flex-row items-center gap-2 rounded-md border border-border bg-muted px-2.5">
            <Icon icon={I.FolderOpen} size={14} class="text-muted-foreground" />
            <Text testID="opt-history-dir" class="flex-1 text-[12px] text-foreground line-clamp-1">{o().history_dir || t("opt.historyOff")}</Text>
          </View>
          <Btn label={t("opt.historyChoose")} testID="opt-history" onPress={chooseHistoryFolder} />
          <If when={o().history_dir}>
            <Btn label={t("opt.clear")} variant="ghost" testID="opt-history-clear" onPress={() => set("history_dir", null)} />
          </If>
        </View>
      </Field>
      <Field label={t("opt.metadata")} hint={t("opt.metadataHint")}>
        <Text1 testID="opt-metadata" placeholder={t("opt.metadataPlaceholder")} value={o().metadata ?? ""} onChange={(v) => set("metadata", textOrNull(v))} mono />
      </Field>
      <Field label={t("opt.rewrites")} hint={t("opt.rewritesHint")}>
        <Text1
          testID="opt-rewrites"
          placeholder="s3://old/warehouse=s3://new/warehouse"
          value={rewritesValue()}
          onChange={(v) => {
            rewritesDraft.set(v);
            set("rewrite_prefixes", parseRewrites(v));
          }}
          mono
        />
      </Field>
      <View class="gap-3">
        <SwitchRow label={t("opt.skipOrphans")} hint={t("opt.skipOrphansHint")} testID="opt-skip-orphans" checked={o().skip_orphans} onChange={(on) => set("skip_orphans", on)} />
        <SwitchRow label={t("opt.asParquet")} hint={t("opt.asParquetHint")} testID="opt-as-parquet" checked={o().as_parquet ?? false} onChange={(on) => set("as_parquet", on)} />
        <SwitchRow label={t("opt.fullFooters")} hint={t("opt.fullFootersHint")} testID="opt-full-footers" checked={o().full_footers ?? false} onChange={(on) => set("full_footers", on)} />
        <Field label={t("opt.grace")} hint={t("opt.graceHint")}>
          <Number1 testID="opt-grace" placeholder="72" value={o().orphan_grace_hours} onChange={(v) => set("orphan_grace_hours", v)} unit={t("opt.hours")} />
        </Field>
      </View>
    </View>
  );
}

function Connections() {
  const profiles = signal<string[]>([]);
  const load = () => {
    try {
      profiles.set(Corecut.awsProfiles());
    } catch {
      profiles.set([]);
    }
  };
  load();
  const o = () => scanOptions();
  const credential = () => (o().anonymous ? "@anonymous" : o().profile ?? "@default");
  return (
    <View class="gap-6">
      <Field label={t("opt.credentials")} hint={profiles().length === 0 ? t("opt.noProfiles") : t("opt.credentialsHint")}>
        <Picker
          testID="opt-credentials"
          label={t("opt.credentials")}
          width={280}
          items={[
            { value: "@default", title: t("opt.defaultChain") },
            ...profiles().map((p) => ({ value: p, title: p, group: t("opt.profiles") })),
            { value: "@anonymous", title: t("opt.anonymous") },
          ]}
          value={credential()}
          onChange={(v) => scanOptions.update((x) => ({ ...x, profile: v.startsWith("@") ? null : v, anonymous: v === "@anonymous" }))}
        />
      </Field>
      <Field label={t("opt.endpoint")} hint={t("opt.endpointHint")}>
        <Text1 testID="opt-endpoint" placeholder="https://s3.amazonaws.com" value={o().endpoint ?? ""} onChange={(v) => set("endpoint", textOrNull(v))} mono />
      </Field>
      <Field label={t("opt.region")}>
        <Text1 testID="opt-region" placeholder={t("opt.regionPlaceholder")} value={o().region ?? ""} onChange={(v) => set("region", textOrNull(v))} />
      </Field>
      <SwitchRow label={t("opt.pathStyle")} hint={t("opt.pathStyleHint")} testID="opt-path-style" checked={o().path_style} onChange={(on) => set("path_style", on)} />
    </View>
  );
}

function Privacy() {
  return (
    <View class="gap-6">
      <Field label={t("opt.redacted")} hint={t("opt.saltHint")}>
        <View class="flex-row items-center gap-2">
          <View class="h-8 flex-1 flex-row items-center gap-2 rounded-md border border-border bg-muted px-2.5">
            <Icon icon={I.FileArchive} size={14} class="text-muted-foreground" />
            <Text testID="opt-salt-path" class="flex-1 text-[12px] text-foreground line-clamp-1">{saltPath() || t("opt.randomSalt")}</Text>
          </View>
          <Btn
            label={t("opt.saltFile")}
            testID="opt-salt"
            onPress={() =>
              void Corecut.pickFile(t("opt.useSalt")).then((p: string) => {
                if (p) saltPath.set(p);
              })
            }
          />
          <If when={saltPath()}>
            <Btn label={t("opt.clear")} variant="ghost" testID="opt-salt-clear" onPress={() => saltPath.set("")} />
          </If>
        </View>
      </Field>
    </View>
  );
}

type Props = { appearance: () => Appearance; setAppearance: (a: Appearance) => void; language: () => Language; setLanguage: (l: Language) => void };

/** The settings' content: tabs at the top, the tab's form, the footer. */
export function SettingsContent(props: Props & { onDone?: () => void }) {
  const reset = () => {
    scanOptions.set({ max_requests: null, max_transfer_mb: null, dry_run: false, metadata: null, rewrite_prefixes: [], orphan_grace_hours: null, skip_orphans: false, endpoint: null, path_style: false, anonymous: false, region: null, profile: null, as_parquet: false, full_footers: false });
    saltPath.set("");
  };
  return (
    <View testID="settings" class="flex-1 bg-background">
      <Tabs orientation="horizontal" accessibilityLabel={t("settings.title")} class="flex-row justify-center gap-1 border-b border-border bg-titlebar px-4 py-2" indicatorClass="hidden">
        <Each of={TABS}>
          {(tab) => (
            <Tab
              testID={`settings-${tab().id}`}
              selected={settingsTab() === tab().id}
              onPress={() => settingsTab.set(tab().id)}
              class={`w-[96px] items-center gap-1 rounded-lg px-2 py-1.5 focus-visible:ring-2 focus-visible:ring-ring ${settingsTab() === tab().id ? "bg-accent" : "hover:bg-accent"}`}
            >
              <Icon icon={tab().icon} size={18} class={settingsTab() === tab().id ? "text-foreground" : "text-muted-foreground"} />
              <Text class={`text-[12px] ${settingsTab() === tab().id ? "font-medium text-foreground" : "text-muted-foreground"}`}>{t(`settings.${tab().id}` as "settings.general")}</Text>
            </Tab>
          )}
        </Each>
      </Tabs>
      <Scroll class="flex-1">
        <View class="gap-6 px-8 py-6">
          <If when={settingsTab() === "general"}>
            <General appearance={props.appearance} setAppearance={props.setAppearance} language={props.language} setLanguage={props.setLanguage} />
          </If>
          <If when={settingsTab() === "scanning"}>
            <Scanning />
          </If>
          <If when={settingsTab() === "connections"}>
            <Connections />
          </If>
          <If when={settingsTab() === "privacy"}>
            <Privacy />
          </If>
        </View>
      </Scroll>
      <View class="flex-row items-center gap-2 border-t border-border px-6 py-3">
        <Text class="flex-1 text-[12px] text-muted-foreground">{t("opt.usedBy")}</Text>
        <If when={settingsTab() !== "general"}>
          <Btn label={t("opt.reset")} variant="ghost" testID="opt-reset" onPress={reset} />
        </If>
        <If when={props.onDone}>
          <Btn label={t("settings.done")} variant="primary" testID="settings-done" onPress={() => props.onDone?.()} />
        </If>
      </View>
    </View>
  );
}

/** Opens Settings in their own window (or focuses it), else as a sheet. */
export function openSettingsWindow(props: Props) {
  openWindow("settings", t("settings.title"), { width: 620, height: 540 }, (done) => <SettingsContent {...props} onDone={done} />);
}
