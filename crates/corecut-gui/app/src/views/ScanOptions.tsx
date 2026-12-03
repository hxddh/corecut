// The advanced scan options: budget, dry run, S3 connection, AWS profile,
// Iceberg metadata and redaction salt. A side panel over any view.
import { Scroll, signal, Text, View } from "nsh";
import { Input } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { optionsOpen, saltPath, scanOptions } from "../store";
import type { ScanRequest } from "../types";
import { Btn, Chip } from "../ui";

function set<K extends keyof ScanRequest>(key: K, value: ScanRequest[K]) {
  scanOptions.update((o) => ({ ...o, [key]: value }));
}

/** A whole number, or null for blank or invalid input. */
function wholeOrNull(t: string): number | null {
  const n = Number(t.trim());
  return t.trim() === "" || !Number.isFinite(n) || n < 0 ? null : Math.floor(n);
}

function Field(props: { label: string; testID: string; value: string; placeholder?: string; onChange: (t: string) => void; hint?: string }) {
  return (
    <View class="gap-1">
      <Text class="text-[11px] font-medium text-muted-foreground">{props.label}</Text>
      <Input
        testID={props.testID}
        value={props.value}
        placeholder={props.placeholder ?? ""}
        onChange={(e: { value: string }) => props.onChange(e.value)}
        class="h-8 rounded-md border border-input bg-background px-2 text-[13px]"
      />
      {props.hint ? <Text class="text-[11px] text-muted-foreground">{props.hint}</Text> : null}
    </View>
  );
}

function Section(props: { title: string; children: unknown }) {
  return (
    <View class="gap-2 border-b border-border pb-3">
      <Text class="text-[12px] font-semibold text-foreground">{props.title}</Text>
      {props.children}
    </View>
  );
}

export function ScanOptionsPanel() {
  const profiles = signal<string[]>([]);
  const loadProfiles = () => {
    try {
      profiles.set(Corecut.awsProfiles());
    } catch {
      profiles.set([]);
    }
  };
  loadProfiles();
  const o = () => scanOptions();
  const text = (v: string | null) => v ?? "";
  const textOrNull = (t: string) => (t.trim() === "" ? null : t);
  return (
    <If when={optionsOpen()}>
      <View class="absolute bottom-0 left-0 right-0 top-10 flex-row">
      <View testID="options-backdrop" role="button" accessibilityLabel={t("opt.done")} class="flex-1" onPress={() => optionsOpen.set(false)} />
      <View testID="scan-options" class="w-[380px] gap-3 border-l border-border bg-background p-4 shadow-lg">
        <View class="flex-row items-center">
          <Text class="flex-1 text-[15px] font-semibold text-foreground">{t("opt.title")}</Text>
          <Btn label={t("opt.done")} testID="options-close" onPress={() => optionsOpen.set(false)} />
        </View>
        <Text class="text-[12px] text-muted-foreground">{t("opt.usedBy")}</Text>
        <Scroll testID="options-scroll" class="flex-1">
        <View class="gap-3 pb-2">

        <Section title={t("opt.budget")}>
          <View class="flex-row gap-2">
            <View class="flex-1">
              <Field label={t("opt.maxRequests")} testID="opt-max-requests" placeholder={t("opt.unlimited")} value={o().max_requests?.toString() ?? ""} onChange={(v) => set("max_requests", wholeOrNull(v))} />
            </View>
            <View class="flex-1">
              <Field label={t("opt.maxMb")} testID="opt-max-mb" placeholder={t("opt.unlimited")} value={o().max_transfer_mb?.toString() ?? ""} onChange={(v) => set("max_transfer_mb", wholeOrNull(v))} />
            </View>
          </View>
          <Text class="text-[11px] text-muted-foreground">{t("opt.budgetHint")}</Text>
        </Section>

        <Section title={t("opt.s3")}>
          <Text class="text-[11px] font-medium text-muted-foreground">{t("opt.credentials")}</Text>
          <View class="flex-row flex-wrap gap-1.5">
            <Chip label={t("opt.defaultChain")} testID="opt-profile-default-chain" on={!o().profile && !o().anonymous} onPress={() => scanOptions.update((x) => ({ ...x, profile: null, anonymous: false }))} />
            <Each of={profiles()}>
              {(p: () => string) => (
                <Chip label={p()} testID={`opt-profile-${p()}`} on={o().profile === p()} onPress={() => scanOptions.update((x) => ({ ...x, profile: p(), anonymous: false }))} />
              )}
            </Each>
            <Chip label={t("opt.anonymous")} testID="opt-anonymous" on={o().anonymous} onPress={() => scanOptions.update((x) => ({ ...x, anonymous: !x.anonymous, profile: null }))} />
          </View>
          <If when={profiles().length === 0}>
            <Text class="text-[11px] text-muted-foreground">{t("opt.noProfiles")}</Text>
          </If>
          <Field label={t("opt.endpoint")} testID="opt-endpoint" placeholder="https://s3.amazonaws.com (MinIO, R2, …)" value={text(o().endpoint)} onChange={(v) => set("endpoint", textOrNull(v))} />
          <View class="flex-row items-end gap-2">
            <View class="flex-1">
              <Field label={t("opt.region")} testID="opt-region" placeholder={t("opt.regionPlaceholder")} value={text(o().region)} onChange={(v) => set("region", textOrNull(v))} />
            </View>
            <Chip label={t("opt.pathStyle")} testID="opt-path-style" on={o().path_style} onPress={() => set("path_style", !o().path_style)} />
          </View>
        </Section>

        <Section title={t("opt.table")}>
          <Field label={t("opt.metadata")} testID="opt-metadata" placeholder={t("opt.metadataPlaceholder")} value={text(o().metadata)} onChange={(v) => set("metadata", textOrNull(v))} />
          <Field
            label={t("opt.rewrites")}
            testID="opt-rewrites"
            placeholder="s3://old/warehouse=s3://new/warehouse"
            value={o().rewrite_prefixes.join(", ")}
            onChange={(v) => set("rewrite_prefixes", v.split(",").map((x) => x.trim()).filter((x) => x !== ""))}
            hint={t("opt.rewritesHint")}
          />
          <Field label={t("opt.grace")} testID="opt-grace" placeholder="72" value={o().orphan_grace_hours?.toString() ?? ""} onChange={(v) => set("orphan_grace_hours", wholeOrNull(v))} />
          <View class="flex-row items-center gap-2">
            <Chip label={t("opt.skipOrphans")} testID="opt-skip-orphans" on={o().skip_orphans} onPress={() => set("skip_orphans", !o().skip_orphans)} />
          </View>
          <Text class="text-[11px] text-muted-foreground">{t("opt.skipOrphansHint")}</Text>
        </Section>

        <Section title={t("opt.redacted")}>
          <View class="flex-row items-center gap-2">
            <Text testID="opt-salt-path" class="flex-1 text-[12px] text-foreground" numberOfLines={1}>{saltPath() || t("opt.randomSalt")}</Text>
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
              <Btn label={t("opt.clear")} testID="opt-salt-clear" onPress={() => saltPath.set("")} />
            </If>
          </View>
          <Text class="text-[11px] text-muted-foreground">{t("opt.saltHint")}</Text>
        </Section>
        </View>
        </Scroll>

        <Btn
          label={t("opt.reset")}
          testID="opt-reset"
          onPress={() => {
            scanOptions.set({ max_requests: null, max_transfer_mb: null, dry_run: false, metadata: null, rewrite_prefixes: [], orphan_grace_hours: null, skip_orphans: false, endpoint: null, path_style: false, anonymous: false, region: null, profile: null });
            saltPath.set("");
            loadProfiles();
          }}
        />
      </View>
      </View>
    </If>
  );
}
