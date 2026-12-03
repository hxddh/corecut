// The advanced scan options: budget, dry run, S3 connection, AWS profile,
// Iceberg metadata and redaction salt. A side panel over any view.
import { signal, Text, View } from "nsh";
import { Input } from "nsh/base";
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
      <Text class="text-[11px] font-semibold uppercase tracking-wide text-muted-foreground">{props.title}</Text>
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
      <View testID="scan-options" class="absolute bottom-0 right-0 top-10 w-[380px] gap-3 border-l border-border bg-background p-4 shadow-lg">
        <View class="flex-row items-center">
          <Text class="flex-1 text-[15px] font-semibold text-foreground">Scan options</Text>
          <Btn label="Done" testID="options-close" onPress={() => optionsOpen.set(false)} />
        </View>
        <Text class="text-[12px] text-muted-foreground">Used by every scan: the address bar, Scan Folder… and dropped folders.</Text>

        <Section title="Budget">
          <View class="flex-row gap-2">
            <View class="flex-1">
              <Field label="Max requests" testID="opt-max-requests" placeholder="unlimited" value={o().max_requests?.toString() ?? ""} onChange={(t) => set("max_requests", wholeOrNull(t))} />
            </View>
            <View class="flex-1">
              <Field label="Max transfer (MiB)" testID="opt-max-mb" placeholder="unlimited" value={o().max_transfer_mb?.toString() ?? ""} onChange={(t) => set("max_transfer_mb", wholeOrNull(t))} />
            </View>
          </View>
          <Text class="text-[11px] text-muted-foreground">A scan that reaches a limit stops and opens a partial snapshot.</Text>
        </Section>

        <Section title="S3 connection">
          <Text class="text-[11px] font-medium text-muted-foreground">Credentials</Text>
          <View class="flex-row flex-wrap gap-1.5">
            <Chip label="Default chain" testID="opt-profile-default-chain" on={!o().profile && !o().anonymous} onPress={() => scanOptions.update((x) => ({ ...x, profile: null, anonymous: false }))} />
            <Each of={profiles()}>
              {(p: () => string) => (
                <Chip label={p()} testID={`opt-profile-${p()}`} on={o().profile === p()} onPress={() => scanOptions.update((x) => ({ ...x, profile: p(), anonymous: false }))} />
              )}
            </Each>
            <Chip label="Unsigned (public)" testID="opt-anonymous" on={o().anonymous} onPress={() => scanOptions.update((x) => ({ ...x, anonymous: !x.anonymous, profile: null }))} />
          </View>
          <If when={profiles().length === 0}>
            <Text class="text-[11px] text-muted-foreground">No profiles in ~/.aws/credentials or ~/.aws/config.</Text>
          </If>
          <Field label="Endpoint" testID="opt-endpoint" placeholder="https://s3.amazonaws.com (MinIO, R2, …)" value={text(o().endpoint)} onChange={(t) => set("endpoint", textOrNull(t))} />
          <View class="flex-row items-end gap-2">
            <View class="flex-1">
              <Field label="Region" testID="opt-region" placeholder="from the AWS config" value={text(o().region)} onChange={(t) => set("region", textOrNull(t))} />
            </View>
            <Chip label="Path-style" testID="opt-path-style" on={o().path_style} onPress={() => set("path_style", !o().path_style)} />
          </View>
        </Section>

        <Section title="Table metadata">
          <Field label="Iceberg metadata file" testID="opt-metadata" placeholder="latest (version-hint / highest version)" value={text(o().metadata)} onChange={(t) => set("metadata", textOrNull(t))} />
          <Field
            label="Prefix rewrites"
            testID="opt-rewrites"
            placeholder="s3://old/warehouse=s3://new/warehouse"
            value={o().rewrite_prefixes.join(", ")}
            onChange={(t) => set("rewrite_prefixes", t.split(",").map((x) => x.trim()).filter((x) => x !== ""))}
            hint="FROM=TO, comma separated: for relocated or copied tables."
          />
          <Field label="Orphan grace (hours)" testID="opt-grace" placeholder="72" value={o().orphan_grace_hours?.toString() ?? ""} onChange={(t) => set("orphan_grace_hours", wholeOrNull(t))} />
        </Section>

        <Section title="Redacted exports">
          <View class="flex-row items-center gap-2">
            <Text testID="opt-salt-path" class="flex-1 text-[12px] text-foreground" numberOfLines={1}>{saltPath() || "Random salt (exports are not comparable)"}</Text>
            <Btn
              label="Salt file…"
              testID="opt-salt"
              onPress={() =>
                void Corecut.pickFile("Use salt").then((p: string) => {
                  if (p) saltPath.set(p);
                })
              }
            />
            <If when={saltPath()}>
              <Btn label="Clear" testID="opt-salt-clear" onPress={() => saltPath.set("")} />
            </If>
          </View>
          <Text class="text-[11px] text-muted-foreground">Snapshots redacted with the same salt can be compared.</Text>
        </Section>

        <Btn
          label="Reset to defaults"
          testID="opt-reset"
          onPress={() => {
            scanOptions.set({ max_requests: null, max_transfer_mb: null, dry_run: false, metadata: null, rewrite_prefixes: [], orphan_grace_hours: null, endpoint: null, path_style: false, anonymous: false, region: null, profile: null });
            saltPath.set("");
            loadProfiles();
          }}
        />
      </View>
    </If>
  );
}
