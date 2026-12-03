// The evidence drawer: the SQL behind a number and its result, from the sandbox.
import { Scroll, signal, Text, View } from "nsh";
import { Input } from "nsh/base";
import { t } from "nsh/i18n";
import { Corecut } from "corecut-native";
import { busy, drawerOpen, run, state } from "../store";
import { Btn } from "../ui";

function cell(v: unknown): string {
  if (v === null || v === undefined) return "NULL";
  if (typeof v === "object") return JSON.stringify(v);
  return String(v);
}

export function Drawer() {
  const typed = signal("");
  const d = () => state().drawer;
  const running = () => busy().some((b) => b.kind === "sql");
  return (
    <View testID="drawer" class="border-t border-border bg-card">
      <View role="button" onPress={() => drawerOpen.update((o) => !o)} class="h-8 flex-row items-center gap-2 px-3 hover:bg-accent">
        <Text class="text-[12px] font-semibold text-foreground">{drawerOpen() ? "▾" : "▸"}</Text>
        <Text class="text-[12px] font-semibold text-foreground">{t("drawer.title")}</Text>
        <Text testID="drawer-title" class="flex-1 text-[12px] text-muted-foreground" numberOfLines={1}>{d() ? `${d()!.id ?? t("drawer.query")} · ${d()!.title}` : t("drawer.hint")}</Text>
        <Text class="text-[11px] text-muted-foreground">{running() ? t("drawer.running") : d()?.result ? t("drawer.rows", { rows: d()!.result!.rows.length, ms: d()!.result!.elapsed_ms }) : ""}</Text>
      </View>
      <If when={drawerOpen()}>
        <View class="h-[260px] gap-2 px-3 pb-3">
          <View class="flex-row gap-2">
            <Scroll class="max-h-[90px] flex-1 rounded-md bg-muted p-2">
              <Text testID="drawer-sql" selectable class="font-mono text-[11px] text-foreground">{d()?.sql ?? ""}</Text>
            </Scroll>
            <View class="w-[320px] gap-2">
              <Input testID="sql-input" placeholder="SELECT … FROM chunks" value={typed()} onChange={(e: { value: string }) => typed.set(e.value)} onSubmit={() => void run(Corecut.query(typed()))} class="h-8 rounded-md border border-input px-2 text-[12px]" />
              <View class="flex-row gap-2">
                <Btn label={t("drawer.run")} primary testID="sql-run" onPress={() => void run(Corecut.query(typed()))} />
                <Btn label={t("drawer.close")} testID="drawer-close" onPress={() => { Corecut.closeDrawer(); drawerOpen.set(false); }} />
              </View>
            </View>
          </View>
          <If when={state().last_error && !d()?.result}>
            <Text testID="drawer-error" class="text-[12px] text-critical">{`${state().last_error?.code}: ${state().last_error?.message}`}</Text>
          </If>
          <If when={d()?.result}>
            {(r) => (
              <Scroll class="flex-1">
                <View testID="drawer-result" class="gap-px">
                  <View class="flex-row gap-3 border-b border-border pb-1">
                    <Each of={r().columns}>{(c) => <Text class="w-[140px] text-[11px] font-semibold text-muted-foreground" numberOfLines={1}>{c()}</Text>}</Each>
                  </View>
                  <Each of={r().rows.slice(0, 200)}>
                    {(row) => (
                      <View class="flex-row gap-3">
                        <Each of={row()}>{(v) => <Text class="w-[140px] font-mono text-[11px] text-foreground" numberOfLines={1}>{cell(v())}</Text>}</Each>
                      </View>
                    )}
                  </Each>
                  <If when={r().truncated || r().rows.length > 200}><Text class="text-[11px] text-muted-foreground">{t("drawer.truncated")}</Text></If>
                </View>
              </Scroll>
            )}
          </If>
        </View>
      </If>
    </View>
  );
}
