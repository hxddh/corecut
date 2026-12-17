// The rule reference (Help › Rule Reference): what each rule looks for,
// why it costs and how to fix it, in a window of its own.
import { Scroll, Text, View } from "nsh";
import { t } from "nsh/i18n";
import { tk } from "../i18n";
import { Btn, SectionTitle } from "../ui";
import { openWindow } from "../windows";

const RULES = ["R1", "R2", "R3", "R4", "R5", "R6", "R7", "R8", "R9", "R10"];

export function RulesContent(props: { onDone?: () => void }) {
  return (
    <View testID="rules" class="flex-1 bg-background">
      <View class="gap-1 border-b border-border px-6 py-4">
        <Text class="text-[17px] font-semibold text-foreground">{t("rules.title")}</Text>
        <Text class="text-[12px] text-muted-foreground">{t("rules.intro")}</Text>
      </View>
      <Scroll class="flex-1">
        <View class="gap-5 px-6 py-5">
          <Each of={RULES}>
            {(r) => (
              <View testID={`rule-${r()}`} class="gap-1.5">
                <View class="flex-row items-center gap-2">
                  <Text class="rounded-md bg-muted px-1.5 py-0.5 font-mono text-[11px] font-medium text-muted-foreground">{r()}</Text>
                  <Text class="text-[14px] font-semibold text-foreground">{tk(`rule.${r()}`)}</Text>
                </View>
                <Text class="text-[13px] leading-5 text-foreground">{tk(`why.${r()}`)}</Text>
                <SectionTitle title={t("fd.fix")} />
                <Text class="text-[13px] leading-5 text-foreground">{tk(`fix.${r()}`)}</Text>
              </View>
            )}
          </Each>
        </View>
      </Scroll>
      <If when={props.onDone}>
        <View class="flex-row justify-end border-t border-border px-6 py-3">
          <Btn label={t("settings.done")} variant="primary" testID="rules-done" onPress={() => props.onDone?.()} />
        </View>
      </If>
    </View>
  );
}

export function openRules() {
  openWindow("rules", t("rules.title"), { width: 640, height: 620 }, (done) => <RulesContent onDone={done} />);
}
