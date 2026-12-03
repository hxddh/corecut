// Small building blocks drawn from the theme's tokens.
import type { JSX } from "nsh";
import { platform, Text, View } from "nsh";

const MAC = platform.os === "macos";

/** A shortcut as the platform writes it: `mod+shift+o` is ⇧⌘O on macOS, Ctrl+Shift+O elsewhere. */
export function keys(spec: string): string {
  const parts = spec.split("+");
  const key = parts.pop()!.toUpperCase();
  const mods = parts.map((m) => (MAC ? ({ mod: "⌘", shift: "⇧", alt: "⌥" } as Record<string, string>)[m] : ({ mod: "Ctrl", shift: "Shift", alt: "Alt" } as Record<string, string>)[m]));
  if (MAC) return [...mods.reverse(), key].join("");
  return [...mods, key].join("+");
}

export function Btn(props: { label: string; onPress: () => void; primary?: boolean; disabled?: boolean; testID?: string; hint?: string }) {
  return (
    <View
      role="button"
      testID={props.testID}
      accessibilityLabel={props.label}
      onPress={() => !props.disabled && props.onPress()}
      class={`h-8 flex-row items-center gap-2 rounded-md px-3 ${props.primary ? "bg-primary active:opacity-90" : "border border-border bg-background hover:bg-accent"} ${props.disabled ? "opacity-50" : ""}`}
    >
      <Text class={`text-[13px] font-medium ${props.primary ? "text-primary-foreground" : "text-foreground"}`}>{props.label}</Text>
      {props.hint ? <Text class="text-[11px] text-muted-foreground">{props.hint}</Text> : null}
    </View>
  );
}

export function Chip(props: { label: string; on: boolean; onPress: () => void; testID?: string; badge?: string }) {
  return (
    <View
      role="button"
      testID={props.testID}
      accessibilityLabel={props.label}
      onPress={props.onPress}
      class={`h-7 flex-row items-center gap-1 rounded-full px-3 ${props.on ? "bg-primary" : "bg-secondary hover:bg-accent"}`}
    >
      {props.badge ? <Text class={`text-[11px] ${props.on ? "text-primary-foreground" : "text-muted-foreground"}`}>{props.badge}</Text> : null}
      <Text class={`text-[12px] ${props.on ? "text-primary-foreground" : "text-secondary-foreground"}`}>{props.label}</Text>
    </View>
  );
}

export function Card(props: { title?: string; children?: JSX.Element; class?: string; testID?: string; onPress?: () => void }) {
  return (
    <View testID={props.testID} onPress={props.onPress} class={`gap-2 rounded-lg border border-border bg-card p-3 ${props.class ?? ""}`}>
      {props.title ? <Text class="text-[12px] font-semibold text-muted-foreground">{props.title}</Text> : null}
      {props.children}
    </View>
  );
}

export function Stat(props: { label: string; value: string; testID?: string; tone?: string }) {
  return (
    <View testID={props.testID} class="min-w-[120px] gap-0.5">
      <Text class="text-[12px] text-muted-foreground">{props.label}</Text>
      <Text class={`text-[20px] font-semibold tabular-nums ${props.tone ?? "text-foreground"}`}>{props.value}</Text>
    </View>
  );
}

/** A horizontal bar: `value` in [0, 1]. */
export function Bar(props: { value: number; tone: string; height?: number }) {
  const v = () => Math.max(0, Math.min(1, Number.isFinite(props.value) ? props.value : 0));
  return (
    <View class="flex-row overflow-hidden rounded-sm bg-muted" style={{ height: props.height ?? 6 }}>
      <View class={props.tone} style={{ flex: v() }} />
      <View style={{ flex: 1 - v() }} />
    </View>
  );
}

export const severityTone: Record<string, string> = {
  critical: "bg-critical",
  high: "bg-high",
  medium: "bg-medium",
  low: "bg-low",
};
