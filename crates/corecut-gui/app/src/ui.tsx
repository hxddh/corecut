// The workbench's controls: nsh/base's behavior (focus, keyboard, screen
// readers, tooltips) with one look drawn from the theme's tokens.
import { reduceMotion } from "nsh";
import type { JSX } from "nsh";
import { platform, Text, View } from "nsh";
import { Button, Select, Switch, Toggle, ToggleGroup, Tooltip } from "nsh/base";
import { Icon } from "corecut-native";
import * as I from "./icons";

const MAC = platform.os === "macos";
export const IS_MAC = MAC;

/** A shortcut as the platform writes it: `mod+shift+o` is ⇧⌘O on macOS, Ctrl+Shift+O elsewhere. */
export function keys(spec: string): string {
  const parts = spec.split("+");
  const raw = parts.pop()!;
  const named: Record<string, [string, string]> = { enter: ["↩", "Enter"], escape: ["⎋", "Esc"], comma: [",", ","], ",": [",", ","] };
  const key = named[raw] ? named[raw][MAC ? 0 : 1] : raw.toUpperCase();
  const mods = parts.map((m) => (MAC ? ({ mod: "⌘", shift: "⇧", alt: "⌥", ctrl: "⌃" } as Record<string, string>)[m] : ({ mod: "Ctrl", shift: "Shift", alt: "Alt", ctrl: "Ctrl" } as Record<string, string>)[m]));
  if (MAC) return [...mods.reverse(), key].join("");
  return [...mods, key].join("+");
}

/** A hint bubble: the text, and the shortcut when there is one. */
export function tip(text: string, shortcut?: string) {
  return (
    <Tooltip delay={600} class="flex-row items-center gap-2 rounded-md bg-foreground px-2 py-1 shadow-md">
      <Text class="text-[12px] text-background">{text}</Text>
      {shortcut ? <Text class="text-[11px] text-background opacity-70">{keys(shortcut)}</Text> : null}
    </Tooltip>
  );
}

type Variant = "primary" | "default" | "ghost" | "danger";

const BTN: Record<Variant, string> = {
  primary: "bg-primary hover:opacity-90 active:opacity-80",
  default: "border border-border bg-background hover:bg-accent active:bg-accent",
  ghost: "hover:bg-accent active:bg-accent",
  danger: "border border-border bg-background hover:bg-accent",
};
const BTN_TEXT: Record<Variant, string> = {
  primary: "text-primary-foreground",
  default: "text-foreground",
  ghost: "text-foreground",
  danger: "text-critical",
};

/** A push button: a label, an icon, or both. An icon alone gets a tooltip
 *  (its `label`) and says the label to screen readers. */
export function Btn(props: {
  label: string;
  onPress: () => void;
  icon?: string;
  iconOnly?: boolean;
  variant?: Variant;
  size?: "sm" | "md";
  disabled?: boolean;
  testID?: string;
  shortcut?: string;
  tooltip?: string;
  selected?: boolean;
  busy?: boolean;
  class?: string;
}) {
  const v = () => props.variant ?? "default";
  const sm = () => props.size === "sm";
  const only = () => props.iconOnly && props.icon;
  return (
    <Button
      testID={props.testID}
      accessibilityLabel={props.label}
      disabled={props.disabled}
      selected={props.selected}
      busy={props.busy}
      onPress={() => !props.disabled && props.onPress()}
      tooltip={only() || props.tooltip || props.shortcut ? tip(props.tooltip ?? props.label, props.shortcut) : undefined}
      class={`flex-row items-center justify-center gap-1.5 rounded-md transition-colors focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-40 ${sm() ? "h-7" : "h-8"} ${only() ? (sm() ? "w-7" : "w-8") : sm() ? "px-2.5" : "px-3"} ${BTN[v()]} ${props.selected ? "bg-accent" : ""} ${props.class ?? ""}`}
    >
      {props.icon ? <Icon icon={props.icon} size={sm() ? 14 : 15} class={BTN_TEXT[v()]} /> : null}
      {only() ? null : <Text class={`font-medium ${sm() ? "text-[12px]" : "text-[13px]"} ${BTN_TEXT[v()]} line-clamp-1`}>{props.label}</Text>}
    </Button>
  );
}

/** One choice of a few, as a segmented control: a `ToggleGroup` of `Toggle`s
 *  (arrow keys move between them). Each segment keeps its own `testID`. */
export function Segmented<T extends string | number>(props: {
  items: { value: T; label: string; testID?: string; icon?: string }[];
  value: T;
  onChange: (v: T) => void;
  testID?: string;
  label?: string;
}) {
  return (
    <ToggleGroup testID={props.testID} axis="horizontal" class="flex-row gap-0.5 self-start rounded-lg bg-muted p-0.5">
      <Each of={props.items}>
        {(it) => (
          <Toggle
            testID={it().testID}
            accessibilityLabel={it().label}
            pressed={props.value === it().value}
            onChange={() => props.onChange(it().value)}
            class={`group h-6 flex-row items-center gap-1 rounded-md px-2.5 transition-colors focus-visible:ring-2 focus-visible:ring-ring ${props.value === it().value ? "bg-background shadow-sm" : "hover:bg-accent"}`}
          >
            {it().icon ? <Icon icon={it().icon!} size={13} class={props.value === it().value ? "text-foreground" : "text-muted-foreground"} /> : null}
            <Text class={`text-[12px] tabular-nums ${props.value === it().value ? "font-medium text-foreground" : "text-muted-foreground"}`}>{it().label}</Text>
          </Toggle>
        )}
      </Each>
    </ToggleGroup>
  );
}

/** A setting that is on or off, with its label and an optional hint. */
export function SwitchRow(props: { label: string; hint?: string; checked: boolean; onChange: (on: boolean) => void; testID?: string; disabled?: boolean }) {
  return (
    <View class="flex-row items-start gap-3">
      <View class="flex-1 gap-0.5">
        <Text class="text-[13px] text-foreground">{props.label}</Text>
        {props.hint ? <Text class="text-[12px] text-muted-foreground">{props.hint}</Text> : null}
      </View>
      <Switch
        testID={props.testID}
        accessibilityLabel={props.label}
        checked={props.checked}
        disabled={props.disabled}
        onChange={(e: { checked: boolean }) => props.onChange(e.checked)}
        class="mt-0.5 focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-40"
        trackClass="h-5 w-9 justify-center rounded-full bg-input px-0.5 transition-colors checked:bg-primary"
        thumbClass="size-4 rounded-full bg-background shadow-sm transition-transform checked:translate-x-4"
      />
    </View>
  );
}

/** A pop-up button: one value of a list, as the platform's drop-down. */
export function Picker(props: {
  items: { value: string; title: string; group?: string }[];
  value: string | null;
  onChange: (v: string) => void;
  testID?: string;
  label: string;
  placeholder?: string;
  searchable?: boolean;
  width?: number;
  icon?: string;
  size?: "sm" | "md";
}) {
  const title = () => props.items.find((i) => i.value === props.value)?.title ?? props.placeholder ?? "";
  return (
    <Select
      testID={props.testID}
      accessibilityLabel={props.label}
      items={props.items}
      value={props.value}
      placeholder={props.placeholder}
      searchable={props.searchable}
      searchTestID={props.testID ? `${props.testID}-search` : undefined}
      searchPlaceholder={props.searchable ? props.placeholder : undefined}
      onChange={(e: { value: string | null }) => e.value !== null && props.onChange(e.value)}
      popupClass="min-w-[160px] max-h-[360px] rounded-lg border border-border bg-popover p-1 shadow-lg"
      listClass="max-h-[320px]"
      itemClass="h-7 flex-row items-center rounded-md px-2 text-[13px] text-foreground focus:bg-accent selected:font-medium"
      groupClass="px-2 pb-0.5 pt-2"
      searchClass="mb-1 h-7 rounded-md border border-input bg-background px-2 text-[12px]"
      trigger={
        <View
          class={`flex-row items-center gap-1.5 rounded-md border border-border bg-background pl-2.5 pr-1.5 hover:bg-accent ${props.size === "sm" ? "h-7" : "h-8"}`}
          style={props.width ? { width: props.width } : undefined}
        >
          {props.icon ? <Icon icon={props.icon} size={14} class="text-muted-foreground" /> : null}
          <Text class={`flex-1 ${props.size === "sm" ? "text-[12px]" : "text-[13px]"} ${props.value === null ? "text-muted-foreground" : "text-foreground"} line-clamp-1`}>{title()}</Text>
          <Icon icon={I.ChevronsUpDown} size={13} class="text-muted-foreground" />
        </View>
      }
    />
  );
}

/** A labelled form row: the label above its control, and a hint below. */
export function Field(props: { label: string; hint?: string; hintTestID?: string; children?: JSX.Element }) {
  return (
    <View class="gap-1.5">
      <Text class="text-[12px] font-medium text-foreground">{props.label}</Text>
      {props.children}
      {props.hint ? <Text testID={props.hintTestID} class="text-[12px] text-muted-foreground">{props.hint}</Text> : null}
    </View>
  );
}

/** The classes of a text field. */
export const INPUT = "h-8 rounded-md border border-input bg-background px-2.5 text-[13px] text-foreground placeholder:text-muted-foreground focus:border-ring";

/** A panel of the page: a title (with an optional action at its end) over its content. */
export function Card(props: { title?: string; action?: JSX.Element; children?: JSX.Element; class?: string; testID?: string; style?: Record<string, number | string>; pad?: boolean }) {
  return (
    <View testID={props.testID} style={props.style} class={`rounded-xl border border-border bg-card ${props.pad === false ? "" : "p-4"} gap-3 ${props.class ?? ""}`}>
      {props.title ? (
        <View class={`flex-row items-center gap-2 ${props.pad === false ? "px-4 pt-3" : ""}`}>
          <Text class="flex-1 text-[13px] font-semibold text-foreground">{props.title}</Text>
          {props.action ?? null}
        </View>
      ) : null}
      {props.children}
    </View>
  );
}

/** A number with its label; `hint` explains it on hover. */
export function Stat(props: { label: string; value: string; testID?: string; tone?: string; hint?: string; sub?: string }) {
  return (
    <View testID={props.testID} class="min-w-[112px] gap-1" tooltip={props.hint ? tip(props.hint) : undefined}>
      <View class="flex-row items-center gap-1">
        <Text class="text-[12px] text-muted-foreground">{props.label}</Text>
        {props.hint ? <Icon icon={I.CircleHelp} size={12} class="text-muted-foreground" /> : null}
      </View>
      <Text class={`text-[22px] font-semibold tabular-nums ${props.tone ?? "text-foreground"}`}>{props.value}</Text>
      {props.sub ? <Text class="text-[12px] text-muted-foreground line-clamp-1">{props.sub}</Text> : null}
    </View>
  );
}

/** A horizontal bar: `value` in [0, 1]. */
export function Bar(props: { value: number; tone: string; height?: number }) {
  const v = () => Math.max(0, Math.min(1, Number.isFinite(props.value) ? props.value : 0));
  return (
    <View class="flex-row overflow-hidden rounded-full bg-muted" style={{ height: props.height ?? 6 }}>
      <View class={`rounded-full ${props.tone}`} style={{ flex: v() }} />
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
export const severityText: Record<string, string> = {
  critical: "text-critical",
  high: "text-high",
  medium: "text-medium",
  low: "text-low",
};

/** A read-only tag. */
export function Badge(props: { label: string; tone?: string; testID?: string; mono?: boolean }) {
  return (
    <View testID={props.testID} class="rounded-md bg-muted px-1.5 py-0.5">
      <Text class={`text-[11px] font-medium ${props.mono ? "font-mono" : ""} ${props.tone ?? "text-muted-foreground"} line-clamp-1`}>{props.label}</Text>
    </View>
  );
}

/** What a page or a panel shows with nothing in it: an icon, a title, a hint and an action. */
export function EmptyState(props: { icon: string; title: string; hint?: string; action?: JSX.Element; testID?: string; compact?: boolean }) {
  return (
    <View testID={props.testID} class={`items-center justify-center gap-2 ${props.compact ? "py-6" : "flex-1 py-12"}`}>
      <View class="size-10 items-center justify-center rounded-full bg-muted">
        <Icon icon={props.icon} size={18} class="text-muted-foreground" />
      </View>
      <Text class="text-[14px] font-medium text-foreground">{props.title}</Text>
      {props.hint ? <Text class="max-w-[440px] text-center text-[12px] text-muted-foreground">{props.hint}</Text> : null}
      {props.action ?? null}
    </View>
  );
}

/** The top of a page: its title, a line saying what it shows, and its actions. */
export function PageHeader(props: { title: string; subtitle?: string; actions?: JSX.Element; testID?: string }) {
  return (
    <View testID={props.testID} class="flex-row items-end gap-3 px-6 pb-3 pt-5">
      <View class="flex-1 gap-0.5">
        <Text class="text-[19px] font-semibold text-foreground line-clamp-1">{props.title}</Text>
        {props.subtitle ? <Text testID="page-subtitle" class="text-[12px] text-muted-foreground line-clamp-1">{props.subtitle}</Text> : null}
      </View>
      {props.actions ?? null}
    </View>
  );
}

/** A section title inside a page or a form. */
export function SectionTitle(props: { title: string; hint?: string }) {
  return (
    <View class="gap-0.5">
      <Text class="text-[11px] font-semibold uppercase tracking-wide text-muted-foreground">{props.title}</Text>
      {props.hint ? <Text class="text-[12px] text-muted-foreground">{props.hint}</Text> : null}
    </View>
  );
}

export { Icon };

/** The look of every `DataTable`: a card with a muted header. */
export const TABLE_CLASSES = {
  root: "flex-1 overflow-hidden rounded-xl border border-border bg-card",
  header: "border-b border-border bg-muted",
  headerCell: "px-2 text-[12px] font-medium text-muted-foreground",
  rowOdd: "bg-muted/40",
  rowHover: "bg-accent",
  rowSelected: "bg-accent",
  cell: "px-2 text-foreground",
};

/** Makes its content again whenever `key` changes: a `DataTable` keeps the
 *  columns it was made with, so a change of titles (the language) or of the
 *  shown columns needs a new one (`id` names them). */
export function Keyed(props: { id: string; children: () => JSX.Element }) {
  return <Each of={[props.id]}>{() => props.children()}</Each>;
}

/** A spinning icon's class: still when the system asks for reduced motion. */
export const spin = () => (reduceMotion() ? "" : "animate-spin");

/** The keyboard focus ring of a pressable view that is not a `Btn`: the
 *  theme's ring color, as `focus-visible:ring-2 focus-visible:ring-ring`. */
export const FOCUS_RING = { outlineWidth: 2, outlineColor: "var(--ring)", outlineOffset: 1 } as const;
