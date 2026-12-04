// The sidebar: the pages in the order of an investigation — what is wrong,
// where, why, then what to do about it and whether it worked.
import { Scroll, Text, View } from "nsh";
import { Button } from "nsh/base";
import { t } from "nsh/i18n";
import { bytes, count } from "../format";
import { plural } from "../i18n";
import * as I from "../icons";
import { choices, dataset, show, state } from "../store";
import type { ViewName } from "../types";
import { Icon, keys, severityTone, tip } from "../ui";

export interface NavItem {
  view: ViewName;
  icon: string;
  label: () => string;
  /** A count beside the label. */
  badge?: () => string | null;
  /** The tone of the badge's dot (a finding's severity). */
  tone?: () => string | null;
  shown?: () => boolean;
}

const partitioned = () => (choices()?.partition_count ?? 0) > 1;
const lance = () => dataset()?.dataset.format === "lance";

export const SECTIONS: { title: () => string; items: NavItem[] }[] = [
  {
    title: () => t("nav.diagnose"),
    items: [
      { view: "overview", icon: I.LayoutDashboard, label: () => t("nav.overview") },
      {
        view: "findings",
        icon: I.TriangleAlert,
        label: () => t("nav.findings"),
        badge: () => {
          const n = dataset()?.findings.length ?? 0;
          return n > 0 ? String(n) : null;
        },
        tone: () => {
          const f = dataset()?.findings ?? [];
          const order = ["critical", "high", "medium", "low"];
          const worst = order.find((s) => f.some((x) => x.severity === s));
          return worst ? severityTone[worst] : null;
        },
      },
    ],
  },
  {
    title: () => t("nav.explore"),
    items: [
      { view: "columns", icon: I.Columns3, label: () => t("nav.columns"), badge: () => count(dataset()?.columns.length ?? 0) },
      { view: "partitions", icon: I.FolderTree, label: () => t("nav.partitions"), badge: () => count(choices()?.partition_count ?? 0), shown: partitioned },
      { view: "skyline", icon: I.ChartNoAxesGantt, label: () => (lance() ? t("nav.fragments") : t("nav.zones")) },
      { view: "forensics", icon: I.History, label: () => t("nav.forensics") },
    ],
  },
  {
    title: () => t("nav.act"),
    items: [
      { view: "simulator", icon: I.Wrench, label: () => t("nav.simulator") },
      { view: "diff", icon: I.GitCompareArrows, label: () => t("nav.diff") },
      { view: "history", icon: I.Clock, label: () => t("nav.history") },
    ],
  },
];

/** Every page's entry, in order. */
export const NAV: NavItem[] = SECTIONS.flatMap((s) => s.items);

/** The pages this dataset has, in order: the View menu's and mod+1…'s. */
export function visiblePages(): NavItem[] {
  return NAV.filter((i) => i.shown?.() ?? true);
}

function Item(props: { item: NavItem }) {
  const index = () => visiblePages().findIndex((i) => i.view === props.item.view);
  const on = () => state().view === props.item.view;
  const enabled = () => dataset() !== null || props.item.view === "diff";
  return (
    <Button
      testID={`nav-${props.item.view}`}
      accessibilityLabel={props.item.label()}
      role="tab"
      selected={on()}
      disabled={!enabled()}
      onPress={() => show(props.item.view)}
      tooltip={index() >= 0 && index() < 9 ? tip(props.item.label(), `mod+${index() + 1}`) : undefined}
      class={`h-7 flex-row items-center gap-2 rounded-md px-2 focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-40 ${on() ? "bg-sidebar-accent" : "hover:bg-sidebar-accent"}`}
    >
      <Icon icon={props.item.icon} size={15} class={on() ? "text-foreground" : "text-muted-foreground"} />
      <Text class={`flex-1 text-[13px] ${on() ? "font-medium text-foreground" : "text-sidebar-foreground"}`} numberOfLines={1}>{props.item.label()}</Text>
      <If when={props.item.badge?.()}>
        {(b) => (
          <View class="flex-row items-center gap-1">
            <If when={props.item.tone?.()}>{(tone) => <View class={`size-1.5 rounded-full ${tone()}`} />}</If>
            <Text testID={`nav-${props.item.view}-badge`} class="text-[11px] tabular-nums text-muted-foreground">{b()}</Text>
          </View>
        )}
      </If>
    </Button>
  );
}

export function Sidebar() {
  const o = () => dataset();
  return (
    <View testID="sidebar" role="navigation" class="flex-1 bg-sidebar">
      <Scroll class="flex-1">
        <View class="gap-4 px-2 py-3">
          <Each of={SECTIONS}>
            {(s) => (
              <View class="gap-0.5">
                <Text class="px-2 pb-1 text-[11px] font-semibold text-muted-foreground">{s().title()}</Text>
                <Each of={s().items.filter((x) => x.shown?.() ?? true)}>{(x) => <Item item={x()} />}</Each>
              </View>
            )}
          </Each>
        </View>
      </Scroll>
      <If when={o()}>
        {(d) => (
          <View testID="sidebar-dataset" class="gap-0.5 border-t border-border px-4 py-3">
            <Text class="text-[11px] font-semibold uppercase text-muted-foreground">{`${d().dataset.format}${d().dataset.format_version ? ` v${d().dataset.format_version}` : ""}`}</Text>
            <Text class="text-[12px] tabular-nums text-muted-foreground" numberOfLines={1}>{`${plural("ov.files", d().totals.active_data_files)} · ${bytes(d().totals.active_data_bytes)}`}</Text>
            <If when={d().dataset.partial}>
              <Text class="text-[11px] text-medium">{t("ov.partial")}</Text>
            </If>
          </View>
        )}
      </If>
    </View>
  );
}

export { keys };
