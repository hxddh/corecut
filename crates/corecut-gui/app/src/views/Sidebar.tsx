// The sidebar: the pages in the order of an investigation — what is wrong,
// where, why, then what to do about it and whether it worked.
import { signal, Scroll, Text, View } from "nsh";
import { Button } from "nsh/base";
import { t } from "nsh/i18n";
import { bytes, count } from "../format";
import { plural } from "../i18n";
import * as I from "../icons";
import { asDragItem, choices, dataset, dropOnDiff, show, state } from "../store";
import type { ViewName } from "../types";
import { baseName } from "../format";
import { Icon, severityTone, tip, TYPE } from "../ui";
import { pageAction } from "../keys";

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
  // Compare takes a column dropped on it: the page then follows that column.
  const takesDrops = props.item.view === "diff";
  const over = signal(false);
  const button = (
    <Button
      testID={`nav-${props.item.view}`}
      accessibilityLabel={props.item.label()}
      role="tab"
      selected={on()}
      disabled={!enabled()}
      onPress={() => show(props.item.view)}
      tooltip={tip(props.item.label(), index() >= 0 ? pageAction(index()) : undefined)}
      class={`h-7 flex-row items-center gap-2 rounded-md px-2 focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-40 ${on() ? "bg-sidebar-accent" : "hover:bg-sidebar-accent"} ${over() ? "ring-2 ring-primary" : ""}`}
    >
      <Icon icon={props.item.icon} size={15} class={on() ? "text-foreground" : "text-muted-foreground"} />
      <Text class={`flex-1 text-[13px] ${on() ? "font-medium text-foreground" : "text-sidebar-foreground"} line-clamp-1`}>{props.item.label()}</Text>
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
  if (!takesDrops) return button;
  return (
    <View
      testID={`drop-${props.item.view}`}
      canDrop={(v: unknown) => asDragItem(v)?.kind === "column"}
      onDragEnter={() => over.set(true)}
      onDragLeave={() => over.set(false)}
      onDrop={(e: { value: unknown }) => {
        over.set(false);
        dropOnDiff(e.value);
      }}
    >
      {button}
    </View>
  );
}

/** A section title of the macOS source list. */
function SourceHeader(props: { title: string }) {
  return <Text role="header" class={`px-2 pb-1 pt-1 ${TYPE.micro} font-semibold text-muted-foreground`}>{props.title}</Text>;
}

/** macOS: a source list in the system's sidebar material, its sections the
 *  dataset (what is open, and its size) and its views. */
function SourceList() {
  return (
    <View testID="sidebar" role="navigation" class="flex-1">
      <Scroll class="flex-1">
        <View class="gap-4 px-2 pb-3 pt-2">
          <View testID="sidebar-section-dataset" class="gap-0.5">
            <SourceHeader title={t("nav.dataset")} />
            <If when={dataset()} else={<Text class={`px-2 ${TYPE.caption} text-muted-foreground`}>{state().diff ? t("bar.comparison") : t("nav.noDataset")}</Text>}>
              {(d) => (
                <View testID="sidebar-dataset" class="gap-0.5 rounded-md px-2 py-1">
                  <Text class={`${TYPE.body} font-medium text-foreground line-clamp-1`}>{state().source ? baseName(state().source!) : d().dataset.format}</Text>
                  <Text class={`${TYPE.micro} tabular-nums text-muted-foreground line-clamp-1`}>{`${d().dataset.format}${d().dataset.format_version ? ` v${d().dataset.format_version}` : ""} · ${plural("ov.files", d().totals.active_data_files)} · ${bytes(d().totals.active_data_bytes)}`}</Text>
                  <If when={d().dataset.partial}>
                    <Text class={`${TYPE.micro} text-medium`}>{t("ov.partial")}</Text>
                  </If>
                </View>
              )}
            </If>
          </View>
          <View testID="sidebar-section-views" class="gap-0.5">
            <SourceHeader title={t("nav.views")} />
            <Each of={NAV.filter((x) => x.shown?.() ?? true)}>{(x) => <Item item={x()} />}</Each>
          </View>
        </View>
      </Scroll>
    </View>
  );
}

export function Sidebar(props: { sourceList?: boolean }) {
  if (props.sourceList) return <SourceList />;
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
            <Text class="text-[12px] tabular-nums text-muted-foreground line-clamp-1">{`${plural("ov.files", d().totals.active_data_files)} · ${bytes(d().totals.active_data_bytes)}`}</Text>
            <If when={d().dataset.partial}>
              <Text class="text-[11px] text-medium">{t("ov.partial")}</Text>
            </If>
          </View>
        )}
      </If>
    </View>
  );
}

