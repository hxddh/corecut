// The table's queries: where they are typed, what each reads now, and what
// a plan would make of it. Everything else in the app follows from them.
import { computed, effect, signal, Text, View } from "nsh";
import { Input } from "nsh/base";
import { t } from "nsh/i18n";
import { bytes, share } from "../format";
import * as I from "../icons";
import { copyTrainingScript, dataset, isLance, planEffect, queryLines, setQueries, state } from "../store";
import type { BatchAdvice, PlanEffect, QueryReads, QueryView } from "../types";
import { Btn, Card, Icon, tip, TYPE, PLAIN } from "../ui";
import { reasonText } from "../words";
import { ReadBar } from "../charts";

/** How long typing pauses before the queries are read. */
const PAUSE_MS = 500;

/** One condition a line; what is wrong with a line shows under the box. */
export function QueryBox() {
  const stored = computed(() => state().queries);
  const draft = signal(stored());
  let sent = stored();
  let timer: number | undefined;
  // Another table, or queries kept from before: the box follows, never over
  // what is being typed.
  effect(() => {
    const s = stored();
    if (s !== sent) {
      sent = s;
      draft.set(s);
    }
  });
  const send = () => {
    if (timer !== undefined) clearTimeout(timer);
    timer = undefined;
    if (draft() === sent) return;
    sent = draft();
    setQueries(sent);
  };
  const type = (text: string) => {
    draft.set(text);
    if (timer !== undefined) clearTimeout(timer);
    timer = setTimeout(send, PAUSE_MS);
  };
  const lines = () => Math.min(8, Math.max(2, draft().split("\n").length));
  const errors = () => queryLines().filter((l) => l.error !== null);
  return (
    <Card title={t("q.title")} testID="queries">
      <Input
        {...PLAIN}
        testID="queries-input"
        multiline
        accessibilityLabel={t("q.title")}
        placeholder={isLance() ? "id = 42\nvector(embedding, 10)\nSELECT image, label WHERE take(256)" : "user_id = 42 AND ts >= '2026-01-01'\nSELECT image, label WHERE take(256)"}
        value={draft()}
        onChange={(e: { value: string }) => type(e.value)}
        onBlur={send}
        style={{ height: lines() * 20 + 14 }}
        class={`rounded-md border border-input bg-background px-2.5 py-1.5 ${TYPE.mono} leading-5 text-foreground placeholder:text-muted-foreground focus:border-ring`}
      />
      <Each of={errors()}>
        {(l) => (
          <View testID={`query-error-${l().line}`} class="flex-row items-start gap-1.5">
            <Icon icon={I.CircleAlert} size={13} class="mt-0.5 text-critical" />
            <Text class="flex-1 text-[12px] text-foreground select-text">{`${t("q.error", { line: l().line })} ${l().error}`}</Text>
          </View>
        )}
      </Each>
      <Text class={`${TYPE.caption} text-muted-foreground`}>{isLance() ? t("q.hintLance") : t("q.hint")}</Text>
    </Card>
  );
}

/** What a query reads, as text: `1.2 MiB of 5.0 MiB (24%)`. */
const readText = (r: QueryReads) => t("q.reads", { bytes: bytes(r.bytes), total: bytes(r.total_bytes), share: share(r.total_bytes ? r.bytes / r.total_bytes : 0) });

/** One query and the part of the table it reads now. */
function Reads(props: { id: string; text: string; view: QueryView }) {
  const v = () => props.view;
  const more = (r: QueryReads) =>
    [
      r.basis === "upper_bound" ? t("q.upperBound") : "",
      r.requests ? t("q.requests", { n: r.requests.toLocaleString() }) : "",
      r.row_bytes ? t("q.perRow", { bytes: bytes(r.row_bytes) }) : "",
      r.unpruned.length > 0 ? t("q.unpruned", { columns: r.unpruned.join(", ") }) : "",
    ].filter((x) => x !== "").join(" · ");
  return (
    <View testID={`reads-${props.id}`} class="gap-1">
      <Text class={`${TYPE.mono} text-foreground line-clamp-1`} tooltip={tip(props.text)}>{props.text}</Text>
      <If when={v().reads} else={<Text testID={`reads-reason-${props.id}`} class={`${TYPE.caption} text-muted-foreground`} tooltip={tip(v().reason ?? "")}>{t("q.noNumber", { why: reasonText(v()) })}</Text>}>
        {(r) => (
          <View class="gap-1">
            <View class="flex-row items-center gap-3">
              <ReadBar bytes={r().bytes} total={r().total_bytes} label={readText(r())} />
              <Text testID={`reads-text-${props.id}`} class="w-[240px] text-right text-[12px] tabular-nums text-foreground">{readText(r())}</Text>
            </View>
            <If when={r().bytes === 0}>
              <Text testID={`reads-none-${props.id}`} class={`${TYPE.caption} text-muted-foreground`}>{t("q.readsNone")}</Text>
            </If>
            <If when={more(r())}>
              <Text testID={`reads-unpruned-${props.id}`} class={`${TYPE.caption} text-muted-foreground`}>{more(r())}</Text>
            </If>
            <If when={v().batch}>{(b) => <Batch id={props.id} advice={b()} reads={r()} />}</If>
          </View>
        )}
      </If>
    </View>
  );
}

/** Whether a training batch reads what its rows hold, and what would. */
function Batch(props: { id: string; advice: BatchAdvice; reads: QueryReads }) {
  const needed = () => props.reads.needed_bytes ?? 0;
  const verdict = () =>
    t(`batch.${props.advice.verdict}`, { needed: bytes(needed()), times: Math.round(props.reads.bytes / Math.max(1, needed())).toLocaleString() });
  return (
    <View testID={`batch-${props.id}`} class="gap-1">
      <Text testID={`batch-verdict-${props.id}`} class="text-[12px] font-medium text-foreground">{verdict()}</Text>
      <Each of={props.advice.options}>
        {(o) => (
          <View class="flex-row items-center gap-2">
            <Text testID={`batch-${o().change}-${props.id}`} class={`flex-1 ${TYPE.caption} text-muted-foreground select-text`}>{t(`batch.${o().change}`, { query: o().text, bytes: bytes(o().bytes) })}</Text>
            <If when={o().change === "copy"}>
              <Btn label={t("batch.script")} icon={I.Copy} variant="ghost" size="sm" testID={`batch-script-${props.id}`} onPress={() => void copyTrainingScript()} />
            </If>
          </View>
        )}
      </Each>
    </View>
  );
}

/** Per query, the part of the table it reads now, and the conditions that
 *  skip nothing. */
export function WastedReads() {
  const good = () => queryLines().filter((l) => l.view !== null);
  return (
    <If when={good().length > 0} else={<Typical />}>
      <Card title={t("q.wasted")} testID="wasted">
        <Each of={good()}>{(l) => <Reads id={String(l().line)} text={l().text} view={l().view!} />}</Each>
      </Card>
    </If>
  );
}

/** Without a query: what typical ones read, and that nothing says which
 *  rewrite would pay. */
function Typical() {
  const list = () => dataset()?.typical ?? [];
  return (
    <If when={dataset() && queryLines().length === 0}>
      <View class="gap-3">
        <If when={list().length > 0}>
          <Card title={t("q.typical")} testID="typical">
            <Each of={list()}>{(q, i) => <Reads id={`typical-${i()}`} text={q().text} view={q()} />}</Each>
          </Card>
        </If>
        <Text testID="health-only" class={`${TYPE.caption} text-muted-foreground`}>{t("q.healthOnly")}</Text>
      </View>
    </If>
  );
}

/** Whether the queries are known to gain nothing by the plan. */
export const paysNever = (e: PlanEffect | null) => e !== null && e.known > 0 && e.payback_queries === null;

/** When a rewrite pays back: the bytes it reads and writes over what one
 *  round of the queries saves. The only payback the app shows. */
export function paybackText(e: PlanEffect | null): string {
  if (!e) return "";
  if (e.queries.length === 0) return t("pay.noQueries");
  if (e.known === 0) return t("pay.unknown");
  if (e.payback_queries === null) return t("pay.never");
  const p = { saved: bytes(e.saved_bytes), n: e.payback_queries.toLocaleString(), rewrite: bytes(e.rewrite_bytes) };
  return e.queries.length === 1 ? t("pay.one", p) : e.known < e.queries.length ? t("pay.some", p) : t("pay.all", p);
}

/** Each query under the plan in view: what it reads now and would read. */
export function PlanReads() {
  const qs = () => planEffect()?.queries ?? [];
  const row = (label: string, r: QueryReads) => (
    <View class="flex-row items-center gap-3">
      <Text class={`w-[72px] ${TYPE.caption} text-muted-foreground`}>{label}</Text>
      <ReadBar bytes={r.bytes} total={r.total_bytes} label={readText(r)} />
      <Text class="w-[76px] text-right text-[12px] tabular-nums text-foreground">{bytes(r.bytes)}</Text>
    </View>
  );
  const why = (q: QueryView) => (q.reads && q.predicted ? "" : t("q.noNumber", { why: reasonText(q) }));
  return (
    <If when={planEffect()}>
      <View testID="plan-reads" class="gap-3">
        <Each of={qs()}>
          {(q, i) => (
            <View testID={`plan-read-${i()}`} class="gap-1">
              <Text class={`${TYPE.mono} text-foreground line-clamp-1`} tooltip={tip(q().text)}>{q().text}</Text>
              <If when={q().reads}>{(r) => row(t("q.now"), r())}</If>
              <If when={q().predicted}>{(r) => row(r().basis === "upper_bound" ? t("q.atMost") : t("q.afterPlan"), r())}</If>
              <If when={why(q())}>
                <Text class={`${TYPE.caption} text-muted-foreground`}>{why(q())}</Text>
              </If>
            </View>
          )}
        </Each>
        <Text testID="payback" class="text-[13px] font-medium text-foreground">{paybackText(planEffect())}</Text>
      </View>
    </If>
  );
}
