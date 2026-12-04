// Plurals: a key's `.one` and `.other` forms, chosen by `n` (Chinese has the
// same text in both).
import { t } from "nsh/i18n";
import { count } from "./format";

/** `t(key.one | key.other)` with `n` formatted, and the other parameters. */
export function plural(key: string, n: number, params: Record<string, string | number> = {}): string {
  // Keys are checked at run time: a missing one shows as `<locale>.<key>`.
  const tt = t as unknown as (k: string, p: Record<string, string | number>) => string;
  return tt(`${key}.${n === 1 ? "one" : "other"}`, { n: count(n), ...params });
}

/** `t` for a key built at run time. */
export function tk(key: string, params: Record<string, string | number> = {}): string {
  const tt = t as unknown as (k: string, p: Record<string, string | number>) => string;
  return tt(key, params);
}
