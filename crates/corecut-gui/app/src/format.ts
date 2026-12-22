// Number formatting shared by the views.

const UNITS = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];

export function bytes(n: number | null | undefined): string {
  if (n === null || n === undefined || !Number.isFinite(n)) return "–";
  let v = Math.abs(n);
  let i = 0;
  while (v >= 1024 && i < UNITS.length - 1) {
    v /= 1024;
    i++;
  }
  const s = i === 0 ? `${Math.round(v)} B` : `${v.toFixed(1)} ${UNITS[i]}`;
  return n < 0 ? `-${s}` : s;
}

export function signedBytes(n: number): string {
  return n > 0 ? `+${bytes(n)}` : bytes(n);
}

export function num(v: string | number | null | undefined): number | null {
  if (v === null || v === undefined) return null;
  const x = typeof v === "number" ? v : parseFloat(v);
  return Number.isFinite(x) ? x : null;
}

export function pct(v: string | number | null | undefined, digits = 1): string {
  const x = num(v);
  return x === null ? "–" : `${(x * 100).toFixed(digits)}%`;
}

export function fixed(v: string | number | null | undefined, digits = 3): string {
  const x = num(v);
  return x === null ? "–" : x.toFixed(digits);
}

export function count(n: number | null | undefined): string {
  if (n === null || n === undefined) return "–";
  // The system's digit grouping (1,234 · 1.234 · 1 234).
  return n.toLocaleString();
}

export function signed(n: number): string {
  return n > 0 ? `+${n}` : `${n}`;
}

/** A share: whole percents from 10%, one decimal below, `<0.1%` for a trace. */
export function share(v: string | number | null | undefined): string {
  const x = num(v);
  if (x === null) return "–";
  if (x > 0 && x < 0.001) return "<0.1%";
  return `${(x * 100).toFixed(x >= 0.1 || x === 0 ? 0 : 1)}%`;
}

/** The last part of a path or URI: the name a dataset goes by. */
export function baseName(location: string): string {
  const trimmed = location.replace(/[\\/]+$/, "");
  const parts = trimmed.split(/[\\/]/);
  return parts[parts.length - 1] || location;
}

/** A path shortened in its middle to `max` characters. */
export function middle(text: string, max = 48): string {
  if (text.length <= max) return text;
  const keep = Math.floor((max - 1) / 2);
  return `${text.slice(0, keep)}…${text.slice(text.length - keep)}`;
}

/** A timestamp in this computer's time zone as `YYYY-MM-DD HH:MM`. */
export function when(ms: number | null | undefined): string {
  if (ms === null || ms === undefined) return "–";
  const d = new Date(ms);
  const p = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}`;
}

/** `when` to the second, in local time. */
export const whenSecond = (ms: number | null | undefined): string => (ms === null || ms === undefined ? "–" : `${when(ms).slice(11)}:${String(new Date(ms).getSeconds()).padStart(2, "0")}`);

/** A path's last `n` parts: a data file with its partition folder. */
export function tail(path: string, n = 2): string {
  return path.split(/[\\/]/).filter((x) => x !== "").slice(-n).join("/");
}

/** A UTC timestamp to the second: `YYYY-MM-DD HH:MM:SS`. */
export function whenExact(ms: number | null | undefined): string {
  if (ms === null || ms === undefined) return "–";
  const d = new Date(ms);
  return `${when(ms)}:${String(d.getUTCSeconds()).padStart(2, "0")}`;
}
