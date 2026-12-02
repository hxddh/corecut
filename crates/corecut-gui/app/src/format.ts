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
  const s = i === 0 ? `${v} B` : `${v.toFixed(1)} ${UNITS[i]}`;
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
  return n.toLocaleString("en-US");
}

export function signed(n: number): string {
  return n > 0 ? `+${n}` : `${n}`;
}
