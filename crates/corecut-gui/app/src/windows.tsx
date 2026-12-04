// The app's own windows (Settings, the rule reference): a window of their
// own on the desktops, a sheet over the main window elsewhere.
import type { JSX } from "nsh";
import { signal, View } from "nsh";
import { isAvailable as hasWindows, Window } from "nsh/desktop";

/** What a sheet shows, where there are no windows. */
export const sheet = signal<{ id: string; render: (done?: () => void) => JSX.Element } | null>(null);

/** Opens `render` in the window `id` (focusing it when open), or as a sheet. */
export function openWindow(id: string, title: string, size: { width: number; height: number }, render: (done?: () => void) => JSX.Element) {
  if (hasWindows) {
    try {
      Window.open(() => render(), {
        id,
        title,
        defaultSize: size,
        minSize: { width: Math.min(size.width, 520), height: Math.min(size.height, 400) },
        minimizable: false,
        maximizable: false,
        defaultPosition: "center",
        restoreBounds: true,
      });
      return;
    } catch (e) {
      console.warn(`${id} window: ${String((e as Error)?.message ?? e)}`);
    }
  }
  sheet.set({ id, render });
}

/** The sheet, over the main window. */
export function Sheet() {
  return (
    <If when={sheet()}>
      {(s) => (
        <View class="absolute inset-0 items-center justify-center bg-background/70">
          <View class="h-[560px] w-[640px] overflow-hidden rounded-xl border border-border bg-background shadow-xl">{s().render(() => sheet.set(null))}</View>
        </View>
      )}
    </If>
  );
}
