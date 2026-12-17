// The workbench's shortcuts as named actions (nsh's action keymap): one
// table says which key runs which action, and the menus, the tooltips and
// Settings' list of shortcuts read the keys back from the keymap
// (`keymap.keystrokesFor`), so what they show is what runs — the
// platform's own spelling, and any key a later table rebinds.
import { keymap } from "nsh";

/** The actions and their default keys (`mod` is ⌘ on Apple platforms, Ctrl elsewhere). */
export const ACTIONS = {
  "corecut::Open": "mod+o",
  "corecut::OpenLocation": "mod+k",
  "corecut::ScanFolder": "mod+shift+o",
  "corecut::Compare": "mod+d",
  "corecut::Rescan": "mod+r",
  "corecut::RescanCompare": "mod+shift+r",
  "corecut::Close": "mod+shift+w",
  "corecut::Settings": "mod+,",
  "corecut::ToggleSidebar": "mod+alt+s",
  "corecut::ToggleEvidence": "mod+e",
  "corecut::RunQuery": "mod+enter",
  "corecut::Find": "mod+f",
  /** Shown only (the Cancel buttons): Esc is bound by `App.tsx` itself,
   *  where it cancels a job, closes the find bar or the evidence pane. */
  "corecut::Cancel": "escape",
  "corecut::Page1": "mod+1",
  "corecut::Page2": "mod+2",
  "corecut::Page3": "mod+3",
  "corecut::Page4": "mod+4",
  "corecut::Page5": "mod+5",
  "corecut::Page6": "mod+6",
  "corecut::Page7": "mod+7",
  "corecut::Page8": "mod+8",
  "corecut::Page9": "mod+9",
} as const;

export type ActionName = keyof typeof ACTIONS;

/** Actions with a key to show but no binding in the table. */
const SHOWN_ONLY = new Set<ActionName>(["corecut::Cancel"]);

let loaded = false;
/** Loads the table over the platform's defaults (once). */
export function loadKeymap() {
  if (loaded) return;
  loaded = true;
  // A table binds keystrokes to actions: `{ "mod+e": "corecut::ToggleEvidence" }`.
  // Esc stays out of the table: the platform's own uses of it come first.
  const bound = Object.entries(ACTIONS).filter(([action]) => !SHOWN_ONLY.has(action as ActionName));
  keymap.load([{ bindings: Object.fromEntries(bound.map(([action, key]) => [key, action])) }]);
}

/** The first key that runs `action` (as a menu's `shortcut` takes it), none when no key does. */
export function shortcutOf(action: ActionName): string | undefined {
  if (SHOWN_ONLY.has(action)) return ACTIONS[action];
  loadKeymap();
  return keymap.keystrokesFor(action)[0];
}

/** The key of `action` as menus and hints write it here (⇧⌘R, Ctrl+Shift+R), "" when no key runs it. */
export function shortcutLabel(action: ActionName): string {
  const k = shortcutOf(action);
  if (!k) return "";
  try {
    return keymap.label(k);
  } catch {
    return k;
  }
}

/** The action that shows page `i` (from 0) of the sidebar's. */
export function pageAction(i: number): ActionName | undefined {
  return i < 9 ? (`corecut::Page${i + 1}` as ActionName) : undefined;
}

/** Runs `handler` when a key runs `action`; removed with the component that made it. */
export function onAction(action: ActionName, handler: () => void) {
  loadKeymap();
  return keymap.onAction(action, () => handler());
}
