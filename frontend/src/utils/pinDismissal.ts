/** Marks a page region where clicks act on the pin (chart, navigator, Operations). */
export const PIN_SCOPE_ATTR = 'data-pin-scope';

const INTERACTIVE_SELECTOR = [
  'button', 'a[href]', 'input', 'select', 'textarea', 'label', 'summary', '[contenteditable]',
  '[role="button"]', '[role="link"]', '[role="tab"]', '[role="menuitem"]', '[role="option"]',
  '[role="checkbox"]', '[role="radio"]', '[role="switch"]', '[role="combobox"]', '[role="slider"]',
  '[tabindex]:not([tabindex="-1"])',
].join(',');

/**
 * A press unpins when it lands on blank page surface: inside the page root,
 * outside every pin scope, and outside any control. Portaled content (modals,
 * event popups, menus) sits outside the root and keeps the pin.
 */
export function isPinDismissPress(target: EventTarget | null, root: Element): boolean {
  if (!(target instanceof Element) || !root.contains(target)) return false;
  return !target.closest(`[${PIN_SCOPE_ATTR}], ${INTERACTIVE_SELECTOR}`);
}
