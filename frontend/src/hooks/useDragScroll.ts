import { useEffect, type RefObject } from 'react';

/** Movement in pixels before a press becomes a drag; below it the press stays a click. */
const DRAG_THRESHOLD = 4;

/**
 * Drag-to-pan for a native scroll container. A mouse press anywhere inside, including on
 * a card, scrolls the container once the pointer moves past DRAG_THRESHOLD; the click
 * that ends a drag is dropped so the card under the pointer is not selected. Touch input
 * keeps the browser's own scrolling. Presses on the scrollbars and on form fields are left alone.
 */
export function useDragScroll(ref: RefObject<HTMLElement | null>) {
  useEffect(() => {
    const element = ref.current;
    if (!element) return;
    let press: { pointer: number; x: number; y: number; left: number; top: number } | null = null;
    let dragging = false, dropClick = false;

    const down = (event: PointerEvent) => {
      if (event.button !== 0 || event.pointerType !== 'mouse') return;
      if (event.target instanceof Element && event.target.closest('input, textarea, select, [contenteditable]')) return;
      // The scrollbars belong to the container itself and lie outside its client area.
      if (event.target === element && (event.offsetX >= element.clientWidth || event.offsetY >= element.clientHeight)) return;
      press = { pointer: event.pointerId, x: event.clientX, y: event.clientY, left: element.scrollLeft, top: element.scrollTop };
      dragging = false;
    };
    const move = (event: PointerEvent) => {
      if (!press || event.pointerId !== press.pointer) return;
      const dx = event.clientX - press.x, dy = event.clientY - press.y;
      if (!dragging) {
        if (Math.hypot(dx, dy) < DRAG_THRESHOLD) return;
        dragging = true;
        element.setPointerCapture(event.pointerId);
        element.dataset.dragging = 'true';
        window.getSelection()?.removeAllRanges();
      }
      element.scrollLeft = press.left - dx;
      element.scrollTop = press.top - dy;
    };
    const up = (event: PointerEvent) => {
      if (!press || event.pointerId !== press.pointer) return;
      if (dragging) {
        dropClick = true;
        // The click, when the browser sends one, follows pointerup in the same task.
        setTimeout(() => { dropClick = false; });
        if (element.hasPointerCapture(event.pointerId)) element.releasePointerCapture(event.pointerId);
        delete element.dataset.dragging;
      }
      press = null;
      dragging = false;
    };
    const click = (event: MouseEvent) => {
      if (!dropClick) return;
      dropClick = false;
      event.stopPropagation();
      event.preventDefault();
    };

    element.addEventListener('pointerdown', down);
    element.addEventListener('pointermove', move);
    element.addEventListener('pointerup', up);
    element.addEventListener('pointercancel', up);
    element.addEventListener('click', click, { capture: true });
    return () => {
      element.removeEventListener('pointerdown', down);
      element.removeEventListener('pointermove', move);
      element.removeEventListener('pointerup', up);
      element.removeEventListener('pointercancel', up);
      element.removeEventListener('click', click, { capture: true });
      delete element.dataset.dragging;
    };
  }, [ref]);
}
