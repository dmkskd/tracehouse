import { useEffect, useState, type RefObject } from 'react';

/**
 * Height in px from the top of `target` to the bottom of the scroll container `container`, less `reserve`, measured
 * whenever the container or its first child (the header) resizes; null until measured or while `ready` is false.
 */
export function useFitHeight(container: RefObject<HTMLElement | null>, target: RefObject<HTMLElement | null>, reserve: number, ready: boolean): number | null {
  const [height, setHeight] = useState<number | null>(null);
  useEffect(() => {
    const box = container.current, el = target.current;
    if (!ready || !box || !el || typeof ResizeObserver === 'undefined') return;
    // ResizeObserver reports each observed element once on observe, so this also takes the first measurement.
    const observer = new ResizeObserver(() => {
      const top = el.getBoundingClientRect().top - box.getBoundingClientRect().top + box.scrollTop;
      setHeight(Math.max(0, box.clientHeight - top - reserve));
    });
    observer.observe(box);
    if (box.firstElementChild) observer.observe(box.firstElementChild);
    return () => observer.disconnect();
  }, [container, target, reserve, ready]);
  return ready ? height : null;
}

/** Rendered width in px of `target`, measured on resize; null until measured. */
export function useWidth(target: RefObject<Element | null>): number | null {
  const [width, setWidth] = useState<number | null>(null);
  useEffect(() => {
    const el = target.current;
    if (!el || typeof ResizeObserver === 'undefined') return;
    const observer = new ResizeObserver(([entry]) => setWidth(entry.contentRect.width));
    observer.observe(el);
    return () => observer.disconnect();
  }, [target]);
  return width;
}
