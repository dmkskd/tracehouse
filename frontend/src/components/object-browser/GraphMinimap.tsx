import { useCallback, useEffect, useRef, useState, type PointerEvent, type RefObject } from 'react';

type Box = { x: number; y: number; width: number; height: number };

interface Props {
  /** The scrolling `.graph` element. */
  scroller: RefObject<HTMLDivElement | null>;
  /** The unscaled lanes element; its box is the minimap's coordinate space. */
  content: RefObject<HTMLDivElement | null>;
  width: number;
  height: number;
  zoom: number;
  lanes: readonly Box[];
  cards: readonly Box[];
}

/** Overview of the column diagram with the scrolled viewport, as in the isometric view's
 * SceneOverview. Coordinates are unscaled lane pixels; navigation scrolls the diagram. */
export function GraphMinimap({ scroller, content, width, height, zoom, lanes, cards }: Props) {
  const drag = useRef<{ pointer: number; offsetX: number; offsetY: number } | null>(null);
  const [view, setView] = useState<Box | null>(null);
  const measure = useCallback((): Box | null => {
    const s = scroller.current, c = content.current;
    if (!s || !c) return null;
    const outer = s.getBoundingClientRect(), inner = c.getBoundingClientRect();
    return { x: (outer.left + s.clientLeft - inner.left) / zoom, y: (outer.top + s.clientTop - inner.top) / zoom,
      width: s.clientWidth / zoom, height: s.clientHeight / zoom };
  }, [scroller, content, zoom]);
  useEffect(() => {
    const s = scroller.current;
    if (!s) return;
    const update = () => setView(measure());
    update();
    s.addEventListener('scroll', update, { passive: true });
    const observer = typeof ResizeObserver === 'undefined' ? null : new ResizeObserver(update);
    observer?.observe(s);window.addEventListener('resize', update);
    return () => { s.removeEventListener('scroll', update);observer?.disconnect();window.removeEventListener('resize', update); };
  }, [scroller, measure, width, height]);
  // The whole diagram is on screen: nothing to navigate.
  if (!view || !width || !height || (view.width >= width && view.height >= height)) return null;
  const scrollTo = (x: number, y: number) => {
    const s = scroller.current, current = measure();
    if (!s || !current) return;
    const cx = Math.max(0, Math.min(width, x)), cy = Math.max(0, Math.min(height, y));
    s.scrollLeft += (cx - (current.x + current.width / 2)) * zoom;
    s.scrollTop += (cy - (current.y + current.height / 2)) * zoom;
  };
  const mapPoint = (event: PointerEvent<SVGSVGElement>) => {
    const matrix = event.currentTarget.getScreenCTM();
    return matrix ? new DOMPoint(event.clientX, event.clientY).matrixTransform(matrix.inverse()) : null;
  };
  const finishDrag = (event: PointerEvent<SVGSVGElement>) => {
    if (drag.current?.pointer !== event.pointerId) return;
    drag.current = null;
    if (event.currentTarget.hasPointerCapture(event.pointerId)) event.currentTarget.releasePointerCapture(event.pointerId);
  };
  const mapScale = Math.min(158 / (width + 40), 140 / (height + 40));
  return <div className="graph-overview" title="Click or drag to pan · Arrow keys to move">
    <svg viewBox={`-20 -20 ${width + 40} ${height + 40}`} preserveAspectRatio="xMidYMid meet"
      role="button" tabIndex={0} aria-label="Diagram minimap. Click or drag to pan; arrow keys to move."
      onKeyDown={event => {
        const delta = { ArrowLeft: [-100, 0], ArrowRight: [100, 0], ArrowUp: [0, -100], ArrowDown: [0, 100] }[event.key];
        const current = measure();
        if (!delta || !current) return;
        event.preventDefault();
        scrollTo(current.x + current.width / 2 + delta[0], current.y + current.height / 2 + delta[1]);
      }}
      onPointerDown={event => {
        if (event.button !== 0 || drag.current) return;
        const point = mapPoint(event), current = measure();
        if (!point || !current) return;
        event.preventDefault();event.currentTarget.focus();
        const inside = (event.target as Element).classList.contains('graph-map-viewport');
        drag.current = { pointer: event.pointerId,
          offsetX: inside ? current.x + current.width / 2 - point.x : 0, offsetY: inside ? current.y + current.height / 2 - point.y : 0 };
        event.currentTarget.setPointerCapture(event.pointerId);
        if (!inside) scrollTo(point.x, point.y);
      }}
      onPointerMove={event => {
        const start = drag.current;
        if (!start || start.pointer !== event.pointerId) return;
        const point = mapPoint(event);
        if (point) scrollTo(point.x + start.offsetX, point.y + start.offsetY);
      }}
      onPointerUp={finishDrag} onPointerCancel={finishDrag} onLostPointerCapture={() => { drag.current = null; }}>
      {lanes.map((lane, i) => <rect key={i} {...lane} className="graph-map-lane" />)}
      {cards.filter(card => card.width * mapScale >= 3 && card.height * mapScale >= 2).map((card, i) => <rect key={i} {...card} className="graph-map-card" />)}
      <rect x={view.x} y={view.y} width={view.width} height={view.height} className="graph-map-viewport" />
    </svg>
  </div>;
}
