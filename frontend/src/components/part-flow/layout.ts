/** Plot heights in chart (viewBox) units: INSERT, active parts, merge attempts, merge pool, SELECT. */
export interface LaneHeights { insert: number; active: number; attempts: number; pool: number; select: number }

/** Heights when the chart is not measured, and the heights it fits from. */
export const BASE_LANES: LaneHeights = { insert: 64, active: 240, attempts: 80, pool: 50, select: 50 };
/** Smallest heights; below them the chart scrolls. */
export const MIN_LANES: LaneHeights = { insert: 32, active: 80, attempts: 40, pool: 28, select: 28 };

const KEYS = Object.keys(BASE_LANES) as (keyof LaneHeights)[];
const total = (lanes: LaneHeights) => KEYS.reduce((sum, key) => sum + lanes[key], 0);

/**
 * Plot heights so a chart `widthPx` wide, drawn from a `viewWidth`-unit viewBox, fits `availablePx` when its titles,
 * gaps and time axis take `fixedUnits`. Extra room goes to the active-parts lane; less room shrinks every lane from
 * BASE_LANES towards MIN_LANES in proportion. BASE_LANES until both sizes are measured.
 */
export function laneHeights(availablePx: number | null, widthPx: number | null, viewWidth: number, fixedUnits: number): LaneHeights {
  if (availablePx === null || !widthPx) return BASE_LANES;
  const room = availablePx * viewWidth / widthPx - fixedUnits;
  const base = total(BASE_LANES), min = total(MIN_LANES);
  if (room >= base) return { ...BASE_LANES, active: Math.floor(BASE_LANES.active + room - base) };
  const f = Math.max(0, (room - min) / (base - min));
  return Object.fromEntries(KEYS.map(key => [key, Math.floor(MIN_LANES[key] + (BASE_LANES[key] - MIN_LANES[key]) * f)])) as unknown as LaneHeights;
}
