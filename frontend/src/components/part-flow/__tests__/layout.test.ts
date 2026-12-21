import { describe, expect, it } from 'vitest';
import { BASE_LANES, MIN_LANES, laneHeights } from '../layout';

// 1256-unit viewBox drawn 628 px wide: 2 units per px. Titles, gaps and axis take 236 units; BASE_LANES total 484, MIN_LANES 208.
describe('Part flow chart fitted to the page height', () => {
  it('gives extra room to the active-parts lane', () => {
    expect(laneHeights(700, 628, 1256, 236)).toEqual({ ...BASE_LANES, active: 240 + 1400 - 236 - 484 });
  });
  it('shrinks every lane in proportion when the room is short, down to MIN_LANES', () => {
    // 346 units of room: halfway between 208 and 484.
    expect(laneHeights(291, 628, 1256, 236)).toEqual({ insert: 48, active: 160, attempts: 60, pool: 39, select: 39 });
    expect(laneHeights(100, 628, 1256, 236)).toEqual(MIN_LANES);
  });
  it('uses BASE_LANES until measured', () => {
    expect(laneHeights(null, 628, 1256, 236)).toEqual(BASE_LANES);
    expect(laneHeights(700, null, 1256, 236)).toEqual(BASE_LANES);
  });
});
