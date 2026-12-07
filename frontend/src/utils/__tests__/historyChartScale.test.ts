import { describe, it, expect } from 'vitest';
import { historyTimeScale, historyValueScale } from '../historyChartScale';

const frame = { left: 60, top: 20, width: 700, height: 150 };

describe('history chart scales', () => {
  it('places runs by time across the frame and clamps outside times', () => {
    const scale = historyTimeScale([1_000, 3_000, 2_000], frame);
    expect(scale.span).toEqual({ startMs: 1_000, endMs: 3_000 });
    expect(scale.xOfMs(2_000)).toBe(60 + 350);
    expect(scale.xOfMs(9_000)).toBe(760);
  });

  it('centres a single run and reports no span', () => {
    const scale = historyTimeScale([5_000], frame);
    expect(scale.span).toBeNull();
    expect(scale.xOfMs(5_000)).toBe(60 + 350);
  });

  it('maps values bottom-up and clamps to the range', () => {
    const scale = historyValueScale(10, 20, frame);
    expect(scale.yOf(20)).toBe(20);
    expect(scale.yOf(10)).toBe(170);
    expect(scale.yOf(50)).toBe(20);
    expect(historyValueScale(5, 5, frame).normalize(5)).toBe(0.5);
  });
});
