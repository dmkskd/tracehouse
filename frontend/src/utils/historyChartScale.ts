/**
 * Scales for the History chart: runs placed by start time, values on the
 * metric's range. Shared by the per-run line and the per-bucket trend so both
 * use the same axes.
 */

export interface ChartFrame {
  left: number;
  top: number;
  width: number;
  height: number;
}

export interface TimeScale {
  /** x for a time in ms since epoch, clamped to the frame. */
  xOfMs: (ms: number) => number;
  /** First and last run start; null with fewer than 2 runs. */
  span: { startMs: number; endMs: number } | null;
}

export function historyTimeScale(timesMs: number[], frame: ChartFrame): TimeScale {
  if (timesMs.length === 0) return { xOfMs: () => frame.left + frame.width / 2, span: null };
  const startMs = Math.min(...timesMs);
  const endMs = Math.max(...timesMs);
  const range = endMs - startMs;
  const xOfMs = (ms: number): number => {
    if (timesMs.length === 1 || range === 0) return frame.left + frame.width / 2;
    const x = frame.left + ((ms - startMs) / range) * frame.width;
    return Math.max(frame.left, Math.min(frame.left + frame.width, x));
  };
  return { xOfMs, span: timesMs.length >= 2 ? { startMs, endMs } : null };
}

export interface ValueScale {
  /** 0..1 within [min, max], clamped; 0.5 when the range is empty. */
  normalize: (value: number) => number;
  /** y for a value; larger values higher up. */
  yOf: (value: number) => number;
  /** y of the chart floor. */
  baseline: number;
}

export function historyValueScale(min: number, max: number, frame: ChartFrame): ValueScale {
  const normalize = (value: number): number => {
    if (max === min) return 0.5;
    return Math.max(0, Math.min(1, (value - min) / (max - min)));
  };
  return {
    normalize,
    yOf: value => frame.top + frame.height - normalize(value) * frame.height,
    baseline: frame.top + frame.height,
  };
}
