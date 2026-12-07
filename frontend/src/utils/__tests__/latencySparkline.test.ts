import { describe, it, expect } from 'vitest';
import { latencySparklineGeometry } from '../latencySparkline';

const range = { start_time: '2026-12-07T10:00:00.000Z', end_time: '2026-12-07T11:00:00.000Z', bucket_seconds: 60 };
const t0 = Date.parse(range.start_time) / 1000;
const bucket = (minute: number, p95: number) => ({ start: t0 + minute * 60, calls: 1, p50_ms: p95 / 2, p95_ms: p95, p99_ms: p95 });

describe('latencySparklineGeometry', () => {
  it('joins the line across empty buckets and closes the area at the baseline', () => {
    const g = latencySparklineGeometry([bucket(0, 10), bucket(1, 20), bucket(30, 40)], range, 120, 30);
    expect(g.p95Path.match(/M/g)).toHaveLength(1);
    expect(g.p95Area.endsWith('Z')).toBe(true);
    expect(g.maxMs).toBe(40);
  });

  it('draws a single bucket as a dot with no area', () => {
    const g = latencySparklineGeometry([bucket(5, 10)], range, 120, 30);
    expect(g.p95Path.endsWith('l0.01 0')).toBe(true);
    expect(g.p95Area).toBe('');
  });

  it('places the execution marker by finish time and includes it in the scale', () => {
    const g = latencySparklineGeometry([bucket(0, 10)], range, 120, 30, {
      endTimeMs: Date.parse('2026-12-07T10:30:00.000Z'),
      durationMs: 100,
    });
    expect(g.maxMs).toBe(100);
    expect(g.marker?.x).toBeCloseTo(60);
    expect(g.marker?.y).toBeCloseTo(1.5);
  });
});
