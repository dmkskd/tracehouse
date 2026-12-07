import { describe, it, expect } from 'vitest';
import { durationPercentiles, formatBucketSeconds, isQueryHash, latencyBucketSeconds, latencyConsistency, latencySpread } from '../latency.js';

describe('durationPercentiles', () => {
  it('interpolates linearly like ClickHouse quantiles(0.5, 0.95, 0.99)', () => {
    // clickhouse local: SELECT quantiles(0.5, 0.95, 0.99)(number) FROM numbers(1, 10) → [5.5, 9.55, 9.91]
    const p = durationPercentiles([10, 3, 7, 1, 5, 2, 9, 4, 8, 6]);
    expect(p.p50_ms).toBeCloseTo(5.5);
    expect(p.p95_ms).toBeCloseTo(9.55);
    expect(p.p99_ms).toBeCloseTo(9.91);
  });
});

describe('latencySpread / latencyConsistency', () => {
  it('rates p95/p50', () => {
    expect(latencyConsistency(latencySpread({ p50_ms: 10, p95_ms: 15 }))).toBe('consistent');
    expect(latencyConsistency(latencySpread({ p50_ms: 10, p95_ms: 30 }))).toBe('variable');
    expect(latencyConsistency(latencySpread({ p50_ms: 10, p95_ms: 80 }))).toBe('erratic');
    expect(latencySpread({ p50_ms: 0, p95_ms: 3 })).toBeNull();
  });
});

describe('latencyBucketSeconds', () => {
  it('gives about 60 round-width buckets per range', () => {
    const at = (min: number) => new Date(Date.UTC(2026, 11, 7, 10, min)).toISOString();
    expect(latencyBucketSeconds(at(0), at(15))).toBe(15);
    expect(latencyBucketSeconds(at(0), at(60))).toBe(60);
    expect(latencyBucketSeconds(at(0), at(89))).toBe(120);
    expect(latencyBucketSeconds(at(0), at(180))).toBe(300);
    expect(formatBucketSeconds(120)).toBe('2 min');
    expect(formatBucketSeconds(15)).toBe('15 s');
    expect(formatBucketSeconds(3600)).toBe('1 h');
  });
});

describe('isQueryHash', () => {
  it('accepts UInt64 decimal values only', () => {
    expect(isQueryHash('18446744073709551615')).toBe(true);
    expect(isQueryHash('18446744073709551616')).toBe(false);
    expect(isQueryHash('12a')).toBe(false);
  });
});
