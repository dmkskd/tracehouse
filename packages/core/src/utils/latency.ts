/**
 * Duration percentiles shared by the History tab (computed from fetched rows)
 * and the query list latency trends (computed by ClickHouse).
 */

export interface LatencyPercentiles {
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
}

/**
 * Linear-interpolation percentile over an ascending array, the same method as
 * ClickHouse `quantile`/`quantiles` for samples within the reservoir size.
 */
export function percentile(sortedValues: number[], p: number): number {
  if (sortedValues.length === 0) return 0;
  if (sortedValues.length === 1) return sortedValues[0]!;
  const index = (p / 100) * (sortedValues.length - 1);
  const lower = Math.floor(index);
  const upper = Math.ceil(index);
  if (lower === upper) return sortedValues[lower]!;
  return sortedValues[lower]! + (sortedValues[upper]! - sortedValues[lower]!) * (index - lower);
}

export function durationPercentiles(durationsMs: number[]): LatencyPercentiles {
  const sorted = [...durationsMs].sort((a, b) => a - b);
  return {
    p50_ms: percentile(sorted, 50),
    p95_ms: percentile(sorted, 95),
    p99_ms: percentile(sorted, 99),
  };
}

/**
 * p95 / p50. 1 = every execution takes about the same time; larger = less consistent.
 * null when p50 is 0 (sub-millisecond queries), where the ratio is meaningless.
 */
export function latencySpread(percentiles: Pick<LatencyPercentiles, 'p50_ms' | 'p95_ms'>): number | null {
  if (!(percentiles.p50_ms > 0)) return null;
  return percentiles.p95_ms / percentiles.p50_ms;
}

/** Target number of buckets across the selected time range. */
export const LATENCY_TREND_BUCKETS = 60;
const MIN_BUCKET_SECONDS = 10;

/** Bucket width giving about LATENCY_TREND_BUCKETS buckets over the range (15m → 15s, 1h → 60s, 3h → 180s). */
export function latencyBucketSeconds(startTime: string, endTime: string): number {
  const rangeSeconds = (Date.parse(endTime) - Date.parse(startTime)) / 1000;
  if (!Number.isFinite(rangeSeconds) || rangeSeconds <= 0) return MIN_BUCKET_SECONDS;
  return Math.max(MIN_BUCKET_SECONDS, Math.ceil(rangeSeconds / LATENCY_TREND_BUCKETS));
}

const UINT64_MAX = 18446744073709551615n;

/** normalized_query_hash and sipHash64(query) are UInt64: decimal digits within range. */
export function isQueryHash(value: string): boolean {
  return /^\d{1,20}$/.test(value) && BigInt(value) <= UINT64_MAX;
}

export type LatencyConsistency = 'consistent' | 'variable' | 'erratic';

/** p95 under 2× p50 = consistent, under 5× = variable, otherwise erratic. */
export function latencyConsistency(spread: number | null): LatencyConsistency | null {
  if (spread == null) return null;
  if (spread < 2) return 'consistent';
  if (spread < 5) return 'variable';
  return 'erratic';
}
