import type { QueryLatencyBucket, QueryLatencyTrend, QueryLatencyTrends } from '@tracehouse/core';

export interface LatencySparklineMarker {
  /** Execution end time, ms since epoch (buckets are keyed by query_log.event_time, the finish time) */
  endTimeMs: number;
  durationMs: number;
}

export const executionMarker = (query: { query_start_time: string; query_duration_ms: number }): LatencySparklineMarker => ({
  endTimeMs: Date.parse(query.query_start_time) + query.query_duration_ms,
  durationMs: query.query_duration_ms,
});

export interface LatencySparklineGeometry extends LatencyTrendPaths {
  /** Top of the y scale, ms */
  maxMs: number;
  marker: { x: number; y: number } | null;
}

export interface LatencyTrendPaths {
  p50Path: string;
  p95Path: string;
  /** Closed paths from each line down to the baseline, for the filled areas */
  p50Area: string;
  p95Area: string;
}

/**
 * p50/p95 lines and areas for latency buckets on any chart: the caller
 * supplies its own scales (x from Unix seconds, y from ms) and the y of the
 * chart floor. Each bucket is plotted at its midpoint; a single bucket is a
 * dot (zero-length segment with a round line cap) and gets no area.
 */
export function latencyTrendPaths(
  buckets: QueryLatencyBucket[],
  bucketSeconds: number,
  xOf: (unixSeconds: number) => number,
  yOf: (ms: number) => number,
  baselineY: number,
): LatencyTrendPaths {
  const points = (value: (b: QueryLatencyBucket) => number): [string, string][] =>
    buckets.map(bucket => [xOf(bucket.start + bucketSeconds / 2).toFixed(1), yOf(value(bucket)).toFixed(1)]);
  const line = (pts: [string, string][]): string => {
    if (pts.length === 0) return '';
    const d = pts.map(([x, y], i) => `${i === 0 ? 'M' : 'L'}${x} ${y}`).join(' ');
    return pts.length === 1 ? `${d} l0.01 0` : d;
  };
  const area = (pts: [string, string][]): string => {
    if (pts.length < 2) return '';
    const base = baselineY.toFixed(1);
    return `M${pts[0]![0]} ${base} ${pts.map(([x, y]) => `L${x} ${y}`).join(' ')} L${pts[pts.length - 1]![0]} ${base} Z`;
  };
  const p50 = points(b => b.p50_ms);
  const p95 = points(b => b.p95_ms);
  return { p50Path: line(p50), p95Path: line(p95), p50Area: area(p50), p95Area: area(p95) };
}

/**
 * SVG paths for the p50 and p95 lines and areas of one normalized query.
 * x spans the selected time range, y is scaled to the larger of the highest
 * p95 bucket and the marked execution. The line joins across buckets with no
 * executions; a single bucket is drawn as a dot (zero-length segment with a
 * round line cap).
 */
export function latencySparklineGeometry(
  buckets: QueryLatencyBucket[],
  range: Pick<QueryLatencyTrends, 'start_time' | 'end_time' | 'bucket_seconds'>,
  width: number,
  height: number,
  marker?: LatencySparklineMarker,
): LatencySparklineGeometry {
  const startSec = Date.parse(range.start_time) / 1000;
  const endSec = Date.parse(range.end_time) / 1000;
  const spanSec = Math.max(1, endSec - startSec);
  const maxMs = Math.max(1, ...buckets.map(b => b.p95_ms), marker?.durationMs ?? 0);
  const pad = 1.5;
  const clampX = (x: number) => Math.min(width, Math.max(0, x));
  const xFor = (sec: number) => clampX(((sec - startSec) / spanSec) * width);
  const yFor = (ms: number) => height - pad - (ms / maxMs) * (height - 2 * pad);

  const paths = latencyTrendPaths(buckets, range.bucket_seconds, xFor, yFor, height - pad);

  return {
    ...paths,
    maxMs,
    marker: marker && Number.isFinite(marker.endTimeMs)
      ? { x: xFor(marker.endTimeMs / 1000), y: yFor(marker.durationMs) }
      : null,
  };
}

export interface RowLatency {
  trend: QueryLatencyTrend | undefined;
  /** Tooltip when there is no trend */
  emptyTitle: string;
  /** Cell text when there is no trend: blank while loading */
  placeholder: string;
}

/** The trend for one list row, by its normalized query hash. */
export function rowLatency(
  hash: string | undefined,
  latency: { trends: QueryLatencyTrends | null; isLoading: boolean; error: Error | null },
): RowLatency {
  return {
    trend: hash ? latency.trends?.trends[hash] : undefined,
    emptyTitle: latency.error
      ? `Latency data unavailable: ${latency.error.message}`
      : 'No successful executions of this normalized query in the time range',
    placeholder: latency.isLoading ? '' : '—',
  };
}
