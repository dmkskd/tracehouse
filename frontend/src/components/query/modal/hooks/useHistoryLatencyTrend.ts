import type { QueryAnalyzer, QueryLatencyTrend, QueryLatencyTrends } from '@tracehouse/core';
import { useKeyedRequest } from '../../../../hooks/useKeyedRequest';

export interface HistoryLatencyTrend {
  trend: QueryLatencyTrend | null;
  range: Pick<QueryLatencyTrends, 'start_time' | 'end_time' | 'bucket_seconds'> | null;
  isLoading: boolean;
  error: Error | null;
}

/**
 * Per-bucket p50/p95 of a normalized query over the span the History chart
 * shows, computed by ClickHouse with the same query as the list's latency
 * column (successful runs only). Reads only while `enabled`; the previous
 * lines stay while a new span (zoom) loads.
 */
export function useHistoryLatencyTrend(
  queryAnalyzer: QueryAnalyzer | undefined,
  normalizedQueryHash: string | undefined,
  span: { startMs: number; endMs: number } | null,
  enabled: boolean,
): HistoryLatencyTrend {
  const key = enabled && queryAnalyzer && normalizedQueryHash && span
    ? `${normalizedQueryHash}:${span.startMs}:${span.endMs}`
    : null;
  const request = useKeyedRequest<QueryLatencyTrends>(
    key,
    // The span covers run starts; a run ends after it starts, so extend by a second.
    () => queryAnalyzer!.getQueryLatencyTrends(
      [normalizedQueryHash!],
      new Date(span!.startMs).toISOString(),
      new Date(span!.endMs + 1000).toISOString(),
    ),
    'useHistoryLatencyTrend',
  );
  const result = request.data;
  return {
    trend: result && normalizedQueryHash ? result.trends[normalizedQueryHash] ?? null : null,
    range: result ? { start_time: result.start_time, end_time: result.end_time, bucket_seconds: result.bucket_seconds } : null,
    isLoading: request.isLoading,
    error: request.error,
  };
}
