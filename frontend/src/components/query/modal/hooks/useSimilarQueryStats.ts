import type { QueryAnalyzer, SimilarQueryStats } from '@tracehouse/core';
import { useKeyedRequest } from '../../../../hooks/useKeyedRequest';

/**
 * Count, errors, average, spread and p5/p50/p95/p99 of the runs the History
 * tab shows, computed by ClickHouse over the same set (hash, match mode,
 * limit) and, when zoomed, only the runs started in the window.
 * `refreshKey` changes whenever the History list is reloaded.
 */
export function useSimilarQueryStats(
  queryAnalyzer: QueryAnalyzer | undefined,
  hash: string | undefined,
  hashMode: 'normalized' | 'exact',
  limit: number,
  window: { startMs: number; endMs: number } | null,
  refreshKey: string,
) {
  const key = queryAnalyzer && hash
    ? JSON.stringify({ hash, hashMode, limit, window, refreshKey })
    : null;
  return useKeyedRequest<SimilarQueryStats>(
    key,
    () => queryAnalyzer!.getSimilarQueryStats(hash!, limit, hashMode, window ?? undefined),
    'useSimilarQueryStats',
  );
}
