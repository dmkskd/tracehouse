import { useEffect, useRef, useState } from 'react';
import type { QueryAnalyzer, QueryLatencyTrends } from '@tracehouse/core';
import type { QueryHistoryItem } from '../../../stores/queryStore';
import { resolveTrackerTimeRange } from '../../../utils/trackerTimeRange';

interface UseQueryLatencyTrendsArgs {
  queryAnalyzer?: QueryAnalyzer;
  /** Completed queries on the current page; a refresh of these triggers a new read. */
  history: QueryHistoryItem[];
  /**
   * Hashes of running queries, so they show the history of their normalized
   * query. Read when a fetch starts; a change here alone does not fetch.
   */
  runningHashes?: string[];
  refreshForRunningChanges?: boolean;
  timeRange?: string | null;
  startTime?: string;
  endTime?: string;
}

export interface UseQueryLatencyTrendsResult {
  trends: QueryLatencyTrends | null;
  isLoading: boolean;
  error: Error | null;
}

interface Settled {
  key: string;
  trends: QueryLatencyTrends | null;
  error: Error | null;
}

/**
 * One batched query_log read per history refresh: the duration trend of every
 * normalized query on the page, over the list's time range. Running queries
 * join at the next history refresh, so live polls never start a read.
 * While a refresh is in flight the previous trends stay on screen.
 */
export const useQueryLatencyTrends = ({
  queryAnalyzer,
  history,
  runningHashes = [],
  refreshForRunningChanges = false,
  timeRange,
  startTime,
  endTime,
}: UseQueryLatencyTrendsArgs): UseQueryLatencyTrendsResult => {
  const [settled, setSettled] = useState<Settled | null>(null);
  const runningHashesRef = useRef(runningHashes);
  useEffect(() => { runningHashesRef.current = runningHashes; });

  const historyHashes = [...new Set(history.map(q => q.normalized_query_hash).filter((h): h is string => Boolean(h)))].sort();
  // The newest row changes on every history refresh that brings new queries,
  // which is when the relative time range has moved too.
  const newestStart = history.reduce((max, q) => (q.query_start_time > max ? q.query_start_time : max), '');
  // Changes to live hashes also trigger a read when their counts affect filtering
  // or when there are no completed rows to trigger a refresh.
  const trackedRunning = refreshForRunningChanges || historyHashes.length === 0 ? [...new Set(runningHashes)].sort() : [];
  const requestKey = JSON.stringify({ historyHashes, trackedRunning, newestStart, timeRange, startTime, endTime });
  const enabled = Boolean(queryAnalyzer) && (historyHashes.length > 0 || runningHashes.length > 0);

  useEffect(() => {
    if (!queryAnalyzer) return;
    const request = JSON.parse(requestKey) as { historyHashes: string[] };
    const hashes = [...new Set([...request.historyHashes, ...runningHashesRef.current])];
    if (hashes.length === 0) return;

    let cancelled = false;
    const range = resolveTrackerTimeRange(timeRange, startTime, endTime);
    queryAnalyzer.getQueryLatencyTrends(hashes, range.startTime, range.endTime)
      .then((trends) => {
        if (!cancelled) setSettled({ key: requestKey, trends, error: null });
      })
      .catch((err: unknown) => {
        if (cancelled) return;
        const error = err instanceof Error ? err : new Error(String(err));
        console.error('[useQueryLatencyTrends] Failed to fetch latency trends', error);
        setSettled({ key: requestKey, trends: null, error });
      });
    return () => { cancelled = true; };
  }, [queryAnalyzer, requestKey, timeRange, startTime, endTime]);

  if (!enabled) return { trends: null, isLoading: false, error: null };
  return {
    trends: settled?.trends ?? null,
    isLoading: settled?.key !== requestKey,
    error: settled?.key === requestKey ? settled.error : null,
  };
};
