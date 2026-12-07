import { useKeyedRequest } from '../../../hooks/useKeyedRequest';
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

  const historyHashes = [...new Set(history.map(q => q.normalized_query_hash).filter((h): h is string => Boolean(h)))].sort();
  // The newest row changes on every history refresh that brings new queries,
  // which is when the relative time range has moved too.
  const newestStart = history.reduce((max, q) => (q.query_start_time > max ? q.query_start_time : max), '');
  // Changes to live hashes also trigger a read when their counts affect filtering
  // or when there are no completed rows to trigger a refresh.
  const trackedRunning = refreshForRunningChanges || historyHashes.length === 0 ? [...new Set(runningHashes)].sort() : [];
  const requestKey = JSON.stringify({ historyHashes, trackedRunning, newestStart, timeRange, startTime, endTime });
  const enabled = Boolean(queryAnalyzer) && (historyHashes.length > 0 || runningHashes.length > 0);

  // Running hashes are read when the request starts, not part of the key:
  // live polls alone do not start a read (see trackedRunning above).
  const request = useKeyedRequest<QueryLatencyTrends>(
    enabled ? requestKey : null,
    () => {
      const hashes = [...new Set([...historyHashes, ...runningHashes])];
      const range = resolveTrackerTimeRange(timeRange, startTime, endTime);
      return queryAnalyzer!.getQueryLatencyTrends(hashes, range.startTime, range.endTime);
    },
    'useQueryLatencyTrends',
  );
  return { trends: request.data, isLoading: request.isLoading, error: request.error };
};
