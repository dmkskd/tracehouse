import {
  sortQueryHistory,
  type QueryHistoryFilter,
  type QueryHistoryItem,
  type QueryHistorySort,
  type RunningQuery,
} from '../../stores/queryStore';
import { APP_SOURCE_PREFIX, type QuerySeries, type QueryLatencyTrends } from '@tracehouse/core';
import { trackerTimeRangeOverlapsInterval } from '../../utils/trackerTimeRange';

export interface QueryActivitySnapshot {
  live: RunningQuery[];
  recent: QueryHistoryItem[];
}

export type QueryActivitySource = 'running' | 'history';

/**
 * Common row shape consumed by the activity table. Live-only derivation stays
 * here so the TSX component is concerned only with presentation and actions.
 */
export interface QueryActivityRecord extends QueryHistoryItem {
  activityKey: string;
  activitySource: QueryActivitySource;
  liveQuery?: RunningQuery;
}

export function queryActivityKey(query: Pick<RunningQuery, 'query_id' | 'hostname'>): string {
  return `${query.hostname ?? ''}\u0000${query.query_id}`;
}

function historyActivityKey(query: Pick<QueryHistoryItem, 'query_id' | 'hostname'>): string {
  return `${query.hostname ?? ''}\u0000${query.query_id}`;
}

function runningStartTime(query: RunningQuery, now: number): number {
  return now - query.elapsed_seconds * 1000;
}

function historyRecord(query: QueryHistoryItem): QueryActivityRecord {
  return {
    ...query,
    activityKey: historyActivityKey(query),
    activitySource: 'history',
  };
}

function liveRecord(query: RunningQuery, now: number): QueryActivityRecord {
  return {
    query_id: query.query_id,
    query_type: query.query_kind,
    query_kind: query.query_kind,
    query_start_time: new Date(runningStartTime(query, now)).toISOString(),
    query_duration_ms: Math.max(0, query.elapsed_seconds * 1000),
    read_rows: query.read_rows,
    read_bytes: query.read_bytes,
    result_rows: 0,
    result_bytes: 0,
    memory_usage: query.memory_usage,
    query: query.query,
    exception: null,
    user: query.user,
    client_hostname: '',
    type: 'running',
    efficiency_score: null,
    is_initial_query: query.is_initial_query,
    initial_query_id: query.initial_query_id,
    hostname: query.hostname,
    normalized_query_hash: query.normalized_query_hash,
    activityKey: queryActivityKey(query),
    activitySource: 'running',
    liveQuery: query,
  };
}

function normalized(values?: string[]): string[] {
  return values?.map(value => value.toLowerCase()).filter(Boolean) ?? [];
}

function matchesAnyContains(value: string, filters?: string[]): boolean {
  const requested = normalized(filters);
  return requested.length === 0 || requested.some(filter => value.toLowerCase().includes(filter));
}

function matchesAnyExact(value: string, filters?: string[]): boolean {
  const requested = normalized(filters);
  return requested.length === 0 || requested.includes(value.toLowerCase());
}

function matchesLiveFilter(record: QueryActivityRecord, filter: QueryHistoryFilter): boolean {
  const query = record.liveQuery;
  if (!query) return true;
  if (filter.queryId?.length) {
    const matchesId = filter.queryId.length === 1
      ? matchesAnyContains(query.query_id, filter.queryId)
      : matchesAnyExact(query.query_id, filter.queryId);
    if (!matchesId) return false;
  }
  if (!matchesAnyExact(query.user, filter.user)) return false;
  if (!matchesAnyContains(query.user, filter.userContains)) return false;
  if (!matchesAnyContains(query.hostname ?? '', filter.hostname)) return false;
  if (filter.queryText && !query.query.toLowerCase().includes(filter.queryText.toLowerCase())) return false;
  if (filter.minDurationMs != null && record.query_duration_ms < filter.minDurationMs) return false;
  if (filter.maxDurationMs != null && record.query_duration_ms > filter.maxDurationMs) return false;
  if (filter.minMemoryBytes != null && query.memory_usage < filter.minMemoryBytes) return false;
  if (filter.maxMemoryBytes != null && query.memory_usage > filter.maxMemoryBytes) return false;
  // Running rows carry no CPU time, so a CPU filter can never match them.
  if (filter.minCpuUs != null || filter.maxCpuUs != null) return false;
  if (!matchesAnyExact(query.query_kind, filter.queryKind)) return false;
  if (filter.excludeAppQueries && query.query.includes(APP_SOURCE_PREFIX)) return false;
  const statuses = normalized(filter.status);
  if (statuses.length > 0 && !statuses.includes('running')) return false;
  if (filter.exceptionCode?.length) return false;
  // system.processes does not expose resolved databases/tables.
  if (filter.database?.length || filter.table?.length) return false;
  return true;
}

/**
 * Merge live and terminal records into the one list users perceive as query
 * activity. A live row is included when its inferred execution interval
 * overlaps the selected range, including a completed custom window.
 */
export function buildQueryActivityRecords(
  snapshot: QueryActivitySnapshot,
  filter: QueryHistoryFilter,
  now = Date.now(),
  sort?: QueryHistorySort,
): QueryActivityRecord[] {
  const live = snapshot.live
    .filter(query => trackerTimeRangeOverlapsInterval(
      filter.timeRange,
      filter.startTime,
      filter.endTime,
      runningStartTime(query, now),
      now,
      new Date(now),
    ))
    .map(query => liveRecord(query, now))
    .filter(record => matchesLiveFilter(record, filter));
  const statuses = normalized(filter.status);
  const includeSuccess = statuses.length === 0 || statuses.includes('success');
  const includeError = statuses.length === 0 || statuses.includes('error');
  const recent = snapshot.recent
    .filter(query => query.type === 'error' ? includeError : includeSuccess)
    .filter(query =>
      !filter.exceptionCode?.length
      || filter.exceptionCode.includes(query.exception_code ?? 0)
    )
    .map(historyRecord);
  const activity = [...live, ...recent].filter(record =>
    matchesAnyContains(record.hostname ?? '', filter.hostname)
  );
  if (filter.limit == null || filter.limit <= 0) return activity;
  // Sort before capping: slicing the unsorted merge would drop rows the
  // active sort ranks highest (e.g. the slowest completed query).
  const ranked = sort ? sortQueryActivityRecords(activity, sort) : activity;
  return ranked.slice(0, filter.limit);
}

/** Filter before the combined display limit. Live rows need a settled count. */
export function filterQueryActivityByCalls(
  activity: QueryActivityRecord[],
  filter: QueryHistoryFilter,
  sort: QueryHistorySort,
  liveTrends: QueryLatencyTrends | null,
): QueryActivityRecord[] {
  const filtered = activity.flatMap(record => {
    const hash = record.normalized_query_hash;
    const calls = record.activitySource === 'history' ? record.calls
      : liveTrends && hash ? liveTrends.trends[hash]?.calls ?? 0 : undefined;
    if (calls == null
      || (filter.minCalls != null && calls < filter.minCalls)
      || (filter.maxCalls != null && calls > filter.maxCalls)) return [];
    return [{ ...record, calls }];
  });
  if (filter.limit == null || filter.limit <= 0) return filtered;
  return sortQueryActivityRecords(filtered, sort).slice(0, filter.limit);
}

/**
 * Convert an explicitly typed store selection for the query detail timeline.
 * The caller-provided source is authoritative; no field-shape inference is
 * used to decide whether a query is running.
 */
export function querySelectionToSeries(
  query: RunningQuery | QueryHistoryItem | null,
  source: 'running' | 'history' | null,
  now = Date.now(),
): QuerySeries | null {
  if (!query || !source) return null;

  if (source === 'running') {
    const live = query as RunningQuery;
    const durationMs = Math.max(0, Math.round(live.elapsed_seconds * 1000));
    return {
      query_id: live.query_id,
      user: live.user || 'default',
      label: live.query || '',
      start_time: new Date(now - durationMs).toISOString(),
      end_time: new Date(now).toISOString(),
      duration_ms: durationMs,
      peak_memory: live.memory_usage || 0,
      cpu_us: 0,
      net_send: 0,
      net_recv: 0,
      disk_read: live.read_bytes || 0,
      disk_write: 0,
      status: 'Running',
      query_kind: live.query_kind,
      is_running: true,
      points: [],
    };
  }

  const history = query as QueryHistoryItem;
  const durationMs = Math.max(0, history.query_duration_ms || 0);
  const startMs = Date.parse(history.query_start_time);
  const safeStartMs = Number.isFinite(startMs) ? startMs : 0;
  return {
    query_id: history.query_id,
    user: history.user || 'default',
    label: history.query || '',
    start_time: new Date(safeStartMs).toISOString(),
    end_time: new Date(safeStartMs + durationMs).toISOString(),
    duration_ms: durationMs,
    peak_memory: history.memory_usage || 0,
    cpu_us: history.cpu_time_us || 0,
    net_send: history.network_send_bytes || 0,
    net_recv: history.network_receive_bytes || 0,
    disk_read: history.disk_read_bytes || history.read_bytes || 0,
    disk_write: history.disk_write_bytes || 0,
    // Preserve ClickHouse's terminal event type for query details. The
    // user-facing history `type` is intentionally only "success" or "error".
    status: history.query_type || history.type,
    exception: history.exception ?? undefined,
    query_kind: history.query_kind,
    is_running: false,
    points: [],
  };
}

/**
 * For the default start-time sort, live work stays pinned above terminal
 * history and is ordered by elapsed time, so the oldest/longest-running query
 * is the first row; the direction toggle reverses that order.
 *
 * Every other field sorts live and completed rows as one list, so "sort by
 * duration" ranks a 40s completed query above a 3ms running one.
 */
export function sortQueryActivityRecords(
  records: QueryActivityRecord[],
  sort: QueryHistorySort,
  callsByHash?: (hash: string | undefined) => number | undefined,
): QueryActivityRecord[] {
  if (sort.field !== 'query_start_time') {
    return sortQueryHistory(records, sort, callsByHash) as QueryActivityRecord[];
  }
  const live = records.filter(record => record.activitySource !== 'history');
  const history = records.filter(record => record.activitySource === 'history');
  const elapsedDirection = sort.direction === 'asc' ? -1 : 1;
  const sortedLive = [...live].sort(
    (a, b) => (b.query_duration_ms - a.query_duration_ms) * elapsedDirection
  );
  const sortedHistory = sortQueryHistory(history, sort) as QueryActivityRecord[];
  return [...sortedLive, ...sortedHistory];
}
