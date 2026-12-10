import type { MergeHistoryFilter, MergeHistoryRecord, MergeInfo } from '../../stores/mergeStore';
import type { MergeHistorySort } from '../../stores/mergeStore';
import {
  classifyActiveMerge,
  classifyMergeHistory,
  getMergeCategoryInfo,
  type MergeCategory,
} from '@tracehouse/core';
import { trackerTimeRangeOverlapsInterval } from '../../utils/trackerTimeRange';

export const MERGE_FINALIZING_GRACE_MS = 10_000;
const MERGE_WARN_SECONDS = 10 * 60;
const MERGE_DANGER_SECONDS = 30 * 60;

export type MergeLiveStatus = 'running' | 'finalizing';

export interface MergeLiveActivity {
  merge: MergeInfo;
  status: MergeLiveStatus;
}

interface PendingMerge {
  merge: MergeInfo;
  missingSince: number;
}

export interface MergeActivityState {
  observedRunning: Map<string, MergeInfo>;
  pending: Map<string, PendingMerge>;
}

export interface MergeActivitySnapshot {
  live: MergeLiveActivity[];
  recent: MergeHistoryRecord[];
}

export type MergeActivitySource = MergeLiveStatus | 'history';
export type MergeActivityStatus = MergeLiveStatus | 'ok' | 'error';

/**
 * Common row shape for the unified merge activity table. Differences between
 * system.merges and system.part_log are resolved here rather than in TSX.
 */
export interface MergeActivityRecord {
  activityKey: string;
  activitySource: MergeActivitySource;
  status: MergeActivityStatus;
  database: string;
  table: string;
  hostname?: string;
  partName: string;
  partLabel: string;
  category: MergeCategory;
  /** system.merges / part_log merge_algorithm: Horizontal, Vertical, Undecided or '' */
  algorithm: string;
  isReplicaMerge: boolean;
  startedAt: string;
  startedAtMs: number;
  durationMs: number;
  rowsRead: number;
  rowsWritten: number;
  sizeBytes: number;
  memoryBytes: number;
  throughputBytesPerSec: number;
  progress: number | null;
  error?: number;
  exception?: string;
  isStuck: boolean;
  liveMerge?: MergeInfo;
  historyRecord?: MergeHistoryRecord;
}

export interface MergeActivityFilters extends Omit<MergeHistoryFilter, 'limit'> {
  hideReplicaMerges?: boolean;
  /** Legacy active-only URL filter retained for compatible deep links. */
  liveCategory?: string;
}

function includesValue(filters: string[] | undefined, value: string | undefined): boolean {
  if (!filters?.length) return true;
  const normalizedValue = (value ?? '').toLowerCase();
  return filters.some(filter => filter.toLowerCase() === normalizedValue);
}

/** One-letter merge algorithm marker (V / H); null when not decided or unknown. */
export function mergeAlgorithmMarker(algorithm: string): { letter: string; label: string } | null {
  if (algorithm === 'Vertical') return { letter: 'V', label: 'Vertical merge: columns written one at a time' };
  if (algorithm === 'Horizontal') return { letter: 'H', label: 'Horizontal merge: all columns written together' };
  return null;
}

export function createMergeActivityState(): MergeActivityState {
  return {
    observedRunning: new Map(),
    pending: new Map(),
  };
}

export function mergeActivityKey(
  merge: Pick<MergeInfo, 'database' | 'table' | 'result_part_name' | 'hostname'>,
): string {
  return `${merge.hostname ?? ''}\u0000${merge.database}\u0000${merge.table}\u0000${merge.result_part_name}`;
}

/**
 * Flag merges whose elapsed time and observed progress imply that completion
 * is unusually far away, including work stuck in ClickHouse's finalization
 * phase at effectively 100% progress.
 */
export function isMergeStuck(merge: MergeInfo): boolean {
  if (merge.elapsed < MERGE_WARN_SECONDS) return false;
  if (merge.progress >= 0.9995) return merge.elapsed > MERGE_DANGER_SECONDS;
  if (merge.progress <= 0.001) return true;
  const estimatedTotal = merge.elapsed / merge.progress;
  return estimatedTotal - merge.elapsed > MERGE_DANGER_SECONDS;
}

function historyActivityKey(
  merge: Pick<MergeHistoryRecord, 'database' | 'table' | 'part_name' | 'hostname'>,
): string {
  return `${merge.hostname ?? ''}\u0000${merge.database}\u0000${merge.table}\u0000${merge.part_name}`;
}

function bytesPerSecond(bytes: number, elapsed: number): number {
  return elapsed > 0 ? bytes / elapsed : 0;
}

function liveRecord(item: MergeLiveActivity, now: number): MergeActivityRecord {
  const { merge } = item;
  const durationMs = Math.max(0, merge.elapsed * 1000);
  const startedAtMs = Math.max(0, now - durationMs);
  const bytesProcessed = merge.total_size_bytes_compressed * merge.progress;

  return {
    activityKey: mergeActivityKey(merge),
    activitySource: item.status,
    status: item.status,
    database: merge.database,
    table: merge.table,
    hostname: merge.hostname,
    partName: merge.result_part_name,
    partLabel: `${merge.num_parts} → ${merge.result_part_name}`,
    category: classifyActiveMerge(merge.merge_type, merge.is_mutation, merge.result_part_name),
    algorithm: merge.merge_algorithm ?? '',
    isReplicaMerge: merge.is_replica_merge ?? false,
    startedAt: new Date(startedAtMs).toISOString(),
    startedAtMs,
    durationMs,
    rowsRead: merge.rows_read,
    rowsWritten: merge.rows_written,
    sizeBytes: merge.total_size_bytes_compressed,
    memoryBytes: merge.memory_usage || 0,
    throughputBytesPerSec: bytesPerSecond(bytesProcessed, merge.elapsed),
    progress: merge.progress,
    isStuck: isMergeStuck(merge),
    liveMerge: merge,
  };
}

function completedRecord(record: MergeHistoryRecord): MergeActivityRecord {
  const completedAtMs = Date.parse(record.event_time);
  const safeCompletedAtMs = Number.isFinite(completedAtMs) ? completedAtMs : 0;
  const durationMs = Math.max(0, record.duration_ms);
  const startedAtMs = Math.max(0, safeCompletedAtMs - durationMs);
  const sourceCount = record.source_part_names?.length ?? 0;

  return {
    activityKey: `${historyActivityKey(record)}\u0000${record.event_time_microseconds ?? record.event_time}\u0000${record.event_type}\u0000${record.duration_ms}`,
    activitySource: 'history',
    status: record.error ? 'error' : 'ok',
    database: record.database,
    table: record.table,
    hostname: record.hostname,
    partName: record.part_name,
    partLabel: sourceCount > 0 ? `${sourceCount} → ${record.part_name}` : record.part_name,
    category: classifyMergeHistory(record.event_type, record.merge_reason, record.part_name),
    algorithm: record.merge_algorithm ?? '',
    isReplicaMerge: record.is_replica_merge ?? false,
    startedAt: new Date(startedAtMs).toISOString(),
    startedAtMs,
    durationMs,
    rowsRead: record.read_rows,
    rowsWritten: record.rows,
    sizeBytes: record.size_in_bytes,
    memoryBytes: record.peak_memory_usage || 0,
    throughputBytesPerSec: bytesPerSecond(record.size_in_bytes, durationMs / 1000),
    progress: record.error ? null : 1,
    error: record.error,
    exception: record.exception,
    isStuck: false,
    historyRecord: record,
  };
}

/**
 * Combine live and terminal merges into the activity list users perceive.
 * Live work stays visible even when it began before the selected history range.
 */
export function buildMergeActivityRecords(
  live: MergeLiveActivity[],
  history: MergeHistoryRecord[],
  now = Date.now(),
): MergeActivityRecord[] {
  const records = [
    ...live.map(item => liveRecord(item, now)),
    ...history.map(completedRecord),
  ];
  // part_log can contain multiple retries of the same part within one second,
  // even with identical durations. Give every occurrence a unique React key
  // before sorting so reconciliation cannot duplicate or leave stale rows.
  const occurrences = new Map<string, number>();
  return records.map(record => {
    const occurrence = occurrences.get(record.activityKey) ?? 0;
    occurrences.set(record.activityKey, occurrence + 1);
    return { ...record, activityKey: `${record.activityKey}\u0000${occurrence}` };
  });
}

/** Apply the table's single display cap after both ClickHouse sources are combined. */
export function limitMergeActivityRecords(
  activity: MergeActivityRecord[],
  limit?: number,
): MergeActivityRecord[] {
  return limit != null && limit > 0 ? activity.slice(0, limit) : activity;
}

const SYSTEM_DATABASES = new Set(['system', 'information_schema', 'INFORMATION_SCHEMA']);

function inRange(value: number, min?: number, max?: number): boolean {
  return (min == null || value >= min) && (max == null || value <= max);
}

function matchesCommonFilter(
  value: {
    database: string;
    table: string;
    hostname?: string;
    resultPartName: string;
    sourcePartNames?: string[];
    isReplicaMerge?: boolean;
    durationMs: number;
    sizeBytes: number;
    rows: number;
    memoryBytes: number;
    throughputBytesPerSec: number;
  },
  filters: MergeActivityFilters,
): boolean {
  if (filters.hideReplicaMerges && value.isReplicaMerge) return false;
  if (filters.excludeSystemDatabases && SYSTEM_DATABASES.has(value.database)) return false;
  if (!includesValue(filters.database, value.database)) return false;
  if (!includesValue(filters.table, value.table)) return false;
  if (filters.tableContains && !`${value.database}.${value.table}`.toLowerCase().includes(filters.tableContains.toLowerCase())) return false;
  if (!inRange(value.durationMs, filters.minDurationMs, filters.maxDurationMs)) return false;
  if (!inRange(value.sizeBytes, filters.minSizeBytes, filters.maxSizeBytes)) return false;
  if (!inRange(value.rows, filters.minRows, filters.maxRows)) return false;
  if (!inRange(value.memoryBytes, filters.minMemoryBytes, filters.maxMemoryBytes)) return false;
  if (!inRange(Math.floor(value.throughputBytesPerSec), filters.minThroughputBytesPerSec, filters.maxThroughputBytesPerSec)) return false;
  if (!includesValue(filters.hostname, value.hostname)) return false;
  if (filters.partName) {
    const query = filters.partName.toLowerCase();
    const matchesPart = value.resultPartName.toLowerCase().includes(query)
      || value.sourcePartNames?.some(part => part.toLowerCase().includes(query));
    if (!matchesPart) return false;
  }
  return true;
}

/**
 * Apply one filter contract to both ClickHouse sources before they are
 * normalized for presentation.
 */
export function filterMergeActivity(
  snapshot: MergeActivitySnapshot,
  filters: MergeActivityFilters,
  now = Date.now(),
): MergeActivitySnapshot {
  const requestedStatuses = new Set(filters.status?.map(status => status.toLowerCase()) ?? []);
  const live = snapshot.live.filter(({ merge }) => {
    if (!trackerTimeRangeOverlapsInterval(
      filters.timeRange,
      undefined,
      undefined,
      now - Math.max(0, merge.elapsed * 1000),
      now,
      new Date(now),
    )) return false;
    if (requestedStatuses.size > 0 && !requestedStatuses.has('running')) return false;
    if (!matchesCommonFilter({
      database: merge.database,
      table: merge.table,
      hostname: merge.hostname,
      resultPartName: merge.result_part_name,
      sourcePartNames: merge.source_part_names,
      isReplicaMerge: merge.is_replica_merge,
      durationMs: merge.elapsed * 1000,
      sizeBytes: merge.total_size_bytes_compressed,
      rows: merge.rows_written,
      memoryBytes: merge.memory_usage || 0,
      throughputBytesPerSec: bytesPerSecond(merge.total_size_bytes_compressed * merge.progress, merge.elapsed),
    }, filters)) return false;
    const category = classifyActiveMerge(merge.merge_type, merge.is_mutation, merge.result_part_name);
    if (filters.liveCategory && category !== filters.liveCategory) return false;
    if (!includesValue(filters.category, category)) return false;
    if (!includesValue(filters.algorithm, merge.merge_algorithm)) return false;
    return true;
  });

  const recent = snapshot.recent.filter(record => {
    if (requestedStatuses.size > 0) {
      const status = record.error ? 'error' : 'ok';
      if (!requestedStatuses.has(status)) return false;
    }
    if (filters.errorCode?.length && !filters.errorCode.includes(record.error ?? 0)) return false;
    if (!matchesCommonFilter({
      database: record.database,
      table: record.table,
      hostname: record.hostname,
      resultPartName: record.part_name,
      sourcePartNames: record.source_part_names,
      isReplicaMerge: record.is_replica_merge,
      durationMs: record.duration_ms,
      sizeBytes: record.size_in_bytes,
      rows: record.rows,
      memoryBytes: record.peak_memory_usage || 0,
      throughputBytesPerSec: bytesPerSecond(record.size_in_bytes, record.duration_ms / 1000),
    }, filters)) return false;
    const category = classifyMergeHistory(record.event_type, record.merge_reason, record.part_name);
    if (!includesValue(filters.category, category)) return false;
    if (!includesValue(filters.algorithm, record.merge_algorithm)) return false;
    return true;
  });

  return { live, recent };
}

export function mergeActivityHosts(snapshot: MergeActivitySnapshot): string[] {
  const hosts = new Set<string>();
  snapshot.live.forEach(({ merge }) => {
    if (merge.hostname) hosts.add(merge.hostname);
  });
  snapshot.recent.forEach(record => {
    if (record.hostname) hosts.add(record.hostname);
  });
  return Array.from(hosts).sort();
}

export function mergeActivityStatuses(): string[] {
  return ['Running', 'OK', 'Error'];
}

export function hasReplicaMergeActivity(snapshot: MergeActivitySnapshot): boolean {
  return snapshot.live.some(({ merge }) => merge.is_replica_merge)
    || snapshot.recent.some(record => record.is_replica_merge);
}

export function isMergeActivityRecordSelected(
  record: MergeActivityRecord,
  selectedLiveMerge?: MergeInfo | null,
  selectedHistoryRecord?: MergeHistoryRecord | null,
): boolean {
  if (record.liveMerge && selectedLiveMerge) {
    return record.database === selectedLiveMerge.database
      && record.table === selectedLiveMerge.table
      && record.partName === selectedLiveMerge.result_part_name
      && (record.hostname || '') === (selectedLiveMerge.hostname || '');
  }
  if (record.historyRecord && selectedHistoryRecord) {
    return record.database === selectedHistoryRecord.database
      && record.table === selectedHistoryRecord.table
      && record.historyRecord.event_type === selectedHistoryRecord.event_type
      && record.historyRecord.event_time === selectedHistoryRecord.event_time
      && record.partName === selectedHistoryRecord.part_name
      && (record.hostname || '') === (selectedHistoryRecord.hostname || '');
  }
  return false;
}

function sortValue(record: MergeActivityRecord, field: MergeHistorySort['field']): number | string {
  switch (field) {
    case 'event_time': return record.startedAtMs;
    case 'duration_ms': return record.durationMs;
    case 'rows': return record.rowsWritten;
    case 'size_in_bytes': return record.sizeBytes;
    case 'throughput': return record.throughputBytesPerSec;
    case 'status': return record.status;
    case 'table': return `${record.database}.${record.table}`;
    case 'hostname': return record.hostname ?? '';
    case 'category': return getMergeCategoryInfo(record.category).label;
    case 'memory': return record.memoryBytes;
  }
}

/**
 * Active work is always pinned above terminal history. Within each lifecycle
 * group, the selected column has the same meaning and direction.
 */
export function sortMergeActivityRecords(
  records: MergeActivityRecord[],
  sort: MergeHistorySort,
): MergeActivityRecord[] {
  const direction = sort.direction === 'asc' ? 1 : -1;
  const compare = (a: MergeActivityRecord, b: MergeActivityRecord) => {
    const left = sortValue(a, sort.field);
    const right = sortValue(b, sort.field);
    const delta = left < right ? -1 : left > right ? 1 : 0;
    if (delta !== 0) return delta * direction;
    return a.activityKey.localeCompare(b.activityKey);
  };
  const live = records.filter(record => record.activitySource !== 'history').sort(compare);
  const history = records.filter(record => record.activitySource === 'history').sort(compare);
  return [...live, ...history];
}

/**
 * Preserve a merge while system.part_log catches up with system.merges.
 */
export function reconcileMergeActivity(
  state: MergeActivityState,
  running: MergeInfo[],
  history: MergeHistoryRecord[],
  now = Date.now(),
  graceMs = MERGE_FINALIZING_GRACE_MS,
): MergeActivitySnapshot {
  const historyKeys = new Set(history.map(historyActivityKey));
  const current = new Map(running.map(merge => [mergeActivityKey(merge), merge]));

  for (const [key, previous] of state.observedRunning) {
    if (!current.has(key) && !historyKeys.has(key) && !state.pending.has(key)) {
      state.pending.set(key, { merge: previous, missingSince: now });
    }
  }

  state.observedRunning = current;

  for (const key of current.keys()) state.pending.delete(key);
  for (const key of historyKeys) state.pending.delete(key);
  for (const [key, pending] of state.pending) {
    if (now - pending.missingSince > graceMs) state.pending.delete(key);
  }

  const live: MergeLiveActivity[] = [
    ...running.map(merge => ({ merge, status: 'running' as const })),
    ...Array.from(state.pending.values(), pending => ({
      merge: pending.merge,
      status: 'finalizing' as const,
    })),
  ].sort((a, b) => b.merge.elapsed - a.merge.elapsed);

  return { live, recent: history };
}

/**
 * Tolerance when matching a merge's start to a link's start. Starts are
 * derived from elapsed time on one side and from the server or browser clock
 * on the other, so this also absorbs clock skew between them.
 */
export const MERGE_START_TOLERANCE_MS = 1500;

/**
 * Resolve a link to the merge attempt that started at `startedAt` (epoch ms):
 * the running merge if it is still in system.merges, else its part_log record.
 * A retry of the same part starts later and a fetch / move is not a merge, so
 * neither is opened in its place; without a host the finished lookup falls
 * back to the latest record not older than the start.
 */
export async function resolveOverviewMerge(
  tracker: {
    getActiveMerges(database: string, table: string): Promise<MergeInfo[]>;
    getMergeHistoryByPartName(database: string, table: string, part: string, identity?: { hostname?: string }): Promise<MergeHistoryRecord | null>;
    getMergeHistoryByStart(database: string, table: string, part: string, hostname: string, startedMs: number, toleranceMs: number): Promise<MergeHistoryRecord | null>;
  },
  ref: { database: string; table: string; partName: string; hostname?: string },
  startedAt: number,
  now: number = Date.now(),
): Promise<{ live: MergeInfo } | { history: MergeHistoryRecord } | null> {
  const live = (await tracker.getActiveMerges(ref.database, ref.table)).find(merge =>
    merge.database === ref.database && merge.table === ref.table
    && merge.result_part_name === ref.partName
    && (merge.hostname ?? '') === (ref.hostname ?? '')
    && Math.abs(now - merge.elapsed * 1000 - startedAt) <= MERGE_START_TOLERANCE_MS,
  );
  if (live) return { live };
  if (ref.hostname) {
    const history = await tracker.getMergeHistoryByStart(ref.database, ref.table, ref.partName, ref.hostname, startedAt, MERGE_START_TOLERANCE_MS);
    return history ? { history } : null;
  }
  const history = await tracker.getMergeHistoryByPartName(ref.database, ref.table, ref.partName);
  // part_log timestamps have second precision; allow that rounding only.
  return history && Date.parse(history.event_time) >= Math.floor(startedAt / 1000) * 1000
    ? { history } : null;
}
