import type { FlowData, FlowInstance, FlowScope, FlowWindow, Limits, PartitionOption, PartsValue, PoolMinute, MinuteMerge, PartFlowRow as Row, PartFlowScope as Scope, StorageGroup, TableRow, TableState, Transition } from '../../types/part-flow.js';
import { instanceKey } from './topology.js';

/** Size groups: L0 (level 0), then by bytes. Index = group number in every query and series. */
export const GROUPS = ['L0', '<10 MiB', '10–100 MiB', '100 MiB–1 GiB', '1–10 GiB', '≥10 GiB'] as const;
export const num = (value: unknown): number => Number(value ?? 0);

export const flowKey = (instance: FlowInstance) => `${instanceKey(instance)}${instance.partition ?? ''}`;

export function selectInstances(groups: StorageGroup[], scope: FlowScope): FlowInstance[] {
  const narrow = (instance: Scope): FlowInstance => scope.partition ? { ...instance, partition: scope.partition } : instance;
  if (scope.group === 'all') return groups.flatMap(group => group.instances.slice(0, 1).map(narrow));
  const group = groups.find(item => item.key === scope.group);
  if (!group) return [];
  return [narrow(group.instances.find(instance => instanceKey(instance) === scope.replica) ?? group.instances[0])];
}

/** All replicas of each selected instance's shard, itself included, narrowed to the same partition. */
export function selectPeers(groups: StorageGroup[], instances: FlowInstance[]): FlowInstance[][] {
  return instances.map(instance => (groups.find(group => group.instances.some(item => instanceKey(item) === instanceKey(instance)))?.instances ?? [instance])
    .map(peer => instance.partition ? { ...peer, partition: instance.partition } : peer));
}

/** Instances whose partitions are listed against the insert limits: the chosen replica, or every replica of the shards. */
export function selectLimitInstances(scope: FlowScope, instances: FlowInstance[], peers: FlowInstance[][]): FlowInstance[] {
  return scope.replica ? instances : peers.flat();
}

/** The insert limits belong to the history drawn: one counted replica, one partition, and the limits read on that replica. */
export function limitsMatchHistory(instances: FlowInstance[], partition: string | null | undefined, limits: Limits | null): boolean {
  return instances.length === 1 && !!partition && limits?.host === instances[0].host;
}

export const emptyFlow = (errors: Record<string, string>): FlowData => ({ minutes: [], history: null, current: null, rates: null, inserts: null, reads: null, readsNow: null, readsPrevious: null, transitions: null, limits: null, partitions: null, partitionOptions: null, direction: null, levels: null, merging: null, errors });

/**
 * Index of the first minute from which the reconstruction is consistent. A negative count means parts left without a
 * logged event (for example removed on another path); every earlier minute is then unknown.
 */
export function firstConsistentMinute(history: number[][]): number {
  for (let i = history.length - 1; i >= 0; i--) if (history[i].some(count => count < 0)) return i + 1;
  return 0;
}
/** Index of the first minute at or after the first part_log row; 0 when part_log covers the interval. */
export function firstLoggedMinute(data: Pick<FlowData, 'minutes' | 'partLogStartMs'>): number {
  if (!data.partLogStartMs) return 0;
  const i = data.minutes.findIndex(minute => minute >= data.partLogStartMs!);
  return i < 0 ? data.minutes.length : i;
}
/**
 * The first minute with known active parts, and why earlier ones are unknown: 'part_log' when part_log starts later
 * (pruned or not yet written), 'unlogged' when parts left without a logged event; null cause when all are known.
 */
export function knownFrom(data: Pick<FlowData, 'minutes' | 'partLogStartMs' | 'history'>): { minute: number; cause: 'part_log' | 'unlogged' | null } {
  const logged = firstLoggedMinute(data), consistent = data.history ? firstConsistentMinute(data.history.min) : 0;
  if (logged === 0 && consistent === 0) return { minute: 0, cause: null };
  return logged >= consistent ? { minute: logged, cause: 'part_log' } : { minute: consistent, cause: 'unlogged' };
}
/** Minutes of the interval from the first part_log row: the span that changes and per-hour rates cover. */
export const loggedMinutes = (data: Pick<FlowData, 'minutes' | 'partLogStartMs'>) => data.minutes.length - firstLoggedMinute(data);
/** Axis ticks 0, step, 2·step with step a 1/2/2.5/5 multiple, so the top tick is at or above the peak. */
export function axisTicks(peak: number): number[] {
  const raw = Math.max(peak, 1) / 2, power = 10 ** Math.floor(Math.log10(raw)), m = raw / power;
  const step = (m <= 1 ? 1 : m <= 2 ? 2 : m <= 2.5 ? 2.5 : m <= 5 ? 5 : 10) * power;
  return [0, step, 2 * step];
}

/**
 * First rule, to be tuned with use. bad: max active parts per partition at parts_to_delay_insert, or failed merges.
 * warn: at half of parts_to_delay_insert, or DelayedInserts.
 */
export function tableState(row: Pick<TableRow, 'maxParts' | 'delay' | 'failedMerges' | 'delayedInserts'>): TableState {
  if ((row.delay > 0 && row.maxParts >= row.delay) || row.failedMerges > 0) return 'bad';
  if ((row.delay > 0 && row.maxParts >= row.delay / 2) || row.delayedInserts > 0) return 'warn';
  return 'ok';
}
const ORDER: Record<TableState, number> = { bad: 0, warn: 1, ok: 2 };
/** State first, then max active parts per partition. */
export function mapTables(rows: Row[]): TableRow[] {
  return rows.map(row => {
    const base = { database: String(row.database), table: String(row.table), maxParts: num(row.max_parts), host: String(row.host), partition: String(row.partition_id),
      delay: num(row.parts_to_delay_insert), throw: num(row.parts_to_throw_insert), newParts: num(row.new_parts), mergedParts: num(row.merged_parts),
      newSeries: ((row.new_series as unknown[] | undefined) ?? []).map(num), mergedSeries: ((row.merged_series as unknown[] | undefined) ?? []).map(num), failedMerges: num(row.failed_merges), delayedInserts: num(row.delayed_inserts) };
    return { ...base, state: tableState(base) };
  }).sort((a, b) => ORDER[a.state] - ORDER[b.state] || b.maxParts - a.maxParts || `${a.database}.${a.table}`.localeCompare(`${b.database}.${b.table}`));
}
/** Totals over the interval and per-minute averages for the headline numbers. */
export function summarize(data: FlowData) {
  const minutes = Math.max(1, data.minutes.length);
  const sum = <T,>(rows: T[] | null, pick: (row: T) => number) => rows ? rows.reduce((total, row) => total + pick(row), 0) : null;
  const added = sum(data.rates, row => row.newParts + row.downloaded), removed = sum(data.rates, row => row.removed);
  const inserts = sum(data.inserts, row => row.inserts);
  return {
    addedPerMinute: added === null ? null : added / minutes,
    removedPerMinute: removed === null ? null : removed / minutes,
    merges: sum(data.rates, row => row.merges),
    mergedParts: sum(data.rates, row => row.mergedParts),
    dropped: sum(data.rates, row => row.dropped),
    newParts: sum(data.rates, row => row.newParts),
    downloaded: sum(data.rates, row => row.downloaded),
    insertsPerMinute: inserts === null ? null : inserts / minutes,
    // Both over all replicas of the counted shards: each insert creates NewPart on the replica that received it.
    partsPerInsert: inserts && data.rates ? (sum(data.rates, row => row.insertedParts) ?? 0) / inserts : null,
    delayed: sum(data.inserts, row => row.delayed),
    rejected: sum(data.inserts, row => row.rejected),
    failedMerges: sum(data.transitions, row => row.failed),
    unattributedMerges: sum(data.transitions?.filter(row => row.from < 0) ?? null, row => row.merges + row.failed),
    totalNow: data.current ? data.current.reduce((total, row) => total + row.parts, 0) : null,
  };
}

export type StageState = 'ok' | 'warn' | 'bad';
/** Measured state per stage. These flag where an observation is; they do not claim a cause. */
export function stageStates(data: FlowData) {
  const s = summarize(data);
  const insert: StageState = (s.rejected ?? 0) > 0 ? 'bad' : (s.delayed ?? 0) > 0 ? 'warn' : 'ok';
  const pressure = data.limits ? data.limits.total / Math.max(1, data.limits.delay) : 0;
  const merges: StageState = (s.failedMerges ?? 0) > 0 || pressure >= 1 ? 'bad' : pressure >= .7 || (data.merging && data.merging.poolTask >= data.merging.poolSize) ? 'warn' : 'ok';
  const select: StageState = data.readsNow && data.readsPrevious && data.readsPrevious.p95Parts > 0 && data.readsNow.p95Parts > data.readsPrevious.p95Parts * 1.5 ? 'warn' : 'ok';
  return { insert, merges, select };
}

/** Minute ranges [from, to) for at most `columns` columns over `minutes` minutes, in order, covering every minute once. */
export function minuteBuckets(minutes: number, columns: number): [number, number][] {
  const n = Math.max(0, minutes), c = Math.max(1, Math.min(n, columns));
  return Array.from({ length: n ? c : 0 }, (_, b) => [Math.floor((b * n) / c), Math.floor(((b + 1) * n) / c)] as [number, number]);
}

/**
 * Size-group columns for the active-parts blocks, one per bucket of minutes. Active parts, by `value`: avg = mean of the
 * minute averages; max / min = the minute in the bucket with the highest / lowest total (null before the first consistent minute). Rates and INSERT queries: per-minute average. Failed merges, delayed and rejected inserts: totals; failedGroupsPerMinute: failed merges per minute by size group.
 * SELECT: max p95 parts read over minutes with queries (null without queries).
 */
/** Hosts of the merge pool lane: the host name when one, else the count. */
export const poolHostsLabel = (hosts: string[]) => hosts.length === 1 ? hosts[0] : `${hosts.length} hosts`;

/**
 * Merge pool of a column: averages over its minutes with a metric_log row, the largest pool size; null without one.
 * lowered: each host above its lowering threshold in any of the minutes, with its most tasks.
 */
function poolColumn(minutes: (PoolMinute | null)[]): PoolMinute | null {
  const rows = minutes.filter((m): m is PoolMinute => m !== null);
  if (!rows.length) return null;
  const avg = (pick: (m: PoolMinute) => number) => rows.reduce((t, m) => t + pick(m), 0) / rows.length;
  const lowered = new Map<string, PoolMinute['lowered'][number]>();
  for (const h of rows.flatMap(m => m.lowered)) if (h.tasks > (lowered.get(h.host)?.tasks ?? -1)) lowered.set(h.host, h);
  return {
    size: Math.max(...rows.map(m => m.size)), tasks: avg(m => m.tasks), scope: rows.some(m => m.scope === null) ? null : avg(m => m.scope!),
    lowered: [...lowered.values()].sort((a, b) => b.tasks - a.tasks || a.host.localeCompare(b.host)),
  };
}

/** Merge attempts ending in [startMs, endMs) per size group of the largest source part; unknown: a source size unknown. */
export function attemptsByLargestSource(activity: NonNullable<FlowData['mergeActivity']>, startMs: number, endMs: number) {
  const count = (list: { timeMs: number; largest: number }[]) => {
    const groups = GROUPS.map(() => 0);
    let unknown = 0;
    for (const a of list) if (a.timeMs >= startMs && a.timeMs < endMs) { if (a.largest >= 0) groups[a.largest]++; else unknown++; }
    return { groups, unknown };
  };
  const successful = count(activity.successes), failed = count(activity.failures);
  return { successful: successful.groups, failed: failed.groups, unknownSuccessful: successful.unknown, unknownFailed: failed.unknown };
}

/** Distinct parts and attempts share the counted-host scope. Outlines use the same time weighting/extremum as the bar. */
function summarizeMergeActivityForInterval(data: FlowData, startMs: number, endMs: number, value: PartsValue) {
  const activity = data.mergeActivity;
  if (!activity) return null;
  const zeros = () => GROUPS.map(() => 0);
  const failures = activity.failures.filter(f => f.timeMs >= startMs && f.timeMs < endMs);
  const involved = new Set(failures.flatMap(f => f.sources));
  const active = zeros(), affected = zeros(), weighted = zeros(), running = zeros(), runningAffected = zeros();
  const changes = new Map<number, { total: number[]; affected: number[] }>();
  const change = (time: number, g: number, n: number, bad: boolean) => {
    const c = changes.get(time) ?? { total: zeros(), affected: zeros() };
    c.total[g] += n; if (bad) c.affected[g] += n; changes.set(time, c);
  };
  for (const p of activity.parts) {
    const died = p.diedMs ?? Infinity;
    if (p.bornMs >= endMs || died < startMs) continue;
    const bad = involved.has(p.key), g = p.group;
    active[g] += p.count; if (bad) affected[g] += p.count;
    if (bad) weighted[g] += p.count * Math.max(0, Math.min(endMs, died) - Math.max(startMs, p.bornMs)) / (endMs - startMs);
    if (value === 'avg') continue;
    // Match snapshotHistory's pre-boundary state and simultaneous changes, including ties.
    if (p.bornMs < startMs) { running[g] += p.count; if (bad) runningAffected[g] += p.count; }
    else change(p.bornMs, g, p.count, bad);
    if (died < endMs) change(died, g, -p.count, bad);
  }
  let extremum = running.reduce((a, b) => a + b, 0), atExtremum = [...runningAffected];
  if (value !== 'avg') for (const [, c] of [...changes].sort(([a], [b]) => a - b)) {
    for (let g = 0; g < GROUPS.length; g++) { running[g] += c.total[g]; runningAffected[g] += c.affected[g]; }
    const total = running.reduce((a, b) => a + b, 0);
    if (value === 'max' ? total > extremum : total < extremum) { extremum = total; atExtremum = [...runningAffected]; }
  }
  return {
    active, affected, affectedValues: value === 'avg' ? weighted : atExtremum,
    failedAttempts: GROUPS.map((_, g) => failures.filter(f => f.groups.includes(g)).length),
    // Each attempt once, in the size group of its largest source part; -1 (a source size unknown) counted apart.
    attempts: attemptsByLargestSource(activity, startMs, endMs),
    lastSuccessfulMs: GROUPS.map((_, g) => {
      const times = activity.successes.filter(s => s.timeMs < endMs && s.groups.includes(g)).map(s => s.timeMs);
      return times.length ? Math.max(...times) : null;
    }),
  };
}

export function flowColumns(data: FlowData, columns: number, value: PartsValue = 'avg') {
  const from = knownFrom(data).minute, logged = firstLoggedMinute(data);
  const total = (groups: number[]) => groups.reduce((a, b) => a + b, 0);
  return minuteBuckets(data.minutes.length, columns).map(([a, b]) => {
    const span = Math.max(1, b - a);
    const rates = data.rates?.slice(a, b) ?? [], inserts = data.inserts?.slice(a, b) ?? [], reads = (data.reads?.slice(a, b) ?? []).filter(r => r.queries > 0);
    const sum = <T,>(rows: T[], pick: (row: T) => number) => rows.reduce((t, row) => t + pick(row), 0);
    return {
      startMs: data.minutes[a], endMs: data.minutes[b - 1],
      merge: summarizeMergeActivityForInterval(data, data.minutes[a], data.minutes[b - 1] + 60000, value),
      groups: !data.history || a < from ? null
        : value === 'avg' ? GROUPS.map((_, g) => sum(data.history!.avg.slice(a, b), minute => minute[g]) / span)
        : data.history[value].slice(a, b).reduce((best, minute) => (value === 'max' ? total(minute) > total(best) : total(minute) < total(best)) ? minute : best),
      newParts: data.rates && a >= logged ? sum(rates, r => r.newParts + r.downloaded) / span : null,
      merged: data.rates && a >= logged ? sum(rates, r => r.removed) / span : null,
      failed: sum(rates, r => r.failed),
      failedGroups: GROUPS.map((_, g) => sum(rates, r => r.failedGroups[g] ?? 0)),
      failedGroupsPerMinute: GROUPS.map((_, g) => sum(rates, r => r.failedGroups[g] ?? 0) / span),
      insertQueries: data.inserts ? sum(inserts, r => r.inserts) / span : null,
      delayed: sum(inserts, r => r.delayed), rejected: sum(inserts, r => r.rejected),
      p95Parts: reads.length ? Math.max(...reads.map(r => r.p95Parts)) : null,
      pool: poolColumn(data.pool?.minutes.slice(a, b) ?? []),
    };
  });
}
export type FlowColumn = ReturnType<typeof flowColumns>[number];

/** Latest successful merge per source size group (null when none in the interval). */
export function lastMergeByGroup(transitions: Transition[] | null) {
  return GROUPS.map((_, g) => {
    const times = (transitions ?? []).filter(t => t.from === g && t.lastMergeMs !== null).map(t => t.lastMergeMs!);
    return times.length ? Math.max(...times) : null;
  });
}

/** Largest partition against parts_to_delay_insert: bad at the limit, warn from 70% of it. */
/** Window presets, as ClickHouse intervals. */
export const FLOW_WINDOWS = [
  { label: '15 min', interval: '15 MINUTE', minutes: 15 },
  { label: '1 hour', interval: '1 HOUR', minutes: 60 },
  { label: '3 hours', interval: '3 HOUR', minutes: 180 },
  { label: '24 hours', interval: '1 DAY', minutes: 1440 },
] as const;
export const DEFAULT_FLOW_WINDOW = '1 HOUR';
/** Longest window: one snapshot is rebuilt second by second in the browser. */
export const MAX_FLOW_MINUTES = 1440;

/**
 * The window of a time range value: a preset interval, or `CUSTOM:<start>,<end>` (ISO instants) of whole minutes, at
 * most MAX_FLOW_MINUTES ending at its end. Anything else is the default window.
 */
export function flowWindow(range: string | null | undefined): FlowWindow {
  const preset = FLOW_WINDOWS.find(w => w.interval === range);
  if (preset) return { minutes: preset.minutes };
  const [start, end] = range?.startsWith('CUSTOM:') ? range.slice(7).split(',').map(t => Date.parse(t)) : [];
  if (Number.isFinite(start) && Number.isFinite(end) && end > start) {
    return { minutes: Math.min(MAX_FLOW_MINUTES, Math.max(1, Math.round((end - start) / 60000))), endMs: end };
  }
  return { minutes: FLOW_WINDOWS.find(w => w.interval === DEFAULT_FLOW_WINDOW)!.minutes };
}

/**
 * Custom range of the columns `from` to `to`, in either order: the first column's start to the end of the last
 * column's last minute. Null when the columns span the whole chart.
 */
export function zoomRange(cols: FlowColumn[], from: number, to: number): string | null {
  const a = Math.max(0, Math.min(from, to)), b = Math.min(cols.length - 1, Math.max(from, to));
  if (b < a || (a === 0 && b === cols.length - 1)) return null;
  return `CUSTOM:${new Date(cols[a].startMs).toISOString()},${new Date(cols[b].endMs + 60_000).toISOString()}`;
}

/** A change over `minutes` per hour, and the hours until `limit` at that rate: null when not rising or without a limit. */
export function trend(parts: number, delta: number, minutes: number, limit: number) {
  const perHour = minutes > 0 ? (delta / minutes) * 60 : 0;
  return { perHour, hoursToLimit: perHour > 0 && limit > parts ? (limit - parts) / perHour : null };
}

/** Change per minute of each size group's active parts since the previous column; null for the first column and next to unknown ones. */
export function groupChanges(cols: FlowColumn[]): (number[] | null)[] {
  return cols.map((c, i) => {
    const previous = cols[i - 1]?.groups, groups = c.groups;
    if (!previous || !groups) return null;
    const minutes = (c.endMs - c.startMs) / 60_000 + 1;
    return groups.map((v, g) => (v - previous[g]) / minutes);
  });
}

/** Change of each size group's active parts from the first known column to the last; null without two known columns. */
export function windowGroupChange(cols: FlowColumn[]): number[] | null {
  const known = cols.filter(c => c.groups !== null);
  if (known.length < 2) return null;
  const first = known[0].groups!, last = known[known.length - 1].groups!;
  return last.map((v, g) => v - first[g]);
}

/** Partition picker filters, combined: a NewPart in the window, failed merges, the latest NewPart at most `withinMinutes` before `endMs`. */
export interface PartitionFilter { written?: boolean; failed?: boolean; withinMinutes?: number | null }
export function filterPartitions(options: PartitionOption[], filter: PartitionFilter, endMs: number | null): PartitionOption[] {
  return options.filter(o => (!filter.written || o.lastNewPartMs !== null) && (!filter.failed || o.failed > 0)
    && (filter.withinMinutes == null || (endMs !== null && o.lastNewPartMs !== null && endMs - o.lastNewPartMs <= filter.withinMinutes * 60_000)));
}

export type PartitionSort = 'partition' | 'parts' | 'delta' | 'newParts' | 'lastNewPart' | 'failed';
/**
 * Partitions by the chosen column: descending (highest, latest first) or ascending; partition_id by its text. Partitions
 * without a NewPart in the window go last either way. Ties by partition_id.
 */
export function sortPartitions(options: PartitionOption[], by: PartitionSort, descending = by !== 'partition'): PartitionOption[] {
  const sign = descending ? -1 : 1;
  const compare = (a: PartitionOption, b: PartitionOption) => {
    if (by === 'partition') return sign * a.partition.localeCompare(b.partition);
    if (by === 'lastNewPart') return a.lastNewPartMs === b.lastNewPartMs ? 0 : a.lastNewPartMs === null ? 1 : b.lastNewPartMs === null ? -1 : sign * (a.lastNewPartMs - b.lastNewPartMs);
    return sign * (a[by] - b[by]);
  };
  return [...options].sort((a, b) => compare(a, b) || a.partition.localeCompare(b.partition));
}

export function limitState(parts: number, delay: number): TableState {
  if (delay > 0 && parts >= delay) return 'bad';
  if (delay > 0 && parts >= delay * .7) return 'warn';
  return 'ok';
}

/** Short time since an instant: <1m, minutes under 2 h, hours under 2 days, then days; `>window` when there is none. */
export function sinceLabel(at: number | null, now: number, window: string): string {
  if (at === null) return `>${window}`;
  const minutes = Math.round((now - at) / 60000);
  return minutes < 1 ? '<1m' : minutes < 120 ? `${minutes}m` : minutes < 48 * 60 ? `${Math.round(minutes / 60)}h` : `${Math.round(minutes / 1440)}d`;
}

/** Window length as 1h, 3h, 15m. */
export const windowLabel = (minutes: number) => minutes >= 60 && minutes % 60 === 0 ? `${minutes / 60}h` : `${minutes}m`;

/** Prefix every host shares, cut after its last '-' (chi-x-0-1 and chi-x-1-0 share 'chi-x-'); '' for fewer than 2 hosts. */
export function sharedHostPrefix(hosts: string[]): string {
  if (hosts.length < 2) return '';
  let prefix = hosts[0];
  for (const host of hosts) while (!host.startsWith(prefix)) prefix = prefix.slice(0, -1);
  return prefix.slice(0, prefix.lastIndexOf('-') + 1);
}

/** Successful merges into a size group (from a known group) and out of it, over the interval. */
export function groupMerges(transitions: Transition[] | null, group: number) {
  const list = transitions ?? [];
  return {
    into: list.filter(t => t.to === group && t.from >= 0).reduce((sum, t) => sum + t.merges, 0),
    from: list.filter(t => t.from === group).reduce((sum, t) => sum + t.merges, 0),
    failed: list.filter(t => t.from === group && t.failed > 0),
  };
}

/** Rows of mergesAtQuery. */
export const mapMergesAt = (rows: Row[]): MinuteMerge[] => rows.map(r => ({
  host: String(r.host), database: String(r.database), table: String(r.table), partition: String(r.partition_id), part: String(r.name),
  kind: String(r.kind), reason: String(r.reason ?? ''), sources: num(r.sources), sourceParts: (r.source_parts ?? []) as string[], bytes: num(r.bytes), sizeGroup: num(r.size_group),
  startMs: num(r.start_ms), endMs: num(r.end_ms), error: num(r.error), errorName: String(r.error_name ?? ''), exception: String(r.exception ?? ''),
  running: num(r.running) > 0, progress: num(r.progress),
}));

/** The merge with `part` on `host` as a source; with several, the latest to start. */
export function mergeOfPart(merges: MinuteMerge[], host: string, part: string): MinuteMerge | null {
  return merges.filter(m => m.host === host && m.sourceParts.includes(part)).sort((a, b) => b.startMs - a.startMs)[0] ?? null;
}

/**
 * Outcome of the merge shown for a part: running, failed (error), cancelled (236 ABORTED) or ok. Without one, failed
 * when merges with the part as a source failed in the minute (`failedInMinute`), else none.
 */
export function mergeStatus(merge: MinuteMerge | null, failedInMinute: number): 'running' | 'failed' | 'cancelled' | 'ok' | 'none' {
  if (merge) return merge.running ? 'running' : merge.error === 236 ? 'cancelled' : merge.error ? 'failed' : 'ok';
  return failedInMinute > 0 ? 'failed' : 'none';
}

/** Merges in [startMs, endMs): running at any point of it, failed ending in it (cancelled, 236, excluded), the longest duration (running: so far). */
export function mergesAtSummary(merges: MinuteMerge[], startMs: number, endMs: number) {
  return {
    running: merges.length,
    failed: merges.filter(m => m.error !== 0 && m.error !== 236 && m.endMs >= startMs && m.endMs < endMs).length,
    longestMs: merges.length ? Math.max(...merges.map(m => m.endMs - m.startMs)) : null,
    span: merges.length ? { startMs: Math.min(startMs, ...merges.map(m => m.startMs)), endMs: Math.max(endMs, ...merges.map(m => m.endMs)) } : { startMs, endMs },
  };
}
