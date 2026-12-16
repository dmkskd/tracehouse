import type { FlowData, FlowInstance, FlowScope, Limits, PartsValue, PartFlowRow as Row, PartFlowScope as Scope, StorageGroup, TableRow, TableState, Transition } from '../../types/part-flow.js';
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

export const emptyFlow = (errors: Record<string, string>): FlowData => ({ minutes: [], history: null, current: null, rates: null, inserts: null, reads: null, readsNow: null, readsPrevious: null, transitions: null, limits: null, partitions: null, levels: null, merging: null, errors });
export const mapLevels = (rows: Row[]) => GROUPS.map((_, g) => rows.filter(row => num(row.grp) === g).map(row => ({ level: num(row.level), parts: num(row.parts) })));

/** One row per minute with avg / high / low arrays (one entry per size group), in minute order. */
export function mapHistory(rows: Row[]): { minutes: number[]; history: Record<PartsValue, number[][]> } {
  const sorted = [...rows].sort((a, b) => num(a.minute_ms) - num(b.minute_ms));
  const pick = (column: string) => sorted.map(row => GROUPS.map((_, g) => num((row[column] as unknown[] | undefined)?.[g])));
  return { minutes: sorted.map(row => num(row.minute_ms)), history: { avg: pick('avg'), max: pick('high'), min: pick('low') } };
}
/**
 * Index of the first minute from which the reconstruction is consistent. A negative count means parts left without a
 * logged event (for example removed on another path); every earlier minute is then unknown.
 */
export function firstConsistentMinute(history: number[][]): number {
  for (let i = history.length - 1; i >= 0; i--) if (history[i].some(count => count < 0)) return i + 1;
  return 0;
}
/** Axis ticks 0, step, 2·step with step a 1/2/2.5/5 multiple, so the top tick is at or above the peak. */
export function axisTicks(peak: number): number[] {
  const raw = Math.max(peak, 1) / 2, power = 10 ** Math.floor(Math.log10(raw)), m = raw / power;
  const step = (m <= 1 ? 1 : m <= 2 ? 2 : m <= 2.5 ? 2.5 : m <= 5 ? 5 : 10) * power;
  return [0, step, 2 * step];
}
export const mapCurrent = (rows: Row[]) => GROUPS.map((_, g) => {
  const row = rows.find(item => num(item.grp) === g);
  return { parts: num(row?.parts), bytes: num(row?.bytes) };
});
/** Rows of partLogQuery, split by section and parsed; each section keeps the query's order. */
export function mapPartLog(rows: Row[]): Record<'history' | 'rates' | 'transitions', Row[]> {
  const out: Record<'history' | 'rates' | 'transitions', Row[]> = { history: [], rates: [], transitions: [] };
  for (const row of rows) out[String(row.section) as keyof typeof out].push(JSON.parse(String(row.row)) as Row);
  return out;
}
export const mapRates = (rows: Row[]) => rows.map(row => ({ newParts: num(row.new_parts), downloaded: num(row.downloaded), removed: num(row.removed), failed: num(row.failed),
  failedGroups: GROUPS.map((_, g) => num((row.failed_groups as unknown[] | undefined)?.[g])), insertedParts: num(row.inserted_parts), dropped: num(row.dropped), merges: num(row.merges), mergedParts: num(row.merged_parts) }));
export const mapInserts = (rows: Row[]) => rows.map(row => ({ inserts: num(row.inserts), delayed: num(row.delayed), rejected: num(row.rejected) }));
export const mapReads = (rows: Row[]) => rows.map(row => ({ queries: num(row.queries), p95Parts: num(row.p95_parts), p95Ms: num(row.p95_ms) }));
export function mapReadsSummary(rows: Row[]) {
  const pick = (current: number) => { const row = rows.find(item => num(item.current) === current); return row ? { queries: num(row.queries), p95Parts: num(row.p95_parts), p95Ms: num(row.p95_ms) } : null; };
  return { readsNow: pick(1), readsPrevious: pick(0) };
}
export const mapTransitions = (rows: Row[]): Transition[] => rows.map(row => ({
  from: num(row.from_grp), to: num(row.to_grp), merges: num(row.merges), failed: num(row.failed_merges),
  errorName: String(row.error_name ?? ''), exception: String(row.exception ?? ''), firstFailedMs: num(row.failed_merges) > 0 ? num(row.first_failed_ms) : null,
  lastMergeMs: num(row.last_merge_ms) > 0 ? num(row.last_merge_ms) : null,
}));
export function mapLimits(rows: Row[]): Limits | null {
  return mapPartitions(rows)[0] ?? null;
}
/** Partitions by active parts, max first, each with its limits. */
export function mapPartitions(rows: Row[]): Limits[] {
  return rows.map(row => ({ host: String(row.host), partition: String(row.partition_id), total: num(row.total), groups: (row.groups as unknown[]).map(num), delay: num(row.parts_to_delay_insert), throw: num(row.parts_to_throw_insert) }));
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
export function mapMerging(rows: Row[]) {
  const row = rows[0];
  return row ? { running: num(row.running), poolHost: String(row.pool_host), poolTask: num(row.pool_task), poolSize: num(row.pool_size) } : null;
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
 * minute averages; max / min = the minute in the bucket with the highest / lowest total (null before the first consistent minute). Rates and INSERT queries: per-minute average. Failed merges, delayed and rejected inserts: totals.
 * SELECT: max p95 parts read over minutes with queries (null without queries).
 */
export function flowColumns(data: FlowData, columns: number, value: PartsValue = 'avg') {
  const from = data.history ? firstConsistentMinute(data.history.min) : 0;
  const total = (groups: number[]) => groups.reduce((a, b) => a + b, 0);
  return minuteBuckets(data.minutes.length, columns).map(([a, b]) => {
    const span = Math.max(1, b - a);
    const rates = data.rates?.slice(a, b) ?? [], inserts = data.inserts?.slice(a, b) ?? [], reads = (data.reads?.slice(a, b) ?? []).filter(r => r.queries > 0);
    const sum = <T,>(rows: T[], pick: (row: T) => number) => rows.reduce((t, row) => t + pick(row), 0);
    return {
      startMs: data.minutes[a], endMs: data.minutes[b - 1],
      groups: !data.history || a < from ? null
        : value === 'avg' ? GROUPS.map((_, g) => sum(data.history!.avg.slice(a, b), minute => minute[g]) / span)
        : data.history[value].slice(a, b).reduce((best, minute) => (value === 'max' ? total(minute) > total(best) : total(minute) < total(best)) ? minute : best),
      newParts: data.rates ? sum(rates, r => r.newParts + r.downloaded) / span : null,
      merged: data.rates ? sum(rates, r => r.removed) / span : null,
      failed: sum(rates, r => r.failed),
      failedGroups: GROUPS.map((_, g) => sum(rates, r => r.failedGroups[g] ?? 0)),
      insertQueries: data.inserts ? sum(inserts, r => r.inserts) / span : null,
      delayed: sum(inserts, r => r.delayed), rejected: sum(inserts, r => r.rejected),
      p95Parts: reads.length ? Math.max(...reads.map(r => r.p95Parts)) : null,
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
