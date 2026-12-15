import { GROUPS, type Row, type Scope } from '../part-lifecycle/model';
import { instanceKey, type StorageGroup } from '../part-lifecycle/topology';

export { GROUPS };
export const num = (value: unknown): number => Number(value ?? 0);

/** A table instance, optionally narrowed to one partition_id. */
export type FlowInstance = Scope & { partition?: string };
export const flowKey = (instance: FlowInstance) => `${instanceKey(instance)}${instance.partition ?? ''}`;

/**
 * 'all' = one replica per storage group (replicas hold copies); otherwise one group, on the chosen replica.
 * A partition narrows every part_log / system.parts read to that partition_id, in any shard or replica scope.
 */
export interface FlowScope { group: 'all' | string; replica: string | null; partition?: string | null }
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

export interface Transition { from: number; to: number; merges: number; failed: number; errorName: string; exception: string; firstFailedMs: number | null }
export interface Limits { host: string; partition: string; total: number; groups: number[]; delay: number; throw: number }
export interface FlowData {
  minutes: number[];
  /** Active parts at the end of each minute, per group: groups[minute][group]. */
  history: number[][] | null;
  current: { parts: number; bytes: number }[] | null;
  rates: { newParts: number; downloaded: number; removed: number; failed: number; insertedParts: number; dropped: number; merges: number; mergedParts: number }[] | null;
  inserts: { inserts: number; delayed: number; rejected: number }[] | null;
  reads: { queries: number; p95Parts: number; p95Ms: number }[] | null;
  readsNow: { queries: number; p95Parts: number; p95Ms: number } | null;
  readsPrevious: { queries: number; p95Parts: number; p95Ms: number } | null;
  transitions: Transition[] | null;
  limits: Limits | null;
  /** The 5 partitions with max active parts in scope. */
  partitions: Limits[] | null;
  /** Active parts per merge level in each size group: levels[group] = [{ level, parts }]. */
  levels: { level: number; parts: number }[][] | null;
  merging: { running: number; poolHost: string; poolTask: number; poolSize: number } | null;
  errors: Record<string, string>;
}

export const emptyFlow = (errors: Record<string, string>): FlowData => ({ minutes: [], history: null, current: null, rates: null, inserts: null, reads: null, readsNow: null, readsPrevious: null, transitions: null, limits: null, partitions: null, levels: null, merging: null, errors });
export const mapLevels = (rows: Row[]) => GROUPS.map((_, g) => rows.filter(row => num(row.grp) === g).map(row => ({ level: num(row.level), parts: num(row.parts) })));

export function mapHistory(rows: Row[]): { minutes: number[]; history: number[][] } {
  const minutes = [...new Set(rows.map(row => num(row.minute_ms)))].sort((a, b) => a - b);
  const index = new Map(minutes.map((minute, i) => [minute, i]));
  const history = minutes.map(() => GROUPS.map(() => 0));
  for (const row of rows) history[index.get(num(row.minute_ms))!][num(row.grp)] = num(row.parts);
  return { minutes, history };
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
export const mapRates = (rows: Row[]) => rows.map(row => ({ newParts: num(row.new_parts), downloaded: num(row.downloaded), removed: num(row.removed), failed: num(row.failed), insertedParts: num(row.inserted_parts), dropped: num(row.dropped), merges: num(row.merges), mergedParts: num(row.merged_parts) }));
export const mapInserts = (rows: Row[]) => rows.map(row => ({ inserts: num(row.inserts), delayed: num(row.delayed), rejected: num(row.rejected) }));
export const mapReads = (rows: Row[]) => rows.map(row => ({ queries: num(row.queries), p95Parts: num(row.p95_parts), p95Ms: num(row.p95_ms) }));
export function mapReadsSummary(rows: Row[]) {
  const pick = (current: number) => { const row = rows.find(item => num(item.current) === current); return row ? { queries: num(row.queries), p95Parts: num(row.p95_parts), p95Ms: num(row.p95_ms) } : null; };
  return { readsNow: pick(1), readsPrevious: pick(0) };
}
export const mapTransitions = (rows: Row[]): Transition[] => rows.map(row => ({
  from: num(row.from_grp), to: num(row.to_grp), merges: num(row.merges), failed: num(row.failed_merges),
  errorName: String(row.error_name ?? ''), exception: String(row.exception ?? ''), firstFailedMs: num(row.failed_merges) > 0 ? num(row.first_failed_ms) : null,
}));
export function mapLimits(rows: Row[]): Limits | null {
  return mapPartitions(rows)[0] ?? null;
}
/** Partitions by active parts, max first, each with its limits. */
export function mapPartitions(rows: Row[]): Limits[] {
  return rows.map(row => ({ host: String(row.host), partition: String(row.partition_id), total: num(row.total), groups: (row.groups as unknown[]).map(num), delay: num(row.parts_to_delay_insert), throw: num(row.parts_to_throw_insert) }));
}

/** One read shown in the loading modal. */
export interface LoadStep { label: string; detail: string; state: 'pending' | 'running' | 'done' | 'error'; ms: number | null; startedAt?: number }

export type TableState = 'bad' | 'warn' | 'ok';
export interface TableRow { database: string; table: string; maxParts: number; host: string; partition: string; delay: number; throw: number; newParts: number; failedMerges: number; delayedInserts: number; state: TableState }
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
      delay: num(row.parts_to_delay_insert), throw: num(row.parts_to_throw_insert), newParts: num(row.new_parts), failedMerges: num(row.failed_merges), delayedInserts: num(row.delayed_inserts) };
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
