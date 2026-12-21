import type { FlowData, PartFlowCatalog, PartFlowScope, StorageGroup, TableRow } from '../../types/part-flow.js';
import { GROUPS, flowColumns } from './model.js';
import { buildPartFlowLinkUrl } from '../../utils/deep-link-resolution.js';
import { instanceKey, logicalTables, storageGroups } from './topology.js';

/** Rows of the Merges landing, and columns of its mini charts. */
export const LANDING_TABLES = 5;
export const LANDING_COLUMNS = 30;

/**
 * Tables in state bad or warn, and tables with NewPart, MergeParts or failed MergeParts in the window; All tables order
 * (state first), at most `limit`. A table at the insert limit with rejected inserts and no merges has no part activity.
 */
export function landingTables(rows: TableRow[], limit = LANDING_TABLES): TableRow[] {
  return rows.filter(row => row.state !== 'ok' || row.newParts + row.mergedParts + row.failedMerges > 0).slice(0, limit);
}

/** Scope of a landing row: the replica holding the busiest partition, its shard, and the Part flow table key. */
export interface LandingScope { tableKey: string; groups: StorageGroup[]; group: StorageGroup; instance: PartFlowScope }

/**
 * The row's replica from the catalog, with the shards of its table. Null when the table is not in the catalog, or is
 * SharedMergeTree or Distributed (Part flow resolves those separately).
 */
export function landingScope(row: TableRow, catalog: PartFlowCatalog, cluster?: string): LandingScope | null {
  const logical = logicalTables(catalog.tables.filter(t => t.engine.includes('MergeTree'))).find(t => t.database === row.database && t.table === row.table);
  if (!logical || logical.instances.some(t => t.engine.startsWith('Shared') || t.engine === 'Distributed')) return null;
  const groups = storageGroups(logical.instances, catalog, cluster);
  const group = groups.find(g => g.instances.some(i => i.host === row.host));
  const instance = group?.instances.find(i => i.host === row.host);
  return group && instance ? { tableKey: logical.key, groups, group, instance } : null;
}

/** Part flow URL of the row: its table and partition over `range`, on the row's replica when `scope` resolved it. */
export function landingUrl(row: TableRow, scope: LandingScope | null, range?: string): string {
  return buildPartFlowLinkUrl({ database: row.database, table: row.table, partition: row.partition, range,
    ...(scope ? { shard: scope.group.key, replica: instanceKey(scope.instance) } : {}) });
}

export interface LandingSeries {
  /** Average active parts per size group, per column; null before the first minute part_log can rebuild. */
  parts: (number[] | null)[];
  /** Merge attempts per column and size group of the largest source part. */
  successful: number[][];
  failed: number[][];
  /** Attempts with a source part of unknown size, per column. */
  unknownSuccessful: number[];
  unknownFailed: number[];
}

/** Mini-chart columns of the landing: the Part flow active-parts and merge-attempts lanes, at `columns` columns. */
export function landingSeries(data: FlowData, columns = LANDING_COLUMNS): LandingSeries {
  const cols = flowColumns(data, columns, 'avg');
  const zeros = () => GROUPS.map(() => 0);
  return {
    parts: cols.map(c => c.groups),
    successful: cols.map(c => c.merge?.attempts.successful ?? zeros()),
    failed: cols.map(c => c.merge?.attempts.failed ?? zeros()),
    unknownSuccessful: cols.map(c => c.merge?.attempts.unknownSuccessful ?? 0),
    unknownFailed: cols.map(c => c.merge?.attempts.unknownFailed ?? 0),
  };
}

/** One stacked segment of a landing mini chart: a size group (null: unknown size), successful or failed. */
export interface LandingSegment { value: number; group: number | null; failed: boolean }

// Largest size group at the bottom, as in Part flow.
const BOTTOM_UP = GROUPS.map((_, g) => GROUPS.length - 1 - g);

/** Active parts per column, stacked bottom-up by size group, largest first. Empty for columns before part_log history. */
export function landingPartStacks(series: LandingSeries): LandingSegment[][] {
  return series.parts.map(groups => groups ? BOTTOM_UP.map(g => ({ value: groups[g], group: g, failed: false })) : []);
}

/** Merge attempts per column: each size group's successful then failed attempts, largest group first, then unknown sizes. */
export function landingAttemptStacks(series: LandingSeries): LandingSegment[][] {
  return series.successful.map((successful, i) => [
    ...BOTTOM_UP.flatMap(g => [{ value: successful[g], group: g, failed: false }, { value: series.failed[i][g], group: g, failed: true }]),
    { value: series.unknownSuccessful[i], group: null, failed: false }, { value: series.unknownFailed[i], group: null, failed: true },
  ]);
}

/** A landing row's charts from its Part flow data, or the first failed read: partial data would look like a quiet table. */
export function landingFlow(data: FlowData, columns = LANDING_COLUMNS): { series: LandingSeries | null; error: string | null } {
  const failed = Object.entries(data.errors)[0];
  return failed ? { series: null, error: `${failed[0]}: ${failed[1]}` } : { series: landingSeries(data, columns), error: null };
}

const sumBy = (rows: number[][], g: number) => rows.reduce((total, row) => total + row[g], 0);

/**
 * Why the row has its state. bad / warn at the busiest partition against parts_to_delay_insert, then failed merge
 * attempts (the size group with most of them in the charted partition, or the table total over every replica), then
 * DelayedInserts.
 */
export function landingReason(row: TableRow, series: LandingSeries | null): string {
  const share = row.delay > 0 ? Math.round(row.maxParts / row.delay * 100) : 0;
  const atLimit = `active parts at ${share}% of parts_to_delay_insert`;
  if (row.state === 'bad' && row.delay > 0 && row.maxParts >= row.delay) return atLimit;
  if (row.state === 'bad' && row.failedMerges > 0) {
    const failed = series ? GROUPS.map((_, g) => sumBy(series.failed, g)) : [];
    const worst = failed.reduce((best, n, g) => n > failed[best] ? g : best, 0);
    if (series && failed[worst] > 0) return `${GROUPS[worst]}: ${failed[worst]} failed merge attempts, ${sumBy(series.successful, worst)} successful`;
    return `${row.failedMerges} failed merge attempts`;
  }
  if (row.state === 'warn' && row.delay > 0 && row.maxParts >= row.delay / 2) return atLimit;
  if (row.state === 'warn' && row.delayedInserts > 0) return `${row.delayedInserts} delayed inserts`;
  return `${row.newParts} NewPart · ${row.mergedParts} MergeParts`;
}
