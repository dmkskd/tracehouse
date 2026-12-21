import type { IClickHouseAdapter } from '../../adapters/types.js';
import { groupPartsAtQuery, largestPartsQuery, mergesAtQuery, type GroupPartSort, serverNowQuery, tablesQuery } from '../../queries/part-flow-queries.js';
import { snapshotEventsQuery, snapshotMetadataQuery, snapshotPartLogStartQuery, snapshotPartsQuery, snapshotPoolQuery, snapshotPoolTasksQuery, snapshotQueriesQuery } from '../../queries/part-flow-snapshot-queries.js';
import type { FlowData, FlowInstance, FlowWindow, LoadStep, MinuteMerge, LogicalTable, PartFlowCatalog, PartFlowRow as Row, PartFlowScope, PartFlowTopology, StorageGroup, TableRow } from '../../types/part-flow.js';
import { mapMergesAt, mapTables, num } from './model.js';
import { projectSnapshot, type FlowSnapshot } from './snapshot.js';
import { loadCatalog, resolveTopology } from './topology.js';

type Sql = Parameters<IClickHouseAdapter['executeQuery']>[0];
const message = (error: unknown) => error instanceof Error ? error.message : String(error);

/** Reads of one Part flow load, in display order, with the system tables each reads. */
export const FLOW_READS: [string, string][] = [
  ['Server time', 'now()'],
  ['Active parts', 'parts'],
  ['Active parts history', 'part_log, parts'],
  ['Part log rates', 'part_log'],
  ['Merges between groups', 'part_log'],
  ['Part log start', 'part_log'],
  ['Limits', 'parts, tables, merge_tree_settings'],
  ['Merge state', 'merges, metrics'],
  ['Merge pool', 'metric_log'],
  ['Merge pool tasks', 'part_log, merges'],
  ['Levels', 'parts'],
  ['Inserts', 'query_log'],
  ['SELECT per minute', 'query_log'],
  ['SELECT, previous interval', 'query_log'],
];
export const pendingSteps = (): Record<string, LoadStep> => Object.fromEntries(FLOW_READS.map(([label, detail]) => [label, { label, detail, state: 'pending', ms: null }]));

/** Part flow: table topology, the per-minute flow of one table, and the All tables list. */
export class PartFlowService {
  constructor(private readonly adapter: IClickHouseAdapter) {}

  loadCatalog(cluster?: string): Promise<PartFlowCatalog> { return loadCatalog(this.adapter, cluster); }
  resolveTopology(logical: LogicalTable, catalog: PartFlowCatalog, cluster?: string): Promise<PartFlowTopology> { return resolveTopology(this.adapter, logical, catalog, cluster); }

  /**
   * Interval of the window, ending at its end or at server time minus the part_log lag, whichever is earlier, so part_log
   * and system.parts agree at its end.
   */
  async interval(window: FlowWindow): Promise<{ start: Date; end: Date }> {
    const [clock] = await this.adapter.executeQuery<Row>(serverNowQuery());
    const end = new Date(Math.min(num(clock.now_ms), window.endMs ?? Infinity));
    return { start: new Date(end.getTime() - window.minutes * 60000), end };
  }

  /**
   * Load every replica and partition once. Scope projections never call the adapter. Without metric_log the merge pool is
   * not read. partsOnly: part_log and system.parts only (active parts and merge attempts); no INSERT, SELECT, limits or pool.
   */
  async loadSnapshot(instances: PartFlowScope[], window: FlowWindow, onStep: (label: string, state: LoadStep['state'], ms?: number) => void = () => {}, options: { metricLog?: boolean; partsOnly?: boolean } = {}): Promise<FlowSnapshot> {
    const errors: Record<string, string> = {};
    const read = async (names: string[], sql: Sql): Promise<Row[] | null> => {
      const began = performance.now();
      names.forEach(name => onStep(name, 'running'));
      try {
        const rows = await this.adapter.executeQuery<Row>(sql);
        names.forEach(name => onStep(name, 'done', performance.now() - began));
        return rows;
      } catch (error) {
        names.forEach(name => { errors[name] = message(error); onStep(name, 'error', performance.now() - began); });
        return null;
      }
    };
    const began = performance.now();
    onStep('Server time', 'running');
    let start: Date, end: Date;
    try { ({ start, end } = await this.interval(window)); onStep('Server time', 'done', performance.now() - began); }
    catch (error) {
      onStep('Server time', 'error', performance.now() - began);
      return { start: new Date(), end: new Date(), events: null, parts: null, queries: null, metadata: null, errors: { 'Server time': message(error) } };
    }
    const partsOnly = options.partsOnly ?? false, metricLog = !partsOnly && (options.metricLog ?? true);
    // Without metric_log the lane is left out: the steps end at once, with no error on the page.
    if (!metricLog) ['Merge pool', 'Merge pool tasks'].forEach(name => onStep(name, 'done', 0));
    if (partsOnly) ['Inserts', 'SELECT per minute', 'SELECT, previous interval', 'Limits', 'Merge state'].forEach(name => onStep(name, 'done', 0));
    const [events, parts, queries, metadataRows, partLogStart, pool, poolTasks] = await Promise.all([
      read(['Active parts history', 'Part log rates', 'Merges between groups'], snapshotEventsQuery(instances, start, end)),
      read(['Active parts', 'Levels'], snapshotPartsQuery(instances, start, end)),
      partsOnly ? null : read(['Inserts', 'SELECT per minute', 'SELECT, previous interval'], snapshotQueriesQuery(instances, start, end)),
      partsOnly ? null : read(['Limits', 'Merge state'], snapshotMetadataQuery(instances)),
      read(['Part log start'], snapshotPartLogStartQuery(instances, start)),
      metricLog ? read(['Merge pool'], snapshotPoolQuery(instances, start, end)) : null,
      metricLog ? read(['Merge pool tasks'], snapshotPoolTasksQuery(instances, start, end)) : null,
    ]);
    const metadata: FlowSnapshot['metadata'] = metadataRows ? { tables: [], settings: [], metrics: [], merges: [] } : null;
    if (metadata) for (const row of metadataRows!) metadata[String(row.section) as keyof typeof metadata].push(JSON.parse(String(row.row)) as Row);
    return { start, end, events, parts, queries, metadata, partLogStart, pool, poolTasks, errors };
  }

  /**
   * Active parts and merge attempts of one replica of a table, in one partition: part_log and system.parts of that host
   * only, projected as Part flow projects the same replica and partition.
   */
  async loadInstanceFlow(groups: StorageGroup[], instance: PartFlowScope, partition: string, window: FlowWindow): Promise<{ start: Date; end: Date; data: FlowData }> {
    const snapshot = await this.loadSnapshot([instance], window, undefined, { partsOnly: true });
    const narrow: FlowInstance = { ...instance, partition };
    return { start: snapshot.start, end: snapshot.end, data: projectSnapshot(snapshot, groups, [narrow], [[narrow]], [narrow]) };
  }

  /** Every MergeTree table on the cluster over the interval. */
  async loadTables(cluster: string | undefined, window: FlowWindow): Promise<{ rows: TableRow[]; start: Date; end: Date }> {
    const { start, end } = await this.interval(window);
    return { rows: mapTables(await this.adapter.executeQuery<Row>(tablesQuery(cluster, start, end))), start, end };
  }

  /** Merges and mutations running at any point in [start, end); with `sources`, those with one of these source parts ending after `start`. */
  async mergesAt(instances: FlowInstance[], start: Date, end: Date, sources?: string[]): Promise<MinuteMerge[]> {
    return mapMergesAt(await this.adapter.executeQuery<Row>(mergesAtQuery(instances, start, end, 200, sources)));
  }

  /** The largest active parts of one size group now. */
  largestParts(instances: FlowInstance[], group: number, limit = 10): Promise<Row[]> {
    return this.adapter.executeQuery<Row>(largestPartsQuery(instances, group, limit));
  }

  /** One page of the parts of one size group active at some point in [start, end); each row carries the total. */
  groupPartsAt(instances: FlowInstance[], group: number, start: Date, end: Date, page = 0, pageSize = 20, sort?: { by: GroupPartSort; descending: boolean }): Promise<Row[]> {
    return this.adapter.executeQuery<Row>(groupPartsAtQuery(instances, group, start, end, page, pageSize, sort));
  }
}

