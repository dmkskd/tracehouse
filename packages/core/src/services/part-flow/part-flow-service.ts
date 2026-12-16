import type { IClickHouseAdapter } from '../../adapters/types.js';
import { groupPartsAtQuery, largestPartsQuery, serverNowQuery, tablesQuery } from '../../queries/part-flow-queries.js';
import { snapshotEventsQuery, snapshotMetadataQuery, snapshotPartsQuery, snapshotQueriesQuery } from '../../queries/part-flow-snapshot-queries.js';
import type { FlowInstance, FlowWindow, LoadStep, LogicalTable, PartFlowCatalog, PartFlowRow as Row, PartFlowScope, PartFlowTopology, TableRow } from '../../types/part-flow.js';
import { mapTables, num } from './model.js';
import type { FlowSnapshot } from './snapshot.js';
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
  ['Limits', 'parts, tables, merge_tree_settings'],
  ['Merge state', 'merges, metrics'],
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

  /** Load every replica and partition once. Scope projections never call the adapter. */
  async loadSnapshot(instances: PartFlowScope[], window: FlowWindow, onStep: (label: string, state: LoadStep['state'], ms?: number) => void = () => {}): Promise<FlowSnapshot> {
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
    const [events, parts, queries, metadataRows] = await Promise.all([
      read(['Active parts history', 'Part log rates', 'Merges between groups'], snapshotEventsQuery(instances, start, end)),
      read(['Active parts', 'Levels'], snapshotPartsQuery(instances, start, end)),
      read(['Inserts', 'SELECT per minute', 'SELECT, previous interval'], snapshotQueriesQuery(instances, start, end)),
      read(['Limits', 'Merge state'], snapshotMetadataQuery(instances)),
    ]);
    const metadata: FlowSnapshot['metadata'] = metadataRows ? { tables: [], settings: [], metrics: [], merges: [] } : null;
    if (metadata) for (const row of metadataRows!) metadata[String(row.section) as keyof typeof metadata].push(JSON.parse(String(row.row)) as Row);
    return { start, end, events, parts, queries, metadata, errors };
  }

  /** Every MergeTree table on the cluster over the interval. */
  async loadTables(cluster: string | undefined, window: FlowWindow): Promise<{ rows: TableRow[]; start: Date; end: Date }> {
    const { start, end } = await this.interval(window);
    return { rows: mapTables(await this.adapter.executeQuery<Row>(tablesQuery(cluster, start, end))), start, end };
  }

  /** The largest active parts of one size group now. */
  largestParts(instances: FlowInstance[], group: number, limit = 10): Promise<Row[]> {
    return this.adapter.executeQuery<Row>(largestPartsQuery(instances, group, limit));
  }

  /** One page of the parts of one size group active at some point in [start, end); each row carries the total. */
  groupPartsAt(instances: FlowInstance[], group: number, start: Date, end: Date, page = 0, pageSize = 20): Promise<Row[]> {
    return this.adapter.executeQuery<Row>(groupPartsAtQuery(instances, group, start, end, page, pageSize));
  }
}

