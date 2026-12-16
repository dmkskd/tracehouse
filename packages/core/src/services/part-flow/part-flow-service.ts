import { snapshotEventsQuery, snapshotPartsQuery, snapshotQueriesQuery, snapshotMetadataQuery } from '../../queries/part-flow-snapshot-queries.js';
import type { FlowSnapshot } from './snapshot.js';
import type { IClickHouseAdapter } from '../../adapters/types.js';
import {
  currentQuery, groupPartsQuery, historyQuery, hostPartsQuery, insertsQuery, levelsQuery, limitsQuery, mergeStateQuery,
  partitionsQuery, partLogQuery, ratesQuery, readsQuery, serverNowQuery, tablesQuery, transitionsQuery,
} from '../../queries/part-flow-queries.js';
import type { FlowData, FlowInstance, LoadStep, LoadedFlow, LogicalTable, PartFlowCatalog, PartFlowRow as Row, PartFlowScope, PartFlowTopology, PartitionOption, TableRow } from '../../types/part-flow.js';
import {
  emptyFlow, flowKey, mapCurrent, mapHistory, mapInserts, mapLevels, mapMerging, mapPartitions, mapPartLog, mapRates, mapReads,
  mapReadsSummary, mapTables, mapTransitions, num,
} from './model.js';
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

export interface FlowRequest {
  /** Instances counted: one replica per shard, or the chosen replica. */
  instances: FlowInstance[];
  /** All replicas of each counted instance's shard. */
  peers: FlowInstance[][];
  /** Instances whose partitions are listed against the limits (all replicas of the shards, or the chosen replica). */
  limitsOn: FlowInstance[];
  minutes: number;
  /** The server accepts MATERIALIZED CTEs (capability materialized_cte): one part_log query instead of three. */
  materialize: boolean;
}

/** Part flow: table topology, the per-minute flow of one table, and the All tables list. */
export class PartFlowService {
  constructor(private readonly adapter: IClickHouseAdapter) {}

  loadCatalog(cluster?: string): Promise<PartFlowCatalog> { return loadCatalog(this.adapter, cluster); }
  resolveTopology(logical: LogicalTable, catalog: PartFlowCatalog, cluster?: string): Promise<PartFlowTopology> { return resolveTopology(this.adapter, logical, catalog, cluster); }

  /** Interval ending at server time minus the part_log lag, so part_log and system.parts agree at its end. */
  async interval(minutes: number): Promise<{ start: Date; end: Date }> {
    const [clock] = await this.adapter.executeQuery<Row>(serverNowQuery());
    const end = new Date(num(clock.now_ms));
    return { start: new Date(end.getTime() - minutes * 60000), end };
  }

  /** Load every replica and partition once. Scope projections never call the adapter. */
  async loadSnapshot(instances: PartFlowScope[], minutes: number, onStep: (label: string, state: LoadStep['state'], ms?: number) => void = () => {}): Promise<FlowSnapshot> {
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
    try { ({ start, end } = await this.interval(minutes)); onStep('Server time', 'done', performance.now() - began); }
    catch (error) {
      onStep('Server time', 'error', performance.now() - began);
      return { start: new Date(), end: new Date(), events: null, parts: null, queries: null, metadata: null, errors: { 'Server time': message(error) } };
    }
    const [events, parts, queries, metadataRows] = await Promise.all([
      read(['Active parts history', 'Part log rates', 'Merges between groups'], snapshotEventsQuery(instances, start, end)),
      read(['Active parts', 'Levels'], snapshotPartsQuery(instances)),
      read(['Inserts', 'SELECT per minute', 'SELECT, previous interval'], snapshotQueriesQuery(instances, start, end)),
      read(['Limits', 'Merge state'], snapshotMetadataQuery(instances)),
    ]);
    const metadata: FlowSnapshot['metadata'] = metadataRows ? { tables: [], settings: [], metrics: [], merges: [] } : null;
    if (metadata) for (const row of metadataRows!) metadata[String(row.section) as keyof typeof metadata].push(JSON.parse(String(row.row)) as Row);
    return { start, end, events, parts, queries, metadata, errors };
  }

  /** Every read of one table's flow. Failed reads leave their part null and their message in `errors`; `onStep` reports progress. */
  async loadFlow(request: FlowRequest, onStep: (label: string, state: LoadStep['state'], ms?: number) => void = () => {}): Promise<Omit<LoadedFlow, 'key'>> {
    const { instances, peers, limitsOn, minutes, materialize } = request;
    const errors: Record<string, string> = {};
    const read = async <T,>(names: string | string[], sql: Sql, map: (rows: Row[]) => T): Promise<T | null> => {
      const list = typeof names === 'string' ? [names] : names, began = performance.now();
      list.forEach(name => onStep(name, 'running'));
      try { const value = map(await this.adapter.executeQuery<Row>(sql)); list.forEach(name => onStep(name, 'done', performance.now() - began)); return value; }
      catch (error) { list.forEach(name => { errors[name] = message(error); onStep(name, 'error', performance.now() - began); }); return null; }
    };
    const began = performance.now();
    onStep('Server time', 'running');
    let start: Date, end: Date;
    try { ({ start, end } = await this.interval(minutes)); onStep('Server time', 'done', performance.now() - began); }
    catch (error) { onStep('Server time', 'error', performance.now() - began); return { start: new Date(), end: new Date(), data: emptyFlow({ 'Server time': message(error) }) }; }
    const reads = readsQuery(peers, start, end);
    // With MATERIALIZED CTEs one query returns all three part_log results; otherwise three queries.
    const partLog = materialize ? read(['Active parts history', 'Part log rates', 'Merges between groups'], partLogQuery(instances, peers, start, end), mapPartLog) : null;
    const fromPartLog = <T,>(name: string, section: 'history' | 'rates' | 'transitions', sql: () => Sql, map: (rows: Row[]) => T) =>
      partLog ? partLog.then(result => result && map(result[section])) : read(name, sql(), map);
    const [history, current, rates, inserts, readSeries, summary, transitions, partitions, merging, levels] = await Promise.all([
      fromPartLog('Active parts history', 'history', () => historyQuery(instances, peers, start, end), mapHistory),
      read('Active parts', currentQuery(instances), mapCurrent),
      fromPartLog('Part log rates', 'rates', () => ratesQuery(instances, peers, start, end), mapRates),
      read('Inserts', insertsQuery(peers, start, end), mapInserts),
      read('SELECT per minute', reads.series, mapReads),
      read('SELECT, previous interval', reads.summary, mapReadsSummary),
      fromPartLog('Merges between groups', 'transitions', () => transitionsQuery(instances, peers, start, end), mapTransitions),
      read('Limits', limitsQuery(limitsOn), mapPartitions),
      read('Merge state', mergeStateQuery(instances, peers), mapMerging),
      read('Levels', levelsQuery(instances), mapLevels),
    ]);
    const data: FlowData = {
      minutes: history?.minutes ?? Array.from({ length: minutes }, (_, i) => start.getTime() + (i + 1) * 60000),
      history: history?.history ?? null, current, rates, inserts, reads: readSeries,
      readsNow: summary?.readsNow ?? null, readsPrevious: summary?.readsPrevious ?? null, transitions,
      limits: partitions?.[0] ?? null, partitions, levels, merging, errors,
    };
    return { start, end, data };
  }

  /** Every MergeTree table on the cluster over the interval. */
  async loadTables(cluster: string | undefined, minutes: number): Promise<{ rows: TableRow[]; start: Date; end: Date }> {
    const { start, end } = await this.interval(minutes);
    return { rows: mapTables(await this.adapter.executeQuery<Row>(tablesQuery(cluster, start, end))), start, end };
  }

  /** Active parts per host, over every instance of the table. */
  async hostParts(instances: PartFlowScope[]): Promise<Map<string, number>> {
    const rows = await this.adapter.executeQuery<Row>(hostPartsQuery(instances));
    return new Map(rows.map(row => [String(row.host), num(row.parts)]));
  }

  /** Partitions to choose from in a shard / replica scope, by max active parts. */
  async partitions(instances: PartFlowScope[]): Promise<PartitionOption[]> {
    const rows = await this.adapter.executeQuery<Row>(partitionsQuery(instances));
    return rows.map(row => ({ partition: String(row.partition_id), parts: num(row.parts), host: String(row.host) }));
  }

  /** Largest active parts of one size group. */
  groupParts(instances: FlowInstance[], group: number): Promise<Row[]> { return this.adapter.executeQuery<Row>(groupPartsQuery(instances, group)); }
}

