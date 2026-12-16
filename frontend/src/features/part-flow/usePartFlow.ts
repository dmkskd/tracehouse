import { useEffect, useState } from 'react';
import type { IClickHouseAdapter } from '@tracehouse/core';
import type { Row, Scope } from '../part-lifecycle/model';
import { hostPartsQuery, partLogQuery, partitionsQuery, tablesQuery, levelsQuery, serverNowQuery, currentQuery, groupPartsQuery, historyQuery, insertsQuery, limitsQuery, mergeStateQuery, ratesQuery, readsQuery, transitionsQuery } from './queries';
import { emptyFlow, flowKey, mapLevels, mapCurrent, mapHistory, mapInserts, mapMerging, mapPartitions, mapTables, num, type FlowInstance, type LoadStep, type TableRow, mapRates, mapPartLog, mapReads, mapReadsSummary, mapTransitions, type FlowData } from './model';

export interface LoadedFlow { key: string; data: FlowData; start: Date; end: Date }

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
const pendingSteps = (): Record<string, LoadStep> => Object.fromEntries(FLOW_READS.map(([label, detail]) => [label, { label, detail, state: 'pending', ms: null }]));

/** `limitsOn`: instances whose partitions are listed against the limits (all replicas of the shards, or the chosen replica). */
/** `materialize`: the server accepts MATERIALIZED CTEs (capability materialized_cte). */
export function usePartFlow(adapter: IClickHouseAdapter | undefined, instances: FlowInstance[], peers: FlowInstance[][], limitsOn: FlowInstance[], minutes: number, revision: number, materialize: boolean) {
  const key = JSON.stringify([instances.map(flowKey), limitsOn.map(flowKey), minutes, revision, materialize]);
  const [loaded, setLoaded] = useState<LoadedFlow | null>(null);
  const [progress, setProgress] = useState<{ key: string; steps: Record<string, LoadStep> } | null>(null);
  useEffect(() => {
    if (!adapter || !instances.length) return;
    let cancelled = false;
    const errors: Record<string, string> = {};
    const mark = (name: string, state: LoadStep['state'], ms: number | null = null) => {
      const startedAt = state === 'running' ? performance.now() : undefined;
      if (!cancelled) setProgress(current => {
        const steps = current?.key === key ? current.steps : pendingSteps();
        return { key, steps: { ...steps, [name]: { ...steps[name], state, ms, startedAt } } };
      });
    };
    /** One query; `names` are the load steps it covers (several when one query returns several results). */
    const read = async <T,>(names: string | string[], sql: Parameters<IClickHouseAdapter['executeQuery']>[0], map: (rows: Row[]) => T): Promise<T | null> => {
      const list = typeof names === 'string' ? [names] : names;
      const began = performance.now();
      list.forEach(name => mark(name, 'running'));
      try { const value = map(await adapter.executeQuery<Row>(sql)); list.forEach(name => mark(name, 'done', performance.now() - began)); return value; }
      catch (error) { list.forEach(name => { errors[name] = error instanceof Error ? error.message : String(error); mark(name, 'error', performance.now() - began); }); return null; }
    };
    void (async () => {
    // End at the server's current time: the last minute's part_log changes then match system.parts now,
    // whatever the browser clock says.
    const began = performance.now();
    mark('Server time', 'running');
    const [clock] = await adapter.executeQuery<Row>(serverNowQuery());
    mark('Server time', 'done', performance.now() - began);
    if (cancelled) return;
    const end = new Date(Number(clock.now_ms)), start = new Date(end.getTime() - minutes * 60000);
    const reads = readsQuery(peers, start, end);
    // With MATERIALIZED CTEs one query returns all three part_log results; otherwise three queries.
    const partLog = materialize
      ? read(['Active parts history', 'Part log rates', 'Merges between groups'], partLogQuery(instances, peers, start, end), mapPartLog)
      : null;
    const fromPartLog = <T,>(name: string, section: 'history' | 'rates' | 'transitions', sql: () => Parameters<IClickHouseAdapter['executeQuery']>[0], map: (rows: Row[]) => T) =>
      partLog ? partLog.then(result => result && map(result[section])) : read(name, sql(), map);
    await Promise.all([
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
    ]).then(([history, current, rates, inserts, readSeries, summary, transitions, partitions, merging, levels]) => {
      if (cancelled) return;
      const minuteList = history?.minutes ?? Array.from({ length: minutes }, (_, i) => start.getTime() + (i + 1) * 60000);
      setLoaded({ key, start, end, data: {
        minutes: minuteList, history: history?.history ?? null, current, rates, inserts, reads: readSeries,
        readsNow: summary?.readsNow ?? null, readsPrevious: summary?.readsPrevious ?? null, transitions, limits: partitions?.[0] ?? null, partitions, levels, merging, errors,
      } });
    });
    })().catch(error => { if (!cancelled) setLoaded({ key, start: new Date(), end: new Date(), data: emptyFlow({ 'Server time': error instanceof Error ? error.message : String(error) }) }); });
    return () => { cancelled = true; };
  }, [adapter, instances, peers, limitsOn, minutes, materialize, key]);
  const steps = progress?.key === key ? progress.steps : pendingSteps();
  return { flow: loaded?.key === key ? loaded : null, loading: !!adapter && instances.length > 0 && loaded?.key !== key, steps: FLOW_READS.map(([label]) => steps[label]) };
}

export function useGroupParts(adapter: IClickHouseAdapter | undefined, instances: FlowInstance[], group: number | null, revision: string) {
  const key = JSON.stringify([instances.map(flowKey), group, revision]);
  const [state, setState] = useState<{ key: string; rows: Row[] | null; error: string | null } | null>(null);
  useEffect(() => {
    if (!adapter || !instances.length || group === null) return;
    let cancelled = false;
    adapter.executeQuery<Row>(groupPartsQuery(instances, group)).then(
      rows => { if (!cancelled) setState({ key, rows, error: null }); },
      error => { if (!cancelled) setState({ key, rows: null, error: error instanceof Error ? error.message : String(error) }); },
    );
    return () => { cancelled = true; };
  }, [adapter, instances, group, key]);
  return state?.key === key ? state : null;
}

interface Loaded<T> { key: string; value: T | null; error: string | null }
const message = (error: unknown) => error instanceof Error ? error.message : String(error);

/** Every MergeTree table on the cluster, over the interval ending at server time minus the part_log lag. */
export function useTables(adapter: IClickHouseAdapter | undefined, cluster: string | undefined, minutes: number, revision: number) {
  const key = JSON.stringify([cluster ?? '', minutes, revision]);
  const [state, setState] = useState<Loaded<{ rows: TableRow[]; start: Date; end: Date }> | null>(null);
  useEffect(() => {
    if (!adapter) return;
    let cancelled = false;
    (async () => {
      const [clock] = await adapter.executeQuery<Row>(serverNowQuery());
      const end = new Date(Number(clock.now_ms)), start = new Date(end.getTime() - minutes * 60000);
      return { rows: mapTables(await adapter.executeQuery<Row>(tablesQuery(cluster, start, end))), start, end };
    })().then(
      value => { if (!cancelled) setState({ key, value, error: null }); },
      error => { if (!cancelled) setState({ key, value: null, error: message(error) }); });
    return () => { cancelled = true; };
  }, [adapter, cluster, minutes, key]);
  return state?.key === key ? state : null;
}

/** Active parts per host, over every instance of the table. */
export function useHostParts(adapter: IClickHouseAdapter | undefined, instances: Scope[], revision: number) {
  const key = JSON.stringify([instances.map(flowKey), revision]);
  const [state, setState] = useState<Loaded<Map<string, number>> | null>(null);
  useEffect(() => {
    if (!adapter || !instances.length) return;
    let cancelled = false;
    adapter.executeQuery<Row>(hostPartsQuery(instances)).then(
      rows => { if (!cancelled) setState({ key, value: new Map(rows.map(row => [String(row.host), num(row.parts)])), error: null }); },
      error => { if (!cancelled) setState({ key, value: null, error: message(error) }); });
    return () => { cancelled = true; };
  }, [adapter, instances, key]);
  return state?.key === key ? state : null;
}

/** Partitions to choose from in the current shard / replica scope, by max active parts. */
export function usePartitions(adapter: IClickHouseAdapter | undefined, instances: Scope[], revision: number) {
  const key = JSON.stringify([instances.map(flowKey), revision]);
  const [state, setState] = useState<Loaded<{ partition: string; parts: number; host: string }[]> | null>(null);
  useEffect(() => {
    if (!adapter || !instances.length) return;
    let cancelled = false;
    adapter.executeQuery<Row>(partitionsQuery(instances)).then(
      rows => { if (!cancelled) setState({ key, value: rows.map(row => ({ partition: String(row.partition_id), parts: num(row.parts), host: String(row.host) })), error: null }); },
      error => { if (!cancelled) setState({ key, value: null, error: message(error) }); });
    return () => { cancelled = true; };
  }, [adapter, instances, key]);
  return state?.key === key ? state : null;
}
