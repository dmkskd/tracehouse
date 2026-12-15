import { useEffect, useState } from 'react';
import type { IClickHouseAdapter } from '@tracehouse/core';
import type { Row, Scope } from '../part-lifecycle/model';
import { hostPartsQuery, tablesQuery, levelsQuery, serverNowQuery, currentQuery, groupPartsQuery, historyQuery, insertsQuery, limitsQuery, mergeStateQuery, ratesQuery, readsQuery, transitionsQuery } from './queries';
import { emptyFlow, flowKey, mapLevels, mapCurrent, mapHistory, mapInserts, mapMerging, mapPartitions, mapTables, num, type FlowInstance, type TableRow, mapRates, mapReads, mapReadsSummary, mapTransitions, type FlowData } from './model';

export interface LoadedFlow { key: string; data: FlowData; start: Date; end: Date }

/** `limitsOn`: instances whose partitions are listed against the limits (all replicas of the shards, or the chosen replica). */
export function usePartFlow(adapter: IClickHouseAdapter | undefined, instances: FlowInstance[], peers: FlowInstance[][], limitsOn: FlowInstance[], minutes: number, revision: number) {
  const key = JSON.stringify([instances.map(flowKey), limitsOn.map(flowKey), minutes, revision]);
  const [loaded, setLoaded] = useState<LoadedFlow | null>(null);
  useEffect(() => {
    if (!adapter || !instances.length) return;
    let cancelled = false;
    const errors: Record<string, string> = {};
    const read = async <T,>(name: string, sql: Parameters<IClickHouseAdapter['executeQuery']>[0], map: (rows: Row[]) => T): Promise<T | null> => {
      try { return map(await adapter.executeQuery<Row>(sql)); }
      catch (error) { errors[name] = error instanceof Error ? error.message : String(error); return null; }
    };
    void (async () => {
    // End at the server's current time: the last minute's part_log changes then match system.parts now,
    // whatever the browser clock says.
    const [clock] = await adapter.executeQuery<Row>(serverNowQuery());
    if (cancelled) return;
    const end = new Date(Number(clock.now_ms)), start = new Date(end.getTime() - minutes * 60000);
    const reads = readsQuery(peers, start, end);
    await Promise.all([
      read('Active parts history', historyQuery(instances, peers, start, end), mapHistory),
      read('Active parts', currentQuery(instances), mapCurrent),
      read('Part log rates', ratesQuery(instances, peers, start, end), mapRates),
      read('Inserts', insertsQuery(peers, start, end), mapInserts),
      read('Reads', reads.series, mapReads),
      read('Reads summary', reads.summary, mapReadsSummary),
      read('Merges between groups', transitionsQuery(instances, peers, start, end), mapTransitions),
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
  }, [adapter, instances, peers, limitsOn, minutes, key]);
  return { flow: loaded?.key === key ? loaded : null, loading: !!adapter && instances.length > 0 && loaded?.key !== key };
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
