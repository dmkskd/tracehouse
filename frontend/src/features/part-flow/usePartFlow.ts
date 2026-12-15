import { useEffect, useState } from 'react';
import type { IClickHouseAdapter } from '@tracehouse/core';
import type { Row, Scope } from '../part-lifecycle/model';
import { instanceKey } from '../part-lifecycle/topology';
import { levelsQuery, serverNowQuery, currentQuery, groupPartsQuery, historyQuery, insertsQuery, limitsQuery, mergeStateQuery, ratesQuery, readsQuery, transitionsQuery } from './queries';
import { emptyFlow, mapLevels, mapCurrent, mapHistory, mapInserts, mapLimits, mapMerging, mapRates, mapReads, mapReadsSummary, mapTransitions, type FlowData } from './model';

export interface LoadedFlow { key: string; data: FlowData; start: Date; end: Date }

export function usePartFlow(adapter: IClickHouseAdapter | undefined, instances: Scope[], peers: Scope[][], minutes: number, revision: number) {
  const key = JSON.stringify([instances.map(instanceKey), minutes, revision]);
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
      read('Limits', limitsQuery(peers.flat()), mapLimits),
      read('Merge state', mergeStateQuery(instances, peers), mapMerging),
      read('Levels', levelsQuery(instances), mapLevels),
    ]).then(([history, current, rates, inserts, readSeries, summary, transitions, limits, merging, levels]) => {
      if (cancelled) return;
      const minuteList = history?.minutes ?? Array.from({ length: minutes }, (_, i) => start.getTime() + (i + 1) * 60000);
      setLoaded({ key, start, end, data: {
        minutes: minuteList, history: history?.history ?? null, current, rates, inserts, reads: readSeries,
        readsNow: summary?.readsNow ?? null, readsPrevious: summary?.readsPrevious ?? null, transitions, limits, levels, merging, errors,
      } });
    });
    })().catch(error => { if (!cancelled) setLoaded({ key, start: new Date(), end: new Date(), data: emptyFlow({ 'Server time': error instanceof Error ? error.message : String(error) }) }); });
    return () => { cancelled = true; };
  }, [adapter, instances, peers, minutes, key]);
  return { flow: loaded?.key === key ? loaded : null, loading: !!adapter && instances.length > 0 && loaded?.key !== key };
}

export function useGroupParts(adapter: IClickHouseAdapter | undefined, instances: Scope[], group: number | null, revision: string) {
  const key = JSON.stringify([instances.map(instanceKey), group, revision]);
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
