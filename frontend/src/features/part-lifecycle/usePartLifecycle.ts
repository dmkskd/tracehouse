import { useEffect, useState } from 'react';
import type { IClickHouseAdapter } from '@tracehouse/core';
import { mapOperations, num, withDiskSources, type Operation, type Row, type Scope } from './model';
import { LIMIT, currentQuery, diskSourcesQuery, instanceQuery, metadataQuery, mutationQuery, operationsQuery, partitionsQuery, readsQuery, runningQuery } from './queries';

export interface LifecycleData {
  contextKey: string;
  current: Row[] | null; operations: Operation[] | null; reads: Row[] | null;
  running: Row[] | null; mutations: Row[] | null; partitions: Row[];
  errors: Record<string, string>; truncated: boolean; readsTruncated: boolean;
  start: Date; end: Date; received: Date; sourceStart: Date;
}
export function usePartLifecycle(adapter: IClickHouseAdapter | undefined, scope: Scope | null, partition: string, minutes: number, pinned: number | null, revision: number) {
  const contextKey = JSON.stringify([scope?.cluster, scope?.host, scope?.database, scope?.table, scope?.uuid, partition, minutes, pinned, revision]);
  const [data, setData] = useState<LifecycleData | null>(null);
  const [loading, setLoading] = useState(false);
  useEffect(() => {
    let cancelled = false;
    setData(null);
    if (!adapter || !scope) { setLoading(false); return; }
    setLoading(true);
    const end = new Date(Math.floor((pinned ?? Date.now()) / 1000) * 1000);
    const start = new Date(end.getTime() - minutes * 60000);
    const sourceStart = new Date(start.getTime() - 7 * 86400000);
    const result: LifecycleData = { contextKey, current: null, operations: null, reads: null, running: null, mutations: null, partitions: [], errors: {}, truncated: false, readsTruncated: false, start, end, sourceStart, received: new Date() };
    const read = async (key: string, query: Parameters<IClickHouseAdapter['executeQuery']>[0]) => {
      try { return await adapter.executeQuery<Row>(query); }
      catch (error) { result.errors[key] = error instanceof Error ? error.message : String(error); return null; }
    };
    void (async () => {
      // Failure of a log/table never hides other supported data sources.
      const [current, operations, reads, running, mutations, partitions] = await Promise.all([
        pinned === null ? read('Active parts', currentQuery(scope, partition)).then(rows => { result.received = new Date(); return rows; }) : Promise.resolve(null),
        read('Part log', operationsQuery(scope, partition, start, end)),
        read('Query log', readsQuery(scope, start, end)),
        pinned === null ? read('Running work', runningQuery(scope)) : Promise.resolve(null),
        pinned === null ? read('Mutations', mutationQuery(scope)) : Promise.resolve(null),
        read('Partitions', partitionsQuery(scope)),
      ]);
      if (cancelled) return;
      result.current = current;
      result.reads = reads?.slice(0, 200) ?? null;
      result.readsTruncated = (reads?.length ?? 0) > 200;
      result.running = running;
      result.mutations = mutations;
      result.partitions = partitions ?? [];
      if (operations) {
        result.truncated = operations.length > LIMIT;
        const retained = operations.slice(0, LIMIT);
        const names = [...new Set(retained.flatMap(row => Array.isArray(row.sources) ? row.sources.map(String) : []))];
        const metadata: Row[] = [];
        // Bound each IN list. Source lookup extends seven days before the window.
        for (let offset = 0; offset < names.length; offset += 500) {
          if (cancelled) return;
          metadata.push(...(await read('Source metadata', metadataQuery(scope, partition, names.slice(offset, offset + 500), sourceStart, end)) ?? []));
        }
        const found = new Set(metadata.map(row => String(row.name)));
        const missing = names.filter(name => !found.has(name));
        const disk: Row[] = [];
        for (let offset = 0; offset < missing.length; offset += 500) {
          if (cancelled) return;
          disk.push(...(await read('On-disk source parts', diskSourcesQuery(scope, partition, missing.slice(offset, offset + 500))) ?? []));
        }
        result.operations = mapOperations(retained, withDiskSources(metadata, disk));
      }
      if (current && current.length === 0) {
        // An empty result is zero parts only while the discovered table instance still exists.
        const instance = await read('Table instance check', instanceQuery(scope));
        if (cancelled) return;
        if (instance && num(instance[0]?.matches) === 0) {
          result.current = null;
          result.errors['Active parts'] = `${scope.database}.${scope.table} on ${scope.host} no longer matches the discovered table (dropped or recreated). Refresh the page to rediscover it.`;
        }
      }
      if (!cancelled) { setData(result); setLoading(false); }
    })();
    return () => { cancelled = true; };
  }, [adapter, scope, partition, minutes, pinned, revision, contextKey]);
  return { data: data?.contextKey === contextKey ? data : null, loading };
}
