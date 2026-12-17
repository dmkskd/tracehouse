import { describe, expect, it } from 'vitest';
import type { IClickHouseAdapter } from '../../adapters/types.js';
import { instanceKey, loadCatalog, logicalTables, resolveTopology } from '../../services/part-flow/topology.js';
import { mapTables, selectInstances, selectLimitInstances, selectPeers } from '../../services/part-flow/model.js';
import { PartFlowService } from '../../services/part-flow/part-flow-service.js';
import { projectSnapshot, snapshotLoad, type FlowSnapshot } from '../../services/part-flow/snapshot.js';
import { TABLE_SERIES_BUCKETS, tablesQuery } from '../../queries/part-flow-queries.js';
import type { FlowScope, StorageGroup } from '../../types/part-flow.js';

// Opt in with a reachable server holding a busy MergeTree table, for example:
// PART_FLOW_CH_URL=http://localhost:8123 PART_FLOW_CLUSTER=synthetic_data PART_FLOW_TABLE=synthetic_data.events_local
// Read-only: every statement is a SELECT on system tables.
const url = process.env.PART_FLOW_CH_URL;
const cluster = process.env.PART_FLOW_CLUSTER || undefined;
const [database, tableName] = (process.env.PART_FLOW_TABLE ?? '.').split('.');

async function run(sql: string): Promise<Record<string, unknown>[]> {
  const response = await fetch(`${url}/?output_format_json_quote_64bit_integers=0`, { method: 'POST', body: `${sql} FORMAT JSON` });
  const body = await response.text();
  if (!response.ok) throw new Error(body);
  return JSON.parse(body).data;
}

describe.skipIf(!url)('Part flow snapshot on a live server', { tags: ['merge-engine'] }, () => {
  let groups: StorageGroup[] = [];
  let snapshot: FlowSnapshot | null = null;
  // Discovery and loading use the app's own code, with this test's HTTP runner as the adapter.
  const load = async () => {
    if (snapshot) return snapshot;
    const adapter = { executeQuery: (sql: string) => run(sql) } as unknown as IClickHouseAdapter;
    const catalog = await loadCatalog(adapter, cluster);
    const logical = logicalTables(catalog.tables).find(item => item.database === database && item.table === tableName);
    if (!logical) throw new Error(`${database}.${tableName} not found`);
    groups = (await resolveTopology(adapter, logical, catalog, cluster)).groups;
    snapshot = await new PartFlowService(adapter).loadSnapshot(groups.flatMap(group => group.instances), { minutes: 60 });
    expect(snapshot.errors).toEqual({});
    return snapshot;
  };
  const project = (s: FlowSnapshot, scope: FlowScope) => {
    const instances = selectInstances(groups, scope), peers = selectPeers(groups, instances);
    return { instances, data: projectSnapshot(s, groups, instances, peers, selectLimitInstances(scope, instances, peers)) };
  };

  // The count at `end` is reached inside the last minute, so it lies between that minute's lowest and highest total.
  const checkHistory = (s: FlowSnapshot, scope: FlowScope) => {
    const { instances, data } = project(s, scope);
    const counted = new Set(instances.map(i => JSON.stringify([i.host, i.database, i.table])));
    const end = s.end.getTime();
    const atEnd = s.parts!.filter(p => counted.has(JSON.stringify([p.host, p.database, p.table])) && (instances[0].partition === undefined || p.partition_id === instances[0].partition)
      && Number(p.rows) > 0 && Number(p.modified_ms) <= end && (Number(p.active) === 1 || Number(p.removed_ms) > end))
      .reduce((n, p) => n + Number(p.parts), 0);
    const total = (groups: number[]) => groups.reduce((a, b) => a + b, 0), h = data.history!;
    expect(h.avg).toHaveLength(60);
    expect(atEnd).toBeGreaterThanOrEqual(total(h.min[h.min.length - 1]));
    expect(atEnd).toBeLessThanOrEqual(total(h.max[h.max.length - 1]));
    const negative = h.min.filter(groups => groups.some(v => v < 0));
    expect(negative, `negative reconstructed counts: ${JSON.stringify(negative.slice(0, 5))}`).toEqual([]);
    return data;
  };

  it('ends the history at the active parts at the end of the interval, with no negative counts', async () => {
    checkHistory(await load(), { group: 'all', replica: null });
  }, 60000);

  it('returns one value per minute for rates, inserts and reads, and attributes merges and limits', async () => {
    const { data } = project(await load(), { group: 'all', replica: null });
    for (const rows of [data.rates!, data.inserts!, data.reads!]) expect(rows).toHaveLength(60);
    expect(data.rates!.reduce((sum, row) => sum + row.newParts + row.downloaded, 0)).toBeGreaterThan(0);
    // Every merge counted has at least one source part on the instance.
    expect(data.rates!.reduce((sum, row) => sum + row.mergedParts - row.merges, 0)).toBeGreaterThanOrEqual(0);
    // Failed merges split by source size group never exceed the minute's failed merges (unknown sizes are left out).
    for (const row of data.rates!) expect(row.failedGroups.reduce((a, b) => a + b, 0)).toBeLessThanOrEqual(row.failed);
    expect(data.transitions!.reduce((sum, t) => sum + t.merges, 0)).toBeGreaterThan(0);
    expect(data.limits!.delay).toBeGreaterThan(0);
    expect(data.limits!.throw).toBeGreaterThan(data.limits!.delay);
    expect(data.limits!.groups.reduce((a, b) => a + b, 0)).toBe(data.limits!.total);
    expect(data.merging!.poolSize).toBeGreaterThan(0);
    // Merge pool per minute from metric_log; the scope's tasks from part_log and system.merges.
    expect(data.pool!.minutes).toHaveLength(60);
    const pool = data.pool!.minutes.filter(m => m !== null);
    expect(pool.length).toBeGreaterThan(0);
    for (const m of pool) { expect(m!.size).toBeGreaterThan(0); expect(m!.scope).toBeGreaterThanOrEqual(0); }
    expect(pool.reduce((sum, m) => sum + m!.scope!, 0)).toBeGreaterThan(0);
  }, 60000);

  it('narrows to one partition on one replica with the same checks, and lists tables with matching counts', async () => {
    const s = await load();
    const top = project(s, { group: 'all', replica: null }).data.limits!;
    const group = groups.find(item => item.instances.some(instance => instance.host === top.host))!;
    const replica = group.instances.find(instance => instance.host === top.host)!;
    const narrowed = checkHistory(s, { group: group.key, replica: instanceKey(replica), partition: top.partition });
    expect([narrowed.limits!.partition, narrowed.limits!.total]).toEqual([top.partition, top.total]);

    const tables = mapTables(await run(tablesQuery(cluster, s.start, s.end)));
    const row = tables.find(item => item.database === database && item.table === tableName)!;
    expect(row.maxParts).toBe(top.total);
    expect(row.delay).toBe(top.delay);
    // Per-table series: one value per bucket on the replica holding the largest partition; totals are their sums.
    expect(row.newSeries).toHaveLength(TABLE_SERIES_BUCKETS);
    expect(row.newSeries.reduce((a, b) => a + b, 0)).toBe(row.newParts);
    expect(row.mergedSeries.reduce((a, b) => a + b, 0)).toBe(row.mergedParts);
    // The shard holding the largest partition reports it on its scope button; the picker lists it first on that replica.
    expect(snapshotLoad(s, groups).shards.get(group.key)).toMatchObject({ host: top.host, maxParts: top.total, partition: top.partition });
    expect(project(s, { group: group.key, replica: instanceKey(replica) }).data.partitionOptions![0]).toMatchObject({ host: top.host, partition: top.partition, parts: top.total });
  }, 60000);
});
