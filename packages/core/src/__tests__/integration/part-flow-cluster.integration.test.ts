/**
 * Part flow on a 2 shards × 2 replicas cluster (Altinity topology, cluster `dev`): the snapshot SQL through
 * clusterAllReplicas, the count rows of system.parts, a merged part fetched by the other replica, shard and partition scope.
 *
 * Shard 1: partition 1 gets 6 inserts merged by OPTIMIZE on ch1 and fetched by ch2 (always_fetch_merged_part on ch2),
 * then partition 2 gets 3 inserts with merges stopped. Shard 2: partition 1 gets 2 inserts before `beforeShard1`, merges stopped.
 */
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { ClickHouseClient } from '@clickhouse/client';
import { startAltinityCluster, stopAltinityCluster, type AltinityClusterContext } from './setup/index.js';
import { loadCatalog, logicalTables, resolveTopology, instanceKey } from '../../services/part-flow/topology.js';
import { selectInstances, selectLimitInstances, selectPeers, mapTables } from '../../services/part-flow/model.js';
import { PartFlowService } from '../../services/part-flow/part-flow-service.js';
import { projectSnapshot, snapshotLoad, type FlowSnapshot } from '../../services/part-flow/snapshot.js';
import { snapshotPartsQuery } from '../../queries/part-flow-snapshot-queries.js';
import { tablesQuery } from '../../queries/part-flow-queries.js';
import type { FlowScope, PartFlowScope, StorageGroup } from '../../types/part-flow.js';

const CLUSTER = 'dev', DB = 'pf_cluster', TABLE = 'events';
const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));
const rows = async (client: ClickHouseClient, query: string) => (await client.query({ query, format: 'JSONEachRow' })).json<Record<string, unknown>>();
const create = (settings = '') => `CREATE TABLE ${DB}.${TABLE} (d UInt32, x UInt64)
  ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/${DB}_${TABLE}', '{replica}') PARTITION BY d ORDER BY x${settings}`;

describe('Part flow on a sharded, replicated cluster', { tags: ['cluster', 'merge-engine'] }, () => {
  let ctx: AltinityClusterContext;
  let hosts: string[] = [];
  let groups: StorageGroup[] = [];
  let all: PartFlowScope[] = [];
  let snapshot: FlowSnapshot;
  let service: PartFlowService;
  let beforeShard1: Date;
  const scope = (node: number, partition?: string): FlowScope => {
    const group = groups.find(g => g.instances.some(i => i.host === hosts[node]))!;
    return { group: group.key, replica: instanceKey(group.instances.find(i => i.host === hosts[node])!), partition: partition ?? null };
  };
  const project = (s: FlowScope) => {
    const instances = selectInstances(groups, s), peers = selectPeers(groups, instances);
    return projectSnapshot(snapshot, groups, instances, peers, selectLimitInstances(s, instances, peers));
  };

  beforeAll(async () => {
    ctx = await startAltinityCluster();
    const [ch1, ch2, ch3, ch4] = ctx.clients;
    hosts = await Promise.all(ctx.clients.map(async c => String((await rows(c, 'SELECT hostName() AS h'))[0].h)));
    await ch1.command({ query: `CREATE DATABASE ${DB} ON CLUSTER '${CLUSTER}'` });
    for (const [client, settings] of [[ch1, ''], [ch2, ' SETTINGS always_fetch_merged_part = 1'], [ch3, ''], [ch4, '']] as const) await client.command({ query: create(settings) });
    for (const client of [ch3, ch4]) await client.command({ query: `SYSTEM STOP MERGES ${DB}.${TABLE}` });
    for (const x of [1, 2]) await ch3.command({ query: `INSERT INTO ${DB}.${TABLE} VALUES (1, ${x})` });
    await ch4.command({ query: `SYSTEM SYNC REPLICA ${DB}.${TABLE}` });
    await sleep(1500);
    beforeShard1 = new Date(Number((await rows(ch1, 'SELECT toUnixTimestamp64Milli(now64(3)) AS t'))[0].t));
    await sleep(1500);
    for (let x = 1; x <= 6; x++) await ch1.command({ query: `INSERT INTO ${DB}.${TABLE} VALUES (1, ${x})` });
    await ch1.command({ query: `OPTIMIZE TABLE ${DB}.${TABLE} PARTITION 1 FINAL`, clickhouse_settings: { alter_sync: '2' } });
    for (const client of [ch1, ch2]) await client.command({ query: `SYSTEM STOP MERGES ${DB}.${TABLE}` });
    for (let x = 1; x <= 3; x++) await ch1.command({ query: `INSERT INTO ${DB}.${TABLE} VALUES (2, ${x})` });
    await ch2.command({ query: `SYSTEM SYNC REPLICA ${DB}.${TABLE}` });
    for (const client of ctx.clients) await client.command({ query: 'SYSTEM FLUSH LOGS' });
    // The interval ends 15 s before server time (part_log lag), so the events above must be older than that.
    await sleep(17000);
    const adapter = ctx.adapters[0];
    const catalog = await loadCatalog(adapter, CLUSTER);
    const logical = logicalTables(catalog.tables).find(t => t.database === DB && t.table === TABLE)!;
    groups = (await resolveTopology(adapter, logical, catalog, CLUSTER)).groups;
    all = groups.flatMap(g => g.instances);
    service = new PartFlowService(adapter);
    snapshot = await service.loadSnapshot(all, { minutes: 15 });
  }, 240_000);

  afterAll(async () => { if (ctx) await stopAltinityCluster(ctx); }, 60_000);

  it('finds two shards of two replicas and loads every section', () => {
    expect(groups.map(g => g.instances.map(i => i.host).sort())).toEqual(expect.arrayContaining([[hosts[0], hosts[1]].sort(), [hosts[2], hosts[3]].sort()]));
    expect(snapshot.errors).toEqual({});
  });

  it('reports the active parts of every replica as system.parts does', async () => {
    const load = snapshotLoad(snapshot, groups);
    for (const [i, client] of ctx.clients.entries()) {
      const [actual] = await rows(client, `SELECT count() AS n FROM system.parts WHERE database = '${DB}' AND table = '${TABLE}' AND active`);
      expect(load.hosts.get(hosts[i])?.parts, hosts[i]).toBe(Number(actual.n));
    }
    expect(load.hosts.get(hosts[1])).toMatchObject({ parts: 4, maxParts: 3, partition: '2' });
    expect(load.shards.get(scope(0).group)).toMatchObject({ maxParts: 3, partition: '2' });
    expect(load.shards.get(scope(2).group)).toMatchObject({ maxParts: 2, partition: '1' });
  });

  it('returns parts created before the interval as one count row per host, partition, level and size group', async () => {
    const parts = await ctx.adapters[0].executeQuery(snapshotPartsQuery(all, beforeShard1, snapshot.end));
    for (const node of [2, 3]) {
      const shard2 = parts.filter(p => p.host === hosts[node] && Number(p.active) === 1);
      expect(shard2.map(p => [p.name, p.partition_id, Number(p.parts), Number(p.level), Number(p.size_group)]), hosts[node]).toEqual([['', '1', 2, 0, 0]]);
    }
    // On shard 1 every active part was created after beforeShard1, so each has its own row.
    expect(parts.filter(p => p.host === hosts[0] && Number(p.active) === 1).every(p => p.name !== '' && Number(p.parts) === 1)).toBe(true);
  });

  it('counts the merge on ch1, the fetched merge on ch2, and ends each history at the active parts at the end', async () => {
    for (const node of [0, 1]) {
      const data = project(scope(node, '1'));
      const merged = data.rates!.reduce((n, r) => n + r.mergedParts, 0), removed = data.rates!.reduce((n, r) => n + r.removed, 0);
      // Six parts became one, by one or more merges; on ch2 the result was fetched and the sources it held were removed.
      expect([merged - data.rates!.reduce((n, r) => n + r.merges, 0), removed], hosts[node]).toEqual([5, 5]);
      // The one part left is reached inside the last minute, between its lowest and highest total.
      const total = (g: number[]) => g.reduce((a, b) => a + b, 0), h = data.history!;
      expect(total(h.min[h.min.length - 1]), hosts[node]).toBeLessThanOrEqual(1);
      expect(total(h.max[h.max.length - 1]), hosts[node]).toBeGreaterThanOrEqual(1);
    }
    expect(project(scope(0, '1')).rates!.reduce((n, r) => n + r.newParts, 0)).toBe(6);
    expect(project(scope(1, '1')).rates!.reduce((n, r) => n + r.newParts, 0)).toBe(0);
  });

  it('lists partitions of the selected replica with active parts, Δ, NewPart and failed merges', () => {
    expect(project(scope(0)).partitionOptions).toEqual([
      expect.objectContaining({ host: hosts[0], partition: '2', parts: 3, delta: 3, newParts: 3, failed: 0 }),
      expect.objectContaining({ host: hosts[0], partition: '1', parts: 1, delta: 1, newParts: 6, failed: 0 }),
    ]);
    // A partition scope keeps the full list. Shard 2's two inserts are inside the 15-minute interval.
    expect(project(scope(0, '1')).partitionOptions).toEqual(project(scope(0)).partitionOptions);
    expect(project(scope(2)).partitionOptions).toEqual([expect.objectContaining({ host: hosts[2], partition: '1', parts: 2, delta: 2, newParts: 2 })]);
  });

  it('runs the largest-parts and All tables queries on the cluster', async () => {
    const largest = await service.largestParts(selectInstances(groups, scope(0, '2')), 0);
    expect(largest.map(p => p.partition_id)).toEqual(['2', '2', '2']);
    const table = mapTables(await ctx.adapters[0].executeQuery(tablesQuery(CLUSTER, snapshot.start, snapshot.end))).find(t => t.database === DB && t.table === TABLE)!;
    expect(table).toMatchObject({ maxParts: 3, partition: '2' });
  });
});
