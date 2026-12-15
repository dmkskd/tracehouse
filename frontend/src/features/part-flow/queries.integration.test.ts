import { describe, expect, it } from 'vitest';
import type { IClickHouseAdapter } from '@tracehouse/core';
import { instanceKey } from '../part-lifecycle/topology';
import { mapTables, selectInstances, selectPeers, type FlowInstance } from './model';
import { loadCatalog, logicalTables, resolveTopology, type StorageGroup } from '../part-lifecycle/topology';
import { activeAtQuery, hostPartsQuery, tablesQuery, serverNowQuery, groupPartsQuery, historyQuery, insertsQuery, limitsQuery, mergeStateQuery, ratesQuery, readsQuery, transitionsQuery } from './queries';
import type { Scope } from '../part-lifecycle/model';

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

describe.skipIf(!url)('part flow queries on a live server', () => {
  let end = new Date(), start = new Date(end.getTime() - 60 * 60000);
  let instances: Scope[] = [];
  let shards: StorageGroup[] = [];
  const peers = () => selectPeers(shards, instances);
  // Discovery uses the app's own topology code, with this test's HTTP runner as the adapter.
  const discover = async () => {
    if (instances.length) return instances;
    const [clock] = await run(serverNowQuery());
    end = new Date(Number(clock.now_ms)); start = new Date(end.getTime() - 60 * 60000);
    const adapter = { executeQuery: (sql: string) => run(sql) } as unknown as IClickHouseAdapter;
    const catalog = await loadCatalog(adapter, cluster);
    const logical = logicalTables(catalog.tables).find(item => item.database === database && item.table === tableName);
    if (!logical) throw new Error(`${database}.${tableName} not found`);
    shards = (await resolveTopology(adapter, logical, catalog, cluster)).groups;
    instances = selectInstances(shards, { group: 'all', replica: null });
    return instances;
  };

  const checkHistory = async (scope: FlowInstance[], peers: () => FlowInstance[][]) => {
    const [current, history] = await Promise.all([run(activeAtQuery(scope, end)), run(historyQuery(scope, peers(), start, end))]);
    const last = Math.max(...history.map(row => Number(row.minute_ms)));
    for (const row of current) {
      const final = history.find(h => Number(h.grp) === Number(row.grp) && Number(h.minute_ms) === last);
      expect(Number(final?.parts)).toBe(Number(row.parts));
    }
    expect(history).toHaveLength(6 * 60);
    // Conservation: total change across the window equals parts added minus parts removed by merges in between.
    const rates = await run(ratesQuery(scope, peers(), start, end));
    const minutes = [...new Set(history.map(row => Number(row.minute_ms)))].sort((a, b) => a - b);
    const total = (minute: number) => history.filter(row => Number(row.minute_ms) === minute).reduce((sum, row) => sum + Number(row.parts), 0);
    const flow = rates.filter(row => Number(row.minute_ms) > minutes[0]).reduce((sum, row) => sum + Number(row.new_parts) + Number(row.downloaded) - Number(row.removed) - Number(row.dropped), 0);
    expect(total(minutes[minutes.length - 1]) - total(minutes[0])).toBe(flow);
    const negative = history.filter(row => Number(row.parts) < 0);
    expect(negative, `negative reconstructed counts: ${JSON.stringify(negative.slice(0, 5))}`).toEqual([]);
  };

  it('ends the reconstructed history at the current per-group counts', async () => {
    await checkHistory(await discover(), peers);
  }, 60000);

  it('returns one row per minute for rates, inserts and reads', async () => {
    const scope = await discover();
    const reads = readsQuery(peers(), start, end);
    const [rates, inserts, series, summary] = await Promise.all([run(ratesQuery(scope, peers(), start, end)), run(insertsQuery(peers(), start, end)), run(reads.series), run(reads.summary)]);
    for (const rows of [rates, inserts, series]) expect(rows).toHaveLength(60);
    expect(rates.reduce((sum, row) => sum + Number(row.new_parts) + Number(row.downloaded), 0)).toBeGreaterThan(0);
    // Every merge counted has at least one source part on the instance.
    expect(rates.reduce((sum, row) => sum + Number(row.merged_parts) - Number(row.merges), 0)).toBeGreaterThanOrEqual(0);
    expect(summary.length).toBeLessThanOrEqual(2);
  }, 60000);

  it('attributes merges between groups and finds the effective limits', async () => {
    const scope = await discover();
    const [transitions, limits, state] = await Promise.all([run(transitionsQuery(scope, peers(), start, end)), run(limitsQuery(peers().flat())), run(mergeStateQuery(scope, peers()))]);
    expect(transitions.reduce((sum, row) => sum + Number(row.merges), 0)).toBeGreaterThan(0);
    expect(Number(limits[0].parts_to_delay_insert)).toBeGreaterThan(0);
    expect(Number(limits[0].parts_to_throw_insert)).toBeGreaterThan(Number(limits[0].parts_to_delay_insert));
    expect((limits[0].groups as number[]).reduce((a, b) => a + Number(b), 0)).toBe(Number(limits[0].total));
    expect(Number(state[0].pool_size)).toBeGreaterThan(0);
    expect(await run(groupPartsQuery(scope, 1))).toBeInstanceOf(Array);
  }, 60000);

  it('narrows to one partition on one replica with the same checks, and lists tables with matching counts', async () => {
    const scope = await discover();
    const [top] = await run(limitsQuery(peers().flat()));
    const group = shards.find(item => item.instances.some(instance => instance.host === top.host))!;
    const replica = group.instances.find(instance => instance.host === top.host)!;
    const narrowed = selectInstances(shards, { group: group.key, replica: instanceKey(replica), partition: String(top.partition_id) });
    const narrowedPeers = () => selectPeers(shards, narrowed);
    expect(narrowed[0].partition).toBe(String(top.partition_id));
    expect(narrowedPeers().flat().every(peer => peer.partition === top.partition_id)).toBe(true);
    await checkHistory(narrowed, narrowedPeers);
    const [only] = await run(limitsQuery(narrowed));
    expect([only.partition_id, Number(only.total)]).toEqual([top.partition_id, Number(top.total)]);

    const tables = mapTables(await run(tablesQuery(cluster, start, end)));
    const row = tables.find(item => item.database === database && item.table === tableName)!;
    expect(row.maxParts).toBe(Number(top.total));
    expect(row.delay).toBe(Number(top.parts_to_delay_insert));
    const hosts = await run(hostPartsQuery(shards.flatMap(item => item.instances)));
    expect(hosts.reduce((sum, h) => sum + Number(h.parts), 0)).toBeGreaterThanOrEqual(scope.length);
  }, 60000);
});
