import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { IClickHouseAdapter } from '../../adapters/types.js';
import { instanceKey, loadCatalog, logicalTables, resolveTopology } from '../../services/part-flow/topology.js';
import { mapHistory, mapPartLog, mapTables, selectInstances, selectPeers } from '../../services/part-flow/model.js';
import { PART_EVENT_COLUMNS, TABLE_SERIES_BUCKETS, activeAtQuery, historyFromEvents, hostPartsQuery, tablesQuery, serverNowQuery, groupPartsQuery, historyQuery, insertsQuery, limitsQuery, mergeStateQuery, partLogQuery, ratesQuery, readsQuery, transitionsQuery } from '../../queries/part-flow-queries.js';
import type { FlowInstance, PartFlowScope as Scope, StorageGroup } from '../../types/part-flow.js';
import { startClickHouse, stopClickHouse, type TestClickHouseContext } from './setup/clickhouse-container.js';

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

describe.skipIf(!url)('Part flow queries on a live server', { tags: ['merge-engine'] }, () => {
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
    // The count at `end` is reached inside the last minute, so it lies between that minute's lowest and highest total.
    const { history: h } = mapHistory(history);
    const total = (groups: number[]) => groups.reduce((a, b) => a + b, 0), now = current.reduce((sum, row) => sum + Number(row.parts), 0);
    expect(now).toBeGreaterThanOrEqual(total(h.min[h.min.length - 1]));
    expect(now).toBeLessThanOrEqual(total(h.max[h.max.length - 1]));
    expect(history).toHaveLength(60);
    const negative = h.min.filter(groups => groups.some(v => v < 0));
    expect(negative, `negative reconstructed counts: ${JSON.stringify(negative.slice(0, 5))}`).toEqual([]);
  };

  it('ends the history at the current active parts, with no negative counts', async () => {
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
    // Failed merges split by source size group never exceed the minute's failed merges (unknown sizes are left out).
    for (const row of rates) expect((row.failed_groups as number[] ?? []).reduce((a, b) => a + Number(b), 0)).toBeLessThanOrEqual(Number(row.failed));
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

  it('returns the same rows from the combined part_log query', async () => {
    const scope = await discover();
    const [{ present }] = await run(`SELECT count() AS present FROM system.settings WHERE name = 'enable_materialized_cte'`);
    if (!Number(present)) return;
    const [combined, history, rates, transitions] = await Promise.all([run(partLogQuery(scope, peers(), start, end)),
      run(historyQuery(scope, peers(), start, end)), run(ratesQuery(scope, peers(), start, end)), run(transitionsQuery(scope, peers(), start, end))]);
    const parts = mapPartLog(combined);
    const numbers = (rows: Record<string, unknown>[]) => rows.map(row => Object.fromEntries(Object.entries(row).map(([k, v]) => [k, typeof v === 'string' && v !== '' && !isNaN(Number(v)) ? Number(v) : v])));
    expect(mapHistory(parts.history)).toEqual(mapHistory(history));
    expect(numbers(parts.rates)).toEqual(numbers(rates));
    expect(numbers(parts.transitions)).toEqual(numbers(transitions));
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
    // Per-table series: one value per bucket on the replica holding the largest partition; totals are their sums.
    expect(row.newSeries).toHaveLength(TABLE_SERIES_BUCKETS);
    expect(row.newSeries.reduce((a, b) => a + b, 0)).toBe(row.newParts);
    expect(row.mergedSeries.reduce((a, b) => a + b, 0)).toBe(row.mergedParts);
    const hosts = await run(hostPartsQuery(shards.flatMap(item => item.instances)));
    expect(hosts.reduce((sum, h) => sum + Number(h.parts), 0)).toBeGreaterThanOrEqual(scope.length);
  }, 60000);
});

// Counting from part events, on fixed events: runs on the test container (no tables read).
describe('Part flow: active parts per minute from part events', { tags: ['merge-engine'] }, () => {
  let ctx: TestClickHouseContext;
  beforeAll(async () => { ctx = await startClickHouse(); }, 120_000);
  afterAll(async () => { if (ctx) await stopClickHouse(ctx); });
  const start = new Date('2026-01-01T00:00:00Z'), end = new Date('2026-01-01T00:10:00Z');
  const minute = (i: number) => start.getTime() / 1000 + 60 * (i + 1);   // grid minute i, in Unix seconds
  type Event = [host: string, name: string, grp: number, born: number | null, died: number | null, alive: 0 | 1];
  const event = ([host, name, grp, born, died, alive]: Event) => `('${host}', '${name}', ${grp}, ${born ?? 'NULL'}, ${died ?? 'NULL'}, ${alive})`;
  const counts = async (events: Event[]) => {
    const rows = await ctx.rawAdapter.executeQuery<Record<string, unknown>>(historyFromEvents(`SELECT * FROM values('${PART_EVENT_COLUMNS}', ${events.map(event).join(', ')})`, start, end));
    const { minutes, history } = mapHistory(rows);
    expect(minutes).toHaveLength(10);
    return Object.assign([0, 1, 2, 3, 4, 5].map(g => history.avg.map(groups => groups[g])), { history });
  };

  it('counts a part from its creation to its merge, and the merge result after', async () => {
    const [l0, , mid] = await counts([
      ['h', 'p_1_1_0', 0, minute(1), null, 0], ['h', 'p_1_1_0', 0, null, minute(3), 0],   // NewPart, then source of a merge
      ['h', 'p_1_1_1', 2, minute(3), null, 0], ['h', 'p_1_1_1', -1, null, null, 1],      // merge result, active at the end
    ]);
    expect(l0).toEqual([0, 1, 1, 0, 0, 0, 0, 0, 0, 0]);
    expect(mid).toEqual([0, 0, 0, 1, 1, 1, 1, 1, 1, 1]);
  });

  it('counts parts older than the window from the first minute', async () => {
    const [, , mid, big] = await counts([
      ['h', 'old_1', 2, null, minute(5), 0],   // merged away in the window
      ['h', 'old_2', 3, null, null, 1],        // still active
    ]);
    expect(mid).toEqual([1, 1, 1, 1, 1, 0, 0, 0, 0, 0]);
    expect(big).toEqual(Array(10).fill(1));
  });

  it('leaves out a part whose removal is missing from part_log, and only that part', async () => {
    const [l0] = await counts([
      ['h', 'lost', 0, minute(2), null, 0],                                  // no merge row, not active at the end
      ['h', 'kept', 0, null, null, 1],
      ['h', 'merged', 0, minute(1), null, 0], ['h', 'merged', 0, null, minute(6), 0],
    ]);
    expect(l0).toEqual([1, 2, 2, 2, 2, 2, 1, 1, 1, 1]);
  });

  it('keeps counts flat through minutes with no events, such as an outage', async () => {
    const [l0] = await counts([
      ['h', 'a', 0, minute(0), null, 0], ['h', 'a', 0, null, minute(8), 0],
      ['h', 'b', 0, minute(1), null, 1],
    ]);
    expect(l0).toEqual([1, 2, 2, 2, 2, 2, 2, 2, 1, 1]);
  });

  it('counts the same part name on two hosts separately', async () => {
    const [l0] = await counts([['h1', 'p', 0, minute(0), null, 1], ['h2', 'p', 0, minute(4), null, 1]]);
    expect(l0).toEqual([1, 1, 1, 1, 2, 2, 2, 2, 2, 2]);
  });

  it('leaves out parts of unknown size', async () => {
    const [l0] = await counts([['h', 'unknown', -1, null, minute(4), 0]]);
    expect(l0).toEqual(Array(10).fill(0));
  });

  it('averages each minute over the seconds a part was active', async () => {
    const [l0, small] = await counts([
      ['h', 'a', 0, minute(2) + 15, null, 0], ['h', 'a', 0, null, minute(5) + 30, 0],     // active 0:15 into minute 2 to 0:30 into minute 5
      ['h', 'brief', 1, minute(3) + 12, null, 0], ['h', 'brief', 1, null, minute(3) + 42, 0], // 30 s within minute 3
    ]);
    expect(l0).toEqual([0, 0, 0.75, 1, 1, 0.5, 0, 0, 0, 0]);
    expect(small).toEqual([0, 0, 0, 0.5, 0, 0, 0, 0, 0, 0]);
  });

  it('keeps the size groups at the second the total was highest and lowest in each minute', async () => {
    const { history } = await counts([
      ['h', 'a', 0, minute(2) + 15, null, 0], ['h', 'a', 0, null, minute(5) + 30, 0],
      ['h', 'brief', 1, minute(3) + 12, null, 0], ['h', 'brief', 1, null, minute(3) + 42, 0],
      // a merge in one second: two L0 parts out, one 10–100 MiB part in; the total never shows the sources and result together
      ['h', 's1', 0, minute(6), null, 0], ['h', 's2', 0, minute(6), null, 0], ['h', 's1', 0, null, minute(7) + 10, 0], ['h', 's2', 0, null, minute(7) + 10, 0],
      ['h', 'r', 2, minute(7) + 10, null, 1],
    ]);
    const pair = (groups: number[]) => [groups[0], groups[1], groups[2]];
    expect(pair(history.max[3])).toEqual([1, 1, 0]);
    expect(pair(history.min[3])).toEqual([1, 0, 0]);
    expect(pair(history.max[5])).toEqual([1, 0, 0]);
    expect(pair(history.min[5])).toEqual([0, 0, 0]);
    expect(pair(history.max[7])).toEqual([2, 0, 0]);
    expect(pair(history.min[7])).toEqual([0, 0, 1]);
  });
});
