import { describe, expect, it } from 'vitest';
import { landingAttemptStacks, landingFlow, landingPartStacks, landingReason, landingScope, landingSeries, landingTables, landingUrl } from '../landing.js';
import { PartFlowService } from '../part-flow-service.js';
import { instanceKey } from '../topology.js';
import type { CatalogTable, PartFlowRow as Row, TableRow } from '../../../types/part-flow.js';

const table = (host: string, extra: Partial<CatalogTable> = {}): CatalogTable => ({ host, database: 'app', table: 'events', uuid: `${host}-uuid`, engine: 'ReplicatedMergeTree', definition: '', ...extra });
const replica = (host: string) => ({ host, database: 'app', table: 'events', zookeeper_name: 'default', zookeeper_path: '/shard1', replica_name: host, total_replicas: 2, absolute_delay: 0 });
const row = (extra: Partial<TableRow> = {}): TableRow => ({ database: 'app', table: 'events', maxParts: 10, host: 'b', partition: '202612', delay: 300, throw: 600,
  newParts: 5, mergedParts: 4, newSeries: [], mergedSeries: [], failedMerges: 0, delayedInserts: 0, state: 'ok', ...extra });

describe('Merges landing', () => {
  it('lists tables in state bad or warn and tables with part activity, keeping the All tables order', () => {
    // At the insert limit: inserts rejected and no merges, so no NewPart or MergeParts.
    const stuck = row({ table: 'stuck', state: 'bad', maxParts: 3000, newParts: 0, mergedParts: 0 });
    const rows = [stuck, row({ table: 'bad', state: 'bad', failedMerges: 3, newParts: 0, mergedParts: 0 }), row({ table: 'idle', newParts: 0, mergedParts: 0 }), row({ table: 'a' }), row({ table: 'b' })];
    expect(landingTables(rows, 3).map(r => r.table)).toEqual(['stuck', 'bad', 'a']);
  });

  it('scopes a row to the replica with the max active parts per partition, in that replica\'s shard', () => {
    const tables = [table('a'), table('b')];
    const catalog = { tables, replicas: [replica('a'), replica('b')], placements: [], issues: [] };
    const scope = landingScope(row(), catalog)!;
    expect(scope.instance.host).toBe('b');
    expect(scope.group.instances.map(i => i.host)).toEqual(['a', 'b']);
    const params = (url: string) => Object.fromEntries(new URL(url, 'https://tracehouse.local').searchParams);
    expect(params(landingUrl(row(), scope))).toEqual({ tab: 'partflow', pf_table: '["app","events"]', pf_shard: scope.group.key, pf_replica: instanceKey(scope.instance), pf_partition: '202612' });
    expect(params(landingUrl(row(), scope, '3 HOUR')).pf_range).toBe('3 HOUR');
    expect(params(landingUrl(row(), scope, '1 HOUR'))).not.toHaveProperty('pf_range');
    // Unresolved scope: table and partition only.
    expect(params(landingUrl(row(), null))).toEqual({ tab: 'partflow', pf_table: '["app","events"]', pf_partition: '202612' });
    const shared = [table('a', { engine: 'SharedMergeTree' })];
    expect(landingScope(row({ host: 'a' }), { tables: shared, replicas: [], placements: [], issues: [] })).toBeNull();
  });

  it('stacks the mini charts with the largest size group at the bottom, failed above successful', () => {
    const series = { parts: [[1, 2, 0, 0, 0, 3], null], successful: [[0, 0, 0, 1, 0, 0]], failed: [[0, 0, 0, 4, 0, 0]], unknownSuccessful: [2], unknownFailed: [5] };
    expect(landingPartStacks(series)[0].map(s => [s.group, s.value])).toEqual([[5, 3], [4, 0], [3, 0], [2, 0], [1, 2], [0, 1]]);
    expect(landingPartStacks(series)[1]).toEqual([]);
    const attempts = landingAttemptStacks(series)[0].filter(s => s.value > 0);
    expect(attempts).toEqual([{ value: 1, group: 3, failed: false }, { value: 4, group: 3, failed: true }, { value: 2, group: null, failed: false }, { value: 5, group: null, failed: true }]);
  });

  it('gives the reason for the row state', () => {
    const series = { parts: [], successful: [[0, 0, 0, 1, 0, 0]], failed: [[0, 0, 0, 4, 0, 0]], unknownSuccessful: [0], unknownFailed: [0] };
    expect(landingReason(row({ state: 'bad', maxParts: 330 }), null)).toBe('active parts at 110% of parts_to_delay_insert');
    expect(landingReason(row({ state: 'bad', failedMerges: 9 }), series)).toBe('100 MiB–1 GiB: 4 failed merge attempts, 1 successful');
    // Failures on another replica or partition: none in the charted scope, so the table total.
    expect(landingReason(row({ state: 'bad', failedMerges: 9 }), { ...series, failed: [[0, 0, 0, 0, 0, 0]] })).toBe('9 failed merge attempts');
    expect(landingReason(row({ state: 'warn', maxParts: 182 }), null)).toBe('active parts at 61% of parts_to_delay_insert');
    expect(landingReason(row({ state: 'warn', delayedInserts: 12 }), null)).toBe('12 delayed inserts');
    expect(landingReason(row(), null)).toBe('5 NewPart · 4 MergeParts');
  });

  it('loads part_log and system.parts of the row\'s replica only, and counts its merge attempts by largest source part', async () => {
    const start = Date.parse('2026-01-01T00:00:00Z'), MiB = 1024 ** 2;
    const at = (minute: number) => start + minute * 60000;
    const event = (host: string, name: string, minute: number, extra: Row = {}): Row => ({ host, database: 'app', table: 'events', name, partition_id: name.split('_')[0], kind: 'NewPart', rows: 10, bytes: 100, error: 0, time_ms: at(minute), merged_from: [], ...extra });
    const events = [
      event('b', 'p_1_1_1', -5, { kind: 'MergeParts', bytes: 300 * MiB }), event('b', 'p_2_2_1', -5, { kind: 'MergeParts', bytes: 5 * MiB }),
      event('b', 'p_1_2_2', 3, { kind: 'MergeParts', merged_from: ['p_1_1_1', 'p_2_2_1'], bytes: 305 * MiB }),
      event('b', 'p_1_2_2', 6, { kind: 'MergeParts', merged_from: ['p_1_1_1', 'p_2_2_1'], error: 241 }),
      event('b', 'q_1_2_2', 6, { kind: 'MergeParts', partition_id: 'q', merged_from: ['q_1_1_1', 'q_2_2_1'], error: 241 }),
    ];
    const tags: string[] = [];
    const adapter = { executeQuery: async <T>(sql: string): Promise<T[]> => {
      const tag = /partFlow:(\w+)/.exec(sql)![1];
      tags.push(tag);
      return (tag === 'serverNow' ? [{ now_ms: at(10) }] : tag === 'snapshotEvents' ? events : []) as T[];
    } };
    const service = new PartFlowService(adapter as never);
    const scope = landingScope(row({ partition: 'p' }), { tables: [table('a'), table('b')], replicas: [replica('a'), replica('b')], placements: [], issues: [] })!;
    const flow = await service.loadInstanceFlow(scope.groups, scope.instance, 'p', { minutes: 10, endMs: at(10) });
    expect(tags.sort()).toEqual(['serverNow', 'snapshotEvents', 'snapshotPartLogStart', 'snapshotParts']);
    const series = landingSeries(flow.data, 10);
    const total = (cols: number[][]) => cols.reduce((sum, col) => sum.map((v, g) => v + col[g]), [0, 0, 0, 0, 0, 0]);
    expect(total(series.successful)).toEqual([0, 0, 0, 1, 0, 0]);
    expect(total(series.failed)).toEqual([0, 0, 0, 1, 0, 0]);
    expect(landingFlow(flow.data, 10)).toEqual({ series, error: null });

    // part_log unreadable: the row reports the failed read, without charts.
    const denied = { executeQuery: async <T>(sql: string): Promise<T[]> => {
      const tag = /partFlow:(\w+)/.exec(sql)![1];
      if (tag === 'snapshotEvents') throw new Error('Not enough privileges on system.part_log');
      return (tag === 'serverNow' ? [{ now_ms: at(10) }] : []) as T[];
    } };
    const failed = await new PartFlowService(denied as never).loadInstanceFlow(scope.groups, scope.instance, 'p', { minutes: 10, endMs: at(10) });
    const result = landingFlow(failed.data, 10);
    expect(result.series).toBeNull();
    expect(result.error).toMatch(/Not enough privileges on system.part_log/);
  });
});
