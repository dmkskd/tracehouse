import { describe, expect, it } from 'vitest';
import { MiB, groupFor, levelFromName, mapOperations, resultCounts, summarize, transitions, withDiskSources, type Operation } from './model';
import { currentQuery, operationsQuery, readsQuery } from './queries';

const scope = { host: "host'1", database: 'app', table: "events'\\", uuid: '00000000-0000-0000-0000-000000000001', engine: 'MergeTree' };
describe('part lifecycle populations', () => {
  it('keeps large L0 parts separate and uses fixed, exclusive binary boundaries', () => {
    expect(groupFor(0, 20 * 1024 * MiB)).toBe(0);
    expect([10 * MiB - 1, 10 * MiB, 100 * MiB, 1024 * MiB, 10240 * MiB].map(size => groupFor(1, size))).toEqual([1, 2, 3, 4, 5]);
    expect(groupFor(null, 1)).toBeNull();
  });
  it('uses known partition identity to parse levels including mutation suffixes', () => {
    expect(levelFromName('2026_12_1_2_0_999', '2026_12')).toBe(0);
    expect(levelFromName('2026_12_1_2_3', '2026_12')).toBe(3);
    expect(levelFromName('malformed', 'all')).toBeNull();
  });
  it('counts mixed-source work once, preserves backwards transitions, and matches replica outputs by result size', () => {
    const metadata = [
      { name: 'p_1_1_0', partition_id: 'p', bytes: MiB, created_ms: 1000 },
      { name: 'p_2_3_1', partition_id: 'p', bytes: 200 * MiB, created_ms: 2000 },
    ];
    const base = { name: 'p_1_3_2', partition_id: 'p', time_ms: 10000, bytes: 20 * MiB, duration_ms: 500, rows: 100, sources: ['p_1_1_0', 'p_2_3_1'], error: 0 };
    const mapped = mapOperations([
      { ...base, kind: 'MergeParts' }, { ...base, kind: 'DownloadPart', sources: [] },
      { ...base, kind: 'MergeParts', error: 241 }, { ...base, kind: 'MergeParts', error: 236 },
      { ...base, kind: 'MutatePart', name: 'p_2_3_1_9' },
    ], metadata);
    expect(mapped[0].workGroup).toBe(3);
    expect(mapped[0].sourceGroups).toEqual([0, 3]);
    expect(mapped[0].resultGroup).toBe(mapped[1].resultGroup);
    expect(transitions(mapped).find(edge => edge.kind === 'merge')).toEqual({ from: 3, to: 2, count: 1, kind: 'merge' });
    expect(summarize(mapped)).toMatchObject({ successful: 1, failed: 1, cancelled: 1, mutations: 1, downloads: 1, retries: 2, matchedSources: 2 });
    expect(mapped[2].resultGroup).toBeNull();
  });
  it('does not infer a largest source from incomplete retained metadata', () => {
    const [op] = mapOperations([{ kind: 'MergeParts', name: 'p_1_3_1', partition_id: 'p', sources: ['p_1_1_0', 'p_2_3_0'], error: 241 }], [{ name: 'p_1_1_0', partition_id: 'p', bytes: 10, created_ms: 1 }]);
    expect(op.workGroup).toBeNull();
    expect(summarize([op]).failed).toBe(1);
    expect(transitions([op])).toEqual([]);
  });
  it('attributes a failed merge whose sources predate the log lookup using on-disk sizes, without inventing ages', () => {
    const metadata = withDiskSources([{ name: 'p_1_1_0', partition_id: 'p', bytes: 10, created_ms: 1 }], [
      { name: 'p_1_1_0', partition_id: 'p', bytes: 999 }, { name: 'p_2_3_1', partition_id: 'p', bytes: 200 * MiB },
    ]);
    const [op] = mapOperations([{ kind: 'MergeParts', name: 'p_1_3_2', partition_id: 'p', time_ms: 5, sources: ['p_1_1_0', 'p_2_3_1'], error: 241 }], metadata);
    expect(op.workGroup).toBe(3);
    expect(op.sourceAges).toEqual([4]);
  });
  it('counts only level > 0 downloads as downloaded merge results', () => {
    const op = { kind: 'download' as const, outcome: 'success' as const, resultGroup: 0 };
    const ops = [op, { ...op, resultGroup: 2 }, { ...op, kind: 'merge' as const, resultGroup: 2 }] as Operation[];
    expect(resultCounts(ops, 0)).toEqual({ local: 0, downloaded: 0 });
    expect(resultCounts(ops, 2)).toEqual({ local: 1, downloaded: 1 });
  });
  it('scopes reads to one host/table and parts to partition, escapes strings and uses UTC intervals', () => {
    const start = new Date('2026-12-12T09:00:00Z'), end = new Date('2026-12-12T10:00:00Z');
    const sql = operationsQuery(scope, "p'1", start, end);
    expect(sql).toContain("hostName() = 'host\\'1'");
    expect(sql).toContain("partition_id = 'p\\'1'");
    expect(sql).toContain("toDateTime('2026-12-12 09:00:00', 'UTC')");
    expect(sql).toContain('table_uuid = toUUID');
    expect(currentQuery(scope, '')).not.toContain('partition_id =');
    expect(readsQuery(scope, start, end)).toContain('is_initial_query = 1');
    expect(readsQuery(scope, start, end)).toContain("toDateTime('2026-12-12 08:00:00', 'UTC')");
  });
});
