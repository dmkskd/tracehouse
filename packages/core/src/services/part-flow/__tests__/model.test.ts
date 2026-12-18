import { describe, expect, it } from 'vitest';
import { axisTicks, firstConsistentMinute, flowWindow, filterPartitions, groupChanges, sortPartitions, trend, windowGroupChange, zoomRange, limitsMatchHistory, selectLimitInstances, flowColumns, groupMerges, limitState, sharedHostPrefix, minuteBuckets, mapTables, selectInstances, selectPeers, sinceLabel, stageStates, summarize, tableState, mapMergesAt, mergeOfPart, mergesAtSummary, mergeStatus } from '../model.js';
import type { FlowData, StorageGroup } from '../../../types/part-flow.js';

const instance = (host: string, replica?: string) => ({ host, database: 'app', table: 'events', uuid: host, engine: 'ReplicatedMergeTree', cluster: 'c', ...(replica ? { replica } : {}) });
const groups: StorageGroup[] = [
  { key: 's1', label: 'Shard 1', evidence: '', instances: [instance('a', 'a'), instance('b', 'b')] },
  { key: 's2', label: 'Shard 2', evidence: '', instances: [instance('c', 'c'), instance('d', 'd')] },
];
const empty: FlowData = { minutes: [], history: null, current: null, rates: null, inserts: null, reads: null, readsNow: null, readsPrevious: null, transitions: null, limits: null, partitions: null, partitionOptions: null, direction: null, levels: null, merging: null, errors: {} };

describe('part flow model', () => {
  it('counts one replica per shard for all shards, and the chosen replica for one shard', () => {
    expect(selectInstances(groups, { group: 'all', replica: null }).map(i => i.host)).toEqual(['a', 'c']);
    expect(selectInstances(groups, { group: 's2', replica: null }).map(i => i.host)).toEqual(['c']);
    expect(selectInstances(groups, { group: 's2', replica: JSON.stringify(['c', 'd', 'app', 'events', 'd']) }).map(i => i.host)).toEqual(['d']);
    expect(selectInstances(groups, { group: 'missing', replica: null })).toEqual([]);
  });

  it('narrows any scope, and the peers, to one partition', () => {
    const narrowed = selectInstances(groups, { group: 's2', replica: JSON.stringify(['c', 'd', 'app', 'events', 'd']), partition: '202612' });
    expect(narrowed.map(i => [i.host, i.partition])).toEqual([['d', '202612']]);
    expect(selectPeers(groups, narrowed)[0].map(i => [i.host, i.partition])).toEqual([['c', '202612'], ['d', '202612']]);
    expect(selectInstances(groups, { group: 'all', replica: null, partition: '202612' }).map(i => [i.host, i.partition])).toEqual([['a', '202612'], ['c', '202612']]);
  });

  it('lists limits on the chosen replica or every replica, and draws them only on the history they belong to', () => {
    const shard = selectInstances(groups, { group: 's2', replica: null }), replica = selectInstances(groups, { group: 's2', replica: JSON.stringify(['c', 'd', 'app', 'events', 'd']) });
    expect(selectLimitInstances({ group: 's2', replica: null }, shard, selectPeers(groups, shard)).map(i => i.host)).toEqual(['c', 'd']);
    expect(selectLimitInstances({ group: 's2', replica: 'x' }, replica, selectPeers(groups, replica)).map(i => i.host)).toEqual(['d']);
    const limits = { host: 'd', partition: 'p', total: 1, groups: [1, 0, 0, 0, 0, 0], delay: 10, throw: 20 };
    expect([limitsMatchHistory(replica, 'p', limits), limitsMatchHistory(replica, null, limits), limitsMatchHistory(shard, 'p', limits)]).toEqual([true, false, false]);
  });

  it('ranks tables: failed merges or at parts_to_delay_insert first, then half of it or DelayedInserts', () => {
    const base = { maxParts: 10, delay: 1000, failedMerges: 0, delayedInserts: 0 };
    expect(tableState(base)).toBe('ok');
    expect(tableState({ ...base, maxParts: 500 })).toBe('warn');
    expect(tableState({ ...base, delayedInserts: 1 })).toBe('warn');
    expect(tableState({ ...base, maxParts: 1000 })).toBe('bad');
    expect(tableState({ ...base, failedMerges: 1 })).toBe('bad');
    const row = (table: string, max: number, failed = 0) => ({ database: 'd', table, max_parts: max, host: 'h', partition_id: 'p', parts_to_delay_insert: 1000, parts_to_throw_insert: 3000, new_parts: 0, failed_merges: failed, delayed_inserts: 0 });
    expect(mapTables([row('a', 5), row('b', 600), row('c', 3, 2), row('e', 700)]).map(t => t.table)).toEqual(['c', 'e', 'b', 'a']);
  });

  it('shows a bucket of minutes as the mean of averages, or the minute with the highest / lowest total', () => {
    const at = (v: number) => [v, 0, 0, 0, 0, 0];
    const data: FlowData = { ...empty, minutes: [1, 2, 3, 4], history: { avg: [at(1), at(3), at(5), at(7)], max: [at(2), at(9), at(6), at(8)], min: [at(0), at(2), at(4), at(1)] } };
    expect(flowColumns(data, 2, 'avg').map(c => c.groups![0])).toEqual([2, 6]);
    expect(flowColumns(data, 2, 'max').map(c => c.groups![0])).toEqual([9, 8]);
    expect(flowColumns(data, 2, 'min').map(c => c.groups![0])).toEqual([0, 1]);
  });

  it('picks readable axis ticks that reach the peak', () => {
    expect(axisTicks(37)).toEqual([0, 20, 40]);
    expect(axisTicks(47)).toEqual([0, 25, 50]);
    expect(axisTicks(6)).toEqual([0, 5, 10]);
    expect(axisTicks(0.4)).toEqual([0, 0.5, 1]);
    expect(axisTicks(1800)).toEqual([0, 1000, 2000]);
  });

  it('treats minutes up to the last negative reconstructed count as unknown', () => {
    expect(firstConsistentMinute([[1, 0], [-2, 3], [0, 1], [1, 1]])).toBe(2);
    expect(firstConsistentMinute([[1, 0], [0, 1]])).toBe(0);
  });

  it('derives headline rates and flags failing merges and delayed inserts by stage', () => {
    const data: FlowData = { ...empty, minutes: [1, 2],
      rates: [{ newParts: 10, downloaded: 2, removed: 6, failed: 0, failedGroups: [0, 0, 0, 0, 0, 0], insertedParts: 10, dropped: 0, merges: 2, mergedParts: 7 }, { newParts: 10, downloaded: 2, removed: 4, failed: 1, failedGroups: [0, 0, 0, 1, 0, 0], insertedParts: 10, dropped: 0, merges: 2, mergedParts: 7 }],
      inserts: [{ inserts: 5, delayed: 0, rejected: 0 }, { inserts: 5, delayed: 3, rejected: 0 }],
      transitions: [{ from: 2, to: -1, merges: 0, failed: 1, errorName: '', exception: 'boom', firstFailedMs: 5, lastMergeMs: null }, { from: -1, to: 1, merges: 2, failed: 0, errorName: '', exception: '', firstFailedMs: null, lastMergeMs: null }],
      limits: { host: 'a', partition: 'p', total: 200, groups: [200, 0, 0, 0, 0, 0], delay: 1000, throw: 3000 },
    };
    const s = summarize(data);
    expect(s).toMatchObject({ merges: 4, mergedParts: 14, addedPerMinute: 12, removedPerMinute: 5, partsPerInsert: 2, delayed: 3, failedMerges: 1, unattributedMerges: 2 });
    expect(stageStates(data)).toEqual({ insert: 'warn', merges: 'bad', select: 'ok' });
    expect(stageStates({ ...data, rates: null, transitions: null, inserts: null })).toEqual({ insert: 'ok', merges: 'ok', select: 'ok' });
  });
});

describe('minuteBuckets', () => {
  it('covers every minute once, in order', () => {
    for (const [n, c] of [[60, 90], [180, 90], [1440, 90], [7, 3], [0, 5]]) {
      const buckets = minuteBuckets(n, c);
      expect(buckets.length).toBe(Math.min(n, c));
      expect(buckets.flatMap(([a, b]) => Array.from({ length: b - a }, (_, i) => a + i))).toEqual(Array.from({ length: n }, (_, i) => i));
    }
  });
});

describe('labels and limit state', () => {
  it('rates the largest partition against parts_to_delay_insert', () => {
    expect([limitState(13, 1000), limitState(700, 1000), limitState(1000, 1000), limitState(5, 0)]).toEqual(['ok', 'warn', 'bad', 'ok']);
  });
  it('shortens the time since the last merge', () => {
    const now = Date.UTC(2026, 0, 2);
    expect([sinceLabel(null, now, '1h'), sinceLabel(now - 20000, now, '1h'), sinceLabel(now - 17 * 60000, now, '1h'), sinceLabel(now - 5 * 3600000, now, '1h'), sinceLabel(now - 3 * 86400000, now, '1h')])
      .toEqual(['>1h', '<1m', '17m', '5h', '3d']);
  });
});

describe('scope helpers', () => {
  it('cuts the shared host prefix after its last dash', () => {
    expect(sharedHostPrefix(['chi-x-default-0-0', 'chi-x-default-0-1', 'chi-x-default-1-0'])).toBe('chi-x-default-');
    expect(sharedHostPrefix(['a'])).toBe('');
  });
  it('counts merges into and out of a size group', () => {
    const t = (from: number, to: number, merges: number, failed = 0) => ({ from, to, merges, failed, errorName: '', exception: '', firstFailedMs: null, lastMergeMs: null });
    const result = groupMerges([t(0, 1, 5), t(-1, 1, 2), t(1, 2, 3, 1)], 1);
    expect([result.into, result.from, result.failed.length]).toEqual([5, 3, 1]);
  });
});

describe('flowWindow', () => {
  it('reads presets, custom ranges capped at 24 hours, and falls back to 1 hour', () => {
    expect(flowWindow('3 HOUR')).toEqual({ minutes: 180 });
    expect(flowWindow('CUSTOM:2026-12-16T08:00:00.000Z,2026-12-16T09:30:00.000Z')).toEqual({ minutes: 90, endMs: Date.parse('2026-12-16T09:30:00.000Z') });
    expect(flowWindow('CUSTOM:2026-12-10T00:00:00.000Z,2026-12-16T00:00:00.000Z')).toEqual({ minutes: 1440, endMs: Date.parse('2026-12-16T00:00:00.000Z') });
    expect(flowWindow('CUSTOM:2026-12-16T09:00:00.000Z,2026-12-16T08:00:00.000Z')).toEqual({ minutes: 60 });
    expect(flowWindow(undefined)).toEqual({ minutes: 60 });
  });
});

describe('sortPartitions', () => {
  const option = (partition: string, parts: number, lastNewPartMs: number | null) => ({ partition, host: 'a', parts, delta: 0, newParts: 0, lastNewPartMs, failed: 0, delay: 1000 });
  const options = [option('b', 5, 100), option('a', 9, null), option('c', 5, 300)];
  it('sorts by a column either way, ties and partitions without a NewPart last', () => {
    expect(sortPartitions(options, 'parts').map(o => o.partition)).toEqual(['a', 'b', 'c']);
    expect(sortPartitions(options, 'parts', false).map(o => o.partition)).toEqual(['b', 'c', 'a']);
    expect(sortPartitions(options, 'lastNewPart').map(o => o.partition)).toEqual(['c', 'b', 'a']);
    expect(sortPartitions(options, 'lastNewPart', false).map(o => o.partition)).toEqual(['b', 'c', 'a']);
    expect(sortPartitions(options, 'partition').map(o => o.partition)).toEqual(['a', 'b', 'c']);
  });
  it('filters by NewPart in the window, failed merges and the latest NewPart, combined', () => {
    // At 10 minutes: b wrote at 0 (10 minutes ago), c at 7 and d at 8 minutes (within 5 minutes); a never.
    const min = 60_000, withFailed = [option('a', 9, null), option('b', 5, 0), option('c', 5, 7 * min), { ...option('d', 1, 8 * min), failed: 2 }];
    const names = (filter: Parameters<typeof filterPartitions>[1]) => filterPartitions(withFailed, filter, 10 * min).map(o => o.partition);
    expect(names({ written: true })).toEqual(['b', 'c', 'd']);
    expect(names({ failed: true })).toEqual(['d']);
    expect(names({ withinMinutes: 5 })).toEqual(['c', 'd']);
    expect(names({ withinMinutes: 5, failed: true })).toEqual(['d']);
    expect(filterPartitions(withFailed, { withinMinutes: 5 }, null)).toEqual([]);
  });
});

describe('direction', () => {
  it('turns a change over the window into a rate per hour and the hours to a limit', () => {
    expect(trend(23, 9, 1440, 1000)).toEqual({ perHour: .375, hoursToLimit: 977 / .375 });
    expect(trend(23, -4, 60, 1000)).toEqual({ perHour: -4, hoursToLimit: null });
    expect(trend(23, 9, 1440, 0).hoursToLimit).toBeNull();
  });
  it('gives each size group\'s change per minute between columns, and over the window', () => {
    const at = (m: number) => m * 60_000, g = (l0: number, l1: number) => [l0, l1, 0, 0, 0, 0];
    // Columns of 2 minutes; the first one before the first consistent minute.
    const cols = [{ startMs: at(0), endMs: at(1), groups: null }, { startMs: at(2), endMs: at(3), groups: g(10, 4) }, { startMs: at(4), endMs: at(5), groups: g(14, 2) }] as unknown as Parameters<typeof groupChanges>[0];
    expect(groupChanges(cols)).toEqual([null, null, [2, -1, 0, 0, 0, 0]]);
    expect(windowGroupChange(cols)).toEqual([4, -2, 0, 0, 0, 0]);
    expect(windowGroupChange(cols.slice(0, 2))).toBeNull();
  });
});

describe('zoomRange', () => {
  // Three 2-minute columns from 08:00.
  const at = (m: number) => Date.parse('2026-12-16T08:00:00.000Z') + m * 60_000;
  const cols = [0, 2, 4].map(m => ({ startMs: at(m), endMs: at(m + 1) })) as Parameters<typeof zoomRange>[0];
  it('spans the dragged columns to the end of the last minute, and round-trips through flowWindow', () => {
    const range = zoomRange(cols, 2, 1);
    expect(range).toBe('CUSTOM:2026-12-16T08:02:00.000Z,2026-12-16T08:06:00.000Z');
    expect(flowWindow(range)).toEqual({ minutes: 4, endMs: at(6) });
  });
  it('is null across every column', () => {
    expect(zoomRange(cols, 0, 2)).toBeNull();
    expect(zoomRange([], 0, 0)).toBeNull();
  });

  it('summarizes the merges of a minute: failed ending in it without cancelled ones, the longest, and the span', () => {
    const row = (name: string, start_ms: number, end_ms: number, error = 0, running = 0) => ({ source_parts: ['p_1_1_0', name], host: 'a', database: 'db', table: 't', partition_id: 'p', name, kind: 'MergeParts', reason: 'RegularMerge', sources: '3', bytes: '10', size_group: error ? -1 : 1, start_ms, end_ms, error, error_name: error ? 'X' : 'OK', exception: '', running, progress: 0.5 });
    const merges = mapMergesAt([row('p_1_3_1', 0, 90_000), row('p_4_6_1', 61_000, 70_000, 241), row('p_7_9_1', 61_000, 65_000, 236), row('p_1_9_2', 30_000, 200_000, 0, 1), row('p_10_12_1', 50_000, 130_000, 241)]);
    expect(merges[3]).toMatchObject({ part: 'p_1_9_2', running: true, sources: 3, bytes: 10, sizeGroup: 1, progress: 0.5 });
    expect(mergesAtSummary(merges, 60_000, 120_000)).toEqual({ running: 5, failed: 1, longestMs: 170_000, span: { startMs: 0, endMs: 200_000 } });
    // The merge of a source part: the latest to start.
    expect(mergeOfPart(merges, 'a', 'p_1_1_0')?.part).toBe('p_4_6_1');
    expect(mergeOfPart(merges, 'a', 'p_1_3_1')?.part).toBe('p_1_3_1');
    expect(mergeOfPart(merges, 'b', 'p_1_1_0')).toBeNull();
    // Status of the merge shown, failed in the minute without one.
    expect([merges[0], merges[1], merges[2], merges[3]].map(m => mergeStatus(m, 0))).toEqual(['ok', 'failed', 'cancelled', 'running']);
    expect(mergeStatus(merges[0], 2)).toBe('ok');
    expect(mergeStatus(null, 2)).toBe('failed');
    expect(mergeStatus(null, 0)).toBe('none');
    expect(mergesAtSummary([], 60_000, 120_000)).toEqual({ running: 0, failed: 0, longestMs: null, span: { startMs: 60_000, endMs: 120_000 } });
  });
});
