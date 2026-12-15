import { describe, expect, it } from 'vitest';
import { axisTicks, firstConsistentMinute, mapHistory, mapTransitions, selectInstances, stageStates, summarize, type FlowData } from './model';
import type { StorageGroup } from '../part-lifecycle/topology';

const instance = (host: string, replica?: string) => ({ host, database: 'app', table: 'events', uuid: host, engine: 'ReplicatedMergeTree', cluster: 'c', ...(replica ? { replica } : {}) });
const groups: StorageGroup[] = [
  { key: 's1', label: 'Shard 1', evidence: '', instances: [instance('a', 'a'), instance('b', 'b')] },
  { key: 's2', label: 'Shard 2', evidence: '', instances: [instance('c', 'c'), instance('d', 'd')] },
];
const empty: FlowData = { minutes: [], history: null, current: null, rates: null, inserts: null, reads: null, readsNow: null, readsPrevious: null, transitions: null, limits: null, levels: null, merging: null, errors: {} };

describe('part flow model', () => {
  it('counts one replica per shard for all shards, and the chosen replica for one shard', () => {
    expect(selectInstances(groups, { group: 'all', replica: null }).map(i => i.host)).toEqual(['a', 'c']);
    expect(selectInstances(groups, { group: 's2', replica: null }).map(i => i.host)).toEqual(['c']);
    expect(selectInstances(groups, { group: 's2', replica: JSON.stringify(['c', 'd', 'app', 'events', 'd']) }).map(i => i.host)).toEqual(['d']);
    expect(selectInstances(groups, { group: 'missing', replica: null })).toEqual([]);
  });

  it('builds the per-minute, per-group history matrix from rows', () => {
    const { minutes, history } = mapHistory([
      { grp: 0, minute_ms: 2000, parts: 3 }, { grp: 1, minute_ms: 2000, parts: 4 }, { grp: 0, minute_ms: 1000, parts: 5 },
    ]);
    expect(minutes).toEqual([1000, 2000]);
    expect(history[0].slice(0, 2)).toEqual([5, 0]);
    expect(history[1].slice(0, 2)).toEqual([3, 4]);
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
      rates: [{ newParts: 10, downloaded: 2, removed: 6, failed: 0, insertedParts: 10, dropped: 0, merges: 2, mergedParts: 7 }, { newParts: 10, downloaded: 2, removed: 4, failed: 1, insertedParts: 10, dropped: 0, merges: 2, mergedParts: 7 }],
      inserts: [{ inserts: 5, delayed: 0, rejected: 0 }, { inserts: 5, delayed: 3, rejected: 0 }],
      transitions: mapTransitions([{ from_grp: 2, to_grp: -1, merges: 0, failed_merges: 1, exception: 'boom', first_failed_ms: 5 }, { from_grp: -1, to_grp: 1, merges: 2, failed_merges: 0 }]),
      limits: { host: 'a', partition: 'p', total: 200, groups: [200, 0, 0, 0, 0, 0], delay: 1000, throw: 3000 },
    };
    const s = summarize(data);
    expect(s).toMatchObject({ merges: 4, mergedParts: 14, addedPerMinute: 12, removedPerMinute: 5, partsPerInsert: 2, delayed: 3, failedMerges: 1, unattributedMerges: 2 });
    expect(stageStates(data)).toEqual({ insert: 'warn', merges: 'bad', select: 'ok' });
    expect(stageStates({ ...data, rates: null, transitions: null, inserts: null })).toEqual({ insert: 'ok', merges: 'ok', select: 'ok' });
  });
});
