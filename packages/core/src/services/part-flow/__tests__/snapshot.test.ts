import { describe, expect, it } from 'vitest';
import { projectSnapshot, snapshotPartitions, snapshotGroupParts, snapshotHistory, type FlowSnapshot } from '../snapshot.js';
import type { PartFlowRow as Row, StorageGroup } from '../../../types/part-flow.js';

const start = new Date('2026-01-01T00:00:00Z'), end = new Date('2026-01-01T00:10:00Z');
const time = (minute: number) => +start + minute * 60000;
const instance = (host: string) => ({ host, database: 'db', table: 't', uuid: host, engine: 'ReplicatedMergeTree' });
const groups: StorageGroup[] = [{ key: 's1', label: 's1', evidence: '', instances: [instance('a'), instance('b')] }, { key: 's2', label: 's2', evidence: '', instances: [instance('c')] }];
const event = (host: string, name: string, minute: number, extra: Row = {}): Row => ({ host, database: 'db', table: 't', name, partition_id: name.split('_')[0], kind: 'NewPart', rows: 10, bytes: 100, error: 0, time_ms: time(minute), merged_from: [], ...extra });
const part = (host: string, name: string, extra: Row = {}): Row => ({ ...event(host, name, 0), level: 0, active: 1, modified_ms: time(0), removed_ms: 0, ...extra });
function snapshot(events: Row[] = [], parts: Row[] = []): FlowSnapshot {
  return { start, end, events, parts, queries: [], metadata: { tables: [], settings: [], metrics: [], merges: [] }, errors: {} };
}
const project = (s: FlowSnapshot, host = 'a', partition?: string) => {
  const i = { ...instance(host), ...(partition ? { partition } : {}) };
  const peers = [groups.find(g => g.instances.some(r => r.host === host))!.instances.map(p => ({ ...p, ...(partition ? { partition } : {}) }))];
  return projectSnapshot(s, groups, [i], peers, peers.flat());
};

describe('Part flow snapshot projections', () => {
  it('reconstructs extrema jointly across partitions and applies changes in the same second together', () => {
    const history = snapshotHistory([
      { grp: 0, born: time(0) / 1000, died: time(1.5) / 1000, alive: false },
      { grp: 1, born: time(1.5) / 1000, died: time(2) / 1000, alive: false },
    ], [time(1)]);
    expect(history.avg).toEqual([[.5, .5, 0, 0, 0, 0]]);
    expect(history.max[0].reduce((a, b) => a + b)).toBe(1);
    expect(history.min[0].reduce((a, b) => a + b)).toBe(1);
  });

  it('filters replicas and partitions from a shared snapshot and keeps shard part names separate', () => {
    const s = snapshot([], [part('a', 'p_1_1_0'), part('b', 'p_1_1_0'), part('a', 'q_1_1_0'), part('c', 'p_1_1_0', { bytes: 200 })]);
    expect(project(s).current![0].parts).toBe(2);
    expect(project(s, 'a', 'p').current![0].parts).toBe(1);
    expect(project(s, 'c').current![0].bytes).toBe(200);
    expect(snapshotPartitions(s, [instance('a')]).map(r => r.partition)).toEqual(['p', 'q']);
    expect(snapshotGroupParts(s, [{ ...instance('a'), partition: 'p' }], 0)).toHaveLength(1);
  });

  it('subtracts fetched merge sources only when the selected replica held them', () => {
    const s = snapshot([
      event('a', 'p_1_1_0', -1),
      event('b', 'p_1_2_1', 2, { kind: 'MergeParts', merged_from: ['p_1_1_0', 'p_2_2_0'] }),
      event('a', 'p_1_2_1', 3, { kind: 'DownloadPart' }),
    ], [part('a', 'p_1_2_1', { level: 1, modified_ms: time(3) })]);
    const data = project(s);
    expect(data.rates![2]).toMatchObject({ removed: 0, merges: 1, mergedParts: 1, downloaded: 0 });
    expect(data.history!.avg[0][0]).toBe(1);
    expect(data.history!.avg[3][1]).toBe(1);
    expect(data.transitions![0]).toMatchObject({ from: 0, to: 1, merges: 1 });
    expect(project(s, 'c').transitions).toEqual([]);
  });

  it('handles mutations, empty covering parts and drops without treating merge cleanup as drops', () => {
    const s = snapshot([
      event('a', 'p_1_1_0', -1),
      event('a', 'p_1_1_0_9', 2, { kind: 'MutatePart', merged_from: ['p_1_1_0'] }),
      event('a', 'p_1_1_0', 3, { kind: 'RemovePart' }),
      event('a', 'p_1_1_0_9', 4, { kind: 'MergeParts', rows: 0, merged_from: ['p_1_1_0_9'] }),
      event('a', 'q_1_1_0', -1), event('a', 'q_1_1_0', 5, { kind: 'RemovePart' }),
    ]);
    const data = project(s);
    expect(data.rates!.reduce((n, r) => n + r.dropped, 0)).toBe(1);
    expect(data.rates![3].removed).toBe(1);
    expect(data.history!.avg[5].reduce((a, b) => a + b)).toBe(0);
  });

  it('retains unknown source groups, excludes aborted attempts, and deduplicates failures per shard', () => {
    const failed = { kind: 'MergeParts', merged_from: ['p_1_1_1'], error: 241, error_name: 'MEMORY_LIMIT_EXCEEDED', exception: 'memory' };
    const s = snapshot([event('a', 'p_1_1_2', 2, failed), event('b', 'p_1_1_2', 2, failed), event('a', 'p_1_1_2', 3, { ...failed, error: 236 })]);
    const data = project(s);
    expect(data.transitions).toEqual([expect.objectContaining({ from: -1, to: -1, failed: 1, errorName: 'MEMORY_LIMIT_EXCEEDED' })]);
    expect(data.rates![1]).toMatchObject({ failed: 1, failedGroups: [0, 0, 0, 0, 0, 0] });
  });

  it('computes a weighted p95 over selected hosts and keeps table query counts unchanged by partition', () => {
    const s = snapshot();
    const q = (host: string, duration: number, executions: number): Row => ({ host, minute_ms: time(1), current: 1, kind: 'Select', duration, executions, selected_parts: duration, has_selected_parts: 1 });
    s.queries = [q('a', 1, 99), q('a', 100, 1), q('b', 50, 1), q('c', 1000, 100)];
    expect(project(s).readsNow).toEqual({ queries: 101, p95Ms: 1, p95Parts: 1 });
    expect(project(s, 'a', 'p').readsNow).toEqual(project(s).readsNow);
    expect(project(s, 'c').readsNow).toEqual({ queries: 100, p95Ms: 1000, p95Parts: 1000 });
  });

  it('preserves unavailable sections instead of displaying zero counts', () => {
    const s = snapshot(); s.events = null; s.queries = null; s.errors = { 'Part log rates': 'denied' };
    expect(project(s)).toMatchObject({ history: null, rates: null, transitions: null, reads: null, inserts: null, current: expect.any(Array), errors: s.errors });
  });
});
