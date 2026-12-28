import { describe, expect, it } from 'vitest';
import { projectSnapshot, snapshotHistory, snapshotLoad, type FlowSnapshot } from '../snapshot.js';
import { flowColumns, knownFrom, loggedMinutes } from '../model.js';
import type { PartFlowRow as Row, StorageGroup } from '../../../types/part-flow.js';

const start = new Date('2026-01-01T00:00:00Z'), end = new Date('2026-01-01T00:10:00Z');
const time = (minute: number) => +start + minute * 60000;
const instance = (host: string) => ({ host, database: 'db', table: 't', uuid: host, engine: 'ReplicatedMergeTree' });
const groups: StorageGroup[] = [{ key: 's1', label: 's1', evidence: '', instances: [instance('a'), instance('b')] }, { key: 's2', label: 's2', evidence: '', instances: [instance('c')] }];
const event = (host: string, name: string, minute: number, extra: Row = {}): Row => ({ host, database: 'db', table: 't', name, partition_id: name.split('_')[0], kind: 'NewPart', rows: 10, bytes: 100, error: 0, time_ms: time(minute), merged_from: [], ...extra });
const part = (host: string, name: string, extra: Row = {}): Row => ({ ...event(host, name, 0), level: 0, size_group: 0, parts: 1, active: 1, modified_ms: time(0), removed_ms: 0, ...extra });
/** A parts-query count row: `parts` active parts of one host, partition, level and size group. */
const counted = (host: string, partition: string, parts: number, extra: Row = {}): Row => ({ ...part(host, '', { partition_id: partition, parts, bytes: 100 * parts, rows: 10 * parts, modified_ms: time(-60) }), ...extra });
function snapshot(events: Row[] = [], parts: Row[] = []): FlowSnapshot {
  return { start, end, events, parts, queries: [], metadata: { tables: [], settings: [], metrics: [], merges: [] }, errors: {} };
}
const project = (s: FlowSnapshot, host = 'a', partition?: string) => {
  const i = { ...instance(host), ...(partition ? { partition } : {}) };
  const peers = [groups.find(g => g.instances.some(r => r.host === host))!.instances.map(p => ({ ...p, ...(partition ? { partition } : {}) }))];
  return projectSnapshot(s, groups, [i], peers, peers.flat());
};

describe('Part flow snapshot projections', () => {
  it('deduplicates failed source parts across retries and minutes, excluding peer replicas and other partitions', () => {
    const names = Array.from({ length: 6 }, (_, i) => `p_${i + 1}_${i + 1}_1`);
    const held = names.map(name => part('a', name, { level: 1, size_group: 3, bytes: 200 * 1024 ** 2 }));
    const failed = (host: string, minute: number, src = names.slice(0, 2), partition = 'p') => event(host, `${partition}_1_6_2`, minute, {
      kind: 'MergeParts', partition_id: partition, error: 241, merged_from: src,
    });
    const data = project(snapshot([
      ...Array.from({ length: 10 }, (_, i) => failed('a', 3 + i * .15)),
      failed('b', 3, names.slice(2, 4)), failed('a', 3, ['q_1_1_1', 'q_2_2_1'], 'q'),
      event('a', 'p_1_6_2', 4, { kind: 'MergeParts', error: 236, merged_from: names }),
    ], held), 'a', 'p');
    expect(data.mergeActivity!.failures).toHaveLength(10);
    for (const value of ['avg', 'max', 'min'] as const) {
      const c = flowColumns(data, 2, value)[0];
      expect(c.groups![3]).toBe(6);
      expect(c.merge!.active[3]).toBe(6);
      expect(c.merge!.affected[3]).toBe(2);
      expect(c.merge!.affectedValues[3]).toBe(2);
      expect(c.merge!.failedAttempts[3]).toBe(10);
    }
  });

  it('finds the last success involving each source group before the hovered interval ends, including pre-window history', () => {
    const small = 'p_1_1_1', large = 'p_2_2_1';
    const merge = (minute: number) => event('a', `p_1_2_${minute + 10}`, minute, { kind: 'MergeParts', merged_from: [small, large], bytes: 300 * 1024 ** 2 });
    const data = project(snapshot([
      event('a', small, -10, { bytes: 20 * 1024 ** 2 }), event('a', large, -10, { bytes: 200 * 1024 ** 2 }),
      merge(-2), merge(2), merge(8),
      { ...merge(4), host: 'b' }, { ...merge(4), partition_id: 'q' },
    ]), 'a', 'p');
    const cols = flowColumns(data, 10);
    expect(cols[0].merge!.lastSuccessfulMs[2]).toBe(time(-2));
    expect(cols[0].merge!.lastSuccessfulMs[3]).toBe(time(-2));
    expect(cols[1].merge!.lastSuccessfulMs[2]).toBe(time(2));
    expect(cols[4].merge!.lastSuccessfulMs[3]).toBe(time(2));
    expect(cols[8].merge!.lastSuccessfulMs[3]).toBe(time(8));
    expect(cols[4].merge!.lastSuccessfulMs[0]).toBeNull();
  });

  it('counts each merge attempt once, in the size group of its largest source part', () => {
    const small = 'p_1_1_1', large = 'p_2_2_1';
    const merge = (minute: number, extra: Row = {}) => event('a', `p_1_2_${minute + 10}`, minute, { kind: 'MergeParts', merged_from: [small, large], bytes: 300 * 1024 ** 2, ...extra });
    const data = project(snapshot([
      event('a', small, -10, { bytes: 20 * 1024 ** 2 }), event('a', large, -10, { bytes: 200 * 1024 ** 2 }),
      merge(1), merge(1.5, { error: 241 }), merge(1.6, { error: 241 }), merge(1.7, { error: 236 }),
      merge(1.8, { error: 241, merged_from: [small, 'p_9_9_1'] }),
      { ...merge(1.9, { error: 241 }), host: 'b' },
    ]), 'a', 'p');
    const { attempts } = flowColumns(data, 5)[0].merge!;
    expect(attempts.successful).toEqual([0, 0, 0, 1, 0, 0]);
    expect(attempts.failed).toEqual([0, 0, 0, 2, 0, 0]);
    expect(attempts.unknownFailed).toBe(1);
    expect(attempts.unknownSuccessful).toBe(0);
  });

  it('weights the affected subset by its active lifetime and uses the bar extremum for max/min', () => {
    const old = 'p_1_1_0', young = 'p_2_2_0';
    const data = project(snapshot([
      event('a', young, 1.5),
      event('a', 'p_1_2_1', 1.75, { kind: 'MergeParts', error: 241, merged_from: [young] }),
    ], [part('a', old), part('a', young, { modified_ms: time(1.5) })]));
    const avg = flowColumns(data, 10, 'avg')[0];
    expect(avg.groups![0]).toBe(1.5);
    expect(avg.merge!.active[0]).toBe(2);
    expect(avg.merge!.affected[0]).toBe(1);
    expect(avg.merge!.affectedValues[0]).toBe(.5);
    expect(flowColumns(data, 10, 'max')[0].merge!.affectedValues[0]).toBe(1);
    expect(flowColumns(data, 10, 'min')[0].merge!.affectedValues[0]).toBe(0);
  });

  it('leaves the minutes before the first part_log row unknown, and rates cover the logged minutes only', () => {
    const s = { ...snapshot([event('a', 'p_2_2_0', 6)], [counted('a', 'p', 3), part('a', 'p_2_2_0', { modified_ms: time(6) })]), partLogStart: [{ host: 'a', first_ms: time(4) }] };
    const data = project(s);
    expect(data.partLogStartMs).toBe(time(4));
    expect(knownFrom(data)).toEqual({ minute: 3, cause: 'part_log' });
    expect(loggedMinutes(data)).toBe(7);
    const cols = flowColumns(data, 10);
    expect(cols.slice(0, 3).every(c => c.groups === null && c.newParts === null)).toBe(true);
    expect(cols[3].groups![0]).toBe(3);
    expect(cols[5].groups![0]).toBe(4);
    // part_log covering the interval, or not read: every minute is known.
    expect(project({ ...s, partLogStart: [{ host: 'a', first_ms: time(-5) }] }).partLogStartMs).toBeNull();
    expect(project({ ...s, partLogStart: null }).partLogStartMs).toBeNull();
    // A counted host without part_log rows: no minute is known.
    const none = project({ ...s, partLogStart: [{ host: 'b', first_ms: time(-5) }] });
    expect(knownFrom(none)).toEqual({ minute: 10, cause: 'part_log' });
    expect(flowColumns(none, 10).every(c => c.groups === null)).toBe(true);
  });

  it('sums the merge pool of the selected hosts per minute, with the scope tasks and the hosts above the lowering threshold', () => {
    const pool = [{ host: 'a', minute_ms: time(1), tasks: 10, size: 32 }, { host: 'a', minute_ms: time(3), tasks: 26, size: 32 },
      { host: 'c', minute_ms: time(1), tasks: 30, size: 32 }, { host: 'c', minute_ms: time(3), tasks: 4, size: 32 }, { host: 'b', minute_ms: time(1), tasks: 31, size: 32 }];
    const task = (host: string, table: string, partition_id: string, minute: number, tasks: number): Row => ({ host, database: 'db', table, partition_id, minute_ms: time(minute), tasks });
    const poolTasks = [task('a', 't', 'p', 1, 2.5), task('a', 't', 'q', 1, 1), task('a', 'other', 'p', 1, 5), task('c', 't', 'p', 1, 4), task('b', 't', 'p', 1, 9)];
    const free = (host: string) => ({ host, name: 'number_of_free_entries_in_pool_to_lower_max_size_of_merge', value: '8' });
    const base = snapshot();
    const s: FlowSnapshot = { ...base, pool, poolTasks, metadata: { ...base.metadata!, settings: [free('a'), free('c')] } };
    const two = [instance('a'), instance('c')];
    const data = projectSnapshot(s, groups, two, [two], two);
    // Hosts a and c are counted, b is not; table 'other' is not in scope; above 32 − 8 = 24 tasks a host is listed.
    expect(data.pool!.hosts).toEqual(['a', 'c']);
    expect(data.pool!.freeToLower).toBeNull();
    expect(data.pool!.minutes.slice(0, 3)).toEqual([
      { size: 64, tasks: 40, scope: 7.5, lowered: [{ host: 'c', tasks: 30, size: 32 }] }, null,
      { size: 64, tasks: 30, scope: 0, lowered: [{ host: 'a', tasks: 26, size: 32 }] }]);
    // One counted host: its pool and setting, as before.
    const one = project(s);
    expect(one.pool!.hosts).toEqual(['a']);
    expect(one.pool!.freeToLower).toBe(8);
    expect(project(s, 'a', 'p').pool!.minutes[0]).toEqual({ size: 32, tasks: 10, scope: 2.5, lowered: [] });
    expect(project({ ...s, poolTasks: null }).pool!.minutes[0]!.scope).toBeNull();
    expect(project({ ...s, pool: null }).pool).toBeNull();
    // A column averages the minutes with a metric_log row and keeps each host above the threshold with its most tasks.
    expect(flowColumns(data, 5)[0].pool).toEqual({ size: 64, tasks: 40, scope: 7.5, lowered: [{ host: 'c', tasks: 30, size: 32 }] });
    expect(flowColumns(data, 2)[0].pool).toEqual({ size: 64, tasks: 35, scope: 3.75, lowered: [{ host: 'c', tasks: 30, size: 32 }, { host: 'a', tasks: 26, size: 32 }] });
    expect(flowColumns(data, 5)[2].pool).toBeNull();
  });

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
    expect(project(s).partitionOptions!.map(r => r.partition)).toEqual(['p', 'q']);
  });

  it('counts parts from count rows and per partition: active parts, Δ over the window, NewPart and failed merges', () => {
    const s = snapshot([
      event('a', 'p_5_5_0', 2), event('a', 'p_6_6_0', 3),
      event('a', 'p_1_6_1', 4, { kind: 'MergeParts', merged_from: ['p_5_5_0', 'p_6_6_0'], bytes: 200 }),
      event('a', 'q_1_2_1', 6, { kind: 'MergeParts', error: 241, error_name: 'MEMORY_LIMIT_EXCEEDED', merged_from: ['q_1_1_0', 'q_2_2_0'] }),
    ], [
      counted('a', 'p', 1000), counted('a', 'q', 40), counted('b', 'p', 1200), counted('c', 'p', 7),
      part('a', 'p_1_6_1', { level: 1, size_group: 1, bytes: 200, modified_ms: time(4) }),
      part('a', 'p_5_5_0', { active: 0, modified_ms: time(2), removed_ms: time(4) }), part('a', 'p_6_6_0', { active: 0, modified_ms: time(3), removed_ms: time(4) }),
    ]);
    s.metadata!.settings = [{ host: 'a', name: 'parts_to_delay_insert', value: '1000' }, { host: 'a', name: 'parts_to_throw_insert', value: '3000' }];
    const data = project(s);
    expect(data.current![0].parts).toBe(1040);
    expect(data.history!.avg[0][0]).toBe(1040);
    expect(data.history!.avg[9]).toEqual([1040, 1, 0, 0, 0, 0]);
    expect(project(s, 'a', 'q').history!.avg[9][0]).toBe(40);
    // Limits look at every replica of the shard: b holds more parts of p than a.
    expect(data.limits).toMatchObject({ host: 'b', partition: 'p', total: 1200 });
    expect(data.partitionOptions).toEqual([
      { host: 'a', partition: 'p', parts: 1001, delta: 1, newParts: 2, lastNewPartMs: time(3), failed: 0, delay: 1000 },
      { host: 'a', partition: 'q', parts: 40, delta: 0, newParts: 0, lastNewPartMs: null, failed: 1, delay: 1000 },
    ]);
    // Direction: the largest partition is on b, which a does not count; a holds 1,041 active parts, one more than at the window start.
    s.metadata!.settings.push({ host: 'a', name: 'max_parts_in_total', value: '100000' });
    expect(project(s).direction).toEqual({ partition: null, replica: { host: 'a', parts: 1041, delta: 1, maxTotal: 100000 } });
    expect(project(s, 'b').direction!.partition).toEqual({ parts: 1200, delta: 0, delay: 0 });
    // A partition scope keeps every partition of the counted replica in the picker.
    expect(project(s, 'a', 'q').partitionOptions).toEqual(data.partitionOptions);
    const load = snapshotLoad(s, groups);
    expect(load.hosts.get('a')).toMatchObject({ parts: 1041, maxParts: 1001, partition: 'p', delay: 1000 });
    expect(load.shards.get('s1')).toMatchObject({ host: 'b', maxParts: 1200 });
    expect(load.shards.get('s2')).toMatchObject({ host: 'c', maxParts: 7 });
  });

  it('counts inserted parts at table level in a partition scope, like the INSERT queries they are divided by', () => {
    const s = snapshot([event('a', 'p_1_1_0', 1), event('b', 'q_2_2_0', 1)]);
    expect(project(s, 'a', 'p').rates!.reduce((n, r) => n + r.insertedParts, 0)).toBe(2);
    expect(project(s, 'a', 'p').rates!.reduce((n, r) => n + r.newParts, 0)).toBe(1);
  });

  it('subtracts fetched merge sources only when the selected replica held them', () => {
    const s = snapshot([
      event('a', 'p_1_1_0', -1),
      event('b', 'p_1_2_1', 2, { kind: 'MergeParts', merged_from: ['p_1_1_0', 'p_2_2_0'] }),
      event('a', 'p_1_2_1', 3, { kind: 'DownloadPart' }),
    ], [part('a', 'p_1_2_1', { level: 1, size_group: 1, modified_ms: time(3) })]);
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

describe('Part flow: active parts per minute from part lifetimes', () => {
  const minute = (i: number) => +start / 1000 + 60 * (i + 1);   // grid minute i, in Unix seconds
  const grid = Array.from({ length: 10 }, (_, i) => minute(i) * 1000);
  // One entry per part event: [host, name, size group, born, died, alive]; events of one part are combined as the projection does.
  type Event = [host: string, name: string, grp: number, born: number | null, died: number | null, alive: 0 | 1];
  const counts = (events: Event[]) => {
    const lives = new Map<string, { grp: number; born?: number; died?: number; alive: boolean }>();
    for (const [host, name, grp, born, died, alive] of events) {
      const key = `${host}/${name}`, life = lives.get(key) ?? { grp: -1, alive: false };
      if (life.grp < 0 && grp >= 0) life.grp = grp;
      if (born !== null) life.born = Math.min(life.born ?? Infinity, born);
      if (died !== null) life.died = Math.min(life.died ?? Infinity, died);
      if (alive) life.alive = true;
      lives.set(key, life);
    }
    const history = snapshotHistory(lives.values(), grid);
    return Object.assign([0, 1, 2, 3, 4, 5].map(g => history.avg.map(groups => groups[g])), { history });
  };

  it('counts a part from its creation to its merge, and the merge result after', () => {
    const [l0, , mid] = counts([
      ['h', 'p_1_1_0', 0, minute(1), null, 0], ['h', 'p_1_1_0', 0, null, minute(3), 0],
      ['h', 'p_1_1_1', 2, minute(3), null, 0], ['h', 'p_1_1_1', -1, null, null, 1],
    ]);
    expect(l0).toEqual([0, 1, 1, 0, 0, 0, 0, 0, 0, 0]);
    expect(mid).toEqual([0, 0, 0, 1, 1, 1, 1, 1, 1, 1]);
  });

  it('counts parts older than the window from the first minute', () => {
    const [, , mid, big] = counts([['h', 'old_1', 2, null, minute(5), 0], ['h', 'old_2', 3, null, null, 1]]);
    expect(mid).toEqual([1, 1, 1, 1, 1, 0, 0, 0, 0, 0]);
    expect(big).toEqual(Array(10).fill(1));
  });

  it('leaves out a part whose removal is missing from part_log, and only that part', () => {
    const [l0] = counts([
      ['h', 'lost', 0, minute(2), null, 0],
      ['h', 'kept', 0, null, null, 1],
      ['h', 'merged', 0, minute(1), null, 0], ['h', 'merged', 0, null, minute(6), 0],
    ]);
    expect(l0).toEqual([1, 2, 2, 2, 2, 2, 1, 1, 1, 1]);
  });

  it('keeps counts flat through minutes with no events, such as an outage', () => {
    const [l0] = counts([['h', 'a', 0, minute(0), null, 0], ['h', 'a', 0, null, minute(8), 0], ['h', 'b', 0, minute(1), null, 1]]);
    expect(l0).toEqual([1, 2, 2, 2, 2, 2, 2, 2, 1, 1]);
  });

  it('counts the same part name on two hosts separately', () => {
    const [l0] = counts([['h1', 'p', 0, minute(0), null, 1], ['h2', 'p', 0, minute(4), null, 1]]);
    expect(l0).toEqual([1, 1, 1, 1, 2, 2, 2, 2, 2, 2]);
  });

  it('leaves out parts of unknown size', () => {
    const [l0] = counts([['h', 'unknown', -1, null, minute(4), 0]]);
    expect(l0).toEqual(Array(10).fill(0));
  });

  it('averages each minute over the seconds a part was active', () => {
    const [l0, small] = counts([
      ['h', 'a', 0, minute(2) + 15, null, 0], ['h', 'a', 0, null, minute(5) + 30, 0],
      ['h', 'brief', 1, minute(3) + 12, null, 0], ['h', 'brief', 1, null, minute(3) + 42, 0],
    ]);
    expect(l0).toEqual([0, 0, 0.75, 1, 1, 0.5, 0, 0, 0, 0]);
    expect(small).toEqual([0, 0, 0, 0.5, 0, 0, 0, 0, 0, 0]);
  });

  it('keeps the size groups at the second the total was highest and lowest in each minute', () => {
    const { history } = counts([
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
