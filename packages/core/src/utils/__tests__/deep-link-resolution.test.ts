import { describe, it, expect, vi, afterEach } from 'vitest';
import { resolveDeepLink, describeLinkStatus, buildMergeLinkUrl, buildQueryLinkUrl, buildPartFlowLinkUrl } from '../deep-link-resolution.js';
import { logicalTables } from '../../services/part-flow/topology.js';
import type { LinkStatus } from '../../services/link-resolver.js';

afterEach(() => {
  vi.useRealTimers();
});

function run(fetchResults: Array<string | null>, statuses: LinkStatus[], signal = new AbortController().signal) {
  const seen: Array<LinkStatus | null> = [];
  let fetchCall = 0;
  let diagnoseCall = 0;
  const promise = resolveDeepLink<string>({
    fetch: async () => fetchResults[Math.min(fetchCall++, fetchResults.length - 1)],
    diagnose: async () => statuses[Math.min(diagnoseCall++, statuses.length - 1)],
    onStatus: s => seen.push(s),
    signal,
    pollIntervalMs: 1_000,
    pendingFlushWindowMs: 5_000,
  });
  return { promise, seen };
}

describe('resolveDeepLink', () => {
  it('polls through running and pending flush, then returns the record', async () => {
    vi.useFakeTimers();
    const { promise, seen } = run(
      [null, null, 'record'],
      [{ state: 'running', hostname: 'h1', elapsedSec: 3 }, { state: 'not_found' }],
    );
    await vi.runAllTimersAsync();
    expect(await promise).toBe('record');
    // not_found right after running means it just finished: reported as pending flush.
    expect(seen.map(s => s?.state ?? null)).toEqual(['running', 'pending_flush', null]);
  });

  it('gives up on pending flush after the window', async () => {
    vi.useFakeTimers();
    const { promise, seen } = run([null], [{ state: 'pending_flush' }]);
    await vi.runAllTimersAsync();
    expect(await promise).toBeNull();
    expect(seen.at(-1)).toEqual({ state: 'not_found' });
    expect(seen.filter(s => s?.state === 'pending_flush')).toHaveLength(5);
  });

  it('stops polling when aborted', async () => {
    vi.useFakeTimers();
    const controller = new AbortController();
    const { promise, seen } = run([null], [{ state: 'running', hostname: 'h1', elapsedSec: 1 }], controller.signal);
    await vi.advanceTimersByTimeAsync(2_500);
    controller.abort();
    expect(await promise).toBeNull();
    const count = seen.length;
    await vi.advanceTimersByTimeAsync(10_000);
    expect(seen).toHaveLength(count);
  });
});

describe('describeLinkStatus', () => {
  it('formats long elapsed times as hours and minutes', () => {
    expect(describeLinkStatus('merge', 'db.t part', { state: 'running', hostname: 'h1', elapsedSec: 10435, progress: 0.238 }))
      .toBe('Merge still running on h1 · 24% · 2h 53m. Details open when it finishes.');
  });
});

it('carries the overview attempt start and replica in merge links', () => {
  const params = new URL(buildMergeLinkUrl('db', 'tbl', 'part', 'node-1', 123456), 'https://tracehouse.local').searchParams;
  expect(params.get('md_host')).toBe('node-1');
  expect(params.get('md_start')).toBe('123456');
});

it('opens query links on the requested detail tab', () => {
  const params = new URL(buildQueryLinkUrl('q-1', null, 'xray'), 'https://tracehouse.local').searchParams;
  expect(Object.fromEntries(params)).toEqual({ qd_id: 'q-1', qd_tab: 'xray' });
});

it('opens Part flow on the table Part flow lists under the same key, including names with dots and quotes', () => {
  const [entry] = logicalTables([{ host: 'h', database: 'my.db', table: "ev'ents.v2", uuid: 'u', engine: 'MergeTree', definition: '' }]);
  const url = new URL(buildPartFlowLinkUrl({ database: 'my.db', table: "ev'ents.v2", partition: "('2026-12', 3)" }), 'https://tracehouse.local');
  expect(url.pathname).toBe('/merges');
  expect(url.searchParams.get('tab')).toBe('partflow');
  expect(url.searchParams.get('pf_table')).toBe(entry.key);
  expect(url.searchParams.get('pf_partition')).toBe("('2026-12', 3)");
  expect(new URL(buildPartFlowLinkUrl({ database: 'a', table: 'b' }), 'https://tracehouse.local').searchParams.has('pf_partition')).toBe(false);
  // All tables: no table; the default time range is left out.
  expect(buildPartFlowLinkUrl({ range: '1 HOUR' })).toBe('/merges?tab=partflow');
  expect(buildPartFlowLinkUrl({ range: '3 HOUR' })).toBe('/merges?tab=partflow&pf_range=3+HOUR');
});
