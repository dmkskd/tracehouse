import { describe, expect, it } from 'vitest';
import type { QueryHistoryItem, RunningQuery } from '../../../stores/queryStore';
import {
  buildQueryActivityRecords,
  filterQueryActivityByCalls,
  queryActivityKey,
  querySelectionToSeries,
  sortQueryActivityRecords,
} from '../query-activity-model';

const running = (queryId: string, overrides: Partial<RunningQuery> = {}): RunningQuery => ({
  query_id: queryId,
  user: 'default',
  query: 'SELECT 1',
  query_kind: 'Select',
  elapsed_seconds: 2,
  memory_usage: 10,
  read_rows: 1,
  read_bytes: 8,
  total_rows_approx: 1,
  progress: 1,
  hostname: 'node-1',
  ...overrides,
});

const completed = (queryId: string): QueryHistoryItem => ({
  query_id: queryId,
  query_type: 'QueryFinish',
  query_kind: 'Select',
  query_start_time: '2026-07-26T00:00:00.000Z',
  query_duration_ms: 2500,
  read_rows: 1,
  read_bytes: 8,
  result_rows: 1,
  result_bytes: 8,
  memory_usage: 10,
  query: 'SELECT 1',
  exception: null,
  user: 'default',
  client_hostname: '',
  type: 'success',
  efficiency_score: null,
  hostname: 'node-1',
});

describe('query activity records', () => {
  it('uses hostname as part of the activity identity', () => {
    expect(queryActivityKey(running('same', { hostname: 'one' })))
      .not.toBe(queryActivityKey(running('same', { hostname: 'two' })));
  });

  it('merges live and completed queries into one activity list', () => {
    const records = buildQueryActivityRecords({
      live: [running('live')],
      recent: [completed('done')],
    }, {}, 5_000);

    expect(records.map(record => record.activitySource)).toEqual(['running', 'history']);
    expect(records[0]?.type).toBe('running');
    expect(records[0]?.query_start_time).toBe('1970-01-01T00:00:03.000Z');
  });

  it('hides live rows that started after the selected range ended', () => {
    const records = buildQueryActivityRecords({
      live: [running('live')],
      recent: [completed('done')],
    }, {
      status: ['running'],
      startTime: '2026-07-31T15:53:00.000Z',
      endTime: '2026-07-31T16:44:00.000Z',
    }, Date.parse('2026-07-31T16:53:00.000Z'));

    expect(records).toEqual([]);
  });

  it('keeps live rows for a relative range', () => {
    const records = buildQueryActivityRecords({
      live: [running('live')],
      recent: [],
    }, {
      status: ['running'],
      timeRange: '15 MINUTE',
    }, Date.parse('2026-07-31T16:53:00.000Z'));

    expect(records.map(record => record.query_id)).toEqual(['live']);
  });

  it('keeps a 30-minute live query that crossed a range ending 10 minutes ago', () => {
    const now = Date.parse('2026-07-31T16:53:00.000Z');
    const records = buildQueryActivityRecords({
      live: [running('spanning-live', { elapsed_seconds: 30 * 60 })],
      recent: [],
    }, {
      timeRange: 'CUSTOM:2026-07-31T15:53:00.000Z,2026-07-31T16:43:00.000Z',
    }, now);

    expect(records.map(record => record.query_id)).toEqual(['spanning-live']);
  });

  it('ORs values within categorical filters while ANDing across fields', () => {
    const records = buildQueryActivityRecords({
      live: [
        running('query-a', { user: 'alice', hostname: 'node-1', query_kind: 'Select' }),
        running('query-b', { user: 'bob', hostname: 'node-2', query_kind: 'Insert' }),
        running('query-c', { user: 'carol', hostname: 'node-1', query_kind: 'Select' }),
      ],
      recent: [],
    }, {
      queryId: ['query-a', 'query-b'],
      user: ['alice', 'bob'],
      hostname: ['node-1', 'node-2'],
      queryKind: ['Select', 'Insert'],
      status: ['running', 'error'],
    }, 5_000);

    expect(records.map(record => record.query_id)).toEqual(['query-a', 'query-b']);
  });

  it('matches running users exactly by user and by part of the name by userContains', () => {
    const live = { live: [running('query-a', { user: 'alice' }), running('query-b', { user: 'alice_admin' })], recent: [] };
    expect(buildQueryActivityRecords(live, { user: ['alice'] }, 5_000).map(r => r.query_id)).toEqual(['query-a']);
    expect(buildQueryActivityRecords(live, { userContains: ['ALICE'] }, 5_000).map(r => r.query_id)).toEqual(['query-a', 'query-b']);
  });

  it('combines selected running and terminal statuses', () => {
    const success = completed('success');
    const error = { ...completed('error'), type: 'error', exception: 'boom' };
    const snapshot = {
      live: [running('live')],
      recent: [success, error],
    };

    expect(buildQueryActivityRecords(snapshot, { status: ['running', 'error'] }, 5_000)
      .map(record => record.query_id)).toEqual(['live', 'error']);
    expect(buildQueryActivityRecords(snapshot, { status: ['success', 'error'] }, 5_000)
      .map(record => record.query_id)).toEqual(['success', 'error']);
  });

  it('filters terminal failures by ClickHouse exception code', () => {
    const unknownTable = {
      ...completed('unknown-table'),
      type: 'error',
      exception: 'Code: 60. UNKNOWN_TABLE',
      exception_code: 60,
    };
    const cancelled = {
      ...completed('cancelled'),
      type: 'error',
      exception: 'Code: 394. QUERY_WAS_CANCELLED',
      exception_code: 394,
    };

    const records = buildQueryActivityRecords({
      live: [running('live')],
      recent: [unknownTable, cancelled],
    }, {
      status: ['error'],
      exceptionCode: [394],
    }, 5_000);

    expect(records.map(record => record.query_id)).toEqual(['cancelled']);
  });

  it('pins live queries above newer completed rows and orders live by elapsed time', () => {
    const records = buildQueryActivityRecords({
      live: [
        running('short', { elapsed_seconds: 2 }),
        running('long', { elapsed_seconds: 20 }),
      ],
      recent: [completed('done')],
    }, {}, 30_000);

    expect(sortQueryActivityRecords(records, {
      field: 'query_start_time',
      direction: 'desc',
    }).map(record => record.query_id)).toEqual(['long', 'short', 'done']);
  });

  it('ranks live and completed rows as one list when sorting by duration', () => {
    const records = buildQueryActivityRecords({
      live: [running('quick', { elapsed_seconds: 0.003 })],
      recent: [{ ...completed('slow'), query_duration_ms: 40_000 }],
    }, {}, 30_000);

    expect(sortQueryActivityRecords(records, {
      field: 'query_duration_ms',
      direction: 'desc',
    }).map(record => record.query_id)).toEqual(['slow', 'quick']);
  });

  it('reverses pinned live rows when the start-time sort flips to ascending', () => {
    const records = buildQueryActivityRecords({
      live: [
        running('short', { elapsed_seconds: 2 }),
        running('long', { elapsed_seconds: 20 }),
      ],
      recent: [],
    }, {}, 30_000);

    expect(sortQueryActivityRecords(records, {
      field: 'query_start_time',
      direction: 'asc',
    }).map(record => record.query_id)).toEqual(['short', 'long']);
  });

  it('applies the limit after sorting so the top-ranked rows survive', () => {
    const records = buildQueryActivityRecords({
      live: [running('quick', { elapsed_seconds: 0.003 })],
      recent: [{ ...completed('slow'), query_duration_ms: 40_000 }],
    }, { limit: 1 }, 30_000, { field: 'query_duration_ms', direction: 'desc' });

    expect(records.map(record => record.query_id)).toEqual(['slow']);
  });

  it('never infers running state after a query leaves the live source', () => {
    const records = buildQueryActivityRecords({
      live: [],
      recent: [completed('done')],
    }, {}, 5_000);

    expect(records.map(record => record.activitySource)).toEqual(['history']);
  });

  it('treats limit as one cap across live and completed rows', () => {
    const records = buildQueryActivityRecords({
      live: [running('live-1'), running('live-2')],
      recent: [completed('done-1'), completed('done-2')],
    }, { limit: 3 }, 5_000);

    expect(records.map(record => record.query_id)).toEqual([
      'live-1',
      'live-2',
      'done-1',
    ]);
  });

  it('uses the explicit store source for running status and timeline conversion', () => {
    const live = querySelectionToSeries(running('live'), 'running', 5_000);
    const history = querySelectionToSeries(completed('done'), 'history', 5_000);

    expect(live).toMatchObject({
      query_id: 'live',
      is_running: true,
      status: 'Running',
      start_time: '1970-01-01T00:00:03.000Z',
      end_time: '1970-01-01T00:00:05.000Z',
    });
    expect(history).toMatchObject({
      query_id: 'done',
      is_running: false,
      status: 'QueryFinish',
    });
  });

  it('preserves the exact ClickHouse exception type for query details', () => {
    const beforeStart = {
      ...completed('failed'),
      query_type: 'ExceptionBeforeStart',
      type: 'error',
      exception: 'Code: 60. Unknown table',
    };

    expect(querySelectionToSeries(beforeStart, 'history', 5_000))
      .toMatchObject({
        query_id: 'failed',
        status: 'ExceptionBeforeStart',
        exception: 'Code: 60. Unknown table',
      });
  });
});

describe('sorting by the added columns', () => {
  const row = (queryId: string, overrides: Partial<QueryHistoryItem>) => ({
    ...completed(queryId),
    activityKey: queryId,
    activitySource: 'history' as const,
    ...overrides,
  });
  const ids = (rows: { query_id: string }[]) => rows.map(r => r.query_id);

  it('orders status as running, error, success when descending', () => {
    const rows = [
      row('ok', {}),
      row('err', { exception: 'Code: 60', type: 'error' }),
      { ...row('live', { type: 'running' }), activitySource: 'running' as const },
    ];
    expect(ids(sortQueryActivityRecords(rows, { field: 'status', direction: 'desc' }))).toEqual(['live', 'err', 'ok']);
  });

  it('orders by calls of the normalized query, rows without a trend last', () => {
    const rows = [
      row('few', { normalized_query_hash: '1' }),
      row('none', {}),
      row('many', { normalized_query_hash: '2' }),
    ];
    const calls = (hash: string | undefined) => ({ '1': 3, '2': 40 } as Record<string, number>)[hash ?? ''];
    expect(ids(sortQueryActivityRecords(rows, { field: 'calls', direction: 'desc' }, calls))).toEqual(['many', 'few', 'none']);
  });

  it('orders text columns case-insensitively', () => {
    const rows = [row('b', { user: 'bob' }), row('a', { user: 'Alice' }), row('c', { user: 'carol' })];
    expect(ids(sortQueryActivityRecords(rows, { field: 'user', direction: 'asc' }))).toEqual(['a', 'b', 'c']);
  });

  it('orders by CPU time', () => {
    const rows = [row('low', { cpu_time_us: 10 }), row('high', { cpu_time_us: 900 })];
    expect(ids(sortQueryActivityRecords(rows, { field: 'cpu_time_us', direction: 'desc' }))).toEqual(['high', 'low']);
  });
});

it('applies Calls to live and completed counts before the display limit', () => {
  const activity = buildQueryActivityRecords({
    live: [
      running('no-match', { normalized_query_hash: '1' }),
      running('live-frequent', { normalized_query_hash: '2' }),
      running('unknown'),
    ],
    recent: [{ ...completed('done'), calls: 3 }],
  }, {}, 5_000);
  const trends = {
    start_time: '2026-07-26T00:00:00Z', end_time: '2026-07-26T01:00:00Z', bucket_seconds: 60,
    trends: { '2': { normalized_query_hash: '2', calls: 5, p50_ms: 1, p95_ms: 1, p99_ms: 1, spread: 1, buckets: [] } },
  };
  const sort = { field: 'calls', direction: 'desc' } as const;
  const result = filterQueryActivityByCalls(activity, { minCalls: 3, limit: 1 }, sort, trends);
  expect(result.map(row => [row.query_id, row.calls])).toEqual([['live-frequent', 5]]);
  expect(filterQueryActivityByCalls(activity, { maxCalls: 0 }, sort, trends).map(row => row.query_id)).toEqual(['no-match']);
  expect(filterQueryActivityByCalls(activity, { minCalls: 3 }, sort, null).map(row => row.query_id)).toEqual(['done']);
});
