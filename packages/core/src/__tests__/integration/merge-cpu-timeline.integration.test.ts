/**
 * Runs GET_MERGE_CPU_TIMELINE(_HOST) against a real ClickHouse with a
 * system.trace_log-shaped fixture in place of the table.
 */

import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildQuery, eventDateBound } from '../../queries/builder.js';
import { GET_MERGE_CPU_TIMELINE, GET_MERGE_CPU_TIMELINE_HOST } from '../../queries/merge-queries.js';
import { mapMergeCpuBucket } from '../../mappers/merge-mappers.js';
import { startClickHouse, stopClickHouse, type TestClickHouseContext } from './setup/clickhouse-container.js';

const QID = 'u-1::202612_1_10_2';
// Attempt: 2026-12-10 10:00:00 → 10:00:20 (20 s). CPU total 3 s.
const ATTEMPT_END = '2026-12-10 10:00:20.000000';

/** trace_log rows: (offset seconds from 10:00:00, trace_type, query_id) */
function traceLogFixture(rows: Array<[number, string, string]>): string {
  const values = rows
    .map(([off, type, qid]) => `(toDateTime64('2026-12-10 10:00:00', 6, 'UTC') + toIntervalMicrosecond(${Math.round(off * 1e6)}), '${type}', '${qid}')`)
    .join(', ');
  return `(SELECT toDate(ts) AS event_date, ts AS event_time_microseconds, trace_type, query_id
    FROM values('ts DateTime64(6, \\'UTC\\'), trace_type String, query_id String', ${values}))`;
}

describe('GET_MERGE_CPU_TIMELINE', { tags: ['observability'] }, () => {
  let ctx: TestClickHouseContext;
  beforeAll(async () => { ctx = await startClickHouse(); }, 120_000);
  afterAll(async () => { if (ctx) await stopClickHouse(ctx); });

  const rows: Array<[number, string, string]> = [
    // 30 CPU samples in the attempt: 10 in the first 2 s, 20 spread over the rest
    ...Array.from({ length: 10 }, (_, i): [number, string, string] => [0.1 + i * 0.15, 'CPU', QID]),
    ...Array.from({ length: 20 }, (_, i): [number, string, string] => [2.5 + i * 0.85, 'CPU', QID]),
    // An earlier failed attempt with the same query_id, outside the window
    [-30, 'CPU', QID], [-29, 'CPU', QID],
    // Wall-clock samples and another merge
    [1, 'Real', QID], [1, 'CPU', 'u-1::other_part'],
  ];

  async function run(template: string, extra: Record<string, string> = {}) {
    const sql = buildQuery(template.replace('{event_date_bound}', eventDateBound('2026-12-10')), {
      query_id: QID, attempt_end: ATTEMPT_END, attempt_duration_ms: 20_000, cpu_us: 3_000_000, ...extra,
    }).replace('{{cluster_aware:system.trace_log}}', traceLogFixture(rows));
    return (await ctx.rawAdapter.executeQuery<Record<string, unknown>>(sql)).map(mapMergeCpuBucket);
  }

  it('buckets the attempt samples and scales them to the part_log total', async () => {
    const buckets = await run(GET_MERGE_CPU_TIMELINE);
    // 30 samples → bucket = max(1, 20/60, 20*10/30) = 6.67 s → 3 buckets, last absorbs the remainder
    expect(buckets).toHaveLength(3);
    expect(buckets.every(b => b.total_samples === 30)).toBe(true);
    expect(buckets.reduce((a, b) => a + b.samples, 0)).toBe(30);
    const cpuSeconds = buckets.reduce((a, b) => a + b.cores * b.width_s, 0);
    expect(cpuSeconds).toBeCloseTo(3, 6);
    expect(buckets[0].t_start).toBe(0);
    const last = buckets[buckets.length - 1];
    expect(last.t_start + last.width_s).toBeCloseTo(20, 6);
    expect(buckets[0].avg_cores).toBeCloseTo(0.15, 6);
  });

  it('filters by host', async () => {
    const [{ h }] = await ctx.rawAdapter.executeQuery<{ h: string }>('SELECT hostName() AS h');
    expect((await run(GET_MERGE_CPU_TIMELINE_HOST, { hostname: h }))[0].total_samples).toBe(30);
    expect((await run(GET_MERGE_CPU_TIMELINE_HOST, { hostname: 'not-this-host' }))[0].total_samples).toBe(0);
  });

  it('returns one empty bucket when trace_log has no samples', async () => {
    const buckets = await run(GET_MERGE_CPU_TIMELINE, { query_id: 'u-1::missing' });
    expect(buckets).toHaveLength(1);
    expect(buckets[0]).toMatchObject({ samples: 0, total_samples: 0, cores: 0 });
    expect(buckets[0].avg_cores).toBeCloseTo(0.15, 6);
  });
});
