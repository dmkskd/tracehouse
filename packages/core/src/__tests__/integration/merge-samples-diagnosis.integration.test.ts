/**
 * Runs GET_MERGE_SAMPLES_DIAGNOSIS against a real ClickHouse with a
 * tracehouse.merges_history-shaped fixture, then explains it.
 */

import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { buildQuery } from '../../queries/builder.js';
import { GET_MERGE_SAMPLES_DIAGNOSIS } from '../../queries/merge-queries.js';
import { mapMergeSamplesDiagnosis } from '../../mappers/merge-mappers.js';
import { explainMissingMergeSamples } from '../../utils/merge-samples-diagnosis.js';
import { startClickHouse, stopClickHouse, type TestClickHouseContext } from './setup/clickhouse-container.js';

/** rows: (stored hostname, seconds after 10:00:00, result_part_name) */
function samplesFixture(rows: Array<[string, number, string]>): string {
  const values = rows
    .map(([host, off, part]) => `('${host}', toDateTime64('2026-12-10 10:00:00', 3, 'UTC') + toIntervalMillisecond(${Math.round(off * 1000)}), 'db', 'events', '${part}')`)
    .join(', ');
  return `(SELECT * FROM values('hostname String, sample_time DateTime64(3, \\'UTC\\'), database String, table String, result_part_name String', ${values}))`;
}

describe('GET_MERGE_SAMPLES_DIAGNOSIS', { tags: ['merge-engine'] }, () => {
  let ctx: TestClickHouseContext;
  let host: string;
  beforeAll(async () => {
    ctx = await startClickHouse();
    [{ host }] = await ctx.rawAdapter.executeQuery<{ host: string }>('SELECT hostName() AS host');
  }, 120_000);
  afterAll(async () => { if (ctx) await stopClickHouse(ctx); });

  async function diagnose(rows: Array<[string, number, string]>, attemptEnd: string, durationMs: number) {
    const sql = buildQuery(GET_MERGE_SAMPLES_DIAGNOSIS, {
      database: 'db', table: 'events', part_name: 'p_1_9_1', hostname: host,
      attempt_end: attemptEnd, attempt_duration_ms: durationMs,
    }).replace('{{cluster_aware:tracehouse.merges_history}}', samplesFixture(rows));
    const [row] = await ctx.rawAdapter.executeQuery<Record<string, unknown>>(sql);
    const diag = mapMergeSamplesDiagnosis(row);
    return { diag, explained: explainMissingMergeSamples(diag, { hostname: host, attemptEnd, durationMs }) };
  }

  // Sampler ticks every 1 s on the current host name from 10:05 on
  const ticks = Array.from({ length: 30 }, (_, i): [string, number, string] => ['', 300 + i, 'other_part']);

  it('finds samples this node recorded under its previous hostname', async () => {
    const rows: Array<[string, number, string]> = [
      ...ticks.map(([, off, part]): [string, number, string] => [host, off, part]),
      ['old-container-id', 10, 'p_1_9_1'], ['old-container-id', 11, 'p_1_9_1'],
    ];
    const { diag, explained } = await diagnose(rows, '2026-12-10 10:00:12.000', 5000);
    expect(diag.renamed_hosts).toEqual(['old-container-id']);
    expect(explained).toMatchObject({ kind: 'host-renamed', recordedHost: 'old-container-id' });
  });

  it('measures the sampler interval and spots merges between samples', async () => {
    const rows = ticks.map(([, off, part]): [string, number, string] => [host, off, part]);
    const { diag, explained } = await diagnose(rows, '2026-12-10 10:05:10.500', 400);
    expect(diag.sample_interval_s).toBeCloseTo(1, 3);
    expect(diag.host_samples_during).toBe(0);
    expect(explained.kind).toBe('between-samples');
  });

  it('reports merges older than the oldest kept sample', async () => {
    const rows = ticks.map(([, off, part]): [string, number, string] => [host, off, part]);
    const { diag, explained } = await diagnose(rows, '2026-12-10 10:01:00.000', 20_000);
    expect(diag.host_oldest_sample).toBe('2026-12-10 10:05:00.000');
    expect(explained.kind).toBe('not-retained');
  });
});
