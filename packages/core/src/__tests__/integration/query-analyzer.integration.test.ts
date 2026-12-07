/**
 * Integration tests for QueryAnalyzer against a real ClickHouse instance.
 *
 * Runs queries to populate system.processes and system.query_log,
 * then validates QueryAnalyzer methods return correct results.
 */

import { describe, it, expect, beforeAll, afterAll, vi } from 'vitest';
import { startClickHouse, stopClickHouse, type TestClickHouseContext } from './setup/clickhouse-container.js';
import { QueryAnalyzer } from '../../services/query-analyzer.js';
import { MonitoringCapabilitiesService } from '../../services/monitoring-capabilities.js';
import { processorProfileCompatibilityFromMonitoringCapabilities } from '../../services/distributed-query-topology.js';
import { tagQuery } from '../../queries/builder.js';
import { durationPercentiles } from '../../utils/latency.js';
import { sourceTag, TAB_INTERNAL } from '../../queries/source-tags.js';
import type {
  IClickHouseAdapter,
  QueryExecutionOptions,
  TaggedQuery,
} from '../../adapters/types.js';

const CONTAINER_TIMEOUT = 120_000;
const q = (sql: string) => tagQuery(sql, sourceTag(TAB_INTERNAL, 'queryAnalyzerIntegration'));

class RecordingAdapter implements IClickHouseAdapter {
  readonly supportsExplicitQueryId?: boolean;
  readonly queries: string[] = [];

  constructor(private readonly delegate: IClickHouseAdapter) {
    this.supportsExplicitQueryId = delegate.supportsExplicitQueryId;
  }

  async executeQuery<T extends Record<string, unknown>>(
    sql: TaggedQuery,
    options?: QueryExecutionOptions,
  ): Promise<T[]> {
    this.queries.push(sql);
    return this.delegate.executeQuery<T>(sql, options);
  }
}

describe('QueryAnalyzer integration', { tags: ['query-analysis'] }, () => {
  let ctx: TestClickHouseContext;
  let analyzer: QueryAnalyzer;

  beforeAll(async () => {
    ctx = await startClickHouse();
    analyzer = new QueryAnalyzer(ctx.adapter);

    // Generate query_log entries by running some queries
    await ctx.client.command({ query: 'CREATE DATABASE IF NOT EXISTS qa_test' });
    await ctx.client.command({
      query: `
        CREATE TABLE IF NOT EXISTS qa_test.data (
          id UInt64, value Float64
        ) ENGINE = MergeTree() ORDER BY id
      `,
    });
    await ctx.client.command({
      query: `INSERT INTO qa_test.data SELECT number, rand() FROM numbers(10000)`,
    });
    // Run a SELECT to generate a QueryFinish entry
    await ctx.adapter.executeQuery(q('SELECT count() FROM qa_test.data'));
    // Materialize processors_profile_log on stock images so this suite
    // exercises the legacy/full schema branch, not only table absence.
    await ctx.adapter.executeQuery(q(`
      SELECT sum(number)
      FROM numbers(1000)
      SETTINGS log_processors_profiles = 1
    `));
    // Run a query that will fail to generate an ExceptionWhileProcessing entry
    try {
      await ctx.adapter.executeQuery(q('SELECT nonexistent_column FROM qa_test.data'));
    } catch { /* expected */ }

    await ctx.client.command({ query: 'SYSTEM FLUSH LOGS' });
  }, CONTAINER_TIMEOUT);

  afterAll(async () => {
    if (ctx) {
      await ctx.client.command({ query: 'DROP DATABASE IF EXISTS qa_test' });
      await stopClickHouse(ctx);
    }
  }, 30_000);

  describe('getRunningQueries', () => {
    it('returns an array (may be empty if no long queries)', async () => {
      const queries = await analyzer.getRunningQueries();
      expect(Array.isArray(queries)).toBe(true);
      // Our own query should appear briefly, but it may have finished
      // The important thing is the SQL is valid and returns the right shape
    });

    it('returned items have expected shape when present', async () => {
      const queries = await analyzer.getRunningQueries();
      if (queries.length > 0) {
        const q = queries[0];
        expect(q).toHaveProperty('query_id');
        expect(q).toHaveProperty('user');
        expect(q).toHaveProperty('query');
        expect(q).toHaveProperty('elapsed_seconds');
        expect(q).toHaveProperty('memory_usage');
      }
    });

    it('returns normalized_query_hash for a running query when the capability is available', async () => {
      const capabilities = await new MonitoringCapabilitiesService(ctx.adapter).probe();
      const hasHash = capabilities.capabilities.find(c => c.id === 'processes_normalized_query_hash')?.available === true;

      const marker = 'running_hash_probe';
      const running = ctx.adapter.executeQuery(q(
        `SELECT sleepEachRow(0.5), '${marker}' FROM numbers(6) SETTINGS max_block_size = 1`,
      ));
      try {
        await vi.waitFor(async () => {
          const rows = await analyzer.getRunningQueries(undefined, { normalizedQueryHash: hasHash });
          const probe = rows.find(r => r.query.includes(marker) && !r.query.includes('system.processes'));
          expect(probe).toBeDefined();
          if (hasHash) expect(probe!.normalized_query_hash).toMatch(/^\d+$/);
          else expect(probe!.normalized_query_hash).toBeUndefined();
        }, { timeout: 2500, interval: 100 });

        // Without the capability the same SQL still runs and leaves the hash out.
        const withoutHash = await analyzer.getRunningQueries(undefined, { normalizedQueryHash: false });
        expect(withoutHash.every(r => r.normalized_query_hash === undefined)).toBe(true);
      } finally {
        await running;
      }
    });
  });

  describe('getQueryHistory', () => {
    it('returns finished queries from query_log', async () => {
      const now = new Date();
      const oneHourAgo = new Date(now.getTime() - 3600_000);

      const history = await analyzer.getQueryHistory({
        start_date: oneHourAgo.toISOString().split('T')[0],
        start_time: oneHourAgo.toISOString(),
        end_time: now.toISOString(),
        limit: 50,
      });

      expect(history.length).toBeGreaterThan(0);
    });

    it('returned items have expected shape', async () => {
      const now = new Date();
      const oneHourAgo = new Date(now.getTime() - 3600_000);

      const history = await analyzer.getQueryHistory({
        start_date: oneHourAgo.toISOString().split('T')[0],
        start_time: oneHourAgo.toISOString(),
        end_time: now.toISOString(),
        limit: 10,
      });

      expect(history.length).toBeGreaterThan(0);
      const item = history[0];
      expect(item).toHaveProperty('query_id');
      expect(item).toHaveProperty('query_duration_ms');
      expect(item).toHaveProperty('read_rows');
      expect(item).toHaveProperty('memory_usage');
      expect(item).toHaveProperty('query');
      expect(item).toHaveProperty('user');
    });

    it('respects limit parameter', async () => {
      const now = new Date();
      const oneHourAgo = new Date(now.getTime() - 3600_000);

      const history = await analyzer.getQueryHistory({
        start_date: oneHourAgo.toISOString().split('T')[0],
        start_time: oneHourAgo.toISOString(),
        end_time: now.toISOString(),
        limit: 2,
      });

      expect(history.length).toBeLessThanOrEqual(2);
    });

    it('returns empty for future time range', async () => {
      const history = await analyzer.getQueryHistory({
        start_date: '2099-01-01',
        start_time: '2099-01-01T00:00:00Z',
        end_time: '2099-01-02T00:00:00Z',
      });

      expect(history).toEqual([]);
    });

    it('orders before the limit, so the slowest query survives even when it is not among the latest', async () => {
      const marker = `order_probe_${Date.now()}`;
      const from = new Date(Date.now() - 60_000);
      await ctx.adapter.executeQuery(q(`SELECT sleep(0.3), '${marker}'`));
      for (let i = 0; i < 3; i++) {
        await ctx.adapter.executeQuery(q(`SELECT ${i}, '${marker}'`));
      }
      await ctx.client.command({ query: 'SYSTEM FLUSH LOGS' });

      const window = {
        start_date: from.toISOString().split('T')[0]!,
        start_time: from.toISOString(),
        end_time: new Date(Date.now() + 60_000).toISOString(),
        limit: 2,
        query_text: marker,
        query_kind: 'Select',
      };
      const latest = await analyzer.getQueryHistory(window);
      const slowest = await analyzer.getQueryHistory({ ...window, order_by: 'query_duration_ms', order_dir: 'desc' });

      expect(latest.some(row => row.query.includes('sleep(0.3)'))).toBe(false);
      expect(slowest[0]?.query).toContain('sleep(0.3)');
    });

    it('orders by CPU, status, kind, user and server before the limit', async () => {
      const marker = 'order_by_columns_probe';
      await ctx.adapter.executeQuery(q(`SELECT sum(sqrt(number)), '${marker}' FROM numbers(3000000)`));
      await ctx.adapter.executeQuery(q(`SELECT 1, '${marker}'`));
      await ctx.adapter.executeQuery(q(`SELECT throwIf(1), '${marker}'`)).catch(() => undefined);
      await ctx.client.command({ query: 'SYSTEM FLUSH LOGS' });

      const from = new Date(Date.now() - 3600_000);
      const window = {
        start_date: from.toISOString().split('T')[0]!,
        start_time: from.toISOString(),
        end_time: new Date(Date.now() + 60_000).toISOString(),
        limit: 1,
        query_text: marker,
      };
      const topCpu = await analyzer.getQueryHistory({ ...window, order_by: 'cpu_time_us', order_dir: 'desc' });
      expect(topCpu[0]?.query).toContain('numbers(3000000)');
      const topStatus = await analyzer.getQueryHistory({ ...window, order_by: 'status', order_dir: 'desc' });
      expect(topStatus[0]?.exception).toBeTruthy();
      for (const order_by of ['query_kind', 'user', 'hostname']) {
        const rows = await analyzer.getQueryHistory({ ...window, order_by, order_dir: 'asc' });
        expect(rows).toHaveLength(1);
      }
    });
  });

  describe('column filters', () => {
    it('filters by duration and CPU ranges and by part of the user name', async () => {
      const marker = 'column_filter_probe';
      await ctx.adapter.executeQuery(q(`SELECT sum(sqrt(number)), '${marker}' FROM numbers(3000000)`));
      await ctx.adapter.executeQuery(q(`SELECT 1, '${marker}'`));
      await ctx.client.command({ query: 'SYSTEM FLUSH LOGS' });

      const from = new Date(Date.now() - 3600_000);
      const window = {
        start_date: from.toISOString().split('T')[0]!,
        start_time: from.toISOString(),
        end_time: new Date(Date.now() + 60_000).toISOString(),
        limit: 50,
        query_text: marker,
      };
      const all = (await analyzer.getQueryHistory(window)).filter(r => r.query.includes(marker) && !r.query.includes('system.query_log'));
      const heavy = all.find(r => r.query.includes('numbers(3000000)'))!;
      const light = all.find(r => r.query.includes('SELECT 1,'))!;

      const cpuAbove = await analyzer.getQueryHistory({ ...window, min_cpu_us: (light.cpu_time_us ?? 0) + 1 });
      expect(cpuAbove.some(r => r.query_id === heavy.query_id)).toBe(true);
      expect(cpuAbove.some(r => r.query_id === light.query_id)).toBe(false);

      const cpuBelow = await analyzer.getQueryHistory({ ...window, max_cpu_us: (heavy.cpu_time_us ?? 0) - 1 });
      expect(cpuBelow.some(r => r.query_id === heavy.query_id)).toBe(false);

      const shortOnes = await analyzer.getQueryHistory({ ...window, max_duration_ms: heavy.query_duration_ms - 1 });
      expect(shortOnes.some(r => r.query_id === heavy.query_id)).toBe(false);

      const byUserPart = await analyzer.getQueryHistory({ ...window, user_contains: [heavy.user.slice(1, 4).toUpperCase()] });
      expect(byUserPart.some(r => r.query_id === heavy.query_id)).toBe(true);
      // The exact user filter does not match a part of the name.
      const exactPart = await analyzer.getQueryHistory({ ...window, user: [heavy.user.slice(1, 4)] });
      expect(exactPart.some(r => r.query_id === heavy.query_id)).toBe(false);
    });
    it('filters Calls before the result limit and counts matching executions outside the row filters', async () => {
      const run = String(Date.now());
      const started = new Date(Date.now() - 2000);
      const base = `calls-filter-${run}`;
      const visible = `${base}-visible`;
      const latest = `${base}-latest`;
      for (const queryId of [visible, `${base}-hidden-1`, `${base}-hidden-2`]) {
        await ctx.adapter.executeQuery(q('SELECT sum(id), anyHeavy(id), uniqUpTo(12)(id) FROM qa_test.data'), { queryId });
      }
      await ctx.adapter.executeQuery(q('SELECT min(id), max(id), sumWithOverflow(id) FROM qa_test.data'), { queryId: latest });
      await ctx.client.command({ query: 'SYSTEM FLUSH LOGS' });
      const options = {
        start_date: started.toISOString().slice(0, 10),
        start_time: started.toISOString(),
        end_time: new Date(Date.now() + 2000).toISOString(),
        query_id: [visible, latest],
        order_by: 'query_start_time',
        order_dir: 'desc' as const,
        limit: 1,
      };
      expect((await analyzer.getQueryHistory(options))[0]?.query_id).toBe(latest);
      const [frequent] = await analyzer.getQueryHistory({ ...options, min_calls: 3, max_calls: 3 });
      expect(frequent).toMatchObject({ query_id: visible, calls: 3 });
      const [infrequent] = await analyzer.getQueryHistory({ ...options, max_calls: 1 });
      expect(infrequent).toMatchObject({ query_id: latest, calls: 1 });
      const trends = await analyzer.getQueryLatencyTrends([frequent.normalized_query_hash!], options.start_time, options.end_time);
      expect(trends.trends[frequent.normalized_query_hash!]?.calls).toBe(frequent.calls);
    });

  });

  describe('getQueryLatencyTrends', () => {
    it('returns the duration trend of a pattern listed by getQueryHistory', async () => {
      const marker = 'latency_trend_probe';
      for (let i = 0; i < 5; i++) {
        await ctx.adapter.executeQuery(q(`SELECT sum(id), '${marker}' FROM qa_test.data WHERE id > ${i}`));
      }
      await ctx.client.command({ query: 'SYSTEM FLUSH LOGS' });

      const end = new Date(Date.now() + 60_000);
      const start = new Date(end.getTime() - 3600_000);
      const history = await analyzer.getQueryHistory({
        start_date: start.toISOString().split('T')[0]!,
        start_time: start.toISOString(),
        end_time: end.toISOString(),
        query_text: marker,
        limit: 10,
      });
      const hash = history.find(h => h.query.includes('WHERE id >'))?.normalized_query_hash;
      expect(hash).toMatch(/^\d+$/);

      const result = await analyzer.getQueryLatencyTrends([hash!], start.toISOString(), end.toISOString());
      const trend = result.trends[hash!];
      expect(result.bucket_seconds).toBe(60);
      expect(trend.calls).toBe(5);
      expect(trend.buckets.reduce((sum, b) => sum + b.calls, 0)).toBe(5);
      expect(trend.p50_ms).toBeLessThanOrEqual(trend.p95_ms);
      expect(trend.p95_ms).toBeLessThanOrEqual(trend.p99_ms);

      const durations = history.filter(h => h.query.includes('WHERE id >')).map(h => h.query_duration_ms).sort((a, b) => a - b);
      expect(trend.p99_ms).toBeLessThanOrEqual(durations[durations.length - 1]!);
      expect(trend.p50_ms).toBeGreaterThanOrEqual(durations[0]!);
    });
  });

  describe('CPU time', () => {
    it('is the same in the query list and the History tab, matched by normalized or exact hash', async () => {
      const marker = 'cpu_time_probe';
      await ctx.adapter.executeQuery(q(`SELECT sum(sqrt(number)), '${marker}' FROM numbers(2000000)`));
      await ctx.client.command({ query: 'SYSTEM FLUSH LOGS' });

      const end = new Date(Date.now() + 60_000);
      const start = new Date(end.getTime() - 3600_000);
      const history = await analyzer.getQueryHistory({
        start_date: start.toISOString().split('T')[0]!,
        start_time: start.toISOString(),
        end_time: end.toISOString(),
        query_text: marker,
        limit: 10,
      });
      const row = history.find(h => h.query.includes('sqrt(number)'))!;
      expect(row.cpu_time_us).toBeGreaterThan(0);

      const [hashRow] = await ctx.adapter.executeQuery<{ exact_hash: string }>(q(
        `SELECT toString(sipHash64(query)) AS exact_hash FROM system.query_log
         WHERE query_id = '${row.query_id}' AND type = 'QueryFinish' LIMIT 1`,
      ));
      const normalized = await analyzer.getSimilarQueries(row.normalized_query_hash!, 50, 'normalized');
      const exact = await analyzer.getSimilarQueries(hashRow!.exact_hash, 50, 'exact');
      for (const similar of [normalized, exact]) {
        const match = similar.find(s => s.query_id === row.query_id);
        expect(Number(match?.cpu_time_us)).toBe(row.cpu_time_us);
      }
    });
  });

  describe('getSimilarQueryStats', () => {
    it('summarises exactly the runs History lists, and a zoomed window of them', async () => {
      const marker = 'similar_stats_probe';
      for (let i = 0; i < 8; i++) {
        await ctx.adapter.executeQuery(q(`SELECT sum(sqrt(number)), '${marker}' FROM numbers(${(i + 1) * 200000})`));
      }
      await ctx.adapter.executeQuery(q(`SELECT throwIf(number = 5), '${marker}' FROM numbers(10)`)).catch(() => undefined);
      await ctx.client.command({ query: 'SYSTEM FLUSH LOGS' });

      const from = new Date(Date.now() - 3600_000);
      const listed = await analyzer.getQueryHistory({
        start_date: from.toISOString().split('T')[0]!,
        start_time: from.toISOString(),
        end_time: new Date(Date.now() + 60_000).toISOString(),
        query_text: marker,
        limit: 20,
      });
      const hash = listed.find(r => r.query.includes('sqrt(number)'))!.normalized_query_hash!;

      const runs = await analyzer.getSimilarQueries(hash, 6, 'normalized');
      const stats = await analyzer.getSimilarQueryStats(hash, 6, 'normalized');
      const durations = runs.map(r => Number(r.query_duration_ms));
      const expected = durationPercentiles(durations);
      expect(stats.executions).toBe(runs.length);
      expect(stats.duration.p50).toBeCloseTo(expected.p50_ms, 6);
      expect(stats.duration.p95).toBeCloseTo(expected.p95_ms, 6);
      expect(stats.duration.p99).toBeCloseTo(expected.p99_ms, 6);
      expect(stats.avg_duration_ms).toBeCloseTo(durations.reduce((a, b) => a + b, 0) / durations.length, 6);
      expect(stats.errors).toBe(runs.filter(r => Number(r.exception_code) !== 0).length);
      const cpu = runs.map(r => Number(r.cpu_time_us));
      const cpuMean = cpu.reduce((a, b) => a + b, 0) / cpu.length;
      expect(stats.avg_cpu_us).toBeCloseTo(cpuMean, 3);
      expect(stats.stddev_cpu_us).toBeCloseTo(Math.sqrt(cpu.reduce((a, b) => a + (b - cpuMean) ** 2, 0) / cpu.length), 3);

      const times = runs.map(r => Date.parse(r.query_start_time)).sort((a, b) => a - b);
      const window = { startMs: times[1]!, endMs: times[3]! };
      const zoomed = await analyzer.getSimilarQueryStats(hash, 6, 'normalized', window);
      expect(zoomed.executions).toBe(runs.filter(r => {
        const t = Date.parse(r.query_start_time);
        return t >= window.startMs && t <= window.endMs;
      }).length);
    });
  });

  describe('killQuery', () => {
    it('does not throw for a non-existent query id', async () => {
      // KILL QUERY WHERE query_id = '...' is a no-op if no match — should not throw
      await expect(analyzer.killQuery('nonexistent-query-id-xyz')).resolves.not.toThrow();
    });
  });

  describe('getQueryDetail', () => {
    it('returns detail for a known query', async () => {
      // First get a query_id from history
      const now = new Date();
      const oneHourAgo = new Date(now.getTime() - 3600_000);
      const history = await analyzer.getQueryHistory({
        start_date: oneHourAgo.toISOString().split('T')[0],
        start_time: oneHourAgo.toISOString(),
        end_time: now.toISOString(),
        limit: 1,
      });

      if (history.length > 0) {
        const detail = await analyzer.getQueryDetail(history[0].query_id);
        expect(detail).not.toBeNull();
        expect(detail!.query_id).toBe(history[0].query_id);
        expect(detail!).toHaveProperty('query_duration_ms');
        expect(detail!).toHaveProperty('read_rows');
        expect(detail!).toHaveProperty('memory_usage');
      }
    });

    it('returns null for non-existent query id', async () => {
      const detail = await analyzer.getQueryDetail('nonexistent-id-xyz');
      expect(detail).toBeNull();
    });
  });

  describe('getDistributedTopology', () => {
    it('uses the connection-time processor schema capability without probing per topology', async () => {
      const now = new Date();
      const oneHourAgo = new Date(now.getTime() - 3600_000);
      const history = await analyzer.getQueryHistory({
        start_date: oneHourAgo.toISOString().split('T')[0],
        start_time: oneHourAgo.toISOString(),
        end_time: now.toISOString(),
        limit: 1,
      });
      expect(history.length).toBeGreaterThan(0);

      const recordingAdapter = new RecordingAdapter(ctx.adapter);
      const recordingAnalyzer = new QueryAnalyzer(recordingAdapter);
      const monitoring = await new MonitoringCapabilitiesService(recordingAdapter).probe();
      const processorCompatibility =
        processorProfileCompatibilityFromMonitoringCapabilities(monitoring);
      const query = history[0]!;
      const topology = await recordingAnalyzer.getDistributedTopology(
        query.query_id,
        query.query_start_time,
        processorCompatibility,
      );

      expect(recordingAdapter.queries.some(sql =>
        sql.includes('/* source:TraceHouse:Internal:processorProfileSchema */'),
      )).toBe(true);
      expect(recordingAdapter.queries.some(sql =>
        sql.includes('distributedTopologyProcessorCapabilities'),
      )).toBe(false);
      expect(topology.processorProfileCompatibility?.mode).not.toBe('unavailable');
      if (
        process.env.CLICKHOUSE_IMAGE?.includes(':23.8.')
        || process.env.CLICKHOUSE_IMAGE?.includes(':24.3.')
        || process.env.CLICKHOUSE_IMAGE?.includes(':24.8.')
      ) {
        expect(topology.processorProfileCompatibility?.mode).toBe('legacy');
      }
      if (process.env.CLICKHOUSE_IMAGE?.includes(':25.3.')) {
        expect(topology.processorProfileCompatibility?.mode).toBe('full');
      }

      const processorSql = recordingAdapter.queries.find(sql =>
        sql.includes('/* source:TraceHouse:Queries:distributedTopologyProcessors */'),
      );
      if (topology.processorProfileCompatibility?.mode === 'unavailable') {
        expect(processorSql).toBeUndefined();
      } else if (topology.processorProfileCompatibility?.mode === 'legacy') {
        expect(processorSql).toContain("'' AS plan_step_name");
        expect(processorSql).toContain("'' AS plan_step_description");
      } else {
        expect(topology.processorProfileCompatibility?.mode).toBe('full');
        expect(processorSql).toContain('plan_step_name');
        expect(processorSql).toContain('plan_step_description');
      }
    });
  });

  describe('getCoordinatorIds', () => {
    it('returns empty set for empty input', async () => {
      const result = await analyzer.getCoordinatorIds([], '2020-01-01');
      expect(result).toEqual(new Set());
    });

    it('returns empty set when no sub-queries exist for given IDs', async () => {
      // Plain queries on a single node have no shard sub-queries
      const now = new Date();
      const oneHourAgo = new Date(now.getTime() - 3600_000);
      const history = await analyzer.getQueryHistory({
        start_date: oneHourAgo.toISOString().split('T')[0],
        start_time: oneHourAgo.toISOString(),
        end_time: now.toISOString(),
        limit: 10,
      });

      const queryIds = history.map(q => q.query_id);
      const startDate = oneHourAgo.toISOString().split('T')[0]!;
      const result = await analyzer.getCoordinatorIds(queryIds, startDate);
      expect(result).toBeInstanceOf(Set);
      expect(result.size).toBe(0);
    });

    it('returns empty set for non-existent query IDs', async () => {
      const result = await analyzer.getCoordinatorIds(
        ['00000000-0000-0000-0000-000000000000'],
        new Date().toISOString().split('T')[0]!,
      );
      expect(result).toEqual(new Set());
    });
  });

  describe('getSettingsDefaults', () => {
    it('returns defaults for known settings', async () => {
      const defaults = await analyzer.getSettingsDefaults(['max_threads', 'max_memory_usage']);
      expect(defaults.length).toBeGreaterThan(0);
      const names = defaults.map(d => d.name);
      expect(names).toContain('max_threads');
    });

    it('returns empty for empty input', async () => {
      const defaults = await analyzer.getSettingsDefaults([]);
      expect(defaults).toEqual([]);
    });
  });
});
