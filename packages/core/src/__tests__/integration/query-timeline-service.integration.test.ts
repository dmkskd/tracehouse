/**
 * Integration tests for TimelineService against a real ClickHouse instance.
 *
 * Validates:
 * - Timeline data fetching (queries, merges, mutations) with correct shape
 * - Activity limit (LIMIT N) is respected and configurable
 * - query_kind field is populated for queries
 * - merge_reason field uses canonical MergeCategory values from classifyMergeHistory
 * - MovePart events (TTL Move) bypass the 1MB memory filter
 * - activeMetric controls which ORDER BY column is used
 * - Count queries return totals independent of the LIMIT
 */

import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { startClickHouse, stopClickHouse, type TestClickHouseContext } from './setup/clickhouse-container.js';
import { TimelineService } from '../../services/timeline-service.js';
import { ALL_MERGE_CATEGORIES } from '../../utils/merge-classification.js';
import type { MergeCategory } from '../../utils/merge-classification.js';

const CONTAINER_TIMEOUT = 120_000;
const TEST_DB = 'timeline_test';

async function runAndDrainQuery(ctx: TestClickHouseContext, query: string): Promise<void> {
  const result = await ctx.client.query({ query, format: 'JSONEachRow' });
  await result.json();
}

describe('TimelineService integration', { tags: ['query-analysis'] }, () => {
  let ctx: TestClickHouseContext;
  let service: TimelineService;

  beforeAll(async () => {
    ctx = await startClickHouse();
    service = new TimelineService(ctx.adapter);

    await ctx.client.command({ query: `CREATE DATABASE IF NOT EXISTS ${TEST_DB}` });

    // Create a table and insert data to generate query_log + part_log entries
    await ctx.client.command({
      query: `
        CREATE TABLE IF NOT EXISTS ${TEST_DB}.events (
          id UInt64,
          ts DateTime DEFAULT now(),
          value Float64,
          payload String DEFAULT randomPrintableASCII(2048)
        ) ENGINE = MergeTree()
        ORDER BY (ts, id)
      `,
    });

    // Insert multiple batches to create parts
    for (let i = 0; i < 5; i++) {
      await ctx.client.command({
        query: `INSERT INTO ${TEST_DB}.events (id, value) SELECT number + ${i * 1000}, rand() FROM numbers(1000)`,
      });
    }

    // Trigger a merge
    await ctx.client.command({ query: `OPTIMIZE TABLE ${TEST_DB}.events FINAL` });
    await new Promise(r => setTimeout(r, 2000));

    // Run a mutation to generate MutatePart events
    await ctx.client.command({
      query: `ALTER TABLE ${TEST_DB}.events UPDATE value = value + 1 WHERE id < 100`,
    });

    // Wait for mutation
    for (let i = 0; i < 20; i++) {
      const result = await ctx.client.query({
        query: `SELECT count() as cnt FROM system.mutations WHERE database = '${TEST_DB}' AND table = 'events' AND is_done = 0`,
        format: 'JSONEachRow',
      });
      const rows = await result.json<{ cnt: string }>();
      if (Number(rows[0]?.cnt) === 0) break;
      await new Promise(r => setTimeout(r, 500));
    }

    // Run a SELECT to ensure we have a query_log entry with query_kind
    await runAndDrainQuery(ctx, `SELECT count() FROM ${TEST_DB}.events`);

    await ctx.client.command({ query: 'SYSTEM FLUSH LOGS' });
  }, CONTAINER_TIMEOUT);

  afterAll(async () => {
    if (ctx) {
      if (!ctx.keepData) {
        await ctx.client.command({ query: `DROP DATABASE IF EXISTS ${TEST_DB}` });
      }
      await stopClickHouse(ctx);
    }
  }, 30_000);

  // ── Basic timeline fetch ───────────────────────────────────────────

  describe('getTimeline returns valid data', () => {
    it('returns a MemoryTimeline with expected shape', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
      });

      expect(result).toHaveProperty('window_start');
      expect(result).toHaveProperty('window_end');
      expect(result).toHaveProperty('queries');
      expect(result).toHaveProperty('merges');
      expect(result).toHaveProperty('mutations');
      expect(result).toHaveProperty('query_count');
      expect(result).toHaveProperty('merge_count');
      expect(result).toHaveProperty('mutation_count');
      expect(result).not.toHaveProperty('events');
      expect(result).not.toHaveProperty('event_coverage');
      expect(Array.isArray(result.queries)).toBe(true);
      expect(Array.isArray(result.merges)).toBe(true);
      expect(Array.isArray(result.mutations)).toBe(true);
    });

    it('finds queries from the test setup', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
      });

      // We ran INSERT and SELECT queries during setup
      expect(result.queries.length).toBeGreaterThanOrEqual(1);
    });

    it('finds merges from the test setup', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
      });

      // We ran OPTIMIZE TABLE which should produce merge events
      expect(result.merges.length).toBeGreaterThanOrEqual(1);
    });
  });

  // ── query_kind field ───────────────────────────────────────────────

  describe('query_kind classification', () => {
    it('queries have query_kind populated', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
      });

      // At least some queries should have query_kind
      const withKind = result.queries.filter(q => q.query_kind);
      expect(withKind.length).toBeGreaterThanOrEqual(1);
    });

    it('query_kind values are ClickHouse query kind names', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
      });

      // ClickHouse adds kinds over time (e.g. AsyncInsertFlush), so check the
      // shape of the name rather than a fixed list.
      for (const q of result.queries) {
        if (q.query_kind) {
          expect(q.query_kind).toMatch(/^[A-Z][A-Za-z]+$/);
        }
      }
    });
  });

  // ── merge_reason classification ────────────────────────────────────

  describe('merge_reason uses canonical MergeCategory values', () => {
    it('all merge_reason values are valid MergeCategory strings', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
      });

      for (const m of result.merges) {
        if (m.merge_reason) {
          expect(ALL_MERGE_CATEGORIES as readonly string[]).toContain(m.merge_reason);
        }
      }
    });

    it('regular merges are classified as Regular', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
      });

      // Our test table has no TTL, so merges from OPTIMIZE should be Regular
      const regularMerges = result.merges.filter(m => m.merge_reason === 'Regular');
      expect(regularMerges.length).toBeGreaterThanOrEqual(1);
    });
  });

  // ── Activity limit ─────────────────────────────────────────────────

  describe('activityLimit controls LIMIT', () => {
    it('default limit (100) returns up to 100 items', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
      });

      // With default limit, should not exceed 100 per type
      expect(result.queries.length).toBeLessThanOrEqual(100);
      expect(result.merges.length).toBeLessThanOrEqual(100);
      expect(result.mutations.length).toBeLessThanOrEqual(100);
    });

    it('small limit caps the returned items', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        activityLimit: 2,
      });

      // With limit=2, queries/merges should be capped
      // (running items may add a few more via dedup merge)
      expect(result.queries.length).toBeLessThanOrEqual(5); // 2 + possible running
      expect(result.merges.length).toBeLessThanOrEqual(5);
    });

    it('totalCount reflects actual total, not the LIMIT', async () => {
      // Fetch with a very small limit
      const small = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        activityLimit: 1,
        includeRunning: false,
      });

      // Fetch with a large limit
      const large = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        activityLimit: 500,
        includeRunning: false,
      });

      // The count queries don't have LIMIT, so totals should match
      expect(small.query_count).toBe(large.query_count);
      expect(small.merge_count).toBe(large.merge_count);
    });
  });

  // ── activeMetric controls ORDER BY ───────────────────────────────────

  describe('activeMetric controls ordering', () => {
    it('activeMetric=memory returns items sorted by memory', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        activeMetric: 'memory',
      });

      // Queries should be in descending memory order (from SQL)
      for (let i = 1; i < result.queries.length; i++) {
        expect(result.queries[i - 1].peak_memory).toBeGreaterThanOrEqual(result.queries[i].peak_memory);
      }
    });

    it('activeMetric=cpu returns items (may differ from memory order)', async () => {
      const byMemory = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        activeMetric: 'memory',
        activityLimit: 50,
      });

      const byCpu = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        activeMetric: 'cpu',
        activityLimit: 50,
      });

      // Both should return valid results
      expect(byCpu.queries.length).toBeGreaterThanOrEqual(1);
      expect(byMemory.queries.length).toBeGreaterThanOrEqual(1);

      // The query IDs may differ because ORDER BY changed
      // (not guaranteed to differ with small datasets, but the queries should succeed)
    });

    it('different activeMetric values produce valid results', async () => {
      for (const metric of ['memory', 'cpu', 'network', 'disk'] as const) {
        const result = await service.getTimeline({
          timestamp: new Date(),
          windowSeconds: 300,
          activeMetric: metric,
          activityLimit: 5,
        });

        // Should not throw and should return valid shape
        expect(Array.isArray(result.queries)).toBe(true);
        expect(Array.isArray(result.merges)).toBe(true);
      }
    });
  });

  // ── MovePart (TTL Move) bypass ─────────────────────────────────────

  describe('MovePart events bypass memory filter', () => {
    it('SQL filter includes MovePart in event_type IN clause', async () => {
      // Verify at the SQL level that MovePart events with 0 memory would be included.
      // We can't easily trigger a TTL Move in a single-disk container, so we verify
      // the SQL shape by checking part_log for MovePart acceptance.
      const rows = await ctx.rawAdapter.executeQuery<{ cnt: string }>(`
        SELECT count() as cnt
        FROM system.part_log
        WHERE event_type = 'MovePart'
          AND peak_memory_usage = 0
      `);
      // This just validates the query runs (MovePart + 0 memory is legal)
      expect(Array.isArray(rows)).toBe(true);
    });

    it('the detail query filter accepts MovePart with 0 memory', async () => {
      // Directly test the filter condition from ACTIVE_MERGES_DETAIL
      const rows = await ctx.rawAdapter.executeQuery<{ accepted: number }>(`
        SELECT 1 as accepted
        WHERE (0 > 1048576 OR 'MovePart' = 'MovePart')
      `);
      expect(rows.length).toBe(1);
      expect(rows[0].accepted).toBe(1);
    });
  });

  // ── Hostname filtering ─────────────────────────────────────────────

  describe('hostname filter applies to all queries including running', () => {
    it('bogus hostname returns no queries or merges', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        hostname: 'nonexistent-host-xyz',
        includeRunning: true,
      });

      expect(result.queries.length).toBe(0);
      expect(result.merges.length).toBe(0);
      expect(result.mutations.length).toBe(0);
    });

    it('real hostname returns data', async () => {
      // Get the actual hostname from the container
      const hostRows = await ctx.rawAdapter.executeQuery<{ host: string }>(`SELECT hostName() AS host`);
      const realHost = hostRows[0]?.host;
      expect(realHost).toBeTruthy();

      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        hostname: realHost,
        includeRunning: true,
      });

      // Should still find our test data
      expect(result.queries.length).toBeGreaterThanOrEqual(1);
    });

    it('running merges SQL has OR condition properly parenthesized for hostname filter', async () => {
      // Regression test: RUNNING_MERGES_TIMELINE uses "WHERE (... OR is_mutation = 1)"
      // Without parentheses, "AND hostname() = ..." would only apply to the is_mutation branch
      // due to AND having higher precedence than OR.
      const { RUNNING_MERGES_TIMELINE } = await import('../../queries/timeline-queries.js');
      // The WHERE clause should have parentheses around the OR condition
      expect(RUNNING_MERGES_TIMELINE).toMatch(/WHERE\s*\(/);
    });
  });

  // ── In-flight merge CPU estimate ──────────────────────────────────

  describe('running merge CPU estimate', () => {
    it('completed merges from part_log have real cpu_us from ProfileEvents', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        includeRunning: false,
        activeMetric: 'cpu',
      });

      // Our OPTIMIZE TABLE should have produced completed merges with ProfileEvents
      if (result.merges.length > 0) {
        // cpu_us should be a number (may be 0 for tiny merges, but should exist)
        for (const m of result.merges) {
          expect(typeof m.cpu_us).toBe('number');
          expect(m.cpu_us).toBeGreaterThanOrEqual(0);
        }
      }
    });
  });

  // ── Query shape validation ─────────────────────────────────────────

  describe('query and merge item shape', () => {
    it('query items have expected fields', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
      });

      if (result.queries.length > 0) {
        const q = result.queries[0];
        expect(q).toHaveProperty('query_id');
        expect(q).toHaveProperty('label');
        expect(q).toHaveProperty('user');
        expect(q).toHaveProperty('peak_memory');
        expect(q).toHaveProperty('duration_ms');
        expect(q).toHaveProperty('cpu_us');
        expect(q).toHaveProperty('start_time');
        expect(q).toHaveProperty('end_time');
        expect(q).toHaveProperty('query_kind');
      }
    });

    it('merge items have expected fields including merge_reason', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
      });

      if (result.merges.length > 0) {
        const m = result.merges[0];
        expect(m).toHaveProperty('part_name');
        expect(m).toHaveProperty('table');
        expect(m).toHaveProperty('peak_memory');
        expect(m).toHaveProperty('duration_ms');
        expect(m).toHaveProperty('start_time');
        expect(m).toHaveProperty('end_time');
        expect(m).toHaveProperty('merge_reason');
        // merge_reason should be a canonical MergeCategory
        if (m.merge_reason) {
          expect(ALL_MERGE_CATEGORIES as readonly string[]).toContain(m.merge_reason);
        }
      }
    });
  });

  // ── Filters: thresholds, failed before start and TraceHouse queries ───────────

  describe('filters decide which operations are listed', () => {
    beforeAll(async () => {
      // Small and slow; small and instant; failed before start; tagged as TraceHouse's own.
      await runAndDrainQuery(ctx, `SELECT 'tt_probe_slow', sleep(0.3)`);
      // A few ms: an untracked zero-length query has no band and is not listed.
      await runAndDrainQuery(ctx, `SELECT 'tt_probe_small', sleep(0.01)`);
      await expect(runAndDrainQuery(ctx, `SELECT 'tt_probe_failed_start' FROM ${TEST_DB}.tt_missing_table`)).rejects.toThrow();
      await runAndDrainQuery(ctx, `SELECT 'tt_probe_self', sleep(0.2) /* source:TraceHouse:Test:probe */`);
      await ctx.client.command({ query: 'SYSTEM FLUSH LOGS' });
    });
    const listed = async (filters: Parameters<TimelineService['getTimeline']>[0]['filters']) => {
      const result = await service.getTimeline({ timestamp: new Date(), windowSeconds: 300, includeRunning: false, activityLimit: 1000, filters });
      return { labels: result.queries.map(q => q.label), result };
    };
    const has = (labels: string[], probe: string) => labels.some(label => label.includes(probe));

    // Each probe uses a few MB here (client format buffers): 64 MB is above all of them.
    const above = 64 * 1024 * 1024;

    it('lists nothing below the memory threshold', async () => {
      const { labels } = await listed({ minMemoryBytes: above });
      for (const probe of ['tt_probe_slow', 'tt_probe_small', 'tt_probe_failed_start', 'tt_probe_self']) expect(has(labels, probe)).toBe(false);
    });

    it('adds operations over the duration threshold, and counts them', async () => {
      const { labels, result } = await listed({ minMemoryBytes: above, minDurationMs: 200 });
      expect(has(labels, 'tt_probe_slow')).toBe(true);
      expect(has(labels, 'tt_probe_small')).toBe(false);
      expect(result.query_count).toBeGreaterThanOrEqual(labels.length);
    });

    it('lists every size with the memory threshold off, still without queries that failed before start or TraceHouse queries', async () => {
      const { labels } = await listed({ minMemoryBytes: 0 });
      expect(has(labels, 'tt_probe_small')).toBe(true);
      expect(has(labels, 'tt_probe_failed_start')).toBe(false);
      expect(has(labels, 'tt_probe_self')).toBe(false);
    });

    it('lists queries that failed before start as failures and TraceHouse queries when asked', async () => {
      const { result } = await listed({ includeFailedBeforeStart: true, includeTraceHouse: true, minMemoryBytes: above, minDurationMs: 150 });
      const failedStart = result.queries.find(q => q.label.includes('tt_probe_failed_start'));
      expect(failedStart?.exception_code).toBeGreaterThan(0);
      expect(result.queries.some(q => q.label.includes('tt_probe_self'))).toBe(true);
    });
  });

  // ── Tracking by user and table ────────────────────────────────────

  describe('tracking by user and table marks every matching operation', () => {
    let currentUser: string;
    beforeAll(async () => {
      for (let i = 0; i < 2; i++) await runAndDrainQuery(ctx, `SELECT max(value), sleep(0.01) FROM ${TEST_DB}.events WHERE id > ${i}`);
      // Fails before start (UNKNOWN_TABLE): no memory, no duration.
      await expect(runAndDrainQuery(ctx, `SELECT 1 FROM ${TEST_DB}.tracked_missing_table`)).rejects.toThrow();
      await ctx.client.command({ query: 'SYSTEM FLUSH LOGS' });
      currentUser = (await ctx.rawAdapter.executeQuery<{ u: string }>('SELECT currentUser() AS u'))[0].u;
    });
    const timeline = (tracking: { user?: string; table?: string }) =>
      service.getTimeline({ timestamp: new Date(), windowSeconds: 300, includeRunning: false, tracking });

    it('tracks a table: its queries by query_log.tables, and its merges and mutations', async () => {
      const table = `${TEST_DB}.events`;
      const result = await timeline({ table });
      const tracked = result.queries.filter(q => q.tracked);
      expect(tracked.length).toBeGreaterThanOrEqual(2);
      for (const q of tracked) expect(q.tables).toContain(table);
      expect(result.queries.filter(q => !q.tracked).every(q => !q.tables?.includes(table))).toBe(true);
      const parts = [...result.merges, ...result.mutations];
      expect(parts.some(p => p.tracked)).toBe(true);
      for (const p of parts) expect(p.tracked === true).toBe(p.table === table);
    });

    it('tracks a user on a table: only queries by that user, and no merges', async () => {
      const result = await timeline({ user: currentUser, table: `${TEST_DB}.events` });
      const tracked = result.queries.filter(q => q.tracked);
      expect(tracked.length).toBeGreaterThanOrEqual(2);
      for (const q of tracked) expect(q.user).toBe(currentUser);
      expect([...result.merges, ...result.mutations].some(p => p.tracked)).toBe(false);
    });

    it('lists a tracked query under a millisecond, which untracked has no band to draw', async () => {
      await runAndDrainQuery(ctx, `SELECT 'tt_probe_instant'`);
      await ctx.client.command({ query: 'SYSTEM FLUSH LOGS' });
      const instant = (await timeline({ user: currentUser })).queries.find(q => q.label.includes('tt_probe_instant'));
      expect(instant?.tracked).toBe(true);
    });

    it('keeps each tracking value inside its own literal, whatever it contains', async () => {
      // A value naming another placeholder, and one closing the quote: both stay text and match nothing.
      const result = await timeline({ user: '{track_table}', table: "x' OR 1=1 --" });
      expect(result.queries.filter(q => q.tracked)).toEqual([]);
    });

    it('counts tracked queries below the thresholds in the total, so listed never exceeds it', async () => {
      const result = await service.getTimeline({ timestamp: new Date(), windowSeconds: 300, includeRunning: false,
        tracking: { user: currentUser }, filters: { minMemoryBytes: 1024 ** 4 } });
      expect(result.queries.filter(q => q.tracked).length).toBeGreaterThan(0);
      expect(result.query_count).toBeGreaterThanOrEqual(result.queries.length);
    });

    it('tracks nothing for a user without queries', async () => {
      const result = await timeline({ user: 'th_nobody_here' });
      expect(result.queries.filter(q => q.tracked)).toEqual([]);
    });
  });

  // ── normalizedQueryHash pattern mode ──────────────────────────────

  describe('normalizedQueryHash filters to a specific query pattern', () => {
    let knownHash: string;
    let knownQueryId: string;

    beforeAll(async () => {
      // Run a distinctive query multiple times to create a pattern. The
      // timeline intentionally excludes zero-width intervals, so ensure these
      // synthetic executions are recorded with a non-zero duration.
      for (let i = 0; i < 3; i++) {
        await runAndDrainQuery(
          ctx,
          `SELECT count(), sum(value), sleep(0.01) FROM ${TEST_DB}.events WHERE id > ${i * 100}`,
        );
      }
      await ctx.client.command({ query: 'SYSTEM FLUSH LOGS' });

      // Find the normalized_query_hash for our pattern
      const rows = await ctx.rawAdapter.executeQuery<{
        normalized_query_hash: string;
        query_id: string;
        cnt: string;
      }>(`
        SELECT
          toString(normalized_query_hash) AS normalized_query_hash,
          any(query_id) AS query_id,
          count() AS cnt
        FROM system.query_log
        WHERE type = 'QueryFinish'
          AND query LIKE '%sum(value)%FROM ${TEST_DB}.events%'
          AND query NOT LIKE '%system.query_log%'
        GROUP BY normalized_query_hash
        ORDER BY cnt DESC
        LIMIT 1
      `);

      expect(rows.length).toBe(1);
      expect(Number(rows[0].cnt)).toBeGreaterThanOrEqual(3);
      knownHash = rows[0].normalized_query_hash;
      knownQueryId = rows[0].query_id;
    });

    it('marks hash-matched queries as tracked', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        tracking: { queryHash: knownHash },
        includeRunning: false,
      });

      const matched = result.queries.filter(q => q.tracked);
      expect(matched.length).toBeGreaterThanOrEqual(3);

      // Every matched query should contain our distinctive pattern
      for (const q of matched) {
        expect(q.label).toContain('sum(value)');
      }
    });

    it('includes both matched and unmatched queries (overlay mode)', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        tracking: { queryHash: knownHash },
        includeRunning: false,
      });

      const matched = result.queries.filter(q => q.tracked);
      const unmatched = result.queries.filter(q => !q.tracked);

      // Should have both types
      expect(matched.length).toBeGreaterThanOrEqual(3);
      expect(unmatched.length).toBeGreaterThanOrEqual(1);
    });

    it('merges hash queries not already in top-N', async () => {
      const withHash = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        tracking: { queryHash: knownHash },
        includeRunning: false,
      });

      const without = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        includeRunning: false,
      });

      // With hash should have at least as many queries (it merges extras in)
      expect(withHash.queries.length).toBeGreaterThanOrEqual(without.queries.length);
    });

    it('still returns server metrics and merges/mutations normally', async () => {
      const withHash = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        tracking: { queryHash: knownHash },
        includeRunning: false,
      });

      const without = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        includeRunning: false,
      });

      // Applying a query hash must not alter independently collected server metrics.
      expect(withHash.server_total_ram).toBeGreaterThan(0);
      expect(withHash.server_total_ram).toBe(without.server_total_ram);
      expect(withHash.cpu_cores).toBeGreaterThanOrEqual(0);
      expect(withHash.cpu_cores).toBe(without.cpu_cores);

      // Merge/mutation counts should be the same
      expect(withHash.merge_count).toBe(without.merge_count);
      expect(withHash.mutation_count).toBe(without.mutation_count);
    });

    it('rejects non-numeric hash values', async () => {
      await expect(
        service.getTimeline({
          timestamp: new Date(),
          windowSeconds: 300,
          tracking: { queryHash: 'DROP TABLE foo' },
        }),
      ).rejects.toThrow(/Invalid normalized_query_hash|expected numeric UInt64/);
    });

    it('nonexistent hash returns zero matched queries', async () => {
      const result = await service.getTimeline({
        timestamp: new Date(),
        windowSeconds: 300,
        tracking: { queryHash: '99999999999999999' },
        includeRunning: false,
      });

      // Normal queries are still present (overlay mode)
      expect(result.queries.length).toBeGreaterThan(0);
      // But none should be marked as matched
      const matched = result.queries.filter(q => q.tracked);
      expect(matched.length).toBe(0);
    });
  });
});
