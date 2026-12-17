/**
 * Smoke tests for all preset analytics queries.
 *
 * Runs every query against a bare ClickHouse container to catch SQL syntax
 * errors, missing columns, and bad joins. No test data setup — queries are
 * expected to return 0+ rows on a fresh instance.
 */

import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import {
  startClickHouse,
  stopClickHouse,
  type TestClickHouseContext,
} from './setup/clickhouse-container.js';
import { runTracehouseSetup } from './setup/tracehouse-setup.js';
import { RAW_QUERIES } from '@frontend-queries/index';
import { resolveQueryXRaySQL, resolveTimeRange, resolveDrillParams } from '@frontend-analytics/templateResolution';
import { parseQueryMetadata } from '@frontend-analytics/metaLanguage';
import {
  isClickHouseVersionAtLeast,
  parseClickHouseVersion,
} from '../../utils/clickhouse-version.js';

const CONTAINER_TIMEOUT = 120_000;
const CLUSTER_SYSTEM_TABLE_RE = /\{\{cluster_aware:system\.([A-Za-z0-9_]+)\}\}/g;
const CLUSTER_TRACEHOUSE_TABLE_RE =
  /\{\{cluster_aware:tracehouse\.([A-Za-z0-9_]+)\}\}/g;

function referencedSystemTables(sql: string): string[] {
  return [...sql.matchAll(CLUSTER_SYSTEM_TABLE_RE)].map(match => match[1]);
}

function referencedTracehouseTables(sql: string): string[] {
  return [...sql.matchAll(CLUSTER_TRACEHOUSE_TABLE_RE)].map(match => match[1]);
}

// Queries that need infrastructure not available in a basic single-node container.
const KNOWN_FAILURES = new Set([
  'Part Errors',                     // error column is UInt16, query compares to ''
  'ZooKeeper Operations',            // ProfileEvent_ZooKeeperWatch removed in CH 26.1
  'ZooKeeper Wait Time',             // requires ZK tables
  'ZooKeeper Sessions & Exceptions', // requires ZK tables
  'Keeper Connection Status',        // system.zookeeper_connection only exists with Keeper configured
]);

describe('Preset analytics query smoke tests', { tags: ['analytics'] }, () => {
  let ctx: TestClickHouseContext;
  let availableSystemTables: Set<string>;
  let availableTracehouseTables: Set<string>;
  let serverVersion: string;

  beforeAll(async () => {
    ctx = await startClickHouse({ withKeeper: true });

    // Minimal activity so system.part_log / system.query_log have entries.
    await ctx.client.command({ query: `CREATE DATABASE IF NOT EXISTS smoke_test` });
    await ctx.client.command({
      query: `CREATE TABLE IF NOT EXISTS smoke_test.t (id UInt64) ENGINE = MergeTree() ORDER BY id`,
    });
    for (let i = 0; i < 3; i++) {
      await ctx.client.command({
        query: `INSERT INTO smoke_test.t SELECT number + ${i * 100} FROM numbers(100)`,
      });
    }
    await ctx.client.command({ query: `OPTIMIZE TABLE smoke_test.t FINAL` });

    const versionRows = await ctx.rawAdapter.executeQuery<{ version: string }>(
      'SELECT version() AS version',
    );
    serverVersion = versionRows[0]?.version ?? '';

    // APPEND refreshable materialized views were added in ClickHouse 24.9.
    // Older versions can still exercise every preset that does not depend on
    // TraceHouse's sampled history tables.
    if (isClickHouseVersionAtLeast(serverVersion, 24, 9)) {
      await runTracehouseSetup(ctx);
    }

    await ctx.client.command({ query: `SYSTEM FLUSH LOGS` });

    const tableRows = await ctx.rawAdapter.executeQuery<{ name: string }>(`
      SELECT name
      FROM system.tables
      WHERE database = 'system'
    `);
    availableSystemTables = new Set(tableRows.map(row => row.name));
    const tracehouseTableRows = await ctx.rawAdapter.executeQuery<{ name: string }>(`
      SELECT name
      FROM system.tables
      WHERE database = 'tracehouse'
    `);
    availableTracehouseTables = new Set(tracehouseTableRows.map(row => row.name));
  }, CONTAINER_TIMEOUT);

  afterAll(async () => {
    if (ctx) {
      await ctx.client.command({ query: `DROP DATABASE IF EXISTS smoke_test` });
      await ctx.client.command({ query: `DROP DATABASE IF EXISTS tracehouse` });
      await stopClickHouse(ctx);
    }
  }, 30_000);

  it('JSON inventory counts each part once and retains columns without dynamic paths', async ({ skip }) => {
    if (!isClickHouseVersionAtLeast(serverVersion, 25, 3)) {
      skip('Native JSON became production-ready in ClickHouse 25.3');
    }
    await ctx.client.command({ query: `
      CREATE TABLE smoke_test.json_inventory (
        id UInt64, payload JSON(max_dynamic_paths=2), empty_payload JSON
      ) ENGINE = MergeTree ORDER BY id
      SETTINGS min_rows_for_wide_part=0, min_bytes_for_wide_part=0
    ` });
    await ctx.client.command({ query: `
      INSERT INTO smoke_test.json_inventory VALUES
        (1, '{"a":1,"b":2,"c":3}', '{}'), (2, '{"x":4}', '{}')
    ` });
    await ctx.client.command({ query: `
      CREATE TABLE smoke_test.json_inventory_empty (payload JSON)
      ENGINE = MergeTree ORDER BY tuple()
    ` });

    const rawSql = RAW_QUERIES.find(sql => sql.includes("title='JSON Columns Inventory'"))!;
    const rows = await ctx.adapter.executeQuery(resolveDrillParams(rawSql, {}));
    const payload = rows.find(row => row.json_column === 'smoke_test.json_inventory.payload')!;
    const [baseline] = await ctx.rawAdapter.executeQuery(`
      SELECT count() AS parts, sum(rows) AS row_count, sum(column_bytes_on_disk) AS bytes
      FROM system.parts_columns
      WHERE active AND database = 'smoke_test' AND table = 'json_inventory' AND column = 'payload'
    `);
    expect(Number(payload.rows_in_parts)).toBe(2);
    expect(Number(payload.active_parts)).toBe(Number(baseline.parts));
    expect(Number(payload.json_bytes)).toBe(Number(baseline.bytes));
    expect(Number(payload.json_bytes)).toBeGreaterThan(0);
    expect(payload).not.toHaveProperty('path_limit_pct');
    const noPaths = rows.find(row => row.json_column === 'smoke_test.json_inventory.empty_payload')!;
    expect(Number(noPaths.rows_in_parts)).toBe(2);
    const empty = rows.find(row => row.json_column === 'smoke_test.json_inventory_empty.payload')!;
    expect(Number(empty.active_parts)).toBe(0);
    expect(Number(empty.json_bytes)).toBe(0);

    const filtered = await ctx.adapter.executeQuery(resolveDrillParams(rawSql, { tbl: 'smoke_test.json_inventory' }));
    expect(filtered.map(row => row.json_column).sort()).toEqual([
      'smoke_test.json_inventory.empty_payload', 'smoke_test.json_inventory.payload',
    ]);
  });

  const cases = RAW_QUERIES.flatMap<{ rawSql: string; source?: 'processes_history' | 'query_metric_log' }>(rawSql => {
    if (!rawSql.includes('{{query_xray_overlay:')) return [{ rawSql, source: undefined }];
    // Exercise both concrete sources, while respecting the declared absence of
    // progress bytes in query_metric_log (covered by the source-selection tests).
    const sources = rawSql.includes('{{query_xray_overlay:read_mb_s}}')
      ? ['processes_history' as const]
      : ['processes_history' as const, 'query_metric_log' as const];
    return sources.map(source => ({ rawSql, source }));
  });
  for (const { rawSql, source } of cases) {
    const parsed = parseQueryMetadata(rawSql, 'preset');
    const title = parsed?.name ?? '(untitled)';

    if (KNOWN_FAILURES.has(title)) {
      it.skip(`query: ${title} (known failure)`, () => {});
      continue;
    }

    it(`query: ${title}${source ? ` (${source})` : ''}`, async ({ skip }) => {
      const minimumVersion = parsed?.directives.requires?.clickhouseMinVersion;
      if (minimumVersion) {
        const parsedMinimum = parseClickHouseVersion(minimumVersion);
        if (
          parsedMinimum
          && !isClickHouseVersionAtLeast(
            serverVersion,
            parsedMinimum.major,
            parsedMinimum.minor,
            parsedMinimum.patch,
          )
        ) {
          skip(`Requires ClickHouse >= ${minimumVersion}; running ${serverVersion}`);
        }
      }

      const availability = {
        processesHistory: availableTracehouseTables.has('processes_history'),
        queryMetricLog: availableSystemTables.has('query_metric_log'),
      };
      if (source === 'processes_history' && !availability.processesHistory) {
        skip('Sampler source is unavailable');
      }
      if (source === 'query_metric_log' && !availability.queryMetricLog) {
        skip('Metric-log source is unavailable');
      }
      // Match the app's execution order: source templates introduce tables and
      // time placeholders, so expand them before capability and time checks.
      const sourceSql = resolveQueryXRaySQL(rawSql, {
        availability, preference: source, queryState: 'finished',
      });

      const missingSystemTables = referencedSystemTables(sourceSql)
        .filter(table => !availableSystemTables.has(table));
      if (missingSystemTables.length > 0) {
        skip(`Unavailable system tables: ${missingSystemTables.join(', ')}`);
      }

      const missingTracehouseTables = referencedTracehouseTables(sourceSql)
        .filter(table => !availableTracehouseTables.has(table));
      if (missingTracehouseTables.length > 0) {
        skip(`Unavailable TraceHouse tables: ${missingTracehouseTables.join(', ')}`);
      }

      let sql = resolveTimeRange(sourceSql, parsed?.directives.meta?.interval ?? '1 HOUR');
      sql = resolveDrillParams(sql, {});
      const rows = await ctx.adapter.executeQuery(sql);
      expect(Array.isArray(rows)).toBe(true);
      // @part_flow_link names result columns: each must be in the panel's result.
      const linkColumns = (parsed?.directives.partFlowLinks ?? [])
        .flatMap(link => [link.on, link.database, link.table, link.partition ?? link.on]);
      if (linkColumns.length && rows.length) {
        expect(linkColumns.filter(column => !(column in rows[0]))).toEqual([]);
      }
    });
  }
});
