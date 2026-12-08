/**
 * The Replication page's "explore in Analytics" queries take database and
 * table names read back from ClickHouse, which may contain quotes.
 */

import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { startClickHouse, stopClickHouse, type TestClickHouseContext } from './setup/clickhouse-container.js';
import { buildQuery } from '../../queries/builder.js';
import { EXPLORE_DISTRIBUTION_QUEUE_ERRORS, EXPLORE_REPLICATION_QUEUE_ERRORS } from '../../queries/replication-queries.js';

describe('replication explore queries', () => {
  let ctx: TestClickHouseContext;
  beforeAll(async () => { ctx = await startClickHouse(); }, 120_000);
  afterAll(async () => { if (ctx) await stopClickHouse(ctx); }, 30_000);

  it.each([EXPLORE_DISTRIBUTION_QUEUE_ERRORS, EXPLORE_REPLICATION_QUEUE_ERRORS])(
    'keeps a quoted table name inside its literal', async template => {
      // Single-node test server: read the local system table instead of the cluster fan-out.
      const sql = buildQuery(template, { database: "db' OR 1=1 --", table: "t'x" })
        .replace(/clusterAllReplicas\('\{cluster\}', (system\.\w+)\)/, '$1');
      const rows = await ctx.client.query({ query: sql, format: 'JSONEachRow' }).then(r => r.json());
      expect(rows).toEqual([]);
    });
});
