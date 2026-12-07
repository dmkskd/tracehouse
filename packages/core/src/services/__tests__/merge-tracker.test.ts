import { describe, expect, it } from 'vitest';
import type { IClickHouseAdapter, TaggedQuery } from '../../adapters/types.js';
import { MergeTracker } from '../merge-tracker.js';

class MockAdapter implements IClickHouseAdapter {
  public queries: string[] = [];
  public tableUuid?: string;

  async executeQuery<T extends Record<string, unknown>>(sql: TaggedQuery): Promise<T[]> {
    this.queries.push(sql);
    if (this.tableUuid && sql.includes('system.tables')) return [{ uuid: this.tableUuid }] as unknown as T[];
    return [];
  }
}

describe('MergeTracker active merges', () => {
  it('applies a sanitized server-side result limit', async () => {
    const adapter = new MockAdapter();
    const tracker = new MergeTracker(adapter);

    await tracker.getActiveMerges(undefined, undefined, 100.9);

    expect(adapter.queries).toHaveLength(1);
    expect(adapter.queries[0]).toContain('FROM {{cluster_aware:system.merges}}');
    expect(adapter.queries[0]).toContain('ORDER BY elapsed DESC');
    expect(adapter.queries[0]).toContain('LIMIT 100');
  });
});

describe('MergeTracker merge detail identity', () => {
  it('matches the exact microsecond identity of a failed attempt', async () => {
    const adapter = new MockAdapter();
    await new MergeTracker(adapter).getMergeHistoryByPartName('analytics', 'events', 'part', {
      hostname: 'replica-2', event_type: 'MergeParts',
      event_time_microseconds: '2026-11-12 14:48:06.684123Z',
    });
    expect(adapter.queries[0]).toContain("hostName() = 'replica-2'");
    expect(adapter.queries[0]).toContain("event_time_microseconds = parseDateTime64BestEffort('2026-11-12 14:48:06.684123Z', 6, 'UTC')");
  });

  it('bounds every text-log fallback to the selected attempt before LIMIT', async () => {
    const adapter = new MockAdapter();
    adapter.tableUuid = 'fixture-uuid';
    await new MergeTracker(adapter).getMergeEventTextLogs({
      database: 'analytics', table: 'events', part_name: '202602_651_873_3_709',
      hostname: 'replica-2', query_id: 'mutation-query',
      event_time: '2026-11-12T14:48:06Z',
      event_time_microseconds: '2026-11-12 14:48:06.684123Z', duration_ms: 7150,
    });
    const logQueries = adapter.queries.filter(sql => sql.includes('system.text_log'));
    expect(logQueries).toHaveLength(4);
    for (const sql of logQueries) {
      expect(sql).toContain("hostName() = 'replica-2'");
      expect(sql).toContain("parseDateTime64BestEffort('2026-11-12 14:48:06.684123Z', 6, 'UTC')");
      expect(sql).toContain('- toIntervalMillisecond(7150) - toIntervalMillisecond(1)');
      expect(sql.indexOf('AND log.event_time_microseconds >=')).toBeLessThan(sql.indexOf('LIMIT 500'));
    }
  });

  it('keeps detail hydration on the selected host, operation, and event time', async () => {
    const adapter = new MockAdapter();
    const tracker = new MergeTracker(adapter);

    await tracker.getMergeHistoryByPartName(
      'analytics',
      'events',
      '202607_10_12_1',
      {
        hostname: 'replica-2',
        event_time: '2026-07-31T11:27:04.250Z',
        event_type: 'MergeParts',
      },
    );

    expect(adapter.queries).toHaveLength(1);
    expect(adapter.queries[0]).toContain("hostName() = 'replica-2'");
    expect(adapter.queries[0]).toContain("event_type = 'MergeParts'");
    expect(adapter.queries[0]).toContain(
      "parseDateTime64BestEffort('2026-07-31T11:27:04.250Z', 6, 'UTC')",
    );
    expect(adapter.queries[0]).toContain("dateDiff(\n      'millisecond'");
  });

  it('retains the part-name-only fallback for source-part drilldown', async () => {
    const adapter = new MockAdapter();
    const tracker = new MergeTracker(adapter);

    await tracker.getMergeHistoryByPartName('analytics', 'events', '202607_10_12_1');

    expect(adapter.queries[0]).not.toContain('dateDiff(');
    expect(adapter.queries[0]).toContain('ORDER BY event_time DESC');
  });
});

describe('MergeTracker UTC custom ranges', () => {
  it('uses explicit UTC bounds for merge history', async () => {
    const adapter = new MockAdapter();
    const tracker = new MergeTracker(adapter);

    await tracker.getMergeHistory({
      timeRange: 'CUSTOM:2026-07-27T13:13:00.000Z,2026-07-27T14:05:00.000Z',
    });

    const historyQuery = adapter.queries.find(query => query.includes('system.part_log'));
    expect(historyQuery).toContain(
      "event_time >= toDateTime('2026-07-27 13:13:00', 'UTC')",
    );
    expect(historyQuery).toContain(
      "event_time <= toDateTime('2026-07-27 14:05:00', 'UTC')",
    );
  });

  it('pushes multi-value database, table, and category filters before LIMIT', async () => {
    const adapter = new MockAdapter();
    const tracker = new MergeTracker(adapter);

    await tracker.getMergeHistory({
      database: ['db_a', "db_'b"],
      table: ['table_a', 'table_b'],
      category: ['TTLDelete', 'Mutation'],
      limit: 25,
    });

    const sql = adapter.queries.find(query => query.includes('system.part_log'))!;
    expect(sql).toContain("database IN ('db_a', 'db_\\'b')");
    expect(sql).toContain("table IN ('table_a', 'table_b')");
    expect(sql).toContain("merge_reason IN ('TTLDeleteMerge', 'TTLDropMerge', 'TTLMerge')");
    expect(sql).toContain("event_type = 'MutatePart'");
    expect(sql.indexOf('database IN')).toBeLessThan(sql.indexOf('ORDER BY'));
    expect(sql).toContain('LIMIT 25');
  });

  it('pushes terminal status filters before LIMIT', async () => {
    const adapter = new MockAdapter();
    const tracker = new MergeTracker(adapter);

    await tracker.getMergeHistory({
      status: ['Running', 'Error'],
      limit: 1,
    });

    const sql = adapter.queries.find(query => query.includes('system.part_log'))!;
    expect(sql).toContain('AND error != 0');
    expect(sql.indexOf('error != 0')).toBeLessThan(sql.indexOf('ORDER BY'));
    expect(sql).toContain('LIMIT 1');
  });

  it('returns no terminal rows for a running-only status filter', async () => {
    const adapter = new MockAdapter();
    const tracker = new MergeTracker(adapter);

    await tracker.getMergeHistory({ status: ['Running'] });

    const sql = adapter.queries.find(query => query.includes('system.part_log'))!;
    expect(sql).toContain('AND 0');
    expect(sql.indexOf('AND 0')).toBeLessThan(sql.indexOf('ORDER BY'));
  });

  it('pushes multiple merge error codes before LIMIT', async () => {
    const adapter = new MockAdapter();
    const tracker = new MergeTracker(adapter);

    await tracker.getMergeHistory({ errorCode: [395, 241], limit: 2 });

    const sql = adapter.queries.find(query => query.includes('system.part_log'))!;
    expect(sql).toContain('AND error IN (395, 241)');
    expect(sql.indexOf('error IN')).toBeLessThan(sql.indexOf('ORDER BY'));
    expect(sql).toContain('LIMIT 2');
  });

  it('pushes multi-value database and table filters into mutation history', async () => {
    const adapter = new MockAdapter();
    const tracker = new MergeTracker(adapter);

    await tracker.getMutationHistory({
      database: ['db_a', 'db_b'],
      table: ['table_a', 'table_b'],
    });

    const sql = adapter.queries.find(query => query.includes('system.mutations'))!;
    expect(sql).toContain("WHERE database IN ('db_a', 'db_b')");
    expect(sql).toContain("AND table IN ('table_a', 'table_b')");
  });

  it('uses explicit UTC bounds for mutation history', async () => {
    const adapter = new MockAdapter();
    const tracker = new MergeTracker(adapter);

    await tracker.getMutationHistory({
      timeRange: 'CUSTOM:2026-01-27T14:13:00.000Z,2026-01-27T15:05:00.000Z',
    });

    const historyQuery = adapter.queries.find(query => query.includes('system.mutations'));
    expect(historyQuery).toContain(
      "create_time >= toDateTime('2026-01-27 14:13:00', 'UTC')",
    );
    expect(historyQuery).toContain(
      "create_time <= toDateTime('2026-01-27 15:05:00', 'UTC')",
    );
  });

  it('rejects timezone-ambiguous custom ranges at the core service boundary', async () => {
    const adapter = new MockAdapter();
    const tracker = new MergeTracker(adapter);

    await expect(tracker.getMergeHistory({
      timeRange: 'CUSTOM:2026-07-27T14:13,2026-07-27T15:05',
    })).rejects.toThrow(
      'MergeTracker requires CUSTOM:start,end with explicit Z or UTC offsets',
    );
    expect(adapter.queries).toHaveLength(0);
  });

  it('rejects reversed canonical custom ranges', async () => {
    const adapter = new MockAdapter();
    const tracker = new MergeTracker(adapter);

    await expect(tracker.getMutationHistory({
      timeRange: 'CUSTOM:2026-07-27T15:05:00Z,2026-07-27T14:13:00Z',
    })).rejects.toThrow('Invalid custom time range');
    expect(adapter.queries).toHaveLength(0);
  });
});


it('keeps category sorting available if the connection cannot read table engines', async () => {
  const adapter = new MockAdapter();
  const execute = adapter.executeQuery.bind(adapter);
  adapter.executeQuery = async sql => {
    if (sql.includes('GLOBAL LEFT ANY JOIN')) {
      throw new Error('ACCESS_DENIED: SELECT on system.tables');
    }
    return execute(sql);
  };

  await new MergeTracker(adapter).getMergeHistory({
    hasPartLogPeakMemory: false,
    sort: { field: 'category', direction: 'asc' },
  });

  expect(adapter.queries).toHaveLength(1);
  expect(adapter.queries[0]).toContain('ORDER BY multiIf(');
  expect(adapter.queries[0]).not.toContain('system.tables');
});
