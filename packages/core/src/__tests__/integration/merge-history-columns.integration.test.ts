import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { tagQuery } from '../../queries/builder.js';
import type { IClickHouseAdapter, TaggedQuery } from '../../adapters/types.js';
import { MergeTracker, type MergeHistoryOptions, type MergeHistorySortField } from '../../services/merge-tracker.js';
import { startClickHouse, stopClickHouse, type TestClickHouseContext } from './setup/clickhouse-container.js';

// Run production SQL on ClickHouse with deterministic part-log inputs, including
// multiple host names and an older failure that cannot appear under LIMIT 1 by time.
const partLog = `values(
  'event_time DateTime, event_time_microseconds DateTime64(6), database String, table String,
   part_name String, merged_from Array(String), event_type String, merge_reason String, merge_algorithm String,
   duration_ms UInt64, size_in_bytes UInt64, rows UInt64, peak_memory_usage UInt64,
   read_rows UInt64, bytes_uncompressed UInt64, read_bytes UInt64, error UInt16, exception String, server_host String',
  ('2026-01-03', '2026-01-03', 'analytics', 'zulu', 'newest', [], 'MovePart', 'NotAMerge', 'Undecided',
    200000000, 800, 40, 400, 40, 0, 0, 0, '', 'node-c'),
  ('2026-01-02', '2026-01-02', 'analytics', 'alpha_archive', 'archived', [], 'MutatePart', 'NotAMerge', 'Horizontal',
    40, 400, 20, 200, 20, 0, 0, 0, '', 'node-b'),
  ('2026-01-01', '2026-01-01', 'analytics', 'alpha', 'older', ['source_123'], 'MergeParts', 'RegularMerge', 'Vertical',
    60, 600, 30, 600, 31, 0, 0, 241, 'failure', 'node-a')
)`;

describe('Merges activity columns on ClickHouse', { tags: ['merge-engine'] }, () => {
  let ctx: TestClickHouseContext;
  let tracker: MergeTracker;

  function trackerFor(log: string, engines?: string): MergeTracker {
    const adapter: IClickHouseAdapter = {
      executeQuery<T extends Record<string, unknown>>(sql: TaggedQuery) {
        const history = sql.replace('{{cluster_aware:system.part_log}}', () => log)
          .replaceAll('hostName()', 'server_host');
        const query = engines ? history.replace('{{cluster_aware:system.tables}}', () => engines) : history;
        return ctx.adapter.executeQuery<T>(tagQuery(query, 'mergeHistoryFixture'));
      },
    };
    return new MergeTracker(adapter);
  }

  beforeAll(async () => {
    ctx = await startClickHouse();
    tracker = trackerFor(partLog);
  });

  afterAll(async () => {
    if (ctx) await stopClickHouse(ctx);
  });

  it.each<[MergeHistoryOptions, string[]]>([
    [{ table: 'alpha' }, ['older']],
    [{ tableContains: 'ALPHA' }, ['archived', 'older']],
    [{ tableContains: 'ICS.ALPHA', table: 'alpha' }, ['older']],
    [{ tableContains: '%_' }, []],
    [{ partName: 'SOURCE_123' }, ['older']],
    [{ partName: 'LDER' }, ['older']],
    [{ hostname: ['NODE-A'] }, ['older']],
    [{ algorithm: ['Vertical'] }, ['older']],
    [{ algorithm: ['Horizontal', 'Vertical'] }, ['archived', 'older']],
    [{ minDurationMs: 60, maxDurationMs: 60 }, ['older']],
    [{ minSizeBytes: 600, maxSizeBytes: 600 }, ['older']],
    [{ minRows: 30, maxRows: 30 }, ['older']],
    [{ minMemoryBytes: 600, maxMemoryBytes: 600 }, ['older']],
    [{ minThroughputBytesPerSec: 10000, maxThroughputBytesPerSec: 10000 }, ['archived']],
    [{ maxThroughputBytesPerSec: 0 }, ['newest']],
  ])('applies %j before LIMIT', async (options, parts) => {
    const history = await tracker.getMergeHistory({ hasPartLogPeakMemory: true, limit: parts.length || 1, ...options });
    expect(history.map(record => record.part_name)).toEqual(parts);
  });

  it.each<[MergeHistorySortField, string, string]>([
    ['event_time', 'newest', 'archived'],
    ['status', 'older', 'newest'],
    ['table', 'older', 'newest'],
    ['hostname', 'older', 'newest'],
    ['category', 'older', 'newest'],
    ['memory', 'archived', 'older'],
  ])('keeps the first %s row in both directions', async (field, ascending, descending) => {
    const limit = 1;
    const options = { hasPartLogPeakMemory: true, limit };
    const asc = await tracker.getMergeHistory({ ...options, sort: { field, direction: 'asc' } });
    const desc = await tracker.getMergeHistory({ ...options, sort: { field, direction: 'desc' } });
    expect(asc.map(record => record.part_name)).toEqual([ascending]);
    expect(desc.map(record => record.part_name)).toEqual([descending]);
    if (field === 'category') expect(asc[0].merge_reason).toBe('LightweightDelete');
    if (field === 'memory') expect(desc[0].peak_memory_usage).toBe(600);
  });

  it('uses the joined table engine for category ordering and display', async () => {
    const engines = "values('database String, name String, engine String', ('analytics', 'alpha', 'ReplicatedReplacingMergeTree'))";
    const [row] = await trackerFor(partLog, engines).getMergeHistory({
      hasPartLogPeakMemory: true, limit: 1, sort: { field: 'category', direction: 'asc' },
    });
    expect(row).toMatchObject({ part_name: 'older', merge_reason: 'Regular', table_engine: 'ReplicatedReplacingMergeTree' });
  });

  it('classifies a completed replica even when the first host is outside the filtered page', async () => {
    const logWithReplica = `${partLog.slice(0, -2)},
      ('2026-01-01', '2026-01-01 00:00:00.500000', 'analytics', 'alpha', 'older', ['source_123'],
        'MergeParts', 'RegularMerge', 'Vertical', 60, 600, 30, 600, 31, 0, 0, 0, '', 'node-b')
    )`;
    const [row] = await trackerFor(logWithReplica).getMergeHistory({
      hostname: ['node-b'], table: 'alpha', hasPartLogPeakMemory: true, limit: 1,
      timeRange: 'CUSTOM:2026-01-01T00:00:00Z,2026-01-02T00:00:00Z',
    });
    expect(row).toMatchObject({ hostname: 'node-b', part_name: 'older', is_replica_merge: true });
  });

  it('falls back when the part log lacks peak memory', async () => {
    const adapter: IClickHouseAdapter = {
      executeQuery<T extends Record<string, unknown>>(sql: TaggedQuery) {
        return ctx.adapter.executeQuery<T>(
          tagQuery(
            sql.replace('{{cluster_aware:system.part_log}}', () => `(SELECT * EXCEPT peak_memory_usage FROM ${partLog})`)
              .replaceAll('hostName()', 'server_host'),
            'mergeHistoryFixture',
          ),
        );
      },
    };
    const [row] = await new MergeTracker(adapter).getMergeHistory({
      hasPartLogPeakMemory: false,
      minMemoryBytes: 500,
      sort: { field: 'memory', direction: 'desc' },
      limit: 1,
    });
    expect(row.part_name).toBe('newest');
  });
});
