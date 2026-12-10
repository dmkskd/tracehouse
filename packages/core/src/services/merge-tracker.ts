import { hasExplicitOffset, parseUtcDateTimeInput } from '../utils/absolute-timestamp.js';
import type { IClickHouseAdapter } from '../adapters/types.js';
import type { MergeInfo, MergeHistoryRecord, MutationInfo, MutationHistoryRecord, BackgroundPoolMetrics, MutationDependencyInfo, MutationPartStatus, CoDependentMutation, StoragePolicyVolume, MergeTextLog, MergeThroughputEstimate, MergeCpuBucket, MergeSamplesDiagnosis } from '../types/merge.js';
import {
  GET_ACTIVE_MERGES,
  GET_ALL_MERGE_HISTORY,
  GET_MUTATIONS,
  GET_MUTATION_HISTORY,
  GET_MUTATION_CAPABILITIES,
  withMutationKilledCapability,
  GET_BACKGROUND_POOL_METRICS,
  GET_OUTDATED_PARTS_SIZE,
  GET_STORAGE_POLICY_VOLUMES,
  GET_MERGE_TEXT_LOGS_BY_QUERY_ID,
  GET_MERGE_TEXT_LOGS_BY_QUERY_ID_HOST,
  GET_MERGE_TEXT_LOGS_BY_PART_SUFFIX,
  GET_MERGE_TEXT_LOGS_BY_PART_SUFFIX_HOST,
  GET_TABLE_UUID,
  GET_MERGE_HISTORY_BY_PART_NAME,
  GET_MERGE_HISTORY_BY_IDENTITY,
  GET_MERGE_HISTORY_BY_EXACT_TIME,
  GET_MERGE_HISTORY_BY_LEGACY_TIME,
  GET_MERGE_HISTORY_BY_START,
  GET_MERGE_HISTORY_BY_PART_ON_HOST,
  GET_TABLE_COLUMNS,
  GET_MERGE_THROUGHPUT_ESTIMATE,
  GET_TABLE_ENGINES,
  GET_MERGE_CPU_TIMELINE,
  GET_MERGE_CPU_TIMELINE_HOST,
  GET_MERGE_SAMPLES_DIAGNOSIS,
} from '../queries/merge-queries.js';
import {
  buildQuery,
  escapeValue,
  tagQuery,
  eventDateBound,
  utcDateTimeLiteral,
} from '../queries/builder.js';
import { TAB_MERGES, sourceTag } from '../queries/source-tags.js';
import { mapMergeInfo, mapMergeHistoryRecord, mapMutationInfo, mapMutationHistoryRecord, mapBackgroundPoolMetrics, mapMergeTextLog, mapMergeCpuBucket, mapMergeSamplesDiagnosis } from '../mappers/merge-mappers.js';
import { stripMutationVersion } from '../utils/part-name-parser.js';
import { markReplicaMerges, markReplicaMergeHistory, isDeduplicatingEngine, categoryToPartLogCondition, partLogCategoryExpression, deduplicatingEngineCondition } from '../utils/merge-classification.js';
import { probePartLogPeakMemory } from './monitoring-capabilities.js';
import type { MergeCategory } from '../utils/merge-classification.js';

export class MergeTrackerError extends Error {
  constructor(message: string, public readonly cause?: Error) {
    super(message);
    this.name = 'MergeTrackerError';
  }
}

export const MERGE_HISTORY_SORT_FIELDS = [
  'event_time', 'duration_ms', 'rows', 'size_in_bytes', 'throughput',
  'status', 'table', 'hostname', 'category', 'memory',
] as const;

export type MergeHistorySortField = typeof MERGE_HISTORY_SORT_FIELDS[number];
export interface MergeHistorySort {
  field: MergeHistorySortField;
  direction: 'asc' | 'desc';
}

export interface MergeHistoryOptions {
  database?: string | string[];
  table?: string | string[];
  tableContains?: string;
  partName?: string;
  hostname?: string[];
  minDurationMs?: number;
  maxDurationMs?: number;
  minSizeBytes?: number;
  maxSizeBytes?: number;
  minRows?: number;
  maxRows?: number;
  minMemoryBytes?: number;
  maxMemoryBytes?: number;
  minThroughputBytesPerSec?: number;
  maxThroughputBytesPerSec?: number;
  /** Supply the connection capability when already probed. */
  hasPartLogPeakMemory?: boolean;
  sort?: MergeHistorySort;
  excludeSystemDatabases?: boolean;
  /** Push merge category filter into SQL (e.g. 'TTLDelete', 'Mutation'). */
  category?: string | string[];
  /** part_log merge_algorithm values: 'Vertical', 'Horizontal'. */
  algorithm?: string | string[];
  /** Filter terminal merge outcomes. Running merges come from system.merges. */
  status?: string | string[];
  /** Filter failed part operations by ClickHouse error code. */
  errorCode?: number | number[];
  /**
   * ClickHouse interval string (e.g. '1 DAY') or a canonical absolute range.
   * CUSTOM bounds must be ISO instants with `Z` or an explicit UTC offset.
   */
  timeRange?: string | null;
  limit?: number;
}

function filterValues(value?: string | string[]): string[] {
  if (Array.isArray(value)) return value.map(item => item.trim()).filter(Boolean);
  return value?.trim() ? [value.trim()] : [];
}

function parseCanonicalCustomRange(timeRange: string): [string, string] {
  const values = timeRange.slice('CUSTOM:'.length).split(',');
  const [start, end] = values;
  const startMs = start ? parseUtcDateTimeInput(start) : Number.NaN;
  const endMs = end ? parseUtcDateTimeInput(end) : Number.NaN;

  if (
    values.length !== 2
    || !hasExplicitOffset(start)
    || !hasExplicitOffset(end)
    || !Number.isFinite(startMs)
    || !Number.isFinite(endMs)
    || endMs <= startMs
  ) {
    throw new MergeTrackerError(
      'Invalid custom time range: MergeTracker requires CUSTOM:start,end with explicit Z or UTC offsets',
    );
  }

  return [start, end];
}

function historyTimeConditions(timeRange?: string | null): string[] {
  if (!timeRange) return [];
  if (!timeRange.startsWith('CUSTOM:')) return [`event_time >= now() - INTERVAL ${timeRange}`];
  const [start, end] = parseCanonicalCustomRange(timeRange);
  return [`event_time >= ${utcDateTimeLiteral(start)}`, `event_time <= ${utcDateTimeLiteral(end)}`];
}

const PART_LOG_THROUGHPUT = 'if(duration_ms > 0, size_in_bytes / (duration_ms / 1000), 0)';

// Keep text literals opaque to cluster placeholder resolution.
const historyTextLiteral = (value: string) =>
  `'${escapeValue(value).replaceAll('{', '\\x7B').replaceAll('}', '\\x7D')}'`;

/**
 * Inject optional filters into a part_log query.
 * Inserts before the ORDER BY clause so it applies as a WHERE condition.
 */
function injectHistoryFilters(
  sql: string, opts: MergeHistoryOptions, memory: boolean, timeConditions: string[],
): string {
  const clauses: string[] = [];
  const databases = filterValues(opts.database);
  const tables = filterValues(opts.table);
  const categories = filterValues(opts.category);
  const algorithms = filterValues(opts.algorithm);
  const statuses = new Set(filterValues(opts.status).map(value => value.toLowerCase()));
  const errorCodes = (Array.isArray(opts.errorCode)
    ? opts.errorCode
    : opts.errorCode == null ? [] : [opts.errorCode])
    .filter(code => Number.isInteger(code) && code > 0);
  if (databases.length > 0) {
    clauses.push(`database IN (${databases.map(value => `'${escapeValue(value)}'`).join(', ')})`);
  }
  if (tables.length > 0) {
    clauses.push(`table IN (${tables.map(value => `'${escapeValue(value)}'`).join(', ')})`);
  }
  const tableContains = opts.tableContains?.trim();
  if (tableContains) {
    clauses.push(`positionCaseInsensitiveUTF8(concat(database, '.', table), ${historyTextLiteral(tableContains)}) > 0`);
  }
  const partName = opts.partName?.trim();
  if (partName) {
    const needle = historyTextLiteral(partName);
    clauses.push(`(positionCaseInsensitiveUTF8(part_name, ${needle}) > 0 OR arrayExists(part -> positionCaseInsensitiveUTF8(part, ${needle}) > 0, merged_from))`);
  }
  const hosts = filterValues(opts.hostname);
  if (hosts.length > 0) {
    clauses.push(`lowerUTF8(hostName()) IN (${hosts.map(host => historyTextLiteral(host.toLowerCase())).join(', ')})`);
  }
  const ranges = [
    ['duration_ms', opts.minDurationMs, opts.maxDurationMs],
    ['size_in_bytes', opts.minSizeBytes, opts.maxSizeBytes],
    ['rows', opts.minRows, opts.maxRows],
    [`floor(${PART_LOG_THROUGHPUT})`, opts.minThroughputBytesPerSec, opts.maxThroughputBytesPerSec],
    ...(memory ? [['peak_memory_usage', opts.minMemoryBytes, opts.maxMemoryBytes] as const] : []),
  ] as const;
  for (const [column, min, max] of ranges) {
    if (min != null && Number.isFinite(min) && min >= 0) clauses.push(`${column} >= ${min}`);
    if (max != null && Number.isFinite(max)) clauses.push(max < 0 ? '0' : `${column} <= ${max}`);
  }
  if (opts.excludeSystemDatabases) {
    clauses.push(`database NOT IN ('system', 'information_schema', 'INFORMATION_SCHEMA')`);
  }
  if (categories.length > 0) {
    const categoryConditions = categories
      .map(category => categoryToPartLogCondition(category as MergeCategory));
    // If every selected category is representable in part_log, push their OR
    // into SQL. Otherwise fetch the broader set and classify after mapping.
    if (categoryConditions.every((condition): condition is string => condition != null)) {
      clauses.push(`(${categoryConditions.map(condition => `(${condition})`).join(' OR ')})`);
    }
  }
  if (algorithms.length > 0) {
    clauses.push(`merge_algorithm IN (${algorithms.map(historyTextLiteral).join(', ')})`);
  }
  if (statuses.size > 0) {
    const includesOk = statuses.has('ok');
    const includesError = statuses.has('error');
    if (includesOk && !includesError) {
      clauses.push('error = 0');
    } else if (includesError && !includesOk) {
      clauses.push('error != 0');
    } else if (!includesOk && !includesError) {
      // Running merges come from system.merges, never system.part_log.
      clauses.push('0');
    }
  }
  if (errorCodes.length === 1) {
    clauses.push(`error = ${errorCodes[0]}`);
  } else if (errorCodes.length > 1) {
    clauses.push(`error IN (${errorCodes.join(', ')})`);
  }
  clauses.push(...timeConditions);
  if (clauses.length === 0) return sql;
  const extra = clauses.map(c => `    AND ${c}`).join('\n');
  return sql.replace(/(\s+ORDER BY)/, (_, orderBy: string) => `\n${extra}${orderBy}`);
}

function orderMergeHistory(
  sql: string, sort: MergeHistorySort | undefined, memory: boolean, category: string | undefined,
): string {
  if (!sort) return sql;
  const expressions: Record<MergeHistorySortField, string | undefined> = {
    event_time: 'greatest(toInt64(toUnixTimestamp(event_time)) * 1000 - toInt64(duration_ms), 0)',
    duration_ms: 'duration_ms',
    rows: 'rows',
    size_in_bytes: 'size_in_bytes',
    throughput: PART_LOG_THROUGHPUT,
    status: '(error = 0)',
    table: "concat(database, '.', table)",
    hostname: 'hostName()',
    category,
    memory: memory ? 'peak_memory_usage' : undefined,
  };
  const expression = Object.hasOwn(expressions, sort.field) ? expressions[sort.field] : undefined;
  if (!expression) return sql;
  const direction = sort.direction === 'asc' ? 'ASC' : 'DESC';
  const tieBreak = ', event_time_microseconds DESC';
  return sql.replace('ORDER BY event_time DESC', () => `ORDER BY ${expression} ${direction}${tieBreak}`);
}

/**
 * Inject time filter for mutation history queries.
 * Mutation queries use create_time and have a subquery structure,
 * so we inject into the inner FROM clause.
 */
function injectMutationFilters(sql: string, opts: MergeHistoryOptions): string {
  const clauses: string[] = [];
  const databases = filterValues(opts.database);
  const tables = filterValues(opts.table);
  if (databases.length > 0) {
    clauses.push(`database IN (${databases.map(value => `'${escapeValue(value)}'`).join(', ')})`);
  }
  if (tables.length > 0) {
    clauses.push(`table IN (${tables.map(value => `'${escapeValue(value)}'`).join(', ')})`);
  }
  const tr = opts.timeRange;
  if (tr) {
    if (tr.startsWith('CUSTOM:')) {
      const [rawStart, rawEnd] = parseCanonicalCustomRange(tr);
      clauses.push(`create_time >= ${utcDateTimeLiteral(rawStart)}`);
      clauses.push(`create_time <= ${utcDateTimeLiteral(rawEnd)}`);
    } else {
      clauses.push(`create_time >= now() - INTERVAL ${tr}`);
    }
  }
  if (clauses.length === 0) return sql;
  return sql.replace(
    /(FROM\s+\{\{cluster_aware:system\.mutations\}\})\s*\n(\s*\))/,
    `$1\n    WHERE ${clauses.join('\n      AND ')}\n$2`
  );
}

export class MergeTracker {
  private uuidCache = new Map<string, string>();
  /** Last successful table engine snapshot, used if a refresh fails. */
  private engineCache = new Map<string, string>();
  private mutationKilledCapability?: Promise<boolean>;
  private partLogPeakMemoryCapability?: Promise<boolean>;

  constructor(private adapter: IClickHouseAdapter) {}

  private supportsMutationKilledState(): Promise<boolean> {
    if (!this.mutationKilledCapability) {
      this.mutationKilledCapability = this.adapter.executeQuery<{ has_is_killed: unknown }>(
        tagQuery(
          GET_MUTATION_CAPABILITIES,
          sourceTag(TAB_MERGES, 'mutationCapabilities'),
        ),
      ).then(rows => Number(rows[0]?.has_is_killed ?? 0) === 1)
        // Mutation monitoring remains useful when the schema probe is denied.
        // The result explicitly reports that killed-state detection is absent.
        .catch(() => false);
    }
    return this.mutationKilledCapability;
  }

  /**
   * Fetch table engines and update the cache.
   * Lightweight query — one row per table, no part data.
   */
  private async refreshEngineCache(): Promise<ReadonlyMap<string, string>> {
    try {
      const rows = await this.adapter.executeQuery<{ database: string; table: string; engine: string }>(
        tagQuery(GET_TABLE_ENGINES, sourceTag(TAB_MERGES, 'tableEngines'))
      );
      this.engineCache = new Map(rows.map(r => [`${r.database}\0${r.table}`, String(r.engine)]));
    } catch {
      // Reuse the last successful snapshot.
    }
    return this.engineCache;
  }

  /**
   * Enrich merge history records with table engine info and fix
   * LightweightDelete misclassification on dedup engines.
   */
  private enrichWithEngineInfo(records: MergeHistoryRecord[], engines: ReadonlyMap<string, string>): void {
    for (const r of records) {
      const engine = engines.get(`${r.database}\0${r.table}`);
      if (engine) {
        r.table_engine = engine;
        // Fix false positive: dedup engines naturally lose rows during merges
        if (r.merge_reason === 'LightweightDelete' && isDeduplicatingEngine(engine)) {
          r.merge_reason = 'Regular';
        }
      }
    }
  }

  async getActiveMerges(database?: string, table?: string, limit?: number): Promise<MergeInfo[]> {
    try {
      const normalizedLimit = limit == null
        ? null
        : Math.max(1, Math.floor(limit));
      const sql = normalizedLimit == null
        ? GET_ACTIVE_MERGES
        : `${GET_ACTIVE_MERGES}\n  LIMIT ${normalizedLimit}`;
      const rows = await this.adapter.executeQuery(tagQuery(sql, sourceTag(TAB_MERGES, 'activeMerges')));
      let merges = rows.map(mapMergeInfo);

      // Filter by database/table if specified
      if (database) {
        merges = merges.filter(m => m.database === database);
      }
      if (table) {
        merges = merges.filter(m => m.table === table);
      }

      // Detect replica merges: same result_part_name from different hosts
      markReplicaMerges(merges);

      return merges;
    } catch (error) {
      throw new MergeTrackerError('Failed to get active merges', error as Error);
    }
  }

  async getMergeHosts(): Promise<string[]> {
    const rows = await this.adapter.executeQuery<{ hostname: string }>(tagQuery(
      'SELECT DISTINCT hostName() AS hostname FROM {{cluster_aware:system.one}} ORDER BY hostname',
      sourceTag(TAB_MERGES, 'mergeHosts'),
    ));
    return rows.map(row => row.hostname);
  }

  /**
   * The history page may only contain one host. Find the first attempt for its
   * result parts across all hosts in the selected time range.
   */
  private async markHostFilteredReplicas(records: MergeHistoryRecord[], timeConditions: string[]): Promise<void> {
    const candidates = records.filter(row => !row.is_replica_merge && row.event_time_microseconds && row.hostname);
    const key = (row: Pick<MergeHistoryRecord, 'database' | 'table' | 'part_name'>) =>
      JSON.stringify([row.database, row.table, row.part_name]);
    const candidatesByPart = new Map<string, MergeHistoryRecord[]>();
    for (const record of candidates) {
      const part = key(record);
      const group = candidatesByPart.get(part);
      if (group) group.push(record);
      else candidatesByPart.set(part, [record]);
    }
    const parts = [...candidatesByPart.values()].map(group => group[0]);
    // Limit the literal list size independently of the requested display limit.
    for (let offset = 0; offset < parts.length; offset += 100) {
      const batch = parts.slice(offset, offset + 100);
      const tuples = batch.map(row => `(${[row.database, row.table, row.part_name].map(historyTextLiteral).join(', ')})`);
      const rows = await this.adapter.executeQuery<{
        database: string; table: string; part_name: string; first_host: string; first_time: string;
      }>(tagQuery(`
        SELECT database, table, part_name,
          argMin(hostName(), (event_time_microseconds, hostName())) AS first_host,
          concat(toString(min(event_time_microseconds), 'UTC'), 'Z') AS first_time
        FROM {{cluster_aware:system.part_log}}
        WHERE event_type IN ('MergeParts', 'MutatePart', 'MovePart')
          AND (database, table, part_name) IN (${tuples.join(', ')})
          ${timeConditions.map(condition => `AND ${condition}`).join('\n          ')}
        GROUP BY database, table, part_name
      `, sourceTag(TAB_MERGES, 'replicaMergeHistory')));
      for (const first of rows) {
        for (const record of candidatesByPart.get(key(first)) ?? []) {
          const host = record.hostname!;
          const time = record.event_time_microseconds!;
          if (first.first_host !== host
            && (first.first_time < time || (first.first_time === time && first.first_host < host))) {
            record.is_replica_merge = true;
          }
        }
      }
    }
  }

  async getMergeHistory(options: MergeHistoryOptions = {}): Promise<MergeHistoryRecord[]> {
    const limit = options.limit ?? 100;
    try {
      const timeConditions = historyTimeConditions(options.timeRange);
      const memory = options.hasPartLogPeakMemory ?? await (
        this.partLogPeakMemoryCapability ??= probePartLogPeakMemory(this.adapter)
      );
      const sortByCategory = options.sort?.field === 'category';
      const engineColumn = 'merge_engines.engine';
      const fetchRows = (joinEngines: boolean) => {
        const category = sortByCategory
          ? partLogCategoryExpression(joinEngines ? deduplicatingEngineCondition(engineColumn) : '0')
          : undefined;
        let sql = buildQuery(GET_ALL_MERGE_HISTORY, { limit });
        if (memory) sql = sql.replace('hostName() AS hostname', 'hostName() AS hostname,\n    peak_memory_usage');
        if (joinEngines) {
          // Use one engine snapshot for both the ORDER BY expression and the mapper.
          sql = sql.replace('FROM {{cluster_aware:system.part_log}}', () =>
            `, nullIf(${engineColumn}, '') AS engine
  FROM {{cluster_aware:system.part_log}} AS merge_history
  GLOBAL LEFT ANY JOIN (${GET_TABLE_ENGINES}) AS merge_engines USING (database, table)`);
        }
        sql = injectHistoryFilters(orderMergeHistory(sql, options.sort, memory, category), options, memory, timeConditions);
        return this.adapter.executeQuery(tagQuery(sql, sourceTag(TAB_MERGES, 'mergeHistory')));
      };
      const [rows, engines] = sortByCategory
        ? [await fetchRows(true).catch(error => {
          const message = error instanceof Error ? error.message : String(error);
          // Table engines are optional enrichment when catalog access is denied.
          if (/system\.tables/i.test(message) && /ACCESS_DENIED|Code:\s*497\b|Not enough privileges/i.test(message)) {
            return fetchRows(false);
          }
          throw error;
        }), undefined] as const
        : await Promise.all([fetchRows(false), this.refreshEngineCache()]);
      let records = rows.map(mapMergeHistoryRecord);
      if (engines) this.enrichWithEngineInfo(records, engines);
      // Detect replica merges: same part_name from different hosts
      markReplicaMergeHistory(records);
      // Some categories are only known after mapping/enrichment (notably
      // LightweightDelete via rows_diff and deduplicating-engine checks).
      // For SQL-pushed categories this is a defensive consistency check:
      // mapMergeHistoryRecord/refineCategoryWithRowDiff must expose the same
      // category enum value used by categoryToPartLogCondition.
      const categories = filterValues(options.category);
      if (categories.length > 0) {
        records = records.filter(r => categories.includes(r.merge_reason));
      }
      if (filterValues(options.hostname).length > 0) await this.markHostFilteredReplicas(records, timeConditions);
      return records;
    } catch (error) {
      if (error instanceof MergeTrackerError) throw error;
      throw new MergeTrackerError('Failed to get merge history', error as Error);
    }
  }

  async getMutations(): Promise<MutationInfo[]> {
    try {
      const supportsKilledState = await this.supportsMutationKilledState();
      const sql = buildQuery(
        withMutationKilledCapability(GET_MUTATIONS, supportsKilledState),
        {},
      );
      const rows = await this.adapter.executeQuery(tagQuery(sql, sourceTag(TAB_MERGES, 'mutations')));
      return rows.map(mapMutationInfo);
    } catch (error) {
      throw new MergeTrackerError('Failed to get mutations', error as Error);
    }
  }

  async getMutationHistory(options: MergeHistoryOptions = {}): Promise<MutationHistoryRecord[]> {
    const limit = options.limit ?? 100;
    try {
      // Validate and inject caller filters before performing a capability
      // probe, so invalid input never causes a server round-trip.
      const template = injectMutationFilters(GET_MUTATION_HISTORY, options);
      const supportsKilledState = await this.supportsMutationKilledState();
      const sql = buildQuery(
        withMutationKilledCapability(template, supportsKilledState),
        { limit },
      );
      // Note: do NOT apply injectHistoryFilters here — system.mutations lacks duration_ms/size_in_bytes columns.
      const rows = await this.adapter.executeQuery(tagQuery(sql, sourceTag(TAB_MERGES, 'mutationHistory')));
      return rows.map(mapMutationHistoryRecord);
    } catch (error) {
      if (error instanceof MergeTrackerError) throw error;
      throw new MergeTrackerError('Failed to get mutation history', error as Error);
    }
  }

  async getBackgroundPoolMetrics(): Promise<BackgroundPoolMetrics> {
    try {
      // Fetch pool metrics and outdated parts size in parallel
      const [poolRows, sizeRows] = await Promise.all([
        this.adapter.executeQuery(tagQuery(GET_BACKGROUND_POOL_METRICS, sourceTag(TAB_MERGES, 'poolMetrics'))),
        this.adapter.executeQuery(tagQuery(GET_OUTDATED_PARTS_SIZE, sourceTag(TAB_MERGES, 'outdatedParts'))),
      ]);
      
      const poolRow = poolRows.length > 0 ? poolRows[0] : {};
      const sizeRow = sizeRows.length > 0 ? sizeRows[0] : undefined;
      
      return mapBackgroundPoolMetrics(poolRow, sizeRow);
    } catch (error) {
      throw new MergeTrackerError('Failed to get background pool metrics', error as Error);
    }
  }

  /**
   * Get storage policy volume mapping: disk → { volume, policy }.
   * Used to resolve logical volume/policy names for TTL move events.
   */
  async getStoragePolicyVolumes(): Promise<StoragePolicyVolume[]> {
    try {
      const rows = await this.adapter.executeQuery<{
        policy_name: string;
        volume_name: string;
        disks: string[];
      }>(tagQuery(GET_STORAGE_POLICY_VOLUMES, sourceTag(TAB_MERGES, 'storagePolicies')));
      return rows.map(row => ({
        policyName: String(row.policy_name),
        volumeName: String(row.volume_name),
        disks: Array.isArray(row.disks) ? row.disks.map(String) : [],
      }));
    } catch (error) {
      console.error('[MergeTracker] getStoragePolicyVolumes error:', error);
      return [];
    }
  }

  /**
   * The merge record on `hostname` whose attempt started at `startedMs`
   * (within `toleranceMs`), or null. See GET_MERGE_HISTORY_BY_START.
   */
  async getMergeHistoryByStart(
    database: string,
    table: string,
    partName: string,
    hostname: string,
    startedMs: number,
    toleranceMs: number,
  ): Promise<MergeHistoryRecord | null> {
    try {
      const sql = buildQuery(GET_MERGE_HISTORY_BY_START, {
        database, table, part_name: partName, hostname,
        started_ms: Math.round(startedMs), tolerance_ms: Math.round(toleranceMs),
      });
      const rows = await this.adapter.executeQuery(tagQuery(sql, sourceTag(TAB_MERGES, 'mergeHistoryByStart')));
      return rows.length === 0 ? null : mapMergeHistoryRecord(rows[0]);
    } catch (error) {
      throw new MergeTrackerError('Failed to get merge history by start', error as Error);
    }
  }

  /**
   * Look up a single MergeHistoryRecord by database + table + part_name.
   * With host, event_type and event_time_microseconds, the record with exactly
   * that time, or null; with the full identity (host, event_time, event_type)
   * the record nearest that time;
   * with only a host, the most recent record on that host (replicas record the
   * same part name independently); with neither, the most recent on any host.
   * Returns null if no matching part_log entry is found.
   */
  async getMergeHistoryByPartName(
    database: string,
    table: string,
    partName: string,
    selectedRecord?: Partial<Pick<MergeHistoryRecord, 'hostname' | 'event_time' | 'event_time_microseconds' | 'event_type'>>,
  ): Promise<MergeHistoryRecord | null> {
    try {
      const hostname = selectedRecord?.hostname;
      const hasExactTime = !!(hostname && selectedRecord.event_time_microseconds && selectedRecord.event_type);
      const hasStableIdentity = !!(hostname && selectedRecord.event_time && selectedRecord.event_type);
      const params = { database, table, part_name: partName };
      // Explicitly zoned identities are absolute. Old unzoned links remain opaque
      // server-rendered keys: match their original text and reject ambiguity.
      const legacyExactTime = hasExactTime && !hasExplicitOffset(selectedRecord!.event_time_microseconds);
      const exactTemplate = legacyExactTime ? GET_MERGE_HISTORY_BY_LEGACY_TIME : GET_MERGE_HISTORY_BY_EXACT_TIME;
      const sql = hasExactTime
        ? buildQuery(exactTemplate, {
          ...params,
          hostname: hostname!,
          event_type: selectedRecord!.event_type!,
          event_time_us: selectedRecord!.event_time_microseconds!,
        })
        : hasStableIdentity
        ? buildQuery(GET_MERGE_HISTORY_BY_IDENTITY, {
          ...params,
          hostname: hostname!,
          event_time: selectedRecord!.event_time!,
          event_type: selectedRecord!.event_type!,
        })
        : hostname
          ? buildQuery(GET_MERGE_HISTORY_BY_PART_ON_HOST, { ...params, hostname })
          : buildQuery(GET_MERGE_HISTORY_BY_PART_NAME, params);
      const rows = await this.adapter.executeQuery(tagQuery(sql, sourceTag(TAB_MERGES, 'mergeHistoryByPart')));
      if (rows.length === 0 || (legacyExactTime && rows.length !== 1)) return null;
      return mapMergeHistoryRecord(rows[0]);
    } catch (error) {
      console.error('[MergeTracker] getMergeHistoryByPartName error:', error);
      return null;
    }
  }

  /**
   * Get the column names for a table, ordered by position.
   * Used for vertical merge progress (showing remaining columns).
   */
  async getTableColumns(database: string, table: string): Promise<string[]> {
    try {
      const sql = buildQuery(GET_TABLE_COLUMNS, { database, table });
      const rows = await this.adapter.executeQuery<{ name: string }>(tagQuery(sql, sourceTag(TAB_MERGES, 'tableColumns')));
      // Deduplicate in case GROUP BY wasn't sufficient (e.g. subcolumns)
      const seen = new Set<string>();
      return rows.map(r => String(r.name)).filter(n => seen.has(n) ? false : (seen.add(n), true));
    } catch (error) {
      console.error('[MergeTracker] getTableColumns error:', error);
      return [];
    }
  }

  /**
   * Fetch text_log messages correlated to a merge/mutation event.
   *
   * Strategy:
   * 1. If query_id is available (user-triggered mutations, newer CH), use exact match.
   * 2. Otherwise, correlate by time window: look for log messages from the table's
   *    logger within the merge's time window (event_time - duration → event_time).
   *    Also matches messages mentioning the result part name.
   *
   * This is fuzzy for case 2 — we may pick up unrelated messages or miss some —
   * but something is better than nothing for debugging merge behavior.
   */
  /**
     * Fetch text_log messages correlated to a merge/mutation event.
     *
     * Strategy (in priority order):
     * 1. If query_id is available from part_log, use exact match.
     * 2. Construct the merge query_id as `{table_uuid}::{part_name}` — ClickHouse
     *    uses this format in system.text_log for background merges even though
     *    part_log.query_id is empty. Try exact match with this constructed ID.
     * 3. Fall back to time-window correlation with logger name matching.
     */
    /**
       * Fetch text_log messages for a merge/mutation event.
       *
       * ClickHouse logs background merges to system.text_log with query_id
       * formatted as `{table_uuid}::{result_part_name}`. We look up the table
       * UUID and construct this ID for an exact match.
       */
      async getMergeEventTextLogs(record: {
        query_id?: string;
        event_time: string;
        event_time_microseconds?: string;
        duration_ms: number;
        database: string;
        table: string;
        part_name: string;
        hostname?: string;
      }): Promise<MergeTextLog[]> {
        try {
          // query_id is reused by retries. Bound every lookup to this attempt,
          // before LIMIT so an earlier attempt cannot consume the result budget.
          const attemptEnd = record.event_time_microseconds || record.event_time;
          const attemptParams = {
            attempt_end: attemptEnd,
            attempt_duration_ms: Math.max(0, Math.ceil(record.duration_ms)),
            // part_log duration is in whole milliseconds. Legacy records only
            // carry completion seconds, so allow their missing fractional second.
            attempt_slack_ms: record.event_time_microseconds ? 1 : 1000,
          };
          const startMs = parseUtcDateTimeInput(attemptEnd) - attemptParams.attempt_duration_ms - attemptParams.attempt_slack_ms;
          const dateBound = eventDateBound(new Date(startMs).toISOString());

          // Strategy 1: exact match on uuid::part_name (fast path).
          // ClickHouse logs background merges with query_id = {uuid}::{part_name}.
          const uuid = await this.resolveTableUuid(record.database, record.table);
          if (uuid) {
            const queryId = `${uuid}::${record.part_name}`;
            const exactTemplate = record.hostname
              ? GET_MERGE_TEXT_LOGS_BY_QUERY_ID_HOST
              : GET_MERGE_TEXT_LOGS_BY_QUERY_ID;
            const exactParams: Record<string, string> = { query_id: queryId };
            if (record.hostname) exactParams.hostname = record.hostname;
            const exactSql = buildQuery(exactTemplate.replace('{event_date_bound}', dateBound), { ...exactParams, ...attemptParams });
            const exactRows = await this.adapter.executeQuery(tagQuery(exactSql, sourceTag(TAB_MERGES, 'mergeTextLogs')));
            if (exactRows.length > 0) return exactRows.map(mapMergeTextLog);
          }

          // Strategy 2: if part_log has a query_id (e.g. user-triggered mutation),
          // try exact match on that.
          if (record.query_id) {
            const exactTemplate = record.hostname
              ? GET_MERGE_TEXT_LOGS_BY_QUERY_ID_HOST
              : GET_MERGE_TEXT_LOGS_BY_QUERY_ID;
            const partLogParams: Record<string, string> = { query_id: record.query_id };
            if (record.hostname) partLogParams.hostname = record.hostname;
            const partLogSql = buildQuery(exactTemplate.replace('{event_date_bound}', dateBound), { ...partLogParams, ...attemptParams });
            const partLogRows = await this.adapter.executeQuery(tagQuery(partLogSql, sourceTag(TAB_MERGES, 'mergeTextLogsPartLogQid')));
            if (partLogRows.length > 0) return partLogRows.map(mapMergeTextLog);
          }

          // Strategy 3: suffix LIKE — match query_id ending with '::{part_name}'.
          // On Replicated database clusters the internal UUID used in text_log
          // may differ from system.tables.uuid. The suffix LIKE pattern matches
          // regardless of which UUID prefix is used. Fast (~150ms) with
          // event_date partition pruning.
          const suffixTemplate = record.hostname
            ? GET_MERGE_TEXT_LOGS_BY_PART_SUFFIX_HOST
            : GET_MERGE_TEXT_LOGS_BY_PART_SUFFIX;
          const suffixParams: Record<string, string> = { query_id_suffix: `%::${record.part_name}` };
          if (record.hostname) suffixParams.hostname = record.hostname;
          const suffixSql = buildQuery(suffixTemplate.replace('{event_date_bound}', dateBound), { ...suffixParams, ...attemptParams });
          const suffixRows = await this.adapter.executeQuery(tagQuery(suffixSql, sourceTag(TAB_MERGES, 'mergeTextLogsSuffix')));
          if (suffixRows.length > 0) return suffixRows.map(mapMergeTextLog);

          // Strategy 3b: for mutated parts, also try the base part name
          // (without mutation version). e.g. 202602_651_873_3_709 → %::202602_651_873_3
          const baseName = stripMutationVersion(record.part_name);
          if (baseName) {
            const baseParams: Record<string, string> = { query_id_suffix: `%::${baseName}` };
            if (record.hostname) baseParams.hostname = record.hostname;
            const baseSql = buildQuery(suffixTemplate.replace('{event_date_bound}', dateBound), { ...baseParams, ...attemptParams });
            const baseRows = await this.adapter.executeQuery(tagQuery(baseSql, sourceTag(TAB_MERGES, 'mergeTextLogsBasePart')));
            if (baseRows.length > 0) return baseRows.map(mapMergeTextLog);
          }

          return [];
        } catch (error) {
          console.error('[MergeTracker] getMergeEventTextLogs error:', error);
          return [];
        }
      }

  /** Table UUID from system.tables, cached per table. Undefined when the table has none. */
  private async resolveTableUuid(database: string, table: string): Promise<string | undefined> {
    const cacheKey = `${database}.${table}`;
    const cached = this.uuidCache.get(cacheKey);
    if (cached) return cached;
    const uuidSql = buildQuery(GET_TABLE_UUID, { database, table });
    const uuidRows = await this.adapter.executeQuery<{ uuid: string }>(tagQuery(uuidSql, sourceTag(TAB_MERGES, 'tableUuid')));
    const uuid = uuidRows.length > 0 ? String(uuidRows[0].uuid) : '';
    if (!uuid || uuid === '00000000-0000-0000-0000-000000000000') return undefined;
    this.uuidCache.set(cacheKey, uuid);
    return uuid;
  }

  /**
   * CPU cores over time for one merge/mutation attempt, from system.trace_log
   * CPU profiler samples scaled to the part_log CPU total (GET_MERGE_CPU_TIMELINE).
   *
   * The merge query_id is `{table_uuid}::{part_name}`. Pass `merge_query_id`
   * when the exact id is already known (e.g. from the merge's text_log rows,
   * which also covers Replicated databases where system.tables.uuid differs);
   * otherwise it is built from system.tables.uuid.
   *
   * Returns [] when the CPU total is unknown or no query_id can be formed.
   * Buckets with `total_samples = 0` mean trace_log has no samples for this attempt.
   */
  async getMergeCpuTimeline(record: {
    event_time: string;
    event_time_microseconds?: string;
    duration_ms: number;
    database: string;
    table: string;
    part_name: string;
    hostname?: string;
    /** part_log ProfileEvents['OSCPUVirtualTimeMicroseconds'] for this attempt */
    cpu_us: number;
    merge_query_id?: string;
  }): Promise<MergeCpuBucket[]> {
    if (!(record.cpu_us > 0) || !(record.duration_ms > 0)) return [];
    try {
      let queryId = record.merge_query_id;
      if (!queryId) {
        const uuid = await this.resolveTableUuid(record.database, record.table);
        if (!uuid) return [];
        queryId = `${uuid}::${record.part_name}`;
      }
      const attemptEnd = record.event_time_microseconds || record.event_time;
      const durationMs = Math.ceil(record.duration_ms);
      const startMs = parseUtcDateTimeInput(attemptEnd) - durationMs;
      const dateBound = eventDateBound(new Date(startMs).toISOString());
      const template = record.hostname ? GET_MERGE_CPU_TIMELINE_HOST : GET_MERGE_CPU_TIMELINE;
      const params: Record<string, string | number> = {
        query_id: queryId,
        attempt_end: attemptEnd,
        attempt_duration_ms: durationMs,
        cpu_us: Math.round(record.cpu_us),
      };
      if (record.hostname) params.hostname = record.hostname;
      const sql = buildQuery(template.replace('{event_date_bound}', dateBound), params);
      const rows = await this.adapter.executeQuery(tagQuery(sql, sourceTag(TAB_MERGES, 'mergeCpuTimeline')));
      return rows.map(mapMergeCpuBucket);
    } catch (error) {
      throw new MergeTrackerError('Failed to fetch merge CPU timeline', error instanceof Error ? error : undefined);
    }
  }

  /**
   * Facts for explaining why a merge attempt has no tracehouse.merges_history
   * samples on its host (GET_MERGE_SAMPLES_DIAGNOSIS). Interpret with
   * explainMissingMergeSamples().
   */
  async getMergeSamplesDiagnosis(record: {
    database: string;
    table: string;
    part_name: string;
    hostname: string;
    event_time: string;
    event_time_microseconds?: string;
    duration_ms: number;
  }): Promise<MergeSamplesDiagnosis> {
    try {
      const sql = buildQuery(GET_MERGE_SAMPLES_DIAGNOSIS, {
        database: record.database,
        table: record.table,
        part_name: record.part_name,
        hostname: record.hostname,
        attempt_end: record.event_time_microseconds || record.event_time,
        attempt_duration_ms: Math.max(0, Math.ceil(record.duration_ms)),
      });
      const rows = await this.adapter.executeQuery(tagQuery(sql, sourceTag(TAB_MERGES, 'mergeSamplesDiagnosis')));
      return mapMergeSamplesDiagnosis(rows[0] ?? {});
    } catch (error) {
      throw new MergeTrackerError('Failed to diagnose missing merge samples', error instanceof Error ? error : undefined);
    }
  }

  /**
   * Get historical merge throughput estimates for a table, grouped by algorithm and size bucket.
   * Used to estimate remaining time for active merges.
   */
  async getMergeThroughputEstimate(database: string, table: string): Promise<MergeThroughputEstimate[]> {
    try {
      const sql = buildQuery(GET_MERGE_THROUGHPUT_ESTIMATE, { database, table });
      const rows = await this.adapter.executeQuery<{
        merge_algorithm: string;
        size_bucket_lower: string | number;
        merge_count: string | number;
        avg_bytes_per_sec: string | number;
        median_bytes_per_sec: string | number;
        avg_duration_ms: string | number;
        avg_size_bytes: string | number;
      }>(tagQuery(sql, sourceTag(TAB_MERGES, 'throughputEstimate')));
      return rows.map(r => ({
        merge_algorithm: String(r.merge_algorithm),
        size_bucket_lower: Number(r.size_bucket_lower),
        merge_count: Number(r.merge_count),
        avg_bytes_per_sec: Number(r.avg_bytes_per_sec),
        median_bytes_per_sec: Number(r.median_bytes_per_sec),
        avg_duration_ms: Number(r.avg_duration_ms),
        avg_size_bytes: Number(r.avg_size_bytes),
      }));
    } catch (error) {
      throw new MergeTrackerError('Failed to fetch merge throughput estimates', error instanceof Error ? error : undefined);
    }
  }

  /**
   * Compute mutation dependency info by cross-referencing mutations with active merges.
   * This is a pure computation — no extra queries needed.
   */
  analyzeMutationDependencies(
    mutation: MutationInfo,
    allMutations: MutationInfo[],
    activeMerges: MergeInfo[],
  ): MutationDependencyInfo {
    const allParts = [
      ...mutation.parts_to_do_names,
      ...mutation.parts_in_progress_names,
    ];

    // Build a lookup: part name → active merge (includes mutation merges)
    const tableMerges = activeMerges.filter(
      m => m.database === mutation.database && m.table === mutation.table,
    );
    const partToMerge = new Map<string, MergeInfo>();
    for (const merge of tableMerges) {
      for (const src of merge.source_part_names) {
        partToMerge.set(src, merge);
      }
    }

    // Classify each part
    const inProgressSet = new Set(mutation.parts_in_progress_names);
    const partStatuses: MutationPartStatus[] = allParts.map(partName => {
      const merge = partToMerge.get(partName);
      if (inProgressSet.has(partName) && merge) {
        // Part is in progress AND there's an active merge processing it
        return {
          part_name: partName,
          status: 'mutating' as const,
          merge_result_part: merge.result_part_name,
          merge_progress: merge.progress,
          merge_elapsed: merge.elapsed,
        };
      }
      if (inProgressSet.has(partName)) {
        // Part is in progress but no active merge visible yet
        return { part_name: partName, status: 'mutating' as const };
      }
      if (merge && !merge.is_mutation) {
        // Part is in a regular merge (will subsume pending mutations)
        return {
          part_name: partName,
          status: 'merging' as const,
          merge_result_part: merge.result_part_name,
          merge_progress: merge.progress,
          merge_elapsed: merge.elapsed,
        };
      }
      return { part_name: partName, status: 'idle' as const };
    });

    // Find co-dependent mutations (other mutations on same table sharing parts)
    const myParts = new Set(allParts);
    const coDeps: CoDependentMutation[] = [];
    for (const other of allMutations) {
      if (other.mutation_id === mutation.mutation_id) continue;
      if (other.database !== mutation.database || other.table !== mutation.table) continue;
      const otherParts = [...other.parts_to_do_names, ...other.parts_in_progress_names];
      const shared = otherParts.filter(p => myParts.has(p));
      if (shared.length > 0) {
        coDeps.push({
          mutation_id: other.mutation_id,
          command: other.command,
          shared_parts_count: shared.length,
          shared_parts: shared,
        });
      }
    }

    // Count parts covered by any active merge (mutating with merge + regular merging)
    const mergingParts = partStatuses.filter(p => p.status === 'merging');
    const mutatingWithMerge = partStatuses.filter(p => p.status === 'mutating' && p.merge_result_part);
    const allCoveredParts = [...mergingParts, ...mutatingWithMerge];
    const uniqueMerges = new Set(allCoveredParts.map(p => p.merge_result_part).filter(Boolean));

    return {
      mutation_id: mutation.mutation_id,
      database: mutation.database,
      table: mutation.table,
      part_statuses: partStatuses,
      co_dependent_mutations: coDeps.sort((a, b) => b.shared_parts_count - a.shared_parts_count),
      parts_covered_by_merges: allCoveredParts.length,
      active_merges_covering: uniqueMerges.size,
    };
  }
}
