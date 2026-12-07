/**
 * SQL query templates for query analysis.
 *
 * Extracted from backend/services/query_analyzer.py. All placeholders
 * use {param} syntax compatible with buildQuery().
 */

import { escapeValue, eventDateBoundForParameter } from './builder.js';
import { CPU_TIME_US } from './profile-events-expressions.js';

/** Running-query hash expression; see withProcessesNormalizedQueryHashCapability. */
const PROCESSES_NORMALIZED_QUERY_HASH_EXPRESSION = 'toString(normalized_query_hash) AS normalized_query_hash';

/**
 * system.processes.normalized_query_hash is optional (capability
 * 'processes_normalized_query_hash'); without it the column reads as ''.
 */
export function withProcessesNormalizedQueryHashCapability(sql: string, supported: boolean): string {
  return sql.replace(
    PROCESSES_NORMALIZED_QUERY_HASH_EXPRESSION,
    supported ? PROCESSES_NORMALIZED_QUERY_HASH_EXPRESSION : "'' AS normalized_query_hash",
  );
}

/**
 * Get currently running queries from system.processes. Pass through
 * withProcessesNormalizedQueryHashCapability before running.
 */
export const RUNNING_QUERIES = `
  SELECT
    query_id,
    user,
    query,
    query_kind,
    elapsed,
    memory_usage,
    read_rows,
    read_bytes,
    total_rows_approx,
    IF(total_rows_approx > 0, read_rows / total_rows_approx, 0) AS progress,
    is_initial_query,
    initial_query_id,
    hostName() AS hostname,
    ${PROCESSES_NORMALIZED_QUERY_HASH_EXPRESSION}
  FROM {{cluster_aware:system.processes}}
  WHERE is_cancelled = 0
  ORDER BY elapsed DESC
`;

/**
 * Options for building query history SQL
 */
export interface QueryHistorySQLOptions {
  /** Filter by specific user */
  user?: string;
  /** Filter by minimum duration in ms */
  minDurationMs?: number;
  /** Filter by minimum memory usage in bytes */
  minMemoryBytes?: number;
  /** Filter by query text (case-insensitive contains) */
  queryText?: string;
  /** Filter by query ID (case-insensitive contains) */
  queryId?: string;
}

/**
 * Build query history SQL with optional filters.
 * 
 * Always requires: start_date, start_time, end_time, limit params
 * Optional params based on options: user, min_duration_ms, min_memory_bytes, query_text, query_id
 * 
 * @example
 * ```ts
 * // Basic query
 * const sql = buildQueryHistorySQL();
 * const result = buildQuery(sql, { start_date: '2024-01-01', start_time: '...', end_time: '...', limit: 100 });
 * 
 * // With filters
 * const sql = buildQueryHistorySQL({ user: 'default', minDurationMs: 1000 });
 * const result = buildQuery(sql, { start_date: '...', ..., user: 'default', min_duration_ms: 1000 });
 * ```
 */
export function buildQueryHistorySQL(options: QueryHistorySQLOptions = {}): string {
  const filters: string[] = [
    `event_date >= ${eventDateBoundForParameter('start_date')}`,
    'event_time >= {start_time}',
    'event_time <= {end_time}',
    "type IN ('QueryFinish', 'ExceptionBeforeStart', 'ExceptionWhileProcessing')",
  ];

  if (options.user !== undefined) {
    filters.push('user = {user}');
  }

  if (options.minDurationMs !== undefined) {
    filters.push('query_duration_ms >= {min_duration_ms}');
  }

  if (options.minMemoryBytes !== undefined) {
    filters.push('memory_usage >= {min_memory_bytes}');
  }

  if (options.queryText !== undefined) {
    filters.push('positionCaseInsensitive(query, {query_text}) > 0');
  }

  if (options.queryId !== undefined) {
    filters.push('positionCaseInsensitive(query_id, {query_id}) > 0');
  }

  return `
  SELECT
    query_id,
    type,
    toString(query_start_time, 'UTC') AS query_start_time,
    query_duration_ms,
    read_rows,
    read_bytes,
    result_rows,
    result_bytes,
    memory_usage,
    query,
    exception,
    user,
    client_hostname,
    query_kind,
    databases,
    tables,
    ${CPU_TIME_US} AS cpu_time_us,
    ProfileEvents['NetworkSendBytes'] AS network_send_bytes,
    ProfileEvents['NetworkReceiveBytes'] AS network_receive_bytes,
    ProfileEvents['ReadBufferFromFileDescriptorReadBytes'] AS disk_read_bytes,
    ProfileEvents['WriteBufferFromFileDescriptorWriteBytes'] AS disk_write_bytes,
    ProfileEvents['SelectedParts'] AS selected_parts,
    ProfileEvents['SelectedPartsTotal'] AS selected_parts_total,
    ProfileEvents['SelectedMarks'] AS selected_marks,
    ProfileEvents['SelectedMarksTotal'] AS selected_marks_total,
    ProfileEvents['SelectedRanges'] AS selected_ranges,
    ProfileEvents['MarkCacheHits'] AS mark_cache_hits,
    ProfileEvents['MarkCacheMisses'] AS mark_cache_misses,
    ProfileEvents['OSIOWaitMicroseconds'] AS io_wait_us,
    ProfileEvents['RealTimeMicroseconds'] AS real_time_us,
    ProfileEvents['UserTimeMicroseconds'] AS user_time_us,
    ProfileEvents['SystemTimeMicroseconds'] AS system_time_us,
    is_initial_query,
    initial_query_id,
    initial_address,
    hostName() AS hostname
  FROM {{cluster_aware:system.query_log}}
  WHERE ${filters.join('\n    AND ')}
  ORDER BY event_time DESC
  LIMIT {limit}
`;
}

/** Default query history SQL (no filters) */
export const QUERY_HISTORY = buildQueryHistorySQL();

/**
 * Get child queries for a distributed (coordinator) query.
 * Returns child queries that share the same initial_query_id but are not the initial query.
 *
 * Requires: initial_query_id param
 */
export const SUB_QUERIES = `
  SELECT
    query_id,
    toString(normalized_query_hash) AS normalized_query_hash,
    hostName() AS hostname,
    query_duration_ms,
    memory_usage,
    read_rows,
    read_bytes,
    ProfileEvents['SelectedParts'] AS selected_parts,
    ProfileEvents['SelectedPartsTotal'] AS selected_parts_total,
    ProfileEvents['SelectedMarks'] AS selected_marks,
    ProfileEvents['SelectedMarksTotal'] AS selected_marks_total,
    ProfileEvents['SelectedRanges'] AS selected_ranges,
    -- How many threads the row's RealTimeMicroseconds is summed over. Without
    -- it a large Parked share is unreadable: a short query that started 20
    -- threads has most of them alive and idle, which is a different finding
    -- from one thread genuinely blocked.
    length(thread_ids) AS thread_count,
    -- Time-composition counters. Without these the Distributed timeline falls
    -- back to solid bars whenever topology inference fails and this query is
    -- the only source — the bars would silently lose their explanation.
    ProfileEvents['RealTimeMicroseconds'] AS real_time_us,
    ${CPU_TIME_US} AS cpu_time_us,
    ProfileEvents['OSIOWaitMicroseconds'] AS io_wait_us,
    ProfileEvents['OSCPUWaitMicroseconds'] AS cpu_wait_us,
    ProfileEvents['NetworkReceiveElapsedMicroseconds'] AS net_recv_wait_us,
    ProfileEvents['NetworkSendElapsedMicroseconds'] AS net_send_wait_us,
    if(length(formatted_query) > 0, formatted_query, query) AS query_preview,
    exception_code,
    exception,
    toString(query_start_time_microseconds, 'UTC') AS query_start_time_microseconds
  FROM {{cluster_aware:system.query_log}}
  WHERE initial_query_id = {initial_query_id}
    AND is_initial_query = 0
    AND type IN ('QueryFinish', 'ExceptionWhileProcessing', 'ExceptionBeforeStart')
    AND event_date >= {event_date_bound}
  ORDER BY query_duration_ms DESC
  LIMIT 50
`;

/**
 * Get raw query_log executions for distributed topology inference.
 * Unlike SUB_QUERIES, this intentionally does not group by query_id because
 * parallel-replica leader/reader roles can share a query id on the same host.
 *
 * Requires: initial_query_id param
 */
export const DISTRIBUTED_TOPOLOGY_EXECUTIONS = `
  SELECT
    query_id,
    initial_query_id,
    is_initial_query,
    toString(normalized_query_hash) AS normalized_query_hash,
    hostName() AS hostname,
    query_kind,
    toString(query_start_time_microseconds, 'UTC') AS query_start_time_microseconds,
    query_duration_ms,
    memory_usage,
    read_rows,
    read_bytes,
    written_rows,
    written_bytes,
    result_rows,
    result_bytes,
    tables,
    if(length(formatted_query) > 0, formatted_query, query) AS query_preview,
    Settings,
    ProfileEvents,
    ${CPU_TIME_US} AS cpu_time_us
  FROM {{cluster_aware:system.query_log}}
  WHERE (initial_query_id = {initial_query_id} OR query_id = {initial_query_id})
    AND type IN ('QueryFinish', 'ExceptionWhileProcessing', 'ExceptionBeforeStart')
    AND event_date >= {event_date_bound}
  ORDER BY query_start_time_microseconds ASC, is_initial_query DESC, query_duration_ms DESC
  LIMIT 200
`;

/**
 * Get raw query_log executions by exact query ids. Used to pull write-side
 * cascade rows such as AsyncInsertFlush, which may not share initial_query_id
 * with the client-visible INSERT.
 *
 * Requires: caller to replace {{query_id_list}} with a parenthesised, quoted list.
 */
export const DISTRIBUTED_TOPOLOGY_EXECUTIONS_BY_QUERY_IDS = `
  SELECT
    query_id,
    initial_query_id,
    is_initial_query,
    toString(normalized_query_hash) AS normalized_query_hash,
    hostName() AS hostname,
    query_kind,
    toString(query_start_time_microseconds, 'UTC') AS query_start_time_microseconds,
    query_duration_ms,
    memory_usage,
    read_rows,
    read_bytes,
    written_rows,
    written_bytes,
    result_rows,
    result_bytes,
    tables,
    if(length(formatted_query) > 0, formatted_query, query) AS query_preview,
    Settings,
    ProfileEvents,
    ${CPU_TIME_US} AS cpu_time_us
  FROM {{cluster_aware:system.query_log}}
  WHERE query_id IN ({{query_id_list}})
    AND type IN ('QueryFinish', 'ExceptionWhileProcessing', 'ExceptionBeforeStart')
    AND event_date >= {event_date_bound}
  ORDER BY query_start_time_microseconds ASC, is_initial_query DESC, query_duration_ms DESC
  LIMIT 200
`;

/**
 * Get static host -> shard/replica mapping for configured clusters.
 */
export const DISTRIBUTED_TOPOLOGY_CLUSTER_HOSTS = `
  SELECT
    host_name,
    shard_num,
    replica_num,
    cluster
  FROM {{cluster_aware:system.clusters}}
  GROUP BY host_name, shard_num, replica_num, cluster
  ORDER BY cluster, shard_num, replica_num, host_name
  LIMIT 1000
`;

/**
 * Get processor profile hints for distributed topology inference.
 * Requires: initial_query_id param
 */
const PROCESSOR_PLAN_STEP_NAME_EXPRESSION =
  'plan_step_name /* tracehouse:capability=processor_plan_step_name */';
const PROCESSOR_PLAN_STEP_DESCRIPTION_EXPRESSION =
  'plan_step_description /* tracehouse:capability=processor_plan_step_description */';

/**
 * Resolve plan-step columns that are absent from older
 * system.processors_profile_log schemas. Processor names still provide useful
 * topology evidence, so the compatible fallback preserves the result shape
 * with empty plan-step fields.
 */
export function withProcessorPlanStepCapability(sql: string, supported: boolean): string {
  return sql
    .replaceAll(
      PROCESSOR_PLAN_STEP_NAME_EXPRESSION,
      supported ? 'plan_step_name' : "'' AS plan_step_name",
    )
    .replaceAll(
      PROCESSOR_PLAN_STEP_DESCRIPTION_EXPRESSION,
      supported ? 'plan_step_description' : "'' AS plan_step_description",
    );
}

export const DISTRIBUTED_TOPOLOGY_PROCESSORS = `
  SELECT
    query_id,
    initial_query_id,
    hostName() AS hostname,
    ${PROCESSOR_PLAN_STEP_NAME_EXPRESSION},
    ${PROCESSOR_PLAN_STEP_DESCRIPTION_EXPRESSION},
    name AS processor_name
  FROM {{cluster_aware:system.processors_profile_log}}
  WHERE (initial_query_id = {initial_query_id} OR query_id = {initial_query_id})
    AND event_date >= {event_date_bound}
  ORDER BY event_time_microseconds ASC
  LIMIT 1000
`;

/**
 * Get text_log breadcrumbs for distributed execution phase enrichment.
 * This is intentionally not the primary topology source. The service uses it
 * after query_log/ProfileEvents/cluster/processors data to explain hand-offs
 * and merge phases when ClickHouse emits clear coordinator log lines.
 *
 * Requires: caller to replace {{query_id_list}} with a parenthesised, quoted list.
 */
export const DISTRIBUTED_TOPOLOGY_TEXT_LOGS = `
  SELECT
    toString(event_time_microseconds, 'UTC') AS event_time_microseconds,
    query_id,
    level,
    logger_name AS source,
    message,
    thread_name
  FROM {{cluster_aware:system.text_log}}
  WHERE query_id IN ({{query_id_list}})
    AND event_date >= {event_date_bound}
  ORDER BY event_time_microseconds ASC
  LIMIT 1000
`;

/**
 * Get async insert log rows that link a client INSERT query id to the later
 * AsyncInsertFlush query id.
 *
 * Requires: caller to replace {{query_id_list}} with a parenthesised, quoted list.
 */
export const DISTRIBUTED_TOPOLOGY_ASYNC_INSERT_LOGS = `
  SELECT
    toString(event_time_microseconds, 'UTC') AS event_time_microseconds,
    hostname,
    query_id,
    flush_query_id,
    database,
    table,
    format,
    data_kind,
    status,
    exception,
    rows,
    bytes,
    toString(flush_time_microseconds, 'UTC') AS flush_time_microseconds,
    timeout_milliseconds
  FROM {{cluster_aware:system.asynchronous_insert_log}}
  WHERE (query_id IN ({{query_id_list}}) OR flush_query_id IN ({{query_id_list}}))
    AND event_date >= {event_date_bound}
  ORDER BY event_time_microseconds ASC
  LIMIT 1000
`;

/**
 * Get child query rows for a batch of coordinator query IDs.
 * Returns one row per child query execution, grouped by initial_query_id in the service layer.
 *
 * Requires: caller to replace {{initial_query_id_list}} with a parenthesised, quoted list.
 * Requires: limit_per_initial_query param
 */
export const BATCH_SUB_QUERIES = `
  SELECT
    initial_query_id,
    query_id,
    normalized_query_hash,
    hostname,
    query_duration_ms,
    memory_usage,
    read_rows,
    read_bytes,
    selected_parts,
    selected_parts_total,
    selected_marks,
    selected_marks_total,
    selected_ranges,
    thread_count,
    cpu_time_us,
    query_preview,
    exception_code,
    exception,
    toString(query_start_time_microseconds, 'UTC') AS query_start_time_microseconds
  FROM (
    SELECT
      *,
      row_number() OVER (
        PARTITION BY initial_query_id
        ORDER BY query_start_time_microseconds ASC, query_duration_ms DESC
      ) AS rn
    FROM (
      SELECT
        initial_query_id,
        query_id,
        toString(normalized_query_hash) AS normalized_query_hash,
        hostName() AS hostname,
        query_duration_ms,
        memory_usage,
        read_rows,
        read_bytes,
        ProfileEvents['SelectedParts'] AS selected_parts,
        ProfileEvents['SelectedPartsTotal'] AS selected_parts_total,
        ProfileEvents['SelectedMarks'] AS selected_marks,
        ProfileEvents['SelectedMarksTotal'] AS selected_marks_total,
        ProfileEvents['SelectedRanges'] AS selected_ranges,
        length(thread_ids) AS thread_count,
        ${CPU_TIME_US} AS cpu_time_us,
        if(length(formatted_query) > 0, formatted_query, query) AS query_preview,
        exception_code,
        exception,
        query_start_time_microseconds
      FROM {{cluster_aware:system.query_log}}
      WHERE initial_query_id IN ({{initial_query_id_list}})
        AND initial_query_id != ''
        AND is_initial_query = 0
        AND type IN ('QueryFinish', 'ExceptionWhileProcessing', 'ExceptionBeforeStart')
        AND event_date >= {event_date_bound}
    )
  )
  WHERE rn <= {limit_per_initial_query}
  ORDER BY initial_query_id ASC, query_start_time_microseconds ASC, query_duration_ms DESC
`;

/**
 * Get the set of initial_query_id values that have child queries,
 * scoped to a specific set of candidate query IDs.
 *
 * The caller injects the IN list directly (via escapeValue) so this
 * template only needs an event_date bound for partition pruning.
 *
 * Requires: caller to replace {{query_id_list}} with a parenthesised, quoted list.
 */
export const COORDINATOR_IDS = `
  SELECT DISTINCT initial_query_id
  FROM {{cluster_aware:system.query_log}}
  WHERE initial_query_id IN ({{query_id_list}})
    AND event_date >= ${eventDateBoundForParameter('start_date')}
    AND is_initial_query = 0
    AND type IN ('QueryFinish', 'ExceptionWhileProcessing', 'ExceptionBeforeStart')
`;

/**
 * Get the set of initial_query_id values from currently running child queries.
 * Used to tag coordinator queries in the running queries list.
 */
export const RUNNING_COORDINATOR_IDS = `
  SELECT DISTINCT initial_query_id
  FROM {{cluster_aware:system.processes}}
  WHERE is_initial_query = 0
    AND initial_query_id != ''
`;

/**
 * Get detailed information for a specific query by query_id.
 * Returns all available metadata from query_log for deep analysis.
 * 
 * Requires: query_id param
 */
export const QUERY_DETAIL = `
  SELECT
    -- Basic info
    query_id,
    type,
    toString(query_start_time, 'UTC') AS query_start_time,
    toString(query_start_time_microseconds, 'UTC') AS query_start_time_microseconds,
    query_duration_ms,
    query,
    formatted_query,
    query_kind,
    toString(normalized_query_hash) AS normalized_query_hash,
    toString(sipHash64(query)) AS query_hash,
    user,
    current_database,
    
    -- Resource usage
    read_rows,
    read_bytes,
    written_rows,
    written_bytes,
    result_rows,
    result_bytes,
    memory_usage,
    
    -- Threading
    thread_ids,
    
    -- Objects touched
    databases,
    tables,
    columns,
    partitions,
    projections,
    views,
    
    -- Functions and features used
    used_functions,
    used_aggregate_functions,
    used_aggregate_function_combinators,
    used_table_functions,
    used_storages,
    used_formats,
    used_dictionaries,
    
    -- Error info
    exception_code,
    exception,
    stack_trace,
    
    -- Client info
    client_hostname,
    client_name,
    client_version_major,
    client_version_minor,
    client_version_patch,
    interface,
    http_method,
    http_user_agent,
    
    -- Distributed query info
    is_initial_query,
    initial_user,
    initial_query_id,
    initial_address,
    toString(initial_query_start_time, 'UTC') AS initial_query_start_time,
    
    -- Settings and profile events (full maps)
    Settings,
    ProfileEvents,
    
    -- Cache usage
    query_cache_usage,
    
    -- Log comment (if set)
    log_comment,
    
    -- Server hostname
    hostName() AS hostname
    
  FROM {{cluster_aware:system.query_log}}
  WHERE query_id = {query_id}
    AND type IN ('QueryFinish', 'ExceptionWhileProcessing', 'ExceptionBeforeStart')
    AND event_date >= {event_date_bound}
  ORDER BY is_initial_query DESC, event_time DESC
  LIMIT 1
`;

/**
 * Get ProfileEvents breakdown for a query.
 * Useful for detailed performance analysis.
 *
 * event_date bound added to avoid full table scan — query_log is partitioned
 * by event_date, and query_id is NOT the primary key (PK is event_date, event_time).
 * Without this, ClickHouse opens every partition to find the matching query_id.
 *
 * Requires: query_id param
 */
export const QUERY_PROFILE_EVENTS = `
  SELECT
    query_id,
    ProfileEvents
  FROM {{cluster_aware:system.query_log}}
  WHERE query_id = {query_id}
    AND type = 'QueryFinish'
    AND event_date >= {event_date_bound}
  LIMIT 1
`;

/**
 * Get the query_log flush interval from server settings.
 * Used to know how long to wait before reading from query_log after executing queries.
 */
export const QUERY_LOG_FLUSH_INTERVAL = `
  SELECT value
  FROM system.server_settings
  WHERE name = 'query_log_flush_interval_milliseconds'
  LIMIT 1
`;

/**
 * Executions of one query for the History tab: by normalized_query_hash, or
 * with exact = 1 by sipHash64(query). Last 30 days, newest {limit}, returned
 * oldest first. GROUP BY query_id drops the duplicate rows clusterAllReplicas
 * returns from replicas of the same shard.
 *
 * Requires: hash (UInt64), exact (0/1), limit params
 */
export const SIMILAR_QUERIES = `
  SELECT * FROM (
    SELECT
      query_id,
      -- Microseconds: many executions can start within the same second.
      toString(any(similar_rows.query_start_time_microseconds), 'UTC') AS query_start_time,
      any(query_duration_ms) AS query_duration_ms,
      any(read_rows) AS read_rows,
      any(read_bytes) AS read_bytes,
      any(result_rows) AS result_rows,
      any(memory_usage) AS memory_usage,
      any(${CPU_TIME_US}) AS cpu_time_us,
      any(user) AS user,
      any(hostName()) AS client_hostname,
      any(exception_code) AS exception_code,
      any(exception) AS exception,
      any(Settings) AS Settings,
      any(query) AS query,
      any(query_kind) AS query_kind
    FROM {{cluster_aware:system.query_log}} AS similar_rows
    WHERE if({exact:UInt8} = 1, sipHash64(similar_rows.query), similar_rows.normalized_query_hash) = {hash:UInt64}
      AND type IN ('QueryFinish', 'ExceptionWhileProcessing', 'ExceptionBeforeStart')
      AND event_date >= today() - 30
    GROUP BY query_id
    ORDER BY any(similar_rows.query_start_time_microseconds) DESC
    LIMIT {limit:UInt32}
  )
  ORDER BY query_start_time ASC
`;

/**
 * Summary of the runs the History tab shows: the same set as SIMILAR_QUERIES
 * (newest {limit} by hash, last 30 days), optionally only those started inside
 * the zoomed window. Percentiles use quantiles(), linear interpolation like the
 * per-bucket latency trend.
 *
 * Requires: hash (UInt64), exact (0/1), limit, zoomed (0/1), from_ms, to_ms (Unix ms)
 */
export const SIMILAR_QUERIES_STATS = `
  SELECT
    count() AS executions,
    countIf(exception_code != 0) AS errors,
    avg(query_duration_ms) AS avg_duration_ms,
    stddevPop(query_duration_ms) AS stddev_duration_ms,
    avg(cpu_time_us) AS avg_cpu_us,
    stddevPop(cpu_time_us) AS stddev_cpu_us,
    avg(memory_usage) AS avg_memory_bytes,
    stddevPop(memory_usage) AS stddev_memory_bytes,
    quantiles(0.05, 0.5, 0.95, 0.99)(query_duration_ms) AS duration_q,
    quantiles(0.05, 0.5, 0.95, 0.99)(cpu_time_us) AS cpu_q,
    quantiles(0.05, 0.5, 0.95, 0.99)(memory_usage) AS memory_q,
    quantiles(0.05, 0.5, 0.95, 0.99)(result_rows) AS rows_q
  FROM (
    SELECT
      query_id,
      any(similar_rows.query_start_time_microseconds) AS started,
      any(query_duration_ms) AS query_duration_ms,
      any(${CPU_TIME_US}) AS cpu_time_us,
      any(memory_usage) AS memory_usage,
      any(result_rows) AS result_rows,
      any(exception_code) AS exception_code
    FROM {{cluster_aware:system.query_log}} AS similar_rows
    WHERE if({exact:UInt8} = 1, sipHash64(similar_rows.query), similar_rows.normalized_query_hash) = {hash:UInt64}
      AND type IN ('QueryFinish', 'ExceptionWhileProcessing', 'ExceptionBeforeStart')
      AND event_date >= today() - 30
    GROUP BY query_id
    ORDER BY started DESC
    LIMIT {limit:UInt32}
  )
  WHERE {zoomed:UInt8} = 0
    -- Millisecond comparison, as the chart places runs by millisecond.
    OR toUnixTimestamp64Milli(started) BETWEEN {from_ms:Int64} AND {to_ms:Int64}
`;

/**
 * Duration trend per query pattern for the query list: p50/p95/p99 per time
 * bucket plus over the whole range, for the patterns shown on the current page.
 *
 * Successful executions only (type = 'QueryFinish'): failures end early or late
 * and would hide how long the pattern normally takes.
 * The per-bucket quantile states are merged for the whole-range percentiles,
 * so both come from one scan.
 *
 * Requires: start_date, start_time, end_time, bucket_seconds,
 * normalized_query_hashes (comma-separated UInt64 values)
 */
export const QUERY_LATENCY_TRENDS = `
  SELECT
    toString(normalized_query_hash) AS normalized_query_hash,
    sum(bucket_calls) AS calls,
    quantilesMerge(0.5, 0.95, 0.99)(duration_state) AS percentiles_ms,
    arraySort(b -> b.1, groupArray((bucket_start, bucket_calls, finalizeAggregation(duration_state)))) AS buckets
  FROM (
    SELECT
      normalized_query_hash,
      toUnixTimestamp(toStartOfInterval(event_time, toIntervalSecond({bucket_seconds:UInt32}))) AS bucket_start,
      count() AS bucket_calls,
      quantilesState(0.5, 0.95, 0.99)(query_duration_ms) AS duration_state
    FROM {{cluster_aware:system.query_log}}
    WHERE event_date >= ${eventDateBoundForParameter('start_date')}
      AND event_time >= {start_time}
      AND event_time <= {end_time}
      AND type = 'QueryFinish'
      AND normalized_query_hash IN (
        SELECT toUInt64(arrayJoin(splitByChar(',', {normalized_query_hashes:String})))
      )
    GROUP BY normalized_query_hash, bucket_start
  )
  GROUP BY normalized_query_hash
`;

/**
 * Get query statistics aggregated by normalized_query_hash.
 * Shows avg/min/max/count for similar queries.
 * 
 * Requires: start_date, start_time, end_time, limit params
 */
export const QUERY_PATTERNS = `
  SELECT
    normalized_query_hash,
    any(query) AS sample_query,
    count() AS execution_count,
    avg(query_duration_ms) AS avg_duration_ms,
    max(query_duration_ms) AS max_duration_ms,
    min(query_duration_ms) AS min_duration_ms,
    avg(memory_usage) AS avg_memory,
    max(memory_usage) AS max_memory,
    avg(read_rows) AS avg_read_rows,
    sum(read_rows) AS total_read_rows,
    countIf(exception_code != 0) AS error_count
  FROM {{cluster_aware:system.query_log}}
  WHERE event_date >= ${eventDateBoundForParameter('start_date')}
    AND event_time >= {start_time}
    AND event_time <= {end_time}
    AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
  GROUP BY normalized_query_hash
  ORDER BY execution_count DESC
  LIMIT {limit}
`;

/**
 * Get default values for specific settings from system.settings.
 * Used to show what the default value was before it was overridden.
 * 
 * Note: This query uses arrayJoin to filter by setting names passed as an array.
 * Requires: setting_names param (array of setting names)
 */
export const SETTINGS_DEFAULTS = `
  SELECT
    name,
    default,
    description,
    type
  FROM system.settings
  WHERE name IN ({setting_names})
  ORDER BY name
`;


/**
 * Get per-thread breakdown for a specific query from system.query_thread_log.
 * Returns one row per thread that participated in the query execution.
 *
 * Requires: query_id param
 */
export const QUERY_THREAD_BREAKDOWN = `
  SELECT
    thread_name,
    thread_id,
    query_duration_ms,
    read_rows,
    read_bytes,
    written_rows,
    written_bytes,
    memory_usage,
    peak_memory_usage,
    toString(event_time_microseconds, 'UTC') AS event_time_microseconds,
    toString(query_start_time_microseconds, 'UTC') AS query_start_time_microseconds,
    toString(initial_query_start_time_microseconds, 'UTC') AS initial_query_start_time_microseconds,
    ${CPU_TIME_US} AS cpu_time_us,
    ProfileEvents['UserTimeMicroseconds'] AS user_time_us,
    ProfileEvents['SystemTimeMicroseconds'] AS system_time_us,
    ProfileEvents['OSIOWaitMicroseconds'] AS io_wait_us,
    ProfileEvents['RealTimeMicroseconds'] AS real_time_us,
    ProfileEvents['ReadBufferFromFileDescriptorReadBytes'] AS disk_read_bytes,
    ProfileEvents['WriteBufferFromFileDescriptorWriteBytes'] AS disk_write_bytes,
    ProfileEvents['NetworkSendBytes'] AS network_send_bytes,
    ProfileEvents['NetworkReceiveBytes'] AS network_receive_bytes
  FROM {{cluster_aware:system.query_thread_log}}
  WHERE query_id = {query_id}
    AND event_date >= {event_date_bound}
  ORDER BY peak_memory_usage DESC
`;

/**
 * Fetch human-readable descriptions for all profile events from system.events.
 * Intended to be called once at connection time and cached.
 */
export const PROFILE_EVENT_DESCRIPTIONS = `
  SELECT event, description FROM system.events ORDER BY event
`;

/** Build a scoped comment lookup for qualified columns recorded in query_log. */
export function buildColumnCommentsSQL(
  columns: Array<{ database: string; table: string; name: string }>,
): string {
  const conditions = columns.map(column =>
    `(c.database = '${escapeValue(column.database)}' AND c.table = '${escapeValue(column.table)}' AND c.name = '${escapeValue(column.name)}')`
  ).join(' OR ');

  return `
    SELECT
      c.database AS database,
      c.table AS table,
      c.name AS name,
      any(c.comment) AS comment
    FROM {{cluster_aware:system.columns}} AS c
    WHERE (${conditions || '0'}) AND length(c.comment) > 0
    GROUP BY c.database, c.table, c.name
  `;
}

/**
 * Per-processor stall summary for one query, from system.processors_profile_log.
 *
 * Answers the question query_log cannot: when a query's thread time is mostly
 * parked, which pipeline stage was blocked and on which side. `input_wait` means
 * starved waiting for upstream data; `output_wait` means back-pressured because
 * downstream could not consume.
 *
 * These are per-processor wall times and overlap heavily across concurrent
 * processors — measured at 3x to 100x a query's thread-time residual. They are
 * usable to *rank* stages, never to apportion a duration.
 *
 * Requires: query_id param. Gate on the processors_profile_log capability.
 */
export const QUERY_PIPELINE_STALL = `
  SELECT
    name,
    sum(input_wait_elapsed_us) AS input_wait_us,
    sum(output_wait_elapsed_us) AS output_wait_us,
    sum(elapsed_us) AS active_us
  FROM {{cluster_aware:system.processors_profile_log}}
  WHERE (query_id = {query_id} OR initial_query_id = {query_id})
    AND event_date >= {event_date_bound}
  GROUP BY name
  ORDER BY greatest(input_wait_us, output_wait_us) DESC
  LIMIT 10
`;

/**
 * Blocked-stack profile for one query, from system.trace_log Real samples.
 *
 * Layer 3 of the parked-time explanation (see utils/blocked-stacks.ts). `Real`
 * traces fire on a per-thread wall-clock timer, so they sample threads while
 * blocked. A sample whose top frame does not symbolize is in a syscall; the
 * first ClickHouse frame beneath names what it is waiting for.
 *
 * REQUIRES allow_introspection_functions, which is commonly denied to read-only
 * users and on hosted offerings — probe before running, and treat failure as
 * "layer unavailable" rather than an error.
 *
 * Requires: query_id param.
 */
export const QUERY_BLOCKED_STACKS = `
  SELECT
    arrayFirst(
      frame -> frame != '' AND positionCaseInsensitive(frame, 'DB::') > 0,
      arrayMap(addr -> demangle(addressToSymbol(addr)), trace)
    ) AS blocked_in,
    count() AS samples
  FROM {{cluster_aware:system.trace_log}}
  WHERE (query_id = {query_id} OR initial_query_id = {query_id})
    AND trace_type = 'Real'
    AND event_date >= {event_date_bound}
    AND demangle(addressToSymbol(trace[1])) = ''
  GROUP BY blocked_in
  HAVING blocked_in != ''
  ORDER BY samples DESC
  LIMIT 20
`;
