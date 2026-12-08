/**
 * SQL for the query list (system.query_log), with its filters, the optional
 * Calls filter (a join on QueryFinish counts per normalized query) and the
 * sort applied before LIMIT. Returns the final SQL with parameters bound.
 */
import { buildQuery, eventDateBound, escapeValue, utcDateTime, type QueryParameter } from './builder.js';
import { APP_SOURCE_PREFIX } from './source-tags.js';
import { CPU_TIME_US } from './profile-events-expressions.js';

export interface QueryHistoryOptions {
  start_date: string;
  start_time: string;
  end_time: string;
  limit?: number;
  /** Exact user names */
  user?: string | string[];
  /** Parts of user names, case-insensitive; any may match */
  user_contains?: string | string[];
  query_id?: string | string[];
  query_text?: string;
  min_duration_ms?: number;
  max_duration_ms?: number;
  min_memory_bytes?: number;
  max_memory_bytes?: number;
  /** Inclusive CPU time bounds (CPU_TIME_US), microseconds */
  min_cpu_us?: number;
  max_cpu_us?: number;
  /** Successful executions of the same normalized query over the whole selected window. */
  min_calls?: number;
  max_calls?: number;
  exclude_app_queries?: boolean;
  /** Filter by query kind (SELECT, INSERT, etc.) */
  query_kind?: string | string[];
  /** Filter by activity status: 'running', 'success', and/or 'error'. */
  status?: string | string[];
  /** Filter terminal failures by ClickHouse exception code. */
  exception_code?: number | number[];
  /** Filter by database name (case-insensitive contains on databases array) */
  database?: string | string[];
  /** Filter by table name (case-insensitive contains on tables array) */
  table?: string | string[];
  /** Filter by ClickHouse server hostname (case-insensitive contains). */
  hostname?: string | string[];
  /**
   * Sort applied before LIMIT, so the limit keeps e.g. the slowest queries of
   * the window rather than the slowest of the latest rows. Fields without a
   * query_log column fall back to the latest finished.
   */
  order_by?: string;
  order_dir?: 'asc' | 'desc';
}

/** Sort fields the history query can order by on the server. */
const HISTORY_ORDER_COLUMNS: Record<string, string> = {
  query_start_time: 'query_start_time_microseconds',
  query_duration_ms: 'query_duration_ms',
  read_rows: 'read_rows',
  read_bytes: 'read_bytes',
  result_rows: 'result_rows',
  memory_usage: 'memory_usage',
  cpu_time_us: CPU_TIME_US,
  // Errors after successes ascending, first descending.
  status: 'exception_code != 0',
  query_kind: 'query_kind',
  user: 'user',
  hostname: 'hostName()',
  // 'calls' comes from the separate latency-trends query, so it sorts the
  // loaded page only and the server keeps its default order.
};

function historyOrderBy(field?: string, direction?: 'asc' | 'desc'): string {
  const column = field ? HISTORY_ORDER_COLUMNS[field] : undefined;
  if (!column) return 'event_time DESC';
  return `${column} ${direction === 'asc' ? 'ASC' : 'DESC'}, event_time DESC`;
}

function filterValues(value?: string | string[]): string[] {
  if (Array.isArray(value)) return value.map(item => item.trim()).filter(Boolean);
  return value?.trim() ? [value.trim()] : [];
}

export function buildQueryHistoryListSQL(options: QueryHistoryOptions): string {
  const limit = options.limit ?? 100;
  
  const params: Record<string, QueryParameter> = {
    start_time: utcDateTime(options.start_time),
    end_time: utcDateTime(options.end_time),
    limit,
  };

  // Build WHERE conditions dynamically
  let whereConditions = [
    `event_date >= ${eventDateBound(options.start_date)}`,
    "event_time >= {start_time}",
    "event_time <= {end_time}",
    "type IN ('QueryFinish', 'ExceptionBeforeStart', 'ExceptionWhileProcessing')"
  ];

  const users = filterValues(options.user);
  if (users.length) {
    const userList = users.map(value => `'${escapeValue(value)}'`).join(', ');
    whereConditions.push(`user IN (${userList})`);
  }

  // Part of a user name (column filter); `user` above stays an exact match.
  const userParts = filterValues(options.user_contains);
  if (userParts.length) {
    const matches = userParts.map((value, index) => {
      const key = `filter_user_contains_${index}`;
      params[key] = value;
      return `positionCaseInsensitive(user, {${key}}) > 0`;
    });
    whereConditions.push(matches.length === 1 ? matches[0]! : `(${matches.join(' OR ')})`);
  }

  if (options.min_duration_ms != null) {
    whereConditions.push("query_duration_ms >= {min_duration_ms}");
    params.min_duration_ms = options.min_duration_ms;
  }

  if (options.max_duration_ms != null) {
    whereConditions.push("query_duration_ms <= {max_duration_ms}");
    params.max_duration_ms = options.max_duration_ms;
  }

  if (options.min_cpu_us != null) {
    whereConditions.push(`${CPU_TIME_US} >= {min_cpu_us}`);
    params.min_cpu_us = options.min_cpu_us;
  }

  if (options.max_cpu_us != null) {
    whereConditions.push(`${CPU_TIME_US} <= {max_cpu_us}`);
    params.max_cpu_us = options.max_cpu_us;
  }

  if (options.max_memory_bytes != null) {
    whereConditions.push("memory_usage <= {max_memory_bytes}");
    params.max_memory_bytes = options.max_memory_bytes;
  }

  if (options.min_memory_bytes != null) {
    whereConditions.push("memory_usage >= {min_memory_bytes}");
    params.min_memory_bytes = options.min_memory_bytes;
  }

  if (options.query_text) {
    whereConditions.push("positionCaseInsensitive(query, {query_text}) > 0");
    params.query_text = options.query_text;
  }

  const queryIds = filterValues(options.query_id);
  if (queryIds.length) {
    const ids = queryIds.flatMap(value =>
      value.split(/[\s,]+/).map(item => item.trim()).filter(Boolean)
    );
    if (ids.length > 1) {
      // Multiple IDs: exact match via IN list
      const inList = ids.map(id => `'${escapeValue(id)}'`).join(', ');
      whereConditions.push(`query_id IN (${inList})`);
    } else {
      // Single value: substring match (existing behaviour)
      whereConditions.push("positionCaseInsensitive(query_id, {query_id}) > 0");
      params.query_id = ids[0]!;
    }
  }

  if (options.exclude_app_queries) {
    whereConditions.push(`positionCaseInsensitive(query, {exclude_app_tag}) = 0`);
    params.exclude_app_tag = APP_SOURCE_PREFIX;
  }

  const queryKinds = filterValues(options.query_kind);
  if (queryKinds.length) {
    const queryKindList = queryKinds.map(value => `'${escapeValue(value)}'`).join(', ');
    whereConditions.push(`query_kind IN (${queryKindList})`);
  }

  const statusValues = filterValues(options.status);
  if (statusValues.length) {
    const statuses = new Set(statusValues.map(value => value.toLowerCase()));
    const terminalTypes: string[] = [];
    if (statuses.has('success')) terminalTypes.push('QueryFinish');
    if (statuses.has('error')) {
      terminalTypes.push('ExceptionBeforeStart', 'ExceptionWhileProcessing');
    }
    if (terminalTypes.length === 0) {
      // Running queries come from system.processes, never query_log.
      whereConditions.push('0');
    } else if (terminalTypes.length === 1) {
      whereConditions.push(`type = '${escapeValue(terminalTypes[0])}'`);
    } else if (terminalTypes.length < 3) {
      whereConditions.push(`type IN (${terminalTypes.map(type => `'${escapeValue(type)}'`).join(', ')})`);
    }
  }

  const exceptionCodes = (Array.isArray(options.exception_code)
    ? options.exception_code
    : options.exception_code == null ? [] : [options.exception_code])
    .filter(code => Number.isInteger(code) && code >= 0);
  if (exceptionCodes.length === 1) {
    whereConditions.push('exception_code = {exception_code}');
    params.exception_code = exceptionCodes[0]!;
  } else if (exceptionCodes.length > 1) {
    whereConditions.push(`exception_code IN (${exceptionCodes.join(', ')})`);
  }

  const databases = filterValues(options.database);
  if (databases.length) {
    const matches = databases.map((value, index) => {
      const key = `filter_database_${index}`;
      params[key] = value;
      return `positionCaseInsensitive(x, {${key}}) > 0`;
    });
    whereConditions.push(`arrayExists(x -> ${matches.length === 1 ? matches[0] : `(${matches.join(' OR ')})`}, databases)`);
  }

  const tables = filterValues(options.table);
  if (tables.length) {
    const matches = tables.map((value, index) => {
      const key = `filter_table_${index}`;
      params[key] = value;
      return `positionCaseInsensitive(x, {${key}}) > 0`;
    });
    whereConditions.push(`arrayExists(x -> ${matches.length === 1 ? matches[0] : `(${matches.join(' OR ')})`}, tables)`);
  }

  const hostnames = filterValues(options.hostname);
  if (hostnames.length) {
    const matches = hostnames.map((value, index) => {
      const key = `filter_hostname_${index}`;
      params[key] = value;
      return `positionCaseInsensitive(hostName(), {${key}}) > 0`;
    });
    whereConditions.push(matches.length === 1 ? matches[0]! : `(${matches.join(' OR ')})`);
  }

  const minCalls = options.min_calls;
  const maxCalls = options.max_calls;
  const filterCalls = minCalls != null || maxCalls != null;
  const calls = 'coalesce(query_calls.call_count, toUInt64(0))';
  if (minCalls != null) {
    whereConditions.push(`${calls} >= {min_calls}`);
    params.min_calls = minCalls;
  }
  if (maxCalls != null) {
    whereConditions.push(`${calls} <= {max_calls}`);
    params.max_calls = maxCalls;
  }
  // Aggregate the same QueryFinish events as QUERY_LATENCY_TRENDS, independently
  // of the result's row filters and before limiting the page.
  const callsJoin = filterCalls ? `
    GLOBAL LEFT ANY JOIN (
      SELECT normalized_query_hash AS call_hash, count() AS call_count
      FROM {{cluster_aware:system.query_log}}
      WHERE event_date >= ${eventDateBound(options.start_date)}
        AND event_time >= {start_time}
        AND event_time <= {end_time}
        AND type = 'QueryFinish'
      GROUP BY call_hash
    ) AS query_calls ON query_events.normalized_query_hash = query_calls.call_hash` : '';
  const orderBy = filterCalls && options.order_by === 'calls'
    ? `${calls} ${options.order_dir === 'asc' ? 'ASC' : 'DESC'}, event_time DESC`
    : historyOrderBy(options.order_by, options.order_dir);

  const sql = `
    SELECT
      query_id,
      type,
      query_kind,
      toString(query_start_time, 'UTC') AS query_start_time,
      query_duration_ms,
      read_rows,
      read_bytes,
      result_rows,
      result_bytes,
      written_rows,
      written_bytes,
      memory_usage,
      query,
      exception,
      exception_code,
      user,
      client_hostname,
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
      Settings,
      is_initial_query,
      initial_query_id,
      initial_address,
      hostName() AS hostname,
      databases,
      tables,
      toString(${filterCalls ? 'query_events.' : ''}normalized_query_hash) AS normalized_query_hash${filterCalls ? `, ${calls} AS calls` : ''}
    FROM {{cluster_aware:system.query_log}}${filterCalls ? ' AS query_events' : ''}${callsJoin}
    WHERE ${whereConditions.join('\n    AND ')}
    ORDER BY ${orderBy}
    LIMIT {limit}
  `;

  return buildQuery(sql, params);
}
