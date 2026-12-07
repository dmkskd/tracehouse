export interface QueryMetrics {
  query_id: string;
  user: string;
  query: string;
  query_kind: string;
  elapsed_seconds: number;
  memory_usage: number;
  read_rows: number;
  read_bytes: number;
  total_rows_approx: number;
  progress: number;
  /** 1 if this is the original query submitted by the client, 0 if it's a child query executed on a node */
  is_initial_query?: number;
  /** For child queries, the query_id of the original coordinator query */
  initial_query_id?: string;
  /** The ClickHouse server hostname that executed this query */
  hostname?: string;
  /** system.processes.normalized_query_hash as a decimal string */
  normalized_query_hash?: string;
}
export interface QueryHistoryItem {
  query_id: string;
  query_type: string;
  query_kind: string;
  query_start_time: string;
  query_duration_ms: number;
  read_rows: number;
  read_bytes: number;
  result_rows: number;
  result_bytes: number;
  /** system.query_log.written_rows */
  written_rows?: number;
  /** system.query_log.written_bytes */
  written_bytes?: number;
  memory_usage: number;
  query: string;
  exception: string | null;
  exception_code?: number;
  user: string;
  client_hostname: string;
  type: string;
  efficiency_score: number | null;
  // ProfileEvents metrics
  cpu_time_us?: number;
  network_send_bytes?: number;
  network_receive_bytes?: number;
  disk_read_bytes?: number;
  disk_write_bytes?: number;
  // Additional performance metrics
  selected_parts?: number;
  selected_parts_total?: number;
  selected_marks?: number;
  selected_marks_total?: number;
  selected_ranges?: number;
  mark_cache_hits?: number;
  mark_cache_misses?: number;
  io_wait_us?: number;
  real_time_us?: number;
  user_time_us?: number;
  system_time_us?: number;
  // Query-level settings overrides
  Settings?: Record<string, string>;
  /** 1 if this is the original query submitted by the client, 0 if it's a child query executed on a node */
  is_initial_query?: number;
  /** For child queries, the query_id of the original coordinator query */
  initial_query_id?: string;
  /** Network address of the initial query's client (for distributed sub-queries) */
  initial_address?: string;
  /** The ClickHouse server hostname that executed this query */
  hostname?: string;
  /** Databases touched by this query (from system.query_log.databases Array(String)) */
  databases?: string[];
  /** Tables touched by this query (from system.query_log.tables Array(String)) */
  tables?: string[];
  /** Columns touched by this query (from system.query_log.columns Array(String)) */
  columns?: string[];
  /** system.query_log.normalized_query_hash as a decimal string (UInt64 exceeds Number precision) */
  normalized_query_hash?: string;
  /** Successful executions in the selected window when filtering by Calls. */
  calls?: number;
}

/** One time bucket of a query pattern's duration trend. */
export interface QueryLatencyBucket {
  /** Bucket start, Unix seconds */
  start: number;
  calls: number;
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
}

/** Duration trend of one normalized query pattern over the selected range. */
export interface QueryLatencyTrend {
  normalized_query_hash: string;
  calls: number;
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
  /** p95 / p50; null when p50 is 0 */
  spread: number | null;
  buckets: QueryLatencyBucket[];
}

export interface QueryLatencyTrends {
  start_time: string;
  end_time: string;
  bucket_seconds: number;
  /** Keyed by normalized_query_hash */
  trends: Record<string, QueryLatencyTrend>;
}

/** p5/p50/p95/p99 of one History metric. */
export interface MetricQuantiles {
  p5: number;
  p50: number;
  p95: number;
  p99: number;
}

/** Summary of the runs on the History tab, computed by ClickHouse. */
export interface SimilarQueryStats {
  executions: number;
  errors: number;
  avg_duration_ms: number;
  stddev_duration_ms: number;
  avg_cpu_us: number;
  stddev_cpu_us: number;
  avg_memory_bytes: number;
  stddev_memory_bytes: number;
  duration: MetricQuantiles;
  /** CPU_TIME_US, microseconds */
  cpu: MetricQuantiles;
  memory: MetricQuantiles;
  /** result_rows */
  rows: MetricQuantiles;
}
