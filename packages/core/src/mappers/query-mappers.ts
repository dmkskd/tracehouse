import type { QueryMetrics, QueryHistoryItem, QueryLatencyTrend, QueryLatencyBucket, MetricQuantiles, SimilarQueryStats } from '../types/query.js';
import { normalizeTimestamp } from './timestamp.js';
import { type RawRow, toInt, toStr, toFloat, shortenHostname } from './helpers.js';
import { calculatePruning } from '../services/pruning.js';
import { latencySpread } from '../utils/latency.js';

export function mapQueryMetrics(row: RawRow): QueryMetrics {
  return {
    query_id: toStr(row.query_id),
    user: toStr(row.user),
    query: toStr(row.query),
    query_kind: toStr(row.query_kind),
    elapsed_seconds: toFloat(row.elapsed_seconds),
    memory_usage: toInt(row.memory_usage),
    read_rows: toInt(row.read_rows),
    read_bytes: toInt(row.read_bytes),
    total_rows_approx: toInt(row.total_rows_approx),
    progress: toFloat(row.progress),
    is_initial_query: row.is_initial_query != null ? toInt(row.is_initial_query) : undefined,
    initial_query_id: row.initial_query_id != null ? toStr(row.initial_query_id) : undefined,
    hostname: row.hostname != null ? shortenHostname(row.hostname) : undefined,
    // '' when the server has no system.processes.normalized_query_hash.
    normalized_query_hash: row.normalized_query_hash ? toStr(row.normalized_query_hash) : undefined,
  };
}

export function mapQueryHistoryItem(row: RawRow): QueryHistoryItem {
  const readRows = toInt(row.read_rows);
  const resultRows = toInt(row.result_rows);
  const exception = row.exception != null ? toStr(row.exception) : null;
  
  // Compute efficiency score as combined pruning effectiveness.
  // Higher = better index usage. null when no pruning data is available (e.g. SELECT 1, system queries).
  const selectedMarks = row.selected_marks != null ? toInt(row.selected_marks) : undefined;
  const selectedMarksTotal = row.selected_marks_total != null ? toInt(row.selected_marks_total) : undefined;
  const selectedParts = row.selected_parts != null ? toInt(row.selected_parts) : undefined;
  const selectedPartsTotal = row.selected_parts_total != null ? toInt(row.selected_parts_total) : undefined;
  const pruning = calculatePruning({
    selectedParts: selectedParts ?? 0,
    totalParts: selectedPartsTotal ?? 0,
    selectedMarks: selectedMarks ?? 0,
    totalMarks: selectedMarksTotal ?? 0,
  });
  const efficiencyScore: number | null = pruning.hasData ? pruning.combinedPrunedPct : null;
  
  // Compute type based on exception
  const type = exception ? 'error' : 'success';
  
  return {
    query_id: toStr(row.query_id),
    query_type: toStr(row.query_type),
    query_kind: toStr(row.query_kind),
    query_start_time: normalizeTimestamp(row.query_start_time),
    query_duration_ms: toInt(row.query_duration_ms),
    read_rows: readRows,
    read_bytes: toInt(row.read_bytes),
    result_rows: resultRows,
    result_bytes: toInt(row.result_bytes),
    written_rows: row.written_rows != null ? toInt(row.written_rows) : undefined,
    written_bytes: row.written_bytes != null ? toInt(row.written_bytes) : undefined,
    memory_usage: toInt(row.memory_usage),
    query: toStr(row.query),
    exception,
    exception_code: row.exception_code != null ? toInt(row.exception_code) : undefined,
    user: toStr(row.user),
    client_hostname: toStr(row.client_hostname),
    type,
    efficiency_score: efficiencyScore,
    // ProfileEvents metrics
    cpu_time_us: toInt(row.cpu_time_us),
    network_send_bytes: toInt(row.network_send_bytes),
    network_receive_bytes: toInt(row.network_receive_bytes),
    disk_read_bytes: toInt(row.disk_read_bytes),
    disk_write_bytes: toInt(row.disk_write_bytes),
    // Index/parts selectivity metrics
    selected_parts: selectedParts,
    selected_parts_total: selectedPartsTotal,
    selected_marks: row.selected_marks != null ? toInt(row.selected_marks) : undefined,
    selected_marks_total: row.selected_marks_total != null ? toInt(row.selected_marks_total) : undefined,
    selected_ranges: row.selected_ranges != null ? toInt(row.selected_ranges) : undefined,
    mark_cache_hits: row.mark_cache_hits != null ? toInt(row.mark_cache_hits) : undefined,
    mark_cache_misses: row.mark_cache_misses != null ? toInt(row.mark_cache_misses) : undefined,
    io_wait_us: row.io_wait_us != null ? toInt(row.io_wait_us) : undefined,
    real_time_us: row.real_time_us != null ? toInt(row.real_time_us) : undefined,
    user_time_us: row.user_time_us != null ? toInt(row.user_time_us) : undefined,
    system_time_us: row.system_time_us != null ? toInt(row.system_time_us) : undefined,
    Settings: row.Settings != null ? row.Settings as Record<string, string> : undefined,
    is_initial_query: row.is_initial_query != null ? toInt(row.is_initial_query) : undefined,
    initial_query_id: row.initial_query_id != null ? toStr(row.initial_query_id) : undefined,
    initial_address: row.initial_address != null ? toStr(row.initial_address) : undefined,
    hostname: row.hostname != null ? shortenHostname(row.hostname) : undefined,
    databases: Array.isArray(row.databases) ? (row.databases as string[]).filter(Boolean) : undefined,
    tables: Array.isArray(row.tables) ? (row.tables as string[]).filter(Boolean) : undefined,
    columns: Array.isArray(row.columns) ? (row.columns as string[]).filter(Boolean) : undefined,
    normalized_query_hash: row.normalized_query_hash != null ? toStr(row.normalized_query_hash) : undefined,
    calls: row.calls != null ? toInt(row.calls) : undefined,
  };
}

/** [p50, p95, p99] from quantiles(0.5, 0.95, 0.99). */
function quantileTriple(val: unknown): { p50_ms: number; p95_ms: number; p99_ms: number } {
  const arr = Array.isArray(val) ? val : [];
  return { p50_ms: toFloat(arr[0]), p95_ms: toFloat(arr[1]), p99_ms: toFloat(arr[2]) };
}

/** Maps a QUERY_LATENCY_TRENDS row; buckets arrive as [bucket_start, calls, [p50, p95, p99]] tuples. */
export function mapQueryLatencyTrend(row: RawRow): QueryLatencyTrend {
  const overall = quantileTriple(row.percentiles_ms);
  const buckets: QueryLatencyBucket[] = (Array.isArray(row.buckets) ? row.buckets : []).map((bucket: unknown) => {
    const tuple = Array.isArray(bucket) ? bucket : [];
    return { start: toInt(tuple[0]), calls: toInt(tuple[1]), ...quantileTriple(tuple[2]) };
  });
  return {
    normalized_query_hash: toStr(row.normalized_query_hash),
    calls: toInt(row.calls),
    ...overall,
    spread: latencySpread(overall),
    buckets,
  };
}

/** [p5, p50, p95, p99] from quantiles(0.05, 0.5, 0.95, 0.99). */
function metricQuantiles(val: unknown): MetricQuantiles {
  const arr = Array.isArray(val) ? val : [];
  return { p5: toFloat(arr[0]), p50: toFloat(arr[1]), p95: toFloat(arr[2]), p99: toFloat(arr[3]) };
}

/** Maps the SIMILAR_QUERIES_STATS row. */
export function mapSimilarQueryStats(row: RawRow): SimilarQueryStats {
  return {
    executions: toInt(row.executions),
    errors: toInt(row.errors),
    avg_duration_ms: toFloat(row.avg_duration_ms),
    stddev_duration_ms: toFloat(row.stddev_duration_ms),
    avg_cpu_us: toFloat(row.avg_cpu_us),
    stddev_cpu_us: toFloat(row.stddev_cpu_us),
    avg_memory_bytes: toFloat(row.avg_memory_bytes),
    stddev_memory_bytes: toFloat(row.stddev_memory_bytes),
    duration: metricQuantiles(row.duration_q),
    cpu: metricQuantiles(row.cpu_q),
    memory: metricQuantiles(row.memory_q),
    rows: metricQuantiles(row.rows_q),
  };
}
