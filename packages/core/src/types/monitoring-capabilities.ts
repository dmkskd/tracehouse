/**
 * Monitoring Capabilities Types
 * 
 * Represents what observability features are available on the connected
 * ClickHouse server. Probed once per connection and used globally to
 * conditionally show/hide UI features that depend on specific system
 * tables, settings, or server-side configuration.
 */

import { isClickHouseVersionAtLeast } from '../utils/clickhouse-version.js';
import { EXPLAIN_ANALYZE_MIN_CLICKHOUSE_VERSION } from './execution-analysis.js';

/** Individual capability with its detection result */
export interface MonitoringCapability {
  /** Machine-readable key */
  id: string;
  /** Human-readable label */
  label: string;
  /** Short description of what this enables */
  description: string;
  /** Whether this capability is available */
  available: boolean;
  /** Category for grouping in UI */
  category: 'logging' | 'profiling' | 'tracing' | 'introspection' | 'metrics';
  /** Optional detail (e.g. table engine, row count, setting value) */
  detail?: string;
  /** Probe error retained for diagnostics when availability could not be determined */
  probeError?: string;
  /** TTL retention period if detected (e.g. "30 days"), null for non-table capabilities */
  ttl?: string | null;
  /** Source resource (e.g. "system.query_log", "config.xml: query_log", "setting: allow_introspection_functions") */
  source?: string;
  /**
   * Minimum ClickHouse version required, e.g. "24.8". Present only on
   * version-gated capabilities. When set and the server is older, the
   * capability is unavailable and no amount of configuration will fix it.
   */
  minVersion?: string;
  /**
   * Why the capability is unavailable. Distinguishes what the user can fix
   * (config, grant) from what they cannot (version, ddl). Absent when available.
   */
  unavailableReason?: 'version' | 'config' | 'grant' | 'ddl';
}

/** Full set of probed capabilities for a connection */
export interface MonitoringCapabilities {
  /** When the probe was run */
  probedAt: Date;
  /** Server version string */
  serverVersion: string;
  /** All detected capabilities */
  capabilities: MonitoringCapability[];
}

/** Probe stages reported while a capability probe runs. */
export type CapabilityProbeStage = 'metadata' | 'tableAccess';

/** Progress of a running capability probe. */
export interface CapabilityProbeProgress {
  stage: CapabilityProbeStage;
  /** Read-access checks finished so far; 0 during the metadata stage. */
  checked: number;
  /** Read-access checks planned; 0 during the metadata stage. */
  total: number;
}

/**
 * Quick-access boolean flags derived from capabilities.
 * Use these in conditional rendering instead of searching the array.
 */
export interface MonitoringFlags {
  hasTextLog: boolean;
  hasQueryLog: boolean;
  hasQueryThreadLog: boolean;
  hasPartLog: boolean;
  hasPartLogPeakMemory: boolean;
  hasTraceLog: boolean;
  hasOpenTelemetry: boolean;
  hasQueryProfileEvents: boolean;
  hasProcessorProfileLog: boolean;
  hasMetricLog: boolean;
  /** system.query_metric_log exists (per-query time series, CH 24.10+) */
  hasQueryMetricLog: boolean;
  /** query_metric_log exists AND carries every ProfileEvent column the X-Ray reads */
  hasQueryMetricLogXRay: boolean;
  hasAsyncMetricLog: boolean;
  hasZookeeper: boolean;
  hasCrashLog: boolean;
  hasBackupLog: boolean;
  hasS3QueueLog: boolean;
  hasBlobStorageLog: boolean;
  hasIntrospectionFunctions: boolean;
  /** CPU profiler is actually producing samples (not just configured) */
  hasCPUProfilerActive: boolean;
  /** Runtime query-plan analysis via EXPLAIN ANALYZE (CH 26.7+) */
  hasExplainAnalyze: boolean;
  /** WITH <name> AS MATERIALIZED can be enabled per query (setting present, readonly != 1) */
  hasMaterializedCte: boolean;
  /** Connected to ClickHouse Cloud (some OS-level metrics unavailable) */
  isCloudService: boolean;
  /** tracehouse.processes_history exists (live process sampling via refreshable MV) */
  hasProcessesHistory: boolean;
  /** tracehouse.merges_history exists (live merge sampling via refreshable MV) */
  hasMergesHistory: boolean;
  /** system.merges accessible (active merge tracking) */
  hasSystemMerges: boolean;
  /** system.mutations accessible */
  hasSystemMutations: boolean;
  /** system.clusters accessible (cluster topology) */
  hasSystemClusters: boolean;
  /** system.replicas accessible (replication health) */
  hasSystemReplicas: boolean;
  /** system.parts accessible (part-level storage detail) */
  hasSystemParts: boolean;
  /** system.databases accessible (database listing) */
  hasSystemDatabases: boolean;
  /** system.processes accessible (running query list) */
  hasSystemProcesses: boolean;
  /** system.processes.normalized_query_hash exists (latency trend for running queries) */
  hasProcessesNormalizedQueryHash: boolean;
}

/** Derive flags from capabilities array */
export function deriveMonitoringFlags(capabilities: MonitoringCapability[], serverVersion?: string): MonitoringFlags {
  const has = (id: string) => capabilities.find(c => c.id === id)?.available ?? false;
  return {
    hasTextLog: has('text_log'),
    hasQueryLog: has('query_log'),
    hasQueryThreadLog: has('query_thread_log'),
    hasPartLog: has('part_log'),
    hasPartLogPeakMemory: has('part_log_peak_memory'),
    hasTraceLog: has('trace_log'),
    hasOpenTelemetry: has('opentelemetry_span_log'),
    hasQueryProfileEvents: has('query_log_profile_events'),
    hasProcessorProfileLog: has('processors_profile_log'),
    hasMetricLog: has('metric_log'),
    hasQueryMetricLog: has('query_metric_log'),
    hasQueryMetricLogXRay: has('query_metric_log_xray'),
    hasAsyncMetricLog: has('asynchronous_metric_log'),
    hasZookeeper: has('zookeeper'),
    hasCrashLog: has('crash_log'),
    hasBackupLog: has('backup_log'),
    hasS3QueueLog: has('s3queue_log'),
    hasBlobStorageLog: has('blob_storage_log'),
    hasIntrospectionFunctions: has('introspection_functions'),
    hasCPUProfilerActive: has('cpu_profiler_active'),
    hasExplainAnalyze: has('explain_analyze') || isClickHouseVersionAtLeast(
      serverVersion ?? '',
      EXPLAIN_ANALYZE_MIN_CLICKHOUSE_VERSION.major,
      EXPLAIN_ANALYZE_MIN_CLICKHOUSE_VERSION.minor,
    ),
    hasMaterializedCte: has('materialized_cte'),
    isCloudService: has('cloud_service'),
    hasProcessesHistory: has('tracehouse_processes_history'),
    hasMergesHistory: has('tracehouse_merges_history'),
    hasSystemMerges: has('system_merges'),
    hasSystemMutations: has('system_mutations'),
    hasSystemClusters: has('system_clusters'),
    hasSystemReplicas: has('system_replicas'),
    hasSystemParts: has('system_parts'),
    hasSystemDatabases: has('system_databases'),
    hasSystemProcesses: has('system_processes'),
    hasProcessesNormalizedQueryHash: has('processes_normalized_query_hash'),
  };
}
