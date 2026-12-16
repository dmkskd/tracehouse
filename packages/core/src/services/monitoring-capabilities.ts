/**
 * MonitoringCapabilitiesService
 * 
 * Probes a ClickHouse server to detect which observability features are
 * available. Designed to run once per connection and cache the result
 * in a global store so all pages can conditionally render features.
 */

import type { IClickHouseAdapter } from '../adapters/types.js';
import type {
  CapabilityProbeProgress,
  MonitoringCapabilities,
  MonitoringCapability,
} from '../types/monitoring-capabilities.js';
import {
  PROBE_CAPABILITY_SNAPSHOT,
  PROBE_SYSTEM_LOG_TABLES,
  PROBE_MONITORING_SETTINGS,
  PROBE_CLOUD_SERVICE,
  PROBE_CPU_PROFILER_SAMPLES,
  PROBE_TRACEHOUSE_SAMPLING_TABLES,
  PROBE_SYSTEM_TABLE_ACCESS_TABLES,
  PROBE_METRIC_LOG_REPLICATION_COLUMNS,
  PROBE_PROCESSES_COLUMNS,
  PROBE_PART_LOG_PEAK_MEMORY,
  PROBE_QUERY_METRIC_LOG_COLUMNS,
  PROBE_PROCESSORS_PROFILE_LOG_SCHEMA,
  PROBE_ACCESS_SHOW_PRIVILEGES,
  checkShowGrant,
} from '../queries/monitoring-capabilities-queries.js';
import { QUERY_METRIC_LOG_PROFILE_EVENT_COLUMNS } from '../queries/query-metric-log-queries.js';
import { tagQuery } from '../queries/builder.js';
import { TAB_INTERNAL, sourceTag } from '../queries/source-tags.js';
import { parseTTL } from '../utils/ttl-parser.js';
import { isClickHouseVersionAtLeast, parseClickHouseVersion } from '../utils/clickhouse-version.js';
import {
  EXPLAIN_ANALYZE_MIN_CLICKHOUSE_VERSION,
  EXPLAIN_ANALYZE_MIN_CLICKHOUSE_VERSION_LABEL,
} from '../types/execution-analysis.js';
import {
  VERSION_GATED_CAPABILITIES,
  SAMPLER_DDL_CAPABILITY_ID,
} from '../types/version-gated-capabilities.js';

export class MonitoringCapabilitiesServiceError extends Error {
  constructor(message: string, public readonly cause?: Error) {
    super(message);
    this.name = 'MonitoringCapabilitiesServiceError';
  }
}

/** Capabilities for the SHOW privileges behind the object browser's detail statements. */
const SHOW_PRIVILEGE_META: Record<string, { id: string; description: string }> = {
  'SHOW USERS': { id: 'show_users', description: 'SHOW CREATE USER and SHOW GRANTS FOR a user. Same data as system.users and system.grants, without passwords or hashes.' },
  'SHOW ROLES': { id: 'show_roles', description: 'SHOW CREATE ROLE and SHOW GRANTS FOR a role. Same data as system.roles and system.grants.' },
  'SHOW ROW POLICIES': { id: 'show_row_policies', description: 'SHOW CREATE ROW POLICY. Same data as system.row_policies, including filter expressions.' },
};

/** Metadata for each system log table we probe */
const LOG_TABLE_META: Record<string, { label: string; description: string; category: MonitoringCapability['category']; source: string }> = {
  text_log: {
    label: 'Text Log',
    description: 'Server text log messages (errors, warnings, info). Enables log-level filtering in UI.',
    category: 'logging',
    source: 'system.text_log',
  },
  query_log: {
    label: 'Query Log',
    description: 'Completed query history with timing, memory, and profile events.',
    category: 'profiling',
    source: 'system.query_log',
  },
  query_thread_log: {
    label: 'Query Thread Log',
    description: 'Per-thread breakdown of query execution. Enables thread-level CPU attribution.',
    category: 'profiling',
    source: 'system.query_thread_log',
  },
  query_views_log: {
    label: 'Query Views Log',
    description: 'Materialized view execution during queries.',
    category: 'profiling',
    source: 'system.query_views_log',
  },
  part_log: {
    label: 'Part Log',
    description: 'Merge, mutation, and part lifecycle events. Enables merge history and CPU attribution.',
    category: 'introspection',
    source: 'system.part_log',
  },
  trace_log: {
    label: 'Trace Log',
    description: 'Stack trace sampling for CPU and memory profiling. Enables flamegraphs.',
    category: 'tracing',
    source: 'system.trace_log',
  },
  opentelemetry_span_log: {
    label: 'OpenTelemetry Spans',
    description: 'Distributed tracing spans. Enables trace correlation with external systems.',
    category: 'tracing',
    source: 'system.opentelemetry_span_log',
  },
  metric_log: {
    label: 'Metric Log',
    description: '1-second snapshots of system.metrics (gauges) and system.events (ProfileEvents deltas). Enables metric time-series charts.',
    category: 'metrics',
    source: 'system.metric_log',
  },
  query_metric_log: {
    label: 'Query Metric Log',
    description: 'Per-query time series of memory and ProfileEvents, sampled while the query runs (CH 24.10+). Alternate X-Ray source when the sampler is not installed.',
    category: 'metrics',
    source: 'system.query_metric_log',
  },
  asynchronous_metric_log: {
    label: 'Async Metric Log',
    description: '~60-second snapshots of OS-level metrics from /proc, cgroups, and jemalloc (system.asynchronous_metrics).',
    category: 'metrics',
    source: 'system.asynchronous_metric_log',
  },
  crash_log: {
    label: 'Crash Log',
    description: 'Server crash/fatal error records.',
    category: 'logging',
    source: 'system.crash_log',
  },
  error_log: {
    label: 'Error Log',
    description: 'Persisted error counter deltas by error type. Enables filtered operational error bursts.',
    category: 'logging',
    source: 'system.error_log',
  },
  background_schedule_pool_log: {
    label: 'Background Schedule Pool Log',
    description: 'History of periodic background task executions, durations, and failures.',
    category: 'logging',
    source: 'system.background_schedule_pool_log',
  },
  processors_profile_log: {
    label: 'Processors Profile Log',
    description: 'Per-processor pipeline profiling. Enables detailed query pipeline analysis.',
    category: 'profiling',
    source: 'system.processors_profile_log',
  },
  backup_log: {
    label: 'Backup Log',
    description: 'Backup and restore operation history.',
    category: 'logging',
    source: 'system.backup_log',
  },
  s3queue_log: {
    label: 'S3Queue Log',
    description: 'S3Queue table engine processing log.',
    category: 'logging',
    source: 'system.s3queue_log',
  },
  blob_storage_log: {
    label: 'Blob Storage Log',
    description: 'Blob storage (S3/GCS/Azure) operation log.',
    category: 'logging',
    source: 'system.blob_storage_log',
  },
  session_log: {
    label: 'Session Log',
    description: 'Login/logout and session lifecycle events.',
    category: 'logging',
    source: 'system.session_log',
  },
  zookeeper_log: {
    label: 'ZooKeeper Log',
    description: 'ZooKeeper/Keeper request log for replication debugging.',
    category: 'introspection',
    source: 'system.zookeeper_log',
  },
  zookeeper_connection_log: {
    label: 'ZooKeeper Connection Log',
    description: 'History of ClickHouse Keeper/ZooKeeper connection state changes.',
    category: 'introspection',
    source: 'system.zookeeper_connection_log',
  },
  transactions_info_log: {
    label: 'Transactions Log',
    description: 'Transaction lifecycle events.',
    category: 'introspection',
    source: 'system.transactions_info_log',
  },
  filesystem_cache_log: {
    label: 'Filesystem Cache Log',
    description: 'Filesystem cache operations for remote storage.',
    category: 'introspection',
    source: 'system.filesystem_cache_log',
  },
  filesystem_read_prefetches_log: {
    label: 'FS Read Prefetch Log',
    description: 'Filesystem read prefetch operations.',
    category: 'introspection',
    source: 'system.filesystem_read_prefetches_log',
  },
  asynchronous_insert_log: {
    label: 'Async Insert Log',
    description: 'Asynchronous insert operation log.',
    category: 'logging',
    source: 'system.asynchronous_insert_log',
  },
};

interface LogTableProbe {
  engine: string;
  totalRows: number;
  totalBytes: number;
  ttl: string | null;
  availableHosts: number;
  expectedHosts: number;
}

interface CapabilitySnapshot {
  version: string;
  introspectionFunctionsPresent: boolean;
  introspectionEnabled: boolean;
  systemTables: Set<string>;
}

interface ProcessorProfileSchemaProbe {
  succeeded: boolean;
  hostCount: number;
  baseHostCount: number;
  planStepHostCount: number;
  error?: string;
}

/** Simultaneous read-access checks during the capability probe. */
const READ_ACCESS_CONCURRENCY = 4;

/**
 * Read checks measured at 0.7-2s on a 4-replica cluster: SELECT * analyzes
 * every column of the wide metric tables, and the DDL queue reads Keeper.
 */
const SLOW_READ_ACCESS_TABLES = new Set([
  'system.metric_log',
  'system.query_metric_log',
  'system.distributed_ddl_queue',
]);

function readAccessFailure(table: string, error: string | undefined): Partial<MonitoringCapability> {
  if (error === undefined) return {};
  const denied = /ACCESS_DENIED|Code:\s*497\b|Not enough privileges/i.test(error);
  return {
    probeError: error,
    unavailableReason: denied ? 'grant' : 'config',
    detail: denied ? `Missing SELECT permission on ${table}` : `Read access probe failed · ${error}`,
  };
}

/**
 * Evaluate a declared minimum version against the connected server.
 * Unparseable versions fail closed, matching isClickHouseVersionAtLeast().
 */
function meetsMinVersion(serverVersion: string, minVersion: string): boolean {
  const minimum = parseClickHouseVersion(minVersion);
  if (!minimum) return false;
  return isClickHouseVersionAtLeast(serverVersion, minimum.major, minimum.minor);
}

/** Build the capability entries whose only requirement is the server version. */
function buildVersionGatedCapabilities(serverVersion: string): MonitoringCapability[] {
  return VERSION_GATED_CAPABILITIES.map(gate => {
    const available = meetsMinVersion(serverVersion, gate.minVersion);
    return {
      id: gate.id,
      label: gate.label,
      description: gate.description,
      available,
      category: gate.category,
      detail: available
        ? `Available (v${serverVersion})`
        : gate.reason === 'ddl'
          ? `ClickHouse ${serverVersion} rejects the required DDL; needs ${gate.minVersion}+`
          : `Requires ClickHouse ${gate.minVersion}+ (current: v${serverVersion})`,
      source: gate.source,
      minVersion: gate.minVersion,
      ...(available ? {} : { unavailableReason: gate.reason ?? 'version' as const }),
    };
  });
}

export async function probePartLogPeakMemory(adapter: IClickHouseAdapter): Promise<boolean> {
  try {
    const rows = await adapter.executeQuery<{ available: unknown }>(
      tagQuery(PROBE_PART_LOG_PEAK_MEMORY, sourceTag(TAB_INTERNAL, 'partLogPeakMemory')),
    );
    return Number(rows[0]?.available) === 1;
  } catch {
    return false;
  }
}

export class MonitoringCapabilitiesService {
  constructor(private adapter: IClickHouseAdapter) {}

  /**
   * Probe all monitoring capabilities. Safe to call — catches errors
   * per-probe so partial results are still returned.
   */
  async probe(
    onProgress?: (progress: CapabilityProbeProgress) => void,
  ): Promise<MonitoringCapabilities> {
    onProgress?.({ stage: 'metadata', checked: 0, total: 0 });
    const [
      snapshot,
      logTables,
      settings,
      isCloud,
      tracehouseTables,
      metricLogReplicationColumns,
      queryMetricLogColumns,
      processorProfileSchema,
      processesColumns,
      partLogPeakMemory,
    ] = await Promise.all([
      this.probeCapabilitySnapshot(),
      this.probeLogTables(),
      this.probeSettings(),
      this.probeCloudService(),
      this.probeTracehouseSamplingTables(),
      this.probeMetricLogReplicationColumns(),
      this.probeQueryMetricLogColumns(),
      this.probeProcessorProfileSchema(),
      this.probeProcessesColumns(),
      probePartLogPeakMemory(this.adapter),
    ]);
    const version = snapshot.version;
    const systemTableAccess = snapshot.systemTables;
    const hasZk = systemTableAccess.has('zookeeper');
    const hasIntrospection = snapshot.introspectionFunctionsPresent
      && snapshot.introspectionEnabled;
    // Metadata visibility is not SELECT permission. Verify present tables once
    // during connection setup, using the same cluster routing as feature reads.
    const readErrors = await this.probeTableReadAccess([
      ...Object.keys(LOG_TABLE_META)
        .filter(table => {
          const info = logTables.get(table);
          return info && info.availableHosts >= info.expectedHosts;
        }).map(table => `system.${table}`),
      ...PROBE_SYSTEM_TABLE_ACCESS_TABLES.filter(table =>
        systemTableAccess.has(table)
        && (table !== 'distributed_ddl_queue' || hasZk)
        && (table !== 'stack_trace' || hasIntrospection),
      ).map(table => `system.${table}`),
      ...[...tracehouseTables.keys()].map(table => `tracehouse.${table}`),
    ], version, onProgress);
    const readableLogTables = new Set([...logTables.keys()].filter(table => {
      const info = logTables.get(table)!;
      return info.availableHosts >= info.expectedHosts && !readErrors.has(`system.${table}`);
    }));
    const profilerPeriodForProbe = settings.get(
      'query_profiler_cpu_time_period_ns',
    );
    const profilerEnabledForProbe = Number.parseInt(
      profilerPeriodForProbe?.value ?? '0',
      10,
    ) > 0;
    const cpuProfilerSampleCount = readableLogTables.has('trace_log')
      && profilerEnabledForProbe
      ? await this.probeCPUProfilerSamples()
      : 0;

    const capabilities: MonitoringCapability[] = [];

    // Add log table capabilities
    for (const [tableId, meta] of Object.entries(LOG_TABLE_META)) {
      const tableInfo = logTables.get(tableId);
      const readError = readErrors.get(`system.${tableId}`);
      const available = !!tableInfo
        && readableLogTables.has(tableId);
      const detail = !tableInfo
        ? 'Table not found'
        : tableInfo.availableHosts >= tableInfo.expectedHosts
          ? `${tableInfo.engine} · ${formatRowCount(tableInfo.totalRows)} rows · ${tableInfo.availableHosts}/${tableInfo.expectedHosts} hosts`
          : `Partial cluster coverage · ${tableInfo.availableHosts}/${tableInfo.expectedHosts} hosts`;

      capabilities.push({
        id: tableId,
        label: meta.label,
        description: meta.description,
        available,
        category: meta.category,
        detail,
        ttl: tableInfo?.ttl ?? null,
        source: meta.source,
        ...readAccessFailure(`system.${tableId}`, readError),
      });
    }

    const processorProfileCapability = capabilities.find(
      capability => capability.id === 'processors_profile_log',
    );
    const processorBaseSchemaAvailable = processorProfileSchema.succeeded
      && processorProfileSchema.hostCount > 0
      && processorProfileSchema.baseHostCount === processorProfileSchema.hostCount;
    if (processorProfileCapability) {
      processorProfileCapability.available = processorProfileCapability.available
        && processorBaseSchemaAvailable;
      if (!processorProfileSchema.succeeded) {
        processorProfileCapability.detail = `Schema probe failed · ${processorProfileSchema.error ?? 'unknown error'}`;
        processorProfileCapability.probeError = processorProfileSchema.error;
      } else if (!processorBaseSchemaAvailable) {
        processorProfileCapability.detail = processorProfileSchema.hostCount > 0
          ? `Missing or partial base schema · ${processorProfileSchema.baseHostCount}/${processorProfileSchema.hostCount} hosts`
          : 'Table/base schema not found';
      }
    }

    const processorPlanStepSchemaAvailable = processorProfileCapability?.available === true
      && processorProfileSchema.planStepHostCount === processorProfileSchema.hostCount;
    capabilities.push({
      id: 'processors_profile_log_plan_steps',
      label: 'Processor Plan-Step Metadata',
      description: 'Plan-step names and descriptions used to enrich Distributed query topology.',
      available: processorPlanStepSchemaAvailable,
      category: 'profiling',
      detail: !processorProfileSchema.succeeded
        ? `Schema probe failed · ${processorProfileSchema.error ?? 'unknown error'}`
        : !processorBaseSchemaAvailable
          ? 'processors_profile_log base schema unavailable'
          : processorPlanStepSchemaAvailable
            ? `Full schema · ${processorProfileSchema.planStepHostCount}/${processorProfileSchema.hostCount} hosts`
            : `Legacy schema · plan-step columns on ${processorProfileSchema.planStepHostCount}/${processorProfileSchema.hostCount} hosts`,
      source: 'metadata: system.columns',
      ...(!processorProfileSchema.succeeded && {
        probeError: processorProfileSchema.error,
      }),
    });

    const hasMetricLog = readableLogTables.has('metric_log');
    const hasReadonlyReplicaMetric = metricLogReplicationColumns.has(
      'CurrentMetric_ReadonlyReplica',
    );
    const replicationCounterColumns = [
      'ProfileEvent_ReplicatedDataLoss',
      'ProfileEvent_ReplicatedPartFailedFetches',
      'ProfileEvent_ReplicatedPartChecksFailed',
    ];
    const hasReplicationCounters = replicationCounterColumns.every(column =>
      metricLogReplicationColumns.has(column),
    );
    capabilities.push({
      id: 'metric_log_replication_state',
      label: 'Historical Replica State',
      description: 'Readonly replica gauge history used to reconstruct degraded-state episodes.',
      available: hasMetricLog && hasReadonlyReplicaMetric,
      category: 'metrics',
      detail: !hasMetricLog
        ? 'metric_log not available'
        : hasReadonlyReplicaMetric
          ? 'CurrentMetric_ReadonlyReplica available'
          : 'CurrentMetric_ReadonlyReplica column not available',
      source: 'system.metric_log.CurrentMetric_ReadonlyReplica',
    });
    capabilities.push({
      id: 'metric_log_replication_failures',
      label: 'Historical Replication Failures',
      description: 'Persisted replication data-loss, failed-fetch, and failed-check counter deltas.',
      available: hasMetricLog && hasReplicationCounters,
      category: 'metrics',
      detail: !hasMetricLog
        ? 'metric_log not available'
        : hasReplicationCounters
          ? 'Replication ProfileEvent columns available'
          : `Missing: ${replicationCounterColumns
            .filter(column => !metricLogReplicationColumns.has(column))
            .join(', ')}`,
      source: 'system.metric_log.ProfileEvent_Replicated*',
    });
    capabilities.push({
      id: 'part_log_peak_memory',
      label: 'Merge Peak Memory',
      description: 'Peak memory measurements for completed part operations.',
      available: partLogPeakMemory && readableLogTables.has('part_log'),
      category: 'introspection',
      source: 'system.part_log.peak_memory_usage',
    });
    const hasProcessesNormalizedQueryHash = processesColumns.has('normalized_query_hash');
    capabilities.push({
      id: 'processes_normalized_query_hash',
      label: 'Running Query Hash',
      description: 'system.processes.normalized_query_hash, used to show the latency trend of running queries.',
      available: hasProcessesNormalizedQueryHash,
      category: 'introspection',
      detail: hasProcessesNormalizedQueryHash
        ? 'normalized_query_hash available'
        : 'normalized_query_hash column not available',
      source: 'system.processes.normalized_query_hash',
    });
    // X-Ray alternate source: the table alone is not enough, the counters the
    // X-Ray reads must exist too. See PROBE_QUERY_METRIC_LOG_COLUMNS.
    const hasQueryMetricLogTable = readableLogTables.has('query_metric_log');
    // Every column the SQL reads, not a subset: a missing one fails the query at
    // runtime, so partial coverage must report the capability as unavailable.
    const missingQueryMetricLogColumns = QUERY_METRIC_LOG_PROFILE_EVENT_COLUMNS.filter(
      column => !queryMetricLogColumns.has(column),
    );
    capabilities.push({
      id: 'query_metric_log_xray',
      label: 'Query X-Ray from Query Metric Log',
      description: 'Per-query CPU, memory, and network timelines read from system.query_metric_log instead of the tracehouse sampler.',
      available: hasQueryMetricLogTable && missingQueryMetricLogColumns.length === 0,
      category: 'profiling',
      detail: !hasQueryMetricLogTable
        ? 'query_metric_log not available'
        : missingQueryMetricLogColumns.length === 0
          ? 'All X-Ray ProfileEvent columns available'
          : `Missing: ${missingQueryMetricLogColumns.join(', ')}`,
      source: 'system.query_metric_log.ProfileEvent_*',
    });
    // Version-gated capabilities — no probe needed, the version is the test.
    capabilities.push(...buildVersionGatedCapabilities(version));

    // Add profile events capability (derived from settings)
    // This requires both query_log AND the log_profile_events setting enabled.
    // Without the setting, query_log exists but ProfileEvents columns are empty.
    const logProfileEvents = settings.get('log_profile_events');
    const profileEventsEnabled = logProfileEvents?.value === '1';
    const hasQueryLogTable = readableLogTables.has('query_log');
    capabilities.push({
      id: 'query_log_profile_events',
      label: 'Query Profile Events',
      description: 'Per-query ProfileEvents counters (CPU time, IO, cache hits). Enables resource attribution.',
      available: hasQueryLogTable && profileEventsEnabled,
      category: 'profiling',
      detail: !hasQueryLogTable
        ? 'query_log not available'
        : profileEventsEnabled
          ? 'Enabled (log_profile_events=1)'
          : 'Disabled — set log_profile_events=1 to collect per-query counters',
      source: 'setting: log_profile_events',
    });

    // Add OpenTelemetry tracing probability
    const otelProb = settings.get('opentelemetry_start_trace_probability');
    const otelAvailable = readableLogTables.has('opentelemetry_span_log');
    if (otelProb) {
      const prob = parseFloat(otelProb.value);
      const otelCap = capabilities.find(c => c.id === 'opentelemetry_span_log');
      if (otelCap) {
        otelCap.detail = `${otelCap.detail} · trace probability: ${prob}`;
        if (prob === 0 && otelAvailable) {
          otelCap.detail += ' (table exists but tracing disabled)';
        }
      }
    }

    // Enrich trace_log capability with CPU profiler status
    const cpuProfilerPeriod = settings.get('query_profiler_cpu_time_period_ns');
    const realProfilerPeriod = settings.get('query_profiler_real_time_period_ns');
    const traceLogCap = capabilities.find(c => c.id === 'trace_log');
    if (traceLogCap && traceLogCap.available) {
      const cpuNs = cpuProfilerPeriod ? parseInt(cpuProfilerPeriod.value, 10) : 0;
      const realNs = realProfilerPeriod ? parseInt(realProfilerPeriod.value, 10) : 0;
      const parts: string[] = [];
      if (cpuNs > 0) parts.push(`CPU: ${(cpuNs / 1_000_000).toFixed(0)}ms`);
      else parts.push('CPU profiler: off');
      if (realNs > 0) parts.push(`Real: ${(realNs / 1_000_000).toFixed(0)}ms`);
      else parts.push('Real profiler: off');
      traceLogCap.detail = `${traceLogCap.detail} · ${parts.join(', ')}`;
    }

    // Add CPU profiler active capability — detects whether the profiler is
    // actually producing samples. Settings can say "on" but samples will be
    // empty when the container lacks the SYS_PTRACE Linux capability (common
    // in Kubernetes without explicit securityContext configuration).
    const hasTraceLog = readableLogTables.has('trace_log');
    const cpuNs = cpuProfilerPeriod ? parseInt(cpuProfilerPeriod.value, 10) : 0;
    const profilerSettingOn = cpuNs > 0;
    const hasCpuSamples = cpuProfilerSampleCount > 0;
    const cpuProfilerActive = hasTraceLog && profilerSettingOn && hasCpuSamples;
    let cpuProfilerDetail: string;
    if (!hasTraceLog) {
      cpuProfilerDetail = 'trace_log not available';
    } else if (!profilerSettingOn) {
      cpuProfilerDetail = 'CPU profiler disabled — set query_profiler_cpu_time_period_ns > 0';
    } else if (!hasCpuSamples) {
      cpuProfilerDetail = 'Profiler enabled but no samples collected — container may be missing SYS_PTRACE capability (required on Kubernetes)';
    } else {
      cpuProfilerDetail = `Active — ${cpuProfilerSampleCount} samples in last 5 min`;
    }
    capabilities.push({
      id: 'cpu_profiler_active',
      label: 'CPU Profiler',
      description: 'Verifies that the CPU query profiler is actually capturing stack trace samples (not just configured).',
      available: cpuProfilerActive,
      category: 'profiling',
      detail: cpuProfilerDetail,
      source: 'setting: query_profiler_cpu_time_period_ns',
    });

    // Add ZooKeeper capability
    capabilities.push({
      id: 'zookeeper',
      label: 'ZooKeeper / Keeper',
      description: 'Coordination service for replication. Enables replica health monitoring.',
      available: hasZk,
      category: 'introspection',
      detail: hasZk
        ? 'Configured (system.zookeeper is present)'
        : 'Not configured (system.zookeeper is absent)',
      source: 'metadata: system.tables',
    });

    // Introspection is derived from metadata instead of intentionally calling
    // a restricted function and generating an expected query error.
    const introspectionEnabled = hasIntrospection;
    capabilities.push({
      id: 'introspection_functions',
      label: 'Introspection Functions',
      description: 'Functions like demangle() and addressToSymbol() for stack trace symbolization. Required for flamegraphs and CPU sampling.',
      available: introspectionEnabled,
      category: 'profiling',
      detail: introspectionEnabled
        ? 'Functions present · setting enabled'
        : snapshot.introspectionFunctionsPresent
          ? 'Functions present · setting disabled'
          : 'Required functions are not present',
      source: 'metadata: system.functions + system.settings',
    });

    // EXPLAIN ANALYZE — available in CH 26.7+. This is version-derived rather
    // than functionally probed because even a probe executes its wrapped query.
    const hasExplainAnalyze = isClickHouseVersionAtLeast(
      version,
      EXPLAIN_ANALYZE_MIN_CLICKHOUSE_VERSION.major,
      EXPLAIN_ANALYZE_MIN_CLICKHOUSE_VERSION.minor,
    );
    capabilities.push({
      id: 'explain_analyze',
      label: 'EXPLAIN ANALYZE',
      description: 'Executes a SELECT and annotates its query plan with measured runtime, I/O, memory, timing, and parallelism.',
      available: hasExplainAnalyze,
      category: 'profiling',
      detail: hasExplainAnalyze
        ? `Available (v${version})`
        : `Requires ClickHouse ${EXPLAIN_ANALYZE_MIN_CLICKHOUSE_VERSION_LABEL}+ (current: v${version})`,
      source: `server version ≥ ${EXPLAIN_ANALYZE_MIN_CLICKHOUSE_VERSION_LABEL}`,
    });

    // MATERIALIZED CTEs run a CTE referenced several times once. The setting exists on newer servers and needs
    // readonly != 1 to be set per query.
    const materializedCte = settings.get('enable_materialized_cte');
    const readonlyLevel = settings.get('readonly')?.value ?? '0';
    const hasMaterializedCte = materializedCte !== undefined && readonlyLevel !== '1';
    capabilities.push({
      id: 'materialized_cte',
      label: 'Materialized CTEs',
      description: 'WITH <name> AS MATERIALIZED: a CTE referenced several times runs once. Cuts cluster round trips in Part flow.',
      available: hasMaterializedCte,
      category: 'introspection',
      detail: materializedCte === undefined
        ? 'Setting enable_materialized_cte not present'
        : readonlyLevel === '1'
          ? 'readonly = 1: setting cannot be changed per query'
          : 'Available',
      source: 'setting: enable_materialized_cte',
      ...(hasMaterializedCte ? {} : { unavailableReason: materializedCte === undefined ? 'version' as const : 'grant' as const }),
    });

    // ClickHouse Cloud detection — affects feature availability
    // (e.g. no cpu_id in trace_log, no direct OS metrics)
    capabilities.push({
      id: 'cloud_service',
      label: 'ClickHouse Cloud',
      description: 'Managed ClickHouse Cloud service. Some OS-level metrics (cpu_id, OS counters) are not available.',
      available: isCloud,
      category: 'introspection',
      detail: isCloud ? 'ClickHouse Cloud detected' : 'Self-hosted',
      source: 'system.clusters',
    });

    // Tracehouse processes_history — live process sampling (setup_sampling.sh)
    // When the server cannot run the refreshable-MV DDL, the samplers are not
    // merely uninstalled: they cannot be installed. Say so rather than sending
    // the user to a setup script that will fail.
    const samplerDdlSupported = capabilities.find(
      capability => capability.id === SAMPLER_DDL_CAPABILITY_ID,
    )?.available ?? true;
    const samplerUnavailableDetail = samplerDdlSupported
      ? 'Not installed — run infra/scripts/setup_sampling.sh'
      : `Not supported — ClickHouse ${version} cannot create refreshable materialized views`;
    const samplerUnavailableReason = samplerDdlSupported ? 'config' as const : 'ddl' as const;

    const hasProcessesHistory = tracehouseTables.has('processes_history')
      && !readErrors.has('tracehouse.processes_history');
    const processesInfo = tracehouseTables.get('processes_history');
    capabilities.push({
      id: 'tracehouse_processes_history',
      label: 'Process Sampling',
      description: 'Live process sampling via refreshable MV (tracehouse.processes_history). Enables query resource timelines.',
      available: hasProcessesHistory,
      category: 'profiling',
      detail: hasProcessesHistory
        ? `${processesInfo!.engine} · ${formatRowCount(processesInfo!.totalRows)} rows`
        : samplerUnavailableDetail,
      source: 'tracehouse.processes_history',
      ...(hasProcessesHistory ? {} : { unavailableReason: samplerUnavailableReason }),
      ...readAccessFailure('tracehouse.processes_history', readErrors.get('tracehouse.processes_history')),
    });

    // Tracehouse merges_history — live merge sampling (setup_sampling.sh)
    const hasMergesHistory = tracehouseTables.has('merges_history')
      && !readErrors.has('tracehouse.merges_history');
    const mergesInfo = tracehouseTables.get('merges_history');
    capabilities.push({
      id: 'tracehouse_merges_history',
      label: 'Merge Sampling',
      description: 'Live merge sampling via refreshable MV (tracehouse.merges_history). Enables merge X-Ray timelines.',
      available: hasMergesHistory,
      category: 'profiling',
      detail: hasMergesHistory
        ? `${mergesInfo!.engine} · ${formatRowCount(mergesInfo!.totalRows)} rows`
        : samplerUnavailableDetail,
      source: 'tracehouse.merges_history',
      ...(hasMergesHistory ? {} : { unavailableReason: samplerUnavailableReason }),
      ...readAccessFailure('tracehouse.merges_history', readErrors.get('tracehouse.merges_history')),
    });

    // System table access capabilities — these tables always exist on ClickHouse
    // but may not be accessible due to privilege restrictions.
    const SYSTEM_TABLE_META: Record<string, { label: string; description: string; category: MonitoringCapability['category'] }> = {
      merges: {
        label: 'Active Merges',
        description: 'Currently running merges. Enables the Merge Tracker active merges view.',
        category: 'introspection',
      },
      mutations: {
        label: 'Active Mutations',
        description: 'Currently running mutations. Enables the Merge Tracker mutations view.',
        category: 'introspection',
      },
      clusters: {
        label: 'Cluster Topology',
        description: 'Cluster configuration and node list. Enables the Cluster page.',
        category: 'introspection',
      },
      replicas: {
        label: 'Replication Status',
        description: 'Per-table replication health and queue status. Enables the Replication page.',
        category: 'introspection',
      },
      parts: {
        label: 'Table Parts',
        description: 'Active data parts per table. Enables part-level detail in Database Explorer and Analytics.',
        category: 'introspection',
      },
      databases: {
        label: 'Database List',
        description: 'Database metadata. Enables the Database Explorer top-level view.',
        category: 'introspection',
      },
      processes: {
        label: 'Running Processes',
        description: 'Currently executing queries. Enables real-time running query monitoring.',
        category: 'introspection',
      },
      metrics: {
        label: 'System Metrics',
        description: 'Instantaneous metric gauges (running queries, memory, delayed inserts, pool tasks). Enables live health and resource readouts.',
        category: 'metrics',
      },
      asynchronous_metrics: {
        label: 'Async Metrics',
        description: 'OS and server async gauges (RAM, CPU cores, cache sizes, uptime, max parts per partition). Enables resource and memory readouts.',
        category: 'metrics',
      },
      events: {
        label: 'System Events',
        description: 'Cumulative event counters since startup (errors, rejected inserts, data-loss, ZooKeeper exceptions). Enables error-counter checks.',
        category: 'metrics',
      },
      settings: {
        label: 'Settings',
        description: 'Session-level settings and their values. Enables settings inspection (e.g. max_threads, thread pools).',
        category: 'introspection',
      },
      server_settings: {
        label: 'Server Settings',
        description: 'Server-level configuration values. Enables server config inspection (e.g. max_server_memory_usage).',
        category: 'introspection',
      },
      merge_tree_settings: {
        label: 'MergeTree Settings',
        description: 'Server defaults of MergeTree settings, such as parts_to_delay_insert and parts_to_throw_insert. Enables part limits in the Part Lifecycle dashboard.',
        category: 'introspection',
      },
      parts_columns: {
        label: 'Part Columns',
        description: 'Per-column storage within data parts. Enables column-level size and compression analysis.',
        category: 'introspection',
      },
      columns: {
        label: 'Columns',
        description: 'Column metadata including compression codecs. Enables codec and column inspection.',
        category: 'introspection',
      },
      detached_parts: {
        label: 'Detached Parts',
        description: 'Detached parts and their detach reasons. Enables detached-part monitoring and cleanup diagnosis.',
        category: 'introspection',
      },
      replication_queue: {
        label: 'Replication Queue',
        description: 'Pending replication tasks per replica with retry and error state. Enables replication-queue health analysis.',
        category: 'introspection',
      },
      distributed_ddl_queue: {
        label: 'Distributed DDL Queue',
        description: 'ON CLUSTER DDL task queue, stored in Keeper. Enables distributed-DDL progress and failure inspection.',
        category: 'introspection',
      },
      stack_trace: {
        label: 'Stack Trace',
        description: 'Live thread stack traces (requires introspection functions). Enables server hang and contention diagnosis.',
        category: 'profiling',
      },
      errors: {
        label: 'Server Errors',
        description: 'Per-error counters with last message and time. Enables server error triage.',
        category: 'introspection',
      },
      dictionaries: {
        label: 'Dictionaries',
        description: 'Loaded dictionaries with memory and load status. Enables dictionary memory and load-failure monitoring.',
        category: 'introspection',
      },
      asynchronous_inserts: {
        label: 'Async Inserts',
        description: 'Pending asynchronous insert buffers. Enables async-insert memory and backlog accounting.',
        category: 'introspection',
      },
      user_processes: {
        label: 'User Processes',
        description: 'Per-user memory and query resource usage. Enables per-user resource attribution.',
        category: 'introspection',
      },
      query_cache: {
        label: 'Query Cache',
        description: 'Cached query results and their sizes. Enables query-cache memory accounting.',
        category: 'introspection',
      },
      // Access definitions. Reading them lists every account and what it may read,
      // so restricted or public accounts often have no grant here.
      users: {
        label: 'Users',
        description: 'Every user name with its authentication type, host restrictions, expiry and default roles; no passwords or password hashes. Enables users in the object browser.',
        category: 'introspection',
      },
      roles: {
        label: 'Roles',
        description: 'Role names and where they are stored. Enables roles in the object browser.',
        category: 'introspection',
      },
      role_grants: {
        label: 'Role Grants',
        description: 'Which users and roles hold which roles, and which are default. Enables role assignments in the object browser.',
        category: 'introspection',
      },
      grants: {
        label: 'Grants',
        description: 'Every privilege of every user and role, down to databases, tables and columns. Enables privileges in the object browser.',
        category: 'introspection',
      },
      row_policies: {
        label: 'Row Policies',
        description: 'Row filter expressions, including any values they compare against, and who they apply to. Enables row policies in the object browser.',
        category: 'introspection',
      },
    };

    for (const tableName of PROBE_SYSTEM_TABLE_ACCESS_TABLES) {
      const present = systemTableAccess.has(tableName);
      const readError = readErrors.get(`system.${tableName}`);
      const available = !readError && (tableName === 'distributed_ddl_queue'
        ? present && hasZk
        : tableName === 'stack_trace'
          ? present && hasIntrospection
          : present);
      const meta = SYSTEM_TABLE_META[tableName];
      if (!meta) continue;
      capabilities.push({
        id: `system_${tableName}`,
        label: meta.label,
        description: meta.description,
        available,
        category: meta.category,
        detail: !present
          ? 'Not present or not visible'
          : tableName === 'distributed_ddl_queue' && !hasZk
            ? 'Present · Keeper not configured'
            : tableName === 'stack_trace' && !hasIntrospection
              ? 'Present · introspection disabled'
              : 'Present · read access verified',
        source: `system.${tableName}`,
        ...readAccessFailure(`system.${tableName}`, readError),
      });
    }

    const showErrors = await this.probeShowPrivileges(version);
    for (const privilege of PROBE_ACCESS_SHOW_PRIVILEGES) {
      const meta = SHOW_PRIVILEGE_META[privilege];
      const error = showErrors.get(privilege);
      const denied = error !== undefined && /ACCESS_DENIED|Code:\s*497\b|Not enough privileges/i.test(error);
      capabilities.push({
        id: meta.id,
        label: privilege,
        description: meta.description,
        available: error === undefined,
        category: 'introspection',
        detail: error === undefined ? 'Granted' : denied ? `Missing ${privilege} grant` : `Grant probe failed · ${error}`,
        source: `grant: ${privilege}`,
        ...(error === undefined ? {} : { probeError: error, unavailableReason: denied ? 'grant' as const : 'config' as const }),
      });
    }

    return {
      probedAt: new Date(),
      serverVersion: version,
      capabilities,
    };
  }

  private async probeTableReadAccess(
    tables: string[],
    version: string,
    onProgress?: (progress: CapabilityProbeProgress) => void,
  ): Promise<Map<string, string>> {
    const errors = new Map<string, string>();
    let checked = 0;
    const report = () => onProgress?.({ stage: 'tableAccess', checked, total: tables.length });
    report();
    // CHECK GRANT is available in our supported 25.1+ releases. Unlike a
    // denied SELECT it returns 0 successfully and does not pollute query logs.
    const canCheckGrants = isClickHouseVersionAtLeast(version, 25, 1);
    // Slowest checks start first so they overlap with the fast ones.
    const queue = [
      ...tables.filter(table => SLOW_READ_ACCESS_TABLES.has(table)),
      ...tables.filter(table => !SLOW_READ_ACCESS_TABLES.has(table)),
    ];
    // A bounded pool keeps connection setup within a restricted account's
    // simultaneous-query allowance. Each worker takes the next table as soon
    // as its current check finishes. No table rows are read.
    const worker = async () => {
      for (let table = queue.shift(); table !== undefined; table = queue.shift()) {
        try {
          if (canCheckGrants && this.adapter.executeRawQuery) {
            // CHECK GRANT does not accept a FORMAT clause. The raw transport
            // preserves it instead of appending FORMAT JSONEachRow.
            const rows = await this.adapter.executeRawQuery(tagQuery(
              `CHECK GRANT SELECT ON ${table}`,
              sourceTag(TAB_INTERNAL, 'tableSelectGrant'),
            ));
            const granted = rows[0]?.trim();
            if (granted === undefined) throw new Error('SELECT grant probe returned no result');
            if (Number(granted) !== 1) {
              errors.set(table, `Not enough privileges: SELECT ON ${table} (ACCESS_DENIED)`);
              continue;
            }
          }
          // `SELECT *` checks SELECT on every column; `SELECT 1` passes with a
          // grant on any single column. `WHERE 0` skips the read on every
          // replica. `LIMIT 0` does not: system storages such as parts_columns
          // enumerate every part first (tens of seconds on a busy cluster).
          // nosemgrep: clickhouse-tainted-param-to-executequery -- table names come from the fixed LOG_TABLE_META / PROBE_SYSTEM_TABLE_ACCESS_TABLES lists
          await this.adapter.executeQuery(tagQuery(
            `SELECT * FROM {{cluster_aware:${table}}} WHERE 0`,
            sourceTag(TAB_INTERNAL, 'tableReadAccess'),
          ));
        } catch (error) {
          const message = error instanceof Error ? error.message : String(error);
          errors.set(table, message || 'Unknown read access error');
        } finally {
          checked++;
          report();
        }
      }
    };
    await Promise.all(Array.from({ length: READ_ACCESS_CONCURRENCY }, worker));
    return errors;
  }

  /** Errors by privilege for the SHOW privileges the object browser's detail statements
   * need. CHECK GRANT on 25.1+, otherwise the listing statement the privilege allows. */
  private async probeShowPrivileges(version: string): Promise<Map<string, string>> {
    const errors = new Map<string, string>();
    const canCheckGrants = isClickHouseVersionAtLeast(version, 25, 1) && !!this.adapter.executeRawQuery;
    await Promise.all(PROBE_ACCESS_SHOW_PRIVILEGES.map(async privilege => {
      try {
        if (canCheckGrants) {
          const rows = await this.adapter.executeRawQuery!(tagQuery(checkShowGrant(privilege), sourceTag(TAB_INTERNAL, 'showPrivilegeGrant')));
          const granted = rows[0]?.trim();
          if (granted === undefined) throw new Error(`${privilege} grant probe returned no result`);
          if (Number(granted) !== 1) errors.set(privilege, `Not enough privileges: ${privilege} ON *.* (ACCESS_DENIED)`);
        } else {
          await this.adapter.executeQuery(tagQuery(privilege, sourceTag(TAB_INTERNAL, 'showPrivilegeList')));
        }
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        errors.set(privilege, message || 'Unknown grant probe error');
      }
    }));
    return errors;
  }

  private async probeCapabilitySnapshot(): Promise<CapabilitySnapshot> {
    try {
      const rows = await this.adapter.executeQuery<{
        version: string;
        introspection_functions_present: number;
        introspection_enabled: number;
        system_tables: string[] | string;
      }>(tagQuery(
        PROBE_CAPABILITY_SNAPSHOT,
        sourceTag(TAB_INTERNAL, 'capabilitySnapshot'),
      ));
      const row = rows[0];
      return {
        version: String(row?.version ?? 'unknown'),
        introspectionFunctionsPresent: Number(
          row?.introspection_functions_present ?? 0,
        ) === 1,
        introspectionEnabled: Number(row?.introspection_enabled ?? 0) === 1,
        systemTables: new Set(parseStringArray(row?.system_tables)),
      };
    } catch {
      return {
        version: 'unknown',
        introspectionFunctionsPresent: false,
        introspectionEnabled: false,
        systemTables: new Set(),
      };
    }
  }

  /**
   * Which of the ProfileEvent columns the X-Ray needs exist in query_metric_log.
   * Empty set when the table is absent, which the caller reports as unavailable.
   */
  private async probeQueryMetricLogColumns(): Promise<Set<string>> {
    const result = new Set<string>();
    try {
      const rows = await this.adapter.executeQuery<{ name: string }>(
        tagQuery(
          PROBE_QUERY_METRIC_LOG_COLUMNS,
          sourceTag(TAB_INTERNAL, 'queryMetricLogColumns'),
        ),
      );
      for (const row of rows) result.add(String(row.name));
    } catch (error) {
      console.error(
        '[MonitoringCapabilitiesService] probeQueryMetricLogColumns error:',
        error,
      );
    }
    return result;
  }

  private async probeProcessesColumns(): Promise<Set<string>> {
    const result = new Set<string>();
    try {
      const rows = await this.adapter.executeQuery<{ name: string }>(
        tagQuery(
          PROBE_PROCESSES_COLUMNS,
          sourceTag(TAB_INTERNAL, 'processesColumns'),
        ),
      );
      for (const row of rows) result.add(String(row.name));
    } catch (error) {
      console.error(
        '[MonitoringCapabilitiesService] probeProcessesColumns error:',
        error,
      );
    }
    return result;
  }

  private async probeMetricLogReplicationColumns(): Promise<Set<string>> {
    const result = new Set<string>();
    try {
      const rows = await this.adapter.executeQuery<{ name: string }>(
        tagQuery(
          PROBE_METRIC_LOG_REPLICATION_COLUMNS,
          sourceTag(TAB_INTERNAL, 'metricLogReplicationColumns'),
        ),
      );
      for (const row of rows) result.add(String(row.name));
    } catch (error) {
      console.error(
        '[MonitoringCapabilitiesService] probeMetricLogReplicationColumns error:',
        error,
      );
    }
    return result;
  }

  private async probeProcessorProfileSchema(): Promise<ProcessorProfileSchemaProbe> {
    try {
      const rows = await this.adapter.executeQuery<{
        host_count: unknown;
        base_host_count: unknown;
        plan_step_host_count: unknown;
      }>(
        tagQuery(
          PROBE_PROCESSORS_PROFILE_LOG_SCHEMA,
          sourceTag(TAB_INTERNAL, 'processorProfileSchema'),
        ),
      );
      return {
        succeeded: true,
        hostCount: Number(rows[0]?.host_count ?? 0),
        baseHostCount: Number(rows[0]?.base_host_count ?? 0),
        planStepHostCount: Number(rows[0]?.plan_step_host_count ?? 0),
      };
    } catch (error) {
      return {
        succeeded: false,
        hostCount: 0,
        baseHostCount: 0,
        planStepHostCount: 0,
        error: error instanceof Error ? error.message : String(error),
      };
    }
  }

  private async probeLogTables(): Promise<Map<string, LogTableProbe>> {
    const result = new Map<string, LogTableProbe>();
    try {
      const rows = await this.adapter.executeQuery<{
        name: string;
        engine: string;
        total_rows: number;
        total_bytes: number;
        create_table_query: string;
        available_hosts: number;
        expected_hosts: number;
      }>(tagQuery(PROBE_SYSTEM_LOG_TABLES, sourceTag(TAB_INTERNAL, 'logTables')));

      for (const row of rows) {
        const expectedHosts = Number(row.expected_hosts) || 1;
        result.set(String(row.name), {
          engine: String(row.engine),
          totalRows: Number(row.total_rows) || 0,
          totalBytes: Number(row.total_bytes) || 0,
          ttl: parseTTL(String(row.create_table_query || '')),
          availableHosts: Number(row.available_hosts) || 1,
          expectedHosts,
        });
      }
    } catch (error) {
      console.error('[MonitoringCapabilitiesService] probeLogTables error:', error);
    }
    return result;
  }

  private async probeSettings(): Promise<Map<string, { value: string; changed: boolean; description: string }>> {
    const result = new Map<string, { value: string; changed: boolean; description: string }>();
    try {
      const rows = await this.adapter.executeQuery<{
        name: string;
        value: string;
        changed: number;
        description: string;
      }>(tagQuery(PROBE_MONITORING_SETTINGS, sourceTag(TAB_INTERNAL, 'settings')));

      for (const row of rows) {
        result.set(String(row.name), {
          value: String(row.value),
          changed: Boolean(row.changed),
          description: String(row.description),
        });
      }
    } catch (error) {
      console.error('[MonitoringCapabilitiesService] probeSettings error:', error);
    }
    return result;
  }

  /**
   * Check if the CPU profiler is actually producing samples in trace_log.
   * Returns the sample count (0 means profiler is broken or server is idle).
   * Only meaningful when trace_log exists and profiler settings are enabled.
   */
  private async probeCPUProfilerSamples(): Promise<number> {
    try {
      const rows = await this.adapter.executeQuery<{ cnt: number }>(
        tagQuery(PROBE_CPU_PROFILER_SAMPLES, sourceTag(TAB_INTERNAL, 'cpuProfilerProbe'))
      );
      return Number(rows[0]?.cnt ?? 0);
    } catch {
      // trace_log might not exist or be inaccessible
      return 0;
    }
  }

  /**
   * Check if tracehouse sampling tables exist (processes_history, merges_history).
   * Created by infra/scripts/setup_sampling.sh.
   * Uses {{cluster_aware:system.tables}} to find tables across all cluster nodes.
   */
  private async probeTracehouseSamplingTables(): Promise<Map<string, { engine: string; totalRows: number; totalBytes: number }>> {
    const result = new Map<string, { engine: string; totalRows: number; totalBytes: number }>();
    try {
      const rows = await this.adapter.executeQuery<{
        name: string;
        engine: string;
        total_rows: number;
        total_bytes: number;
      }>(tagQuery(PROBE_TRACEHOUSE_SAMPLING_TABLES, sourceTag(TAB_INTERNAL, 'tracehouseProbe')));

      for (const row of rows) {
        result.set(String(row.name), {
          engine: String(row.engine),
          totalRows: Number(row.total_rows) || 0,
          totalBytes: Number(row.total_bytes) || 0,
        });
      }
    } catch {
      // tracehouse database may not exist — that's fine
    }
    return result;
  }

  /**
   * Detect ClickHouse Cloud by probing for cloud-specific settings
   * or build options. Safe — returns false on any error.
   */
  private async probeCloudService(): Promise<boolean> {
    try {
      const rows = await this.adapter.executeQuery<{ is_cloud: number }>(
        tagQuery(PROBE_CLOUD_SERVICE, sourceTag(TAB_INTERNAL, 'cloudDetect'))
      );
      return rows.length > 0 && Number(rows[0].is_cloud) === 1;
    } catch {
      return false;
    }
  }
}

function formatRowCount(rows: number): string {
  if (rows < 1000) return rows.toString();
  if (rows < 1_000_000) return `${(rows / 1000).toFixed(1)}K`;
  if (rows < 1_000_000_000) return `${(rows / 1_000_000).toFixed(1)}M`;
  return `${(rows / 1_000_000_000).toFixed(1)}B`;
}

function parseStringArray(value: unknown): string[] {
  if (Array.isArray(value)) {
    return value.map(String).filter(Boolean);
  }
  if (typeof value !== 'string' || value.trim() === '') {
    return [];
  }

  try {
    const parsed: unknown = JSON.parse(value);
    if (Array.isArray(parsed)) {
      return parsed.map(String).filter(Boolean);
    }
  } catch {
    // Some adapters expose ClickHouse arrays as ['a','b'] rather than JSON.
  }

  return value
    .replace(/^\s*\[/, '')
    .replace(/\]\s*$/, '')
    .split(',')
    .map(item => item.trim().replace(/^['"]|['"]$/g, ''))
    .filter(Boolean);
}
