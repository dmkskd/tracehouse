/**
 * Capability Consumer Registry
 *
 * Static manifest that maps each monitoring capability to the screens
 * and components that depend on it. Used by the MonitoringCapabilitiesCard
 * to show which features are enabled/degraded/unavailable per connection.
 */

/** A screen or component that consumes a capability */
export interface CapabilityConsumer {
  /** Page or component name (e.g. 'Query Monitor', 'CPU Sampling') */
  screen: string;
  /** Parent navigation tab (e.g. 'Queries', 'Engine Internals'). Used for "By Screen" display. */
  tab?: string;
  /** Route path if it's a page, or parent page if it's a sub-component */
  route?: string;
  /** What this capability enables in that screen */
  enables: string;
  /** 'required' = screen won't render without it, 'optional' = degrades gracefully */
  importance: 'required' | 'optional';
}

/** Full registry entry for a capability */
export interface CapabilityRegistryEntry {
  /** Capability ID (matches MonitoringCapability.id) */
  capabilityId: string;
  /** Components/screens that depend on this capability */
  consumers: CapabilityConsumer[];
  /** Whether this capability (and all its consumers) is experimental */
  experimental?: boolean;
}

/**
 * Static registry of all capability → screen mappings.
 * Maintained manually — when you add a useCapabilityCheck() or
 * <RequiresCapability> to a component, add an entry here too.
 */
export const CAPABILITY_REGISTRY: CapabilityRegistryEntry[] = [
  {
    capabilityId: 'query_log',
    consumers: [
      { screen: 'Query Tracker', tab: 'Queries', route: '/query-monitor', enables: 'Query history, timing charts, and query analysis', importance: 'required' },
      { screen: 'Analytics', tab: 'Analytics', route: '/analytics', enables: 'Query explorer and preset analytics queries', importance: 'required' },
      { screen: 'Time Travel', tab: 'Time Travel', route: '/timetravel', enables: 'Query overlay and query failure events on timeline', importance: 'required' },
      { screen: 'Events', tab: 'Events', route: '/events', enables: 'Query failures, DDL events, workload context, and exact query correlation', importance: 'optional' },
      { screen: 'Query Detail Modal', tab: 'Queries', enables: 'Query comparison and history lookup', importance: 'optional' },
      { screen: 'Overview', tab: 'Overview', route: '/overview', enables: 'Slow queries widget, rejected queries count', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'text_log',
    consumers: [
      { screen: 'Query Tracer', tab: 'Queries', route: '/query-tracer', enables: 'Server log viewer for traced queries', importance: 'optional' },
      { screen: 'Query Detail Modal', tab: 'Queries', enables: 'Log tab in query detail', importance: 'optional' },
      { screen: 'Events', tab: 'Events', route: '/events', enables: 'Query-correlated and warning-or-higher server logs around an event', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'query_thread_log',
    consumers: [
      { screen: 'Query Detail', tab: 'Queries', enables: 'Per-thread CPU breakdown and thread-level analysis', importance: 'optional' },
      { screen: 'Query Detail Modal', tab: 'Queries', enables: 'Threads tab in query detail', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'trace_log',
    consumers: [
      { screen: 'CPU Sampling', tab: 'Engine Internals', route: '/engine-internals', enables: 'CPU attribution by thread pool from stack trace sampling', importance: 'required' },
      { screen: 'Query Detail Modal', tab: 'Queries', enables: 'Flamegraph tab for query stack traces', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'opentelemetry_span_log',
    consumers: [
      { screen: 'Query Tracer', tab: 'Queries', route: '/query-tracer', enables: 'OpenTelemetry span viewer and distributed trace correlation', importance: 'optional' },
      { screen: 'Query Detail Modal', tab: 'Queries', enables: 'Spans tab in query detail', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'query_metric_log_xray',
    consumers: [
      { screen: 'Query X-Ray', tab: 'Queries', enables: 'X-Ray timelines without the tracehouse sampler installed, at query_metric_log resolution', importance: 'optional' },
      { screen: 'Query Detail Modal', tab: 'Queries', enables: 'Alternate Query X-Ray source (no thread counts or progress counters)', importance: 'optional' },
      { screen: 'Query Comparison', tab: 'Queries', enables: 'Comparison timelines using the Query X-Ray source preference', importance: 'optional' },
      { screen: 'Time Travel Zoom', tab: 'Time Travel', route: '/timetravel', enables: 'Sampled query CPU, memory, and network; disk retains the query-log average', importance: 'optional' },
      { screen: 'Series X-Ray', tab: 'Analytics', route: '/analytics', enables: 'Query CPU, memory, and wait overlays using the Query X-Ray source preference', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'metric_log',
    consumers: [
      { screen: 'Time Travel', tab: 'Time Travel', route: '/timetravel', enables: 'Memory and metric timeline visualization', importance: 'required' },
      { screen: 'Overview', tab: 'Overview', route: '/overview', enables: 'Historical metrics trend charts, QPS history', importance: 'optional' },
      { screen: 'Events', tab: 'Events', route: '/events', enables: 'Historical host metrics immediately before and around an event', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'metric_log_replication_state',
    consumers: [
      { screen: 'Events', tab: 'Events', route: '/events', enables: 'Historical read-only replica state episodes', importance: 'optional' },
      { screen: 'Time Travel', tab: 'Time Travel', route: '/timetravel', enables: 'Read-only replica episodes on the event timeline', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'metric_log_replication_failures',
    consumers: [
      { screen: 'Events', tab: 'Events', route: '/events', enables: 'Replication data-loss and background task failure events', importance: 'optional' },
      { screen: 'Time Travel', tab: 'Time Travel', route: '/timetravel', enables: 'Replication failures on the event timeline', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'asynchronous_metric_log',
    consumers: [
      { screen: 'Metrics Dashboard', tab: 'Overview', route: '/metrics', enables: 'Async metric time-series (CPU, memory, jemalloc)', importance: 'optional' },
      { screen: 'Events', tab: 'Events', route: '/events', enables: 'Inferred server restart events from Uptime resets', importance: 'optional' },
      { screen: 'Time Travel', tab: 'Time Travel', route: '/timetravel', enables: 'Inferred server restart annotations', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'part_log',
    consumers: [
      { screen: 'Merge Tracker', tab: 'Merges', route: '/merge-tracker', enables: 'Merge history and part lifecycle events', importance: 'optional' },
      { screen: 'Database Explorer', tab: 'Explorer', route: '/database', enables: 'Part lineage and merge history in table detail', importance: 'optional' },
      { screen: 'Events', tab: 'Events', route: '/events', enables: 'Part and replication task failure events', importance: 'optional' },
      { screen: 'Time Travel', tab: 'Time Travel', route: '/timetravel', enables: 'Part and replication task failure annotations', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'processors_profile_log',
    consumers: [
      { screen: 'Pipeline Profile', tab: 'Queries', route: '/query-tracer', enables: 'Per-processor pipeline profiling with timing data', importance: 'required' },
    ],
  },
  {
    capabilityId: 'processors_profile_log_plan_steps',
    consumers: [
      { screen: 'Distributed Topology', tab: 'Queries', enables: 'Plan-step names and descriptions on Timeline phase labels', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'distributed_limit_by',
    consumers: [
      { screen: 'Events', tab: 'Events', route: '/events', enables: 'Per-category row limiting; falls back to a global limit when unavailable', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'async_insert_log_data_kind',
    consumers: [
      { screen: 'Analytics', tab: 'Analytics', route: '/analytics', enables: 'Async Insert Log preset data_kind column', importance: 'optional' },
      { screen: 'Distributed Topology', tab: 'Queries', enables: 'Buffer-kind badge on async insert evidence', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'metric_log_distributed_insert_failures',
    consumers: [
      { screen: 'Analytics', tab: 'Analytics', route: '/analytics', enables: 'Distribution Insert Pressure preset failure series', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'json_subcolumn_analysis',
    // Retained for compatibility history; current JSON presets do not use this join shape.
    consumers: [],
  },
  {
    capabilityId: 'merge_duration_metric',
    consumers: [
      { screen: 'Analytics', tab: 'Analytics', route: '/analytics', enables: 'Merge Duration (avg) preset', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'merge_wait_analytics',
    consumers: [
      { screen: 'Analytics', tab: 'Analytics', route: '/analytics', enables: 'Part Wait Time by Table, by Size, and Timeline presets', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'refreshable_mv_sampler',
    consumers: [
      { screen: 'Query Resource Timeline', tab: 'Queries', enables: 'Server-side DDL required to install the process and merge samplers', importance: 'required' },
      { screen: 'Merge Tracker', tab: 'Merges', route: '/merge-tracker', enables: 'Server-side DDL required to install the merge sampler', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'explain_analyze',
    consumers: [
      { screen: 'Query Explorer', tab: 'Analytics', route: '/analytics', enables: 'Execution-aware query plans with measured runtime, I/O, memory, and parallelism', importance: 'optional' },
      { screen: 'Query Detail', tab: 'Analysis', route: '/queries', enables: 'Replay a historical SELECT and inspect its measured runtime plan', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'materialized_cte',
    consumers: [
      { screen: 'Part flow', tab: 'Analytics', route: '/analytics', enables: 'Part log history, rates and merges between groups read each part_log CTE once', importance: 'optional' },
    ],
    experimental: true,
  },
  {
    capabilityId: 'introspection_functions',
    consumers: [
      { screen: 'CPU Sampling', tab: 'Engine Internals', route: '/engine-internals', enables: 'Stack trace symbolization (demangle, addressToSymbol)', importance: 'required' },
      { screen: 'Query Detail', tab: 'Queries', enables: 'Flamegraph symbolization in thread breakdown', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'cpu_profiler_active',
    consumers: [
      { screen: 'CPU Sampling', tab: 'Engine Internals', route: '/engine-internals', enables: 'Verifies CPU profiler is actually capturing samples (SYS_PTRACE present)', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'query_log_profile_events',
    consumers: [
      { screen: 'Query Tracker', tab: 'Queries', route: '/query-monitor', enables: 'Resource attribution columns (CPU time, read bytes, cache hits)', importance: 'optional' },
      { screen: 'Query Detail Modal', tab: 'Queries', enables: 'ProfileEvents breakdown in query overview', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'zookeeper',
    consumers: [
      { screen: 'Overview', tab: 'Overview', route: '/overview', enables: 'Replication status and replica health monitoring', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'crash_log',
    consumers: [
      { screen: 'Engine Internals', tab: 'Engine Internals', route: '/engine-internals', enables: 'Server crash/fatal error history', importance: 'optional' },
      { screen: 'Events', tab: 'Events', route: '/events', enables: 'Exact server crash events', importance: 'optional' },
      { screen: 'Time Travel', tab: 'Time Travel', route: '/timetravel', enables: 'Exact server crash annotations', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'error_log',
    consumers: [
      { screen: 'Events', tab: 'Events', route: '/events', enables: 'Filtered operational error bursts', importance: 'optional' },
      { screen: 'Time Travel', tab: 'Time Travel', route: '/timetravel', enables: 'Filtered operational error annotations', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'background_schedule_pool_log',
    consumers: [
      { screen: 'Events', tab: 'Events', route: '/events', enables: 'Background task failure events', importance: 'optional' },
      { screen: 'Time Travel', tab: 'Time Travel', route: '/timetravel', enables: 'Background task failure annotations', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'system_merges',
    consumers: [
      { screen: 'Merge Tracker', tab: 'Merges', route: '/merge-tracker', enables: 'Active merge monitoring and background pool utilization', importance: 'required' },
    ],
  },
  {
    capabilityId: 'system_mutations',
    consumers: [
      { screen: 'Merge Tracker', tab: 'Merges', route: '/merge-tracker', enables: 'Active and historical mutation tracking', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'system_clusters',
    consumers: [
      { screen: 'Cluster Overview', tab: 'Cluster', route: '/cluster', enables: 'Cluster topology and node list', importance: 'required' },
    ],
  },
  {
    capabilityId: 'system_replicas',
    consumers: [
      { screen: 'Replication', tab: 'Replication', route: '/replication', enables: 'Per-table replication health and queue inspection', importance: 'required' },
    ],
  },
  {
    capabilityId: 'system_parts',
    consumers: [
      { screen: 'Database Explorer', tab: 'Explorer', route: '/database', enables: 'Part-level storage detail and size breakdown', importance: 'optional' },
      { screen: 'Analytics', tab: 'Analytics', route: '/analytics', enables: 'Table size and part count data', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'system_merge_tree_settings',
    consumers: [
      { screen: 'Part Lifecycle', tab: 'Analytics', route: '/analytics', enables: 'parts_to_delay_insert and parts_to_throw_insert limits per table', importance: 'required' },
    ],
  },
  {
    capabilityId: 'system_databases',
    consumers: [
      { screen: 'Database Explorer', tab: 'Explorer', route: '/database', enables: 'Database listing and metadata', importance: 'required' },
    ],
  },
  // Access definitions. The object browser shows the objects it can read and names
  // each missing grant in the diagram column the objects would fill.
  {
    capabilityId: 'system_users',
    consumers: [
      { screen: 'Object Browser', tab: 'Objects', route: '/objects', enables: 'Users and their default roles', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'system_roles',
    consumers: [
      { screen: 'Object Browser', tab: 'Objects', route: '/objects', enables: 'Roles', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'system_role_grants',
    consumers: [
      { screen: 'Object Browser', tab: 'Objects', route: '/objects', enables: 'Role assignments to users and roles', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'system_grants',
    consumers: [
      { screen: 'Object Browser', tab: 'Objects', route: '/objects', enables: 'Privileges and the tables they reach', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'system_row_policies',
    consumers: [
      { screen: 'Object Browser', tab: 'Objects', route: '/objects', enables: 'Row policies and the tables they filter', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'show_users',
    consumers: [
      { screen: 'Object Browser', tab: 'Objects', route: '/objects', enables: 'CREATE statement and grants in user details', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'show_roles',
    consumers: [
      { screen: 'Object Browser', tab: 'Objects', route: '/objects', enables: 'CREATE statement and grants in role details', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'show_row_policies',
    consumers: [
      { screen: 'Object Browser', tab: 'Objects', route: '/objects', enables: 'CREATE statement in row policy details', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'system_processes',
    consumers: [
      { screen: 'Query Tracker', tab: 'Queries', route: '/query-monitor', enables: 'Running query list and real-time query monitoring', importance: 'required' },
      { screen: 'Overview', tab: 'Overview', route: '/overview', enables: 'Live running queries in resource arena', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'part_log_peak_memory',
    consumers: [
      { screen: 'Merge Tracker', tab: 'Merges', route: '/merges', enables: 'Peak memory display, filtering, and sorting in merge history', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'processes_normalized_query_hash',
    consumers: [
      { screen: 'Query Tracker', tab: 'Queries', route: '/query-monitor', enables: 'Calls and latency trend for running queries', importance: 'optional' },
    ],
  },
  {
    capabilityId: 'tracehouse_processes_history',
    experimental: true,
    consumers: [
      { screen: 'Query Resource Timeline', tab: 'Queries', enables: 'Sampler source for Query X-Ray, including sampled progress counters', importance: 'optional' },
      { screen: 'Timeline Comparison', tab: 'Queries', enables: 'Sampler source for comparison timelines', importance: 'optional' },
      { screen: 'Time Travel Zoom', tab: 'Time Travel', route: '/timetravel', enables: 'Sampler source for sampled query resources, including progress bytes', importance: 'optional' },
      { screen: 'Series X-Ray', tab: 'Analytics', route: '/analytics', enables: 'Sampler source for resource overlays, including progress-byte throughput', importance: 'optional' },
      { screen: '3D Surface View', tab: 'Analytics', enables: 'Time × resource 3D surface visualization across queries', importance: 'required' },
    ],
  },
];

/** Lookup consumers for a given capability ID */
export function getConsumersForCapability(capabilityId: string): CapabilityConsumer[] {
  return CAPABILITY_REGISTRY.find(e => e.capabilityId === capabilityId)?.consumers ?? [];
}

/** Check if a capability is marked as experimental */
export function isCapabilityExperimental(capabilityId: string): boolean {
  return CAPABILITY_REGISTRY.find(e => e.capabilityId === capabilityId)?.experimental ?? false;
}

/** IDs of all capabilities marked as experimental */
export const EXPERIMENTAL_CAPABILITY_IDS: string[] =
  CAPABILITY_REGISTRY.filter(e => e.experimental).map(e => e.capabilityId);

export interface ScreenCapabilitySummary {
  screen: string;
  tab?: string;
  route?: string;
  required: string[];
  optional: string[];
}

export function getScreenSummaries(): ScreenCapabilitySummary[] {
  const screenMap = new Map<string, ScreenCapabilitySummary>();

  for (const entry of CAPABILITY_REGISTRY) {
    for (const consumer of entry.consumers) {
      const key = consumer.screen;
      if (!screenMap.has(key)) {
        screenMap.set(key, { screen: consumer.screen, tab: consumer.tab, route: consumer.route, required: [], optional: [] });
      }
      const summary = screenMap.get(key)!;
      if (!summary.route && consumer.route) summary.route = consumer.route;
      if (!summary.tab && consumer.tab) summary.tab = consumer.tab;
      if (consumer.importance === 'required') {
        summary.required.push(entry.capabilityId);
      } else {
        summary.optional.push(entry.capabilityId);
      }
    }
  }

  return Array.from(screenMap.values());
}
