/** Part flow: ClickHouse seen as a parts queue (new parts in, merges out), per table, shard, replica and partition. */
export type PartFlowRow = Record<string, unknown>;

/** One physical table instance on one host. */
export interface PartFlowScope { host: string; database: string; table: string; uuid: string; engine: string; cluster?: string; shard?: number; replica?: string; replicaDelay?: number; expectedReplicas?: number }
export interface CatalogTable extends PartFlowScope { definition: string }
export interface PartFlowCatalog { tables: CatalogTable[]; replicas: PartFlowRow[]; placements: PartFlowRow[]; issues: string[] }
export interface LogicalTable { key: string; database: string; table: string; instances: CatalogTable[] }
export interface StorageGroup { key: string; label: string; evidence: string; instances: PartFlowScope[] }
export interface PartFlowTopology { logical: LogicalTable; groups: StorageGroup[]; issues: string[]; route?: { cluster: string; database: string; table: string }; unsupported?: string }

/** A table instance, optionally narrowed to one partition_id. */
export type FlowInstance = PartFlowScope & { partition?: string };
/**
 * 'all' = one replica per storage group (replicas hold copies); otherwise one group, on the chosen replica.
 * A partition narrows the retained part events and parts to that partition_id, in any shard or replica scope.
 * Query counts remain table-level because query_log has no partition_id.
 */
/** A window of `minutes` ending at `endMs`, or at server time minus the part_log lag when `endMs` is unset. */
export interface FlowWindow { minutes: number; endMs?: number }
export interface FlowScope { group: 'all' | string; replica: string | null; partition?: string | null }

/** Value of active parts shown per minute. */
export type PartsValue = 'avg' | 'max' | 'min';
export interface Transition { from: number; to: number; merges: number; failed: number; errorName: string; exception: string; firstFailedMs: number | null; lastMergeMs: number | null }
export interface Limits { host: string; partition: string; total: number; groups: number[]; delay: number; throw: number }
/** Physical parts on counted replicas, and merge events in that same scope. Times are milliseconds. */
export interface MergeActivity {
  parts: { key: string; group: number; bornMs: number; diedMs: number | null; count: number }[];
  /** groups: size groups of the source parts; largest: size group of the largest source part (bytes), -1 when a source size is unknown. */
  failures: { timeMs: number; sources: string[]; groups: number[]; largest: number }[];
  successes: { timeMs: number; groups: number[]; largest: number }[];
}
export interface FlowData {
  minutes: number[];
  /** Active parts per minute and size group: history.avg[minute][group]; max / min at the second the total peaked / bottomed. */
  history: Record<PartsValue, number[][]> | null;
  /** Source identities allow per-column retry deduplication and failure outlines on the active-part scale. */
  mergeActivity?: MergeActivity | null;
  current: { parts: number; bytes: number }[] | null;
  /** Per minute. failedGroups[g]: failed merges whose largest source part is in size group g. */
  rates: { newParts: number; downloaded: number; removed: number; failed: number; failedGroups: number[]; insertedParts: number; dropped: number; merges: number; mergedParts: number }[] | null;
  inserts: { inserts: number; delayed: number; rejected: number }[] | null;
  reads: { queries: number; p95Parts: number; p95Ms: number }[] | null;
  readsNow: { queries: number; p95Parts: number; p95Ms: number } | null;
  readsPrevious: { queries: number; p95Parts: number; p95Ms: number } | null;
  transitions: Transition[] | null;
  limits: Limits | null;
  /** The partitions with max active parts in scope. */
  partitions: Limits[] | null;
  /** Every partition of the counted replicas, by active parts; Δ, NewPart and failed merges need part_log. */
  partitionOptions: PartitionOption[] | null;
  /**
   * Active parts change over the window (part_log, parts created minus parts removed): the largest partition of `limits`,
   * when it is on a counted replica; the counted replica with the most active parts, against max_parts_in_total.
   */
  direction: { partition: { parts: number; delta: number; delay: number } | null; replica: { host: string; parts: number; delta: number; maxTotal: number } | null } | null;
  /** Active parts per merge level in each size group: levels[group] = [{ level, parts }]. */
  levels: { level: number; parts: number }[][] | null;
  merging: { running: number; poolHost: string; poolTask: number; poolSize: number } | null;
  /**
   * Merge pool of the counted hosts per minute, summed over the hosts with a metric_log row in the minute (null: none):
   * size = BackgroundMergesAndMutationsPoolSize, tasks = average BackgroundMergesAndMutationsPoolTask, scope = average
   * merges and mutations of the scope (table or partition) running (null without part_log). freeToLower:
   * number_of_free_entries_in_pool_to_lower_max_size_of_merge of the one counted host (null with several); with fewer
   * free entries the max merge size is lowered on that host.
   */
  pool?: { hosts: string[]; freeToLower: number | null; minutes: (PoolMinute | null)[] } | null;
  /** First part_log row of the counted hosts when after the interval start: earlier minutes are unknown. Null when part_log covers the interval. */
  partLogStartMs?: number | null;
  errors: Record<string, string>;
}
/** A merge or mutation running in a minute. sizeGroup -1: failed, no result part. error 236 (ABORTED): cancelled. */
export interface MinuteMerge { host: string; database: string; table: string; partition: string; part: string; kind: string; reason: string; sources: number; sourceParts: string[]; bytes: number; sizeGroup: number; startMs: number; endMs: number; error: number; errorName: string; exception: string; running: boolean; progress: number }
/** lowered: hosts with more pool tasks than pool size − number_of_free_entries_in_pool_to_lower_max_size_of_merge. */
export interface PoolMinute { size: number; tasks: number; scope: number | null; lowered: PoolHost[] }
export interface PoolHost { host: string; tasks: number; size: number }
export interface LoadedFlow { key: string; data: FlowData; start: Date; end: Date }
export interface LoadStep { label: string; detail: string; state: 'pending' | 'running' | 'done' | 'error'; ms: number | null; startedAt?: number }

export type TableState = 'bad' | 'warn' | 'ok';
export interface TableRow { database: string; table: string; maxParts: number; host: string; partition: string; delay: number; throw: number; newParts: number; mergedParts: number; newSeries: number[]; mergedSeries: number[]; failedMerges: number; delayedInserts: number; state: TableState }
/** A partition on one replica: active parts now, Δ active parts over the interval, NewPart and failed MergeParts in it, parts_to_delay_insert. */
/** lastNewPartMs: latest NewPart in the window, null without one. */
export interface PartitionOption { partition: string; host: string; parts: number; delta: number; newParts: number; lastNewPartMs: number | null; failed: number; delay: number }
/** Active parts of a replica, and its max active parts per partition against the limits. */
export interface HostLoad { host: string; parts: number; maxParts: number; partition: string; delay: number; throw: number }
