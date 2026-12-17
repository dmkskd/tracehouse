import { escapeValue, tagQuery, utcDateTimeLiteral } from './builder.js';
import type { FlowInstance, PartFlowScope as Scope } from '../types/part-flow.js';

/**
 * Part flow SQL besides the table snapshot (part-flow-snapshot-queries.ts): table discovery, server time, the All tables
 * list and the parts of one size group in one minute.
 */
const q = (value: string) => `'${escapeValue(value)}'`;
const tagged = (sql: string, operation: string) => tagQuery(sql, `TraceHouse:Analytics:partFlow:${operation}`);
const MiB = 1024 * 1024;
const PART_CREATED = `('NewPart', 'MergeParts', 'MutatePart', 'DownloadPart')`;

function clusterOf(instances: Scope[]) {
  const cluster = instances[0]?.cluster;
  if (instances.some(instance => instance.cluster !== cluster)) throw new Error('Part flow instances must share a discovery cluster');
  return cluster;
}
/** A system table on every node, or the local one without a cluster. */
const table = (name: string, cluster?: string) => cluster ? `clusterAllReplicas(${q(cluster)}, system.${name})` : `system.${name}`;
/** A system table on every node of `cluster`, or the app's cluster-aware reference without one. */
const tableRef = (name: string, cluster?: string) => cluster ? `clusterAllReplicas(${q(cluster)}, system.${name})` : `{{cluster_aware:system.${name}}}`;
/** MergeTree and Distributed tables on every node, for topology discovery. */
export const catalogQuery = (cluster?: string) => tagged(`SELECT hostName() AS host, database, name AS table, toString(uuid) AS uuid, engine, engine_full
  FROM ${tableRef('tables', cluster)}
  WHERE (engine LIKE '%MergeTree' OR engine = 'Distributed')
    AND database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema') ORDER BY database, table, host`, 'catalog');
export const replicasQuery = (cluster?: string) => tagged(`SELECT hostName() AS host, database, table, zookeeper_name, zookeeper_path, replica_name, total_replicas, absolute_delay FROM ${tableRef('replicas', cluster)}`, 'replicas');
export const placementsQuery = (cluster?: string) => tagged(`SELECT DISTINCT hostName() AS observer, cluster, shard_num, replica_num, is_local FROM ${tableRef('clusters', cluster)}`, 'placements');
/** Table instances; with a partition set, only that partition_id (system.tables has no partition_id: pass 'name'). */
const instancesIn = (instances: FlowInstance[], tableColumn = 'table') => {
  const tables = `(hostName(), database, ${tableColumn}) IN (${instances.map(i => `(${q(i.host)}, ${q(i.database)}, ${q(i.table)})`).join(', ')})`;
  const partition = instances[0]?.partition;
  return partition !== undefined && tableColumn === 'table' ? `${tables} AND partition_id = ${q(partition)}` : tables;
};
const range = (start: Date, end: Date) => `event_date >= toDate(${utcDateTimeLiteral(new Date(start.getTime() - 86400000))}) AND event_time > ${utcDateTimeLiteral(start)} AND event_time <= ${utcDateTimeLiteral(end)}`;
/** Level from a part name: <partition>_<min>_<max>_<level>[_<mutation>]. */
const levelOf = (name: string, partition: string) => `toUInt32OrZero(splitByChar('_', substring(${name}, length(${partition}) + 2))[3])`;
/** L0 plus fixed size groups by bytes: <10 MiB, 10–100 MiB, 100 MiB–1 GiB, 1–10 GiB, ≥10 GiB. */
const sizeGroup = (level: string, bytes: string) =>
  `multiIf(${level} = 0, 0, ${bytes} < ${10 * MiB}, 1, ${bytes} < ${100 * MiB}, 2, ${bytes} < ${1024 * MiB}, 3, ${bytes} < ${10240 * MiB}, 4, 5)`;

/**
 * End of every interval: the server's time minus 15 s. system.part_log is written in batches (flush interval 7.5 s by
 * default), so its last seconds lag system.parts; ending a little back keeps both sources complete at the end.
 */
export const LOG_LAG_MS = 15000;
export const serverNowQuery = () => tagged(`SELECT toUnixTimestamp64Milli(now64(3)) - ${LOG_LAG_MS} AS now_ms`, 'serverNow');

/**
 * Parts of one size group active at some point in [start, end): created before `end` (part_log, up to 8 days back, or
 * system.parts) and either active now or removed at or after `start`: its first removal, as the source of a merge or
 * mutation or by RemovePart (which also cleans up merged parts later, so merges are read from the same lookback).
 * Parts with no removal in part_log that are no longer active are left out, as in the history.
 * failed / error_code / error_name: merges on the part's host in [start, end) with the part as a source that failed
 * (error other than ABORTED), the latest one's error; parts with failed merges come first.
 */
/** Columns the parts of a size group in a minute sort by; failed: failed merges with the part as a source. */
export const GROUP_PART_SORTS = { name: 'name', host: 'host', partition: 'partition_id', bytes: 'part_bytes', born: 'born_at', died: 'died_at', failed: 'failed' } as const;
export type GroupPartSort = keyof typeof GROUP_PART_SORTS;
export function groupPartsAtQuery(instances: Scope[], group: number, start: Date, end: Date, page = 0, pageSize = 20, sort?: { by: GroupPartSort; descending: boolean }) {
  // Default: failed first, then largest; active parts (no died_at) sort after removed ones either way.
  const order = sort && GROUP_PART_SORTS[sort.by] ? `${GROUP_PART_SORTS[sort.by]} ${sort.descending ? 'DESC' : 'ASC'} NULLS LAST, ` : 'failed DESC, ';
  const cluster = clusterOf(instances), lookback = new Date(start.getTime() - 8 * 86400000);
  const since = `event_date >= toDate(${utcDateTimeLiteral(lookback)})`;
  return tagged(`SELECT host, database, table, name, part_partition AS partition_id, part_bytes AS bytes, part_rows AS rows, part_level AS level,
  toUnixTimestamp(born_at) * 1000 AS born_ms, if(is_alive = 1, NULL, toUnixTimestamp(died_at) * 1000) AS died_ms, into_part AS merged_into,
  failed, error_code, error_name, exception, count() OVER () AS total
FROM (
SELECT host, database, table, name, any(partition_id) AS part_partition, max(bytes) AS part_bytes, max(rows) AS part_rows, max(level) AS part_level,
  min(born) AS born_at, min(died) AS died_at, argMin(merged_into, died) AS into_part, max(alive) AS is_alive
FROM (
  SELECT hostName() AS host, database, table, part_name AS name, partition_id, size_in_bytes AS bytes, rows, ${levelOf('part_name', 'partition_id')} AS level,
    event_time AS born, CAST(NULL, 'Nullable(DateTime)') AS died, '' AS merged_into, 0 AS alive
  FROM ${table('part_log', cluster)} WHERE ${instancesIn(instances)} AND ${since} AND event_time < ${utcDateTimeLiteral(end)}
    AND error = 0 AND rows > 0 AND event_type IN ${PART_CREATED}
  UNION ALL
  SELECT hostName(), database, table, name, partition_id, bytes_on_disk, rows, level, modification_time, NULL, '', toUInt8(active)
  FROM ${table('parts', cluster)} WHERE ${instancesIn(instances)} AND rows > 0 AND modification_time < ${utcDateTimeLiteral(end)} AND (active OR remove_time >= ${utcDateTimeLiteral(start)})
  UNION ALL
  SELECT hostName(), database, table, arrayJoin(merged_from), partition_id, 0, 0, 0, NULL, event_time, part_name, 0
  FROM ${table('part_log', cluster)} WHERE ${instancesIn(instances)} AND ${since} AND error = 0 AND event_type IN ('MergeParts', 'MutatePart')
  UNION ALL
  SELECT hostName(), database, table, part_name, partition_id, 0, 0, 0, NULL, event_time, '', 0
  FROM ${table('part_log', cluster)} WHERE ${instancesIn(instances)} AND ${since} AND event_type = 'RemovePart'
)
GROUP BY host, database, table, name) AS p
LEFT JOIN (
  SELECT hostName() AS host, database, table, src AS name, count() AS failed, argMax(error, event_time) AS error_code,
    errorCodeToName(argMax(error, event_time)) AS error_name, argMax(substring(exception, 1, 500), event_time) AS exception
  FROM ${table('part_log', cluster)} ARRAY JOIN merged_from AS src
  WHERE ${instancesIn(instances)} AND event_date >= toDate(${utcDateTimeLiteral(new Date(start.getTime() - 86400000))}) AND event_time >= ${utcDateTimeLiteral(start)} AND event_time < ${utcDateTimeLiteral(end)}
    AND event_type = 'MergeParts' AND error NOT IN (0, 236)
  GROUP BY host, database, table, name) AS f USING (host, database, table, name)
WHERE born_at IS NOT NULL AND (is_alive = 1 OR died_at >= ${utcDateTimeLiteral(start)}) AND ${sizeGroup('part_level', 'part_bytes')} = ${Math.trunc(group)}
ORDER BY ${order}part_bytes DESC, host, name LIMIT ${Math.trunc(pageSize)} OFFSET ${Math.trunc(page) * Math.trunc(pageSize)}`, 'groupPartsAt');
}

/**
 * Merges and mutations of the instances running at any point in [start, end): MergeParts and MutatePart in part_log
 * (from event_time - duration_ms to event_time, any error) and system.merges (from now - elapsed). size_group: of the
 * result part; -1 for a failed merge (no result part). With `sources`, only merges with one of those source parts, also
 * those starting after `end` (the merge that replaced a part active in the window).
 */
export function mergesAtQuery(instances: Scope[], start: Date, end: Date, limit = 200, sources?: string[]) {
  const cluster = clusterOf(instances), startMs = start.getTime(), endMs = end.getTime();
  const of = (column: string) => sources ? ` AND hasAny(${column}, [${sources.map(q).join(', ')}])` : '';
  return tagged(`SELECT host, database, table, partition_id, name, kind, reason, sources, bytes, if(error != 0, -1, ${sizeGroup(levelOf('name', 'partition_id'), 'bytes')}) AS size_group,
  source_parts, start_ms, end_ms, error, error_name, exception, running, progress
FROM (
  SELECT hostName() AS host, database, table, partition_id, part_name AS name, toString(event_type) AS kind, toString(merge_reason) AS reason,
    length(merged_from) AS sources, merged_from AS source_parts, size_in_bytes AS bytes, toInt64(toUnixTimestamp64Milli(event_time_microseconds)) AS end_ms, end_ms - toInt64(duration_ms) AS start_ms,
    error, errorCodeToName(toUInt32(error)) AS error_name, if(error = 0, '', splitByString(' Stack trace', exception)[1]) AS exception, 0 AS running, 1. AS progress
  FROM ${table('part_log', cluster)}
  WHERE ${instancesIn(instances)} AND event_date >= toDate(${utcDateTimeLiteral(start)}) AND event_time > ${utcDateTimeLiteral(start)} AND event_type IN ('MergeParts', 'MutatePart')${of('merged_from')}
  UNION ALL
  SELECT hostName(), database, table, partition_id, result_part_name, if(is_mutation, 'MutatePart', 'MergeParts'), merge_type,
    num_parts, source_part_names, total_size_bytes_compressed, toInt64(toUnixTimestamp64Milli(now64(3))) AS now_ms, now_ms - toInt64(elapsed * 1000),
    0, 'OK', '', 1, progress
  FROM ${table('merges', cluster)} WHERE ${instancesIn(instances)}${of('source_part_names')})
WHERE end_ms > ${Math.trunc(startMs)}${sources ? '' : ` AND start_ms < ${Math.trunc(endMs)}`}
ORDER BY start_ms, host, name LIMIT ${Math.trunc(limit)}`, 'mergesAt');
}

/** The largest active parts of one size group, by bytes_on_disk. */
export function largestPartsQuery(instances: Scope[], group: number, limit = 10) {
  return tagged(`SELECT hostName() AS host, database, table, name, partition_id, bytes_on_disk AS bytes, rows, level,
  toUnixTimestamp(modification_time) * 1000 AS modified_ms
FROM ${table('parts', clusterOf(instances))} WHERE ${instancesIn(instances)} AND active AND ${sizeGroup('level', 'bytes_on_disk')} = ${Math.trunc(group)}
ORDER BY bytes_on_disk DESC, host, name LIMIT ${Math.trunc(limit)}`, 'largestParts');
}

/**
 * Every MergeTree table on the cluster: max active parts per partition on any replica (MaxPartCountForPartition, per table),
 * its effective part limits, and in the interval: new parts (NewPart, rows > 0), failed merges (MergeParts, error not 0 or
 * ABORTED 236) and DelayedInserts from query_log.
 */
/** Buckets in each table's NewPart vs MergeParts series on the All tables page. */
export const TABLE_SERIES_BUCKETS = 30;
/**
 * MergeTree tables: max active parts per partition (and the replica holding it) against its limits; on that replica, NewPart
 * (and DownloadPart of level-0 parts) and parts removed by MergeParts (sources − 1) in TABLE_SERIES_BUCKETS equal buckets
 * over the interval; failed merges and DelayedInserts over all replicas. Merged parts fetched from another replica are not counted.
 */
export function tablesQuery(cluster: string | undefined, start: Date, end: Date) {
  const system = `database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema')`;
  const from = Math.floor(start.getTime() / 1000), seconds = Math.max(1, Math.round((end.getTime() - start.getTime()) / 1000));
  const bucket = (flag: string) => `sumForEach(arrayMap(i -> toUInt64(i = b) * ${flag}, range(${TABLE_SERIES_BUCKETS})))`;
  const override = (name: string) => `toUInt64OrZero(extract(engine_full, '[^_a-z]${name} = ([0-9]+)'))`;
  return tagged(`SELECT p.database AS database, p.table AS table, p.max_parts AS max_parts, p.host AS host, p.partition_id AS partition_id,
  if(t.delay_override > 0, t.delay_override, s.delay_default) AS parts_to_delay_insert,
  if(t.throw_override > 0, t.throw_override, s.throw_default) AS parts_to_throw_insert,
  arraySum(f.new_series) AS new_parts, arraySum(f.merged_series) AS merged_parts, f.new_series AS new_series, f.merged_series AS merged_series,
  l.failed_merges AS failed_merges, d.delayed AS delayed_inserts
FROM (
  SELECT database, table, max(parts) AS max_parts, argMax(host, parts) AS host, argMax(partition_id, parts) AS partition_id
  FROM (SELECT host, database, table, partition_id, count() AS parts
    FROM (SELECT hostName() AS host, database, table, partition_id FROM ${table('parts', cluster)} WHERE active AND ${system})
    GROUP BY host, database, table, partition_id)
  GROUP BY database, table
) AS p
LEFT JOIN (SELECT hostName() AS host, database, name AS table, ${override('parts_to_delay_insert')} AS delay_override, ${override('parts_to_throw_insert')} AS throw_override
  FROM ${table('tables', cluster)} WHERE engine LIKE '%MergeTree' AND ${system}) AS t ON t.host = p.host AND t.database = p.database AND t.table = p.table
LEFT JOIN (SELECT hostName() AS host, toUInt64OrZero(anyIf(value, name = 'parts_to_delay_insert')) AS delay_default, toUInt64OrZero(anyIf(value, name = 'parts_to_throw_insert')) AS throw_default
  FROM ${table('merge_tree_settings', cluster)} GROUP BY host) AS s ON s.host = p.host
LEFT JOIN (SELECT host, database, table, ${bucket('created')} AS new_series, ${bucket('merged')} AS merged_series FROM (
    SELECT hostName() AS host, database, table, least(${TABLE_SERIES_BUCKETS - 1}, intDiv((toUnixTimestamp(event_time) - ${from}) * ${TABLE_SERIES_BUCKETS}, ${seconds})) AS b,
      toUInt64(error = 0 AND rows > 0 AND (event_type = 'NewPart' OR (event_type = 'DownloadPart' AND ${levelOf('part_name', 'partition_id')} = 0))) AS created,
      toUInt64(if(event_type = 'MergeParts' AND error = 0, greatest(length(merged_from), 1) - 1, 0)) AS merged
    FROM ${table('part_log', cluster)} WHERE ${range(start, end)} AND ${system} AND event_type IN ('NewPart', 'DownloadPart', 'MergeParts'))
  GROUP BY host, database, table) AS f ON f.host = p.host AND f.database = p.database AND f.table = p.table
LEFT JOIN (SELECT database, table, countIf(event_type = 'MergeParts' AND error NOT IN (0, 236)) AS failed_merges
  FROM ${table('part_log', cluster)} WHERE ${range(start, end)} AND ${system} GROUP BY database, table) AS l ON l.database = p.database AND l.table = p.table
LEFT JOIN (SELECT arrayJoin(tables) AS name, sum(ProfileEvents['DelayedInserts']) AS delayed
  FROM ${table('query_log', cluster)} WHERE ${range(start, end)} AND query_kind = 'Insert' AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
  GROUP BY name) AS d ON d.name = concat(p.database, '.', p.table)`, 'tables');
}
