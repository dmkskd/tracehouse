import { escapeValue, tagQuery, utcDateTimeLiteral } from './builder.js';
import type { PartFlowScope } from '../types/part-flow.js';

const q = (value: string) => `'${escapeValue(value)}'`;
const day = 86400000;
/** Explicit table predicates can be pushed down independently of the host filter. */
function source(instances: PartFlowScope[]) {
  if (!instances.length) throw new Error('Part flow snapshot needs table instances');
  const cluster = instances[0].cluster;
  if (instances.some(i => i.cluster !== cluster)) throw new Error('Part flow instances must share a discovery cluster');
  const from = (name: string) => cluster ? `clusterAllReplicas(${q(cluster)}, system.${name})` : `system.${name}`;
  const hosts = `hostName() IN (${[...new Set(instances.map(i => i.host))].map(q).join(', ')})`;
  const tables = [...new Set(instances.map(i => `(database = ${q(i.database)} AND table = ${q(i.table)})`))].join(' OR ');
  return { from, hosts, where: `${hosts} AND (${tables})` };
}
const tagged = (sql: string, operation: string) => tagQuery(sql, `TraceHouse:Analytics:partFlow:${operation}`);
const since = (start: Date) => `event_date >= toDate(${utcDateTimeLiteral(new Date(start.getTime() - day))}) AND event_time > ${utcDateTimeLiteral(start)}`;

/**
 * Part events of every replica and partition of the table; scope changes never change this SQL. Kept:
 * - every relevant event in the interval
 * - successful merges and mutations in the day before it (fetched results' sources, merge cleanup vs drops)
 * - creation events, up to eight days back, of the source parts of merges and mutations since an hour before the
 *   interval (their size and which replica held them); other older events are not read
 */
export function snapshotEventsQuery(instances: PartFlowScope[], start: Date, end: Date) {
  const { from, where } = source(instances);
  const at = (ms: number) => utcDateTimeLiteral(new Date(ms));
  const created = `error = 0 AND event_type IN ('NewPart', 'MergeParts', 'MutatePart', 'DownloadPart')`;
  const t = start.getTime();
  return tagged(`SELECT hostName() AS host, database, table, partition_id, part_name AS name,
  toUnixTimestamp(event_time) * 1000 AS time_ms, toString(event_type) AS kind,
  size_in_bytes AS bytes, rows, merged_from, error, errorCodeToName(toUInt32(error)) AS error_name,
  if(error = 0, '', splitByString(' Stack trace', exception)[1]) AS exception
FROM ${from('part_log')}
WHERE ${where} AND event_date >= toDate(${at(t - 8 * day)}) AND event_time <= ${at(end.getTime())}
  AND ((event_time > ${at(t)} AND ((${created}) OR (event_type = 'MergeParts' AND error NOT IN (0, 236)) OR (event_type = 'RemovePart' AND rows > 0)))
    OR (event_time > ${at(t - day)} AND error = 0 AND event_type IN ('MergeParts', 'MutatePart'))
    OR (${created} AND part_name GLOBAL IN (
      SELECT arrayJoin(merged_from) FROM ${from('part_log')}
      WHERE ${where} AND event_date >= toDate(${at(t - 3600000 - day)}) AND event_time > ${at(t - 3600000)} AND event_time <= ${at(end.getTime())}
        AND event_type IN ('MergeParts', 'MutatePart'))))`, 'snapshotEvents');
}

const MiB = 1024 * 1024;
/**
 * system.parts of every replica and partition, `parts` per row. Active parts with rows, modified by `end` and not created
 * in the interval are counted per host, partition_id, level and size group, with name '' (a table can hold hundreds of
 * thousands of them). Other parts have one row each: inactive parts, parts with 0 rows or modified after `end`, and parts
 * with a creation event in (start, end], and sources of merges that failed in (start, end] (their size, whatever their age).
 * size_group: L0 = level 0, then bytes_on_disk < 10 MiB, < 100 MiB, < 1 GiB, < 10 GiB, ≥ 10 GiB.
 */
export function snapshotPartsQuery(instances: PartFlowScope[], start: Date, end: Date) {
  const { from, where } = source(instances);
  const at = (ms: number) => utcDateTimeLiteral(new Date(ms));
  const created = `(hostName(), database, table, name) GLOBAL IN (
      SELECT hostName(), database, table, part_name FROM ${from('part_log')}
      WHERE ${where} AND event_date >= toDate(${at(start.getTime() - day)}) AND event_time > ${at(start.getTime())} AND event_time <= ${at(end.getTime())}
        AND error = 0 AND event_type IN ('NewPart', 'MergeParts', 'MutatePart', 'DownloadPart'))`;
  const failedSources = `(hostName(), database, table, name) GLOBAL IN (
      SELECT hostName(), database, table, arrayJoin(merged_from) FROM ${from('part_log')}
      WHERE ${where} AND event_date >= toDate(${at(start.getTime() - day)}) AND event_time > ${at(start.getTime())} AND event_time <= ${at(end.getTime())}
        AND event_type = 'MergeParts' AND error NOT IN (0, 236))`;
  return tagged(`SELECT host, database, table, partition_id, part_name AS name, sum(bytes_on_disk) AS bytes, sum(rows) AS rows, level, active, size_group,
  count() AS parts, max(modified_ms) AS modified_ms, max(removed_ms) AS removed_ms
FROM (
  SELECT hostName() AS host, database, table, partition_id, bytes_on_disk, rows, level, active,
    multiIf(level = 0, 0, bytes_on_disk < ${10 * MiB}, 1, bytes_on_disk < ${100 * MiB}, 2, bytes_on_disk < ${1024 * MiB}, 3, bytes_on_disk < ${10240 * MiB}, 4, 5) AS size_group,
    toUnixTimestamp(modification_time) * 1000 AS modified_ms, toUnixTimestamp(remove_time) * 1000 AS removed_ms,
    if(NOT active OR rows = 0 OR modification_time > ${at(end.getTime())} OR ${created} OR ${failedSources}, name, '') AS part_name
  FROM ${from('parts')} WHERE ${where})
GROUP BY host, database, table, partition_id, part_name, level, active, size_group`, 'snapshotParts');
}

/** Lossless histogram for exact weighted p95 after selecting hosts. Query logs do not identify partitions. */
export function snapshotQueriesQuery(instances: PartFlowScope[], start: Date, end: Date) {
  const { from, hosts } = source(instances);
  const reads = [...new Set(instances.map(i => `(hostName() = ${q(i.host)} AND has(tables, ${q(`${i.database}.${i.table}`)}))`))].join(' OR ');
  const previous = new Date(start.getTime() - (end.getTime() - start.getTime()));
  return tagged(`SELECT hostName() AS host, toUnixTimestamp(toStartOfMinute(event_time)) * 1000 AS minute_ms,
  event_time > ${utcDateTimeLiteral(start)} AS current, query_kind AS kind, toString(type) AS status,
  query_duration_ms AS duration, ProfileEvents['SelectedParts'] AS selected_parts,
  mapContains(ProfileEvents, 'SelectedParts') AS has_selected_parts,
  ProfileEvents['DelayedInserts'] AS delayed, ProfileEvents['RejectedInserts'] AS rejected, count() AS executions
FROM ${from('query_log')} WHERE ${hosts} AND (${reads}) AND ${since(previous)} AND event_time <= ${utcDateTimeLiteral(end)}
  AND ((query_kind = 'Select' AND type = 'QueryFinish') OR (query_kind = 'Insert' AND event_time > ${utcDateTimeLiteral(start)} AND type IN ('QueryFinish', 'ExceptionWhileProcessing')))
GROUP BY host, minute_ms, current, kind, status, duration, selected_parts, has_selected_parts, delayed, rejected`, 'snapshotQueries');
}

/**
 * Earliest part_log row per host from the interval's first day. Later than the interval start when part_log was pruned
 * (TTL, truncation) or written only since then: earlier minutes have no part_log to rebuild active parts from.
 */
export function snapshotPartLogStartQuery(instances: PartFlowScope[], start: Date) {
  const { from, hosts } = source(instances);
  return tagged(`SELECT hostName() AS host, toUnixTimestamp(min(event_time)) * 1000 AS first_ms
FROM ${from('part_log')} WHERE ${hosts} AND event_date >= toDate(${utcDateTimeLiteral(start)})
GROUP BY host`, 'snapshotPartLogStart');
}

/** First and end (exclusive) instants of the interval's minute columns: the minute after the one holding `start`, to the minute after the last. */
function minuteSpan(start: Date, end: Date) {
  const lo = Math.floor(start.getTime() / 60000) * 60000 + 60000;
  return { lo, hi: lo + Math.round((end.getTime() - start.getTime()) / 60000) * 60000 };
}

/** Merge pool per host and minute (metric_log): average BackgroundMergesAndMutationsPoolTask, max BackgroundMergesAndMutationsPoolSize. */
export function snapshotPoolQuery(instances: PartFlowScope[], start: Date, end: Date) {
  const { from, hosts } = source(instances), { lo, hi } = minuteSpan(start, end);
  const at = (ms: number) => utcDateTimeLiteral(new Date(ms));
  return tagged(`SELECT hostName() AS host, toUnixTimestamp(toStartOfMinute(event_time)) * 1000 AS minute_ms,
  avg(CurrentMetric_BackgroundMergesAndMutationsPoolTask) AS tasks, max(CurrentMetric_BackgroundMergesAndMutationsPoolSize) AS size
FROM ${from('metric_log')} WHERE ${hosts} AND event_date >= toDate(${at(lo)}) AND event_time >= ${at(lo)} AND event_time < ${at(hi)}
GROUP BY host, minute_ms`, 'snapshotPool');
}

/**
 * Merge pool tasks of the table per host, partition_id and minute: MergeParts and MutatePart in part_log (any error) run
 * from event_time - duration_ms to event_time; merges in system.merges run from now - elapsed to now. tasks = seconds
 * running in the minute / 60.
 */
export function snapshotPoolTasksQuery(instances: PartFlowScope[], start: Date, end: Date) {
  const { from, where } = source(instances), { lo, hi } = minuteSpan(start, end);
  return tagged(`SELECT host, database, table, partition_id, m * 60000 AS minute_ms,
  sum(least(e, (m + 1) * 60000) - greatest(b, m * 60000)) / 60000 AS tasks
FROM (
  SELECT hostName() AS host, database, table, partition_id, toInt64(toUnixTimestamp64Milli(event_time_microseconds)) AS e, e - toInt64(duration_ms) AS b
  FROM ${from('part_log')}
  WHERE ${where} AND event_date >= toDate(${utcDateTimeLiteral(new Date(lo))}) AND event_time > ${utcDateTimeLiteral(new Date(lo))}
    AND event_type IN ('MergeParts', 'MutatePart')
  UNION ALL
  SELECT hostName() AS host, database, table, partition_id, toInt64(toUnixTimestamp64Milli(now64(3))) AS e, e - toInt64(elapsed * 1000) AS b
  FROM ${from('merges')} WHERE ${where})
ARRAY JOIN range(intDiv(greatest(b, toInt64(${lo})), 60000), intDiv(least(e, toInt64(${hi})) - 1, 60000) + 1) AS m
WHERE e > ${lo} AND b < ${hi}
GROUP BY host, database, table, partition_id, minute_ms`, 'snapshotPoolTasks');
}

export function snapshotMetadataQuery(instances: PartFlowScope[]) {
  const { from, hosts, where } = source(instances);
  const tables = [...new Set(instances.map(i => `(database = ${q(i.database)} AND name = ${q(i.table)})`))].join(' OR ');
  // Preserve separate rows for every physical table and host; apply limits and pool selection locally.
  const sections = [
    ['tables', `SELECT hostName() AS host, database, name AS table, engine_full FROM ${from('tables')} WHERE ${hosts} AND (${tables})`],
    ['settings', `SELECT hostName() AS host, name, value FROM ${from('merge_tree_settings')} WHERE ${hosts} AND name IN ('parts_to_delay_insert', 'parts_to_throw_insert', 'max_parts_in_total', 'number_of_free_entries_in_pool_to_lower_max_size_of_merge')`],
    ['metrics', `SELECT hostName() AS host, metric, value FROM ${from('metrics')} WHERE ${hosts} AND metric IN ('BackgroundMergesAndMutationsPoolTask', 'BackgroundMergesAndMutationsPoolSize')`],
    ['merges', `SELECT hostName() AS host, database, table, partition_id FROM ${from('merges')} WHERE ${where}`],
  ];
  return tagged(sections.map(([section, sql]) => `SELECT '${section}' AS section, formatRowNoNewline('JSONEachRow', *) AS row FROM (${sql})`).join('\nUNION ALL\n'), 'snapshotMetadata');
}
