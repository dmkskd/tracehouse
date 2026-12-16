import { escapeValue, tagQuery, utcDateTimeLiteral } from './builder.js';
import type { FlowInstance, PartFlowScope as Scope } from '../types/part-flow.js';

/**
 * Part flow SQL. `instances` are the physical table instances being counted (one replica per shard in the
 * all-shards view); `peers[i]` are all replicas of the shard of `instances[i]`, itself included.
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
/** The same instances without a partition: table level, like query_log, which has no partition_id. */
const tableLevel = (instances: FlowInstance[]) => instances.map(({ partition: _partition, ...instance }) => instance);
const hostsIn = (instances: Scope[]) => `hostName() IN (${[...new Set(instances.map(i => i.host))].map(q).join(', ')})`;
/** Shard index of a host: the position of its shard among the counted instances. Block numbers, and so part names, are per shard. */
function shardOf(peers: Scope[][], host = 'hostName()') {
  const pairs = peers.flatMap((replicas, shard) => replicas.map(replica => [replica.host, shard] as const));
  return `transform(${host}, [${pairs.map(([h]) => q(h)).join(', ')}], [${pairs.map(([, s]) => s).join(', ')}], -1)`;
}
const range = (start: Date, end: Date) => `event_date >= toDate(${utcDateTimeLiteral(new Date(start.getTime() - 86400000))}) AND event_time > ${utcDateTimeLiteral(start)} AND event_time <= ${utcDateTimeLiteral(end)}`;
/** First whole minute of the interval; every per-minute series and the history grid start here. */
const firstMinute = (start: Date) => `toStartOfMinute(${utcDateTimeLiteral(new Date(start.getTime() + 60000))})`;
const fill = (start: Date, end: Date) => `WITH FILL FROM ${firstMinute(start)} TO toStartOfMinute(${utcDateTimeLiteral(end)}) + toIntervalMinute(1) STEP toIntervalMinute(1)`;
/** Level from a part name: <partition>_<min>_<max>_<level>[_<mutation>]. */
const levelOf = (name: string, partition: string) => `toUInt32OrZero(splitByChar('_', substring(${name}, length(${partition}) + 2))[3])`;
/** L0 plus fixed size groups by bytes: <10 MiB, 10–100 MiB, 100 MiB–1 GiB, 1–10 GiB, ≥10 GiB. */
const sizeGroup = (level: string, bytes: string) =>
  `multiIf(${level} = 0, 0, ${bytes} < ${10 * MiB}, 1, ${bytes} < ${100 * MiB}, 2, ${bytes} < ${1024 * MiB}, 3, ${bytes} < ${10240 * MiB}, 4, 5)`;

/**
 * Shared CTEs. Parts with 0 rows never count as active: DROP PARTITION and TRUNCATE create empty covering parts that are
 * never active. An empty merge result (all rows removed by TTL) still replaces its sources.
 * - created: parts created on the counted instances (each with rows > 0 adds one active part)
 * - ran: merges and mutations on any replica of the shard. A replica that fetches a merged or mutated part logs
 *   DownloadPart without sources; the replica that ran it logged the same part name with its sources.
 * - merges: successful merges whose result is on the counted instances (run locally or fetched), with sources
 * - failed: failed merge attempts on any replica of the counted shards
 * - replaced: merges and mutations whose result is on the counted instances, run locally or fetched
 * - sources: their source parts, with `present`: whether the part existed on that instance. A replica that fetches a
 *   merged part may never have held its sources (the other replica merged them first); those are not subtracted.
 * - dropped: parts removed without being replaced (DROP PARTITION, TRUNCATE, TTL part drops): RemovePart on the counted
 *   instances for a part that no merge or mutation on the shard consumed in the preceding day. RemovePart is logged when
 *   the part is deleted, which for a drop is at the drop.
 * - sizes: source part sizes, from creation events up to 8 days back or parts still on disk, within the same shard
 * With `materialize`, each CTE is MATERIALIZED: one referenced several times runs once (each run is a fan-out to every
 * host). The query then needs SETTINGS enable_materialized_cte = 1.
 */
function ctes(instances: Scope[], peers: Scope[][], start: Date, end: Date, materialize: boolean) {
  const cluster = clusterOf(instances), all = peers.flat();
  const before = new Date(start.getTime() - 3600000);
  const as = materialize ? 'MATERIALIZED (' : '(';
  return `WITH
created AS ${as}
  SELECT hostName() AS host, ${shardOf(peers)} AS shard, database, table, partition_id, event_type, event_time, part_name, size_in_bytes, rows, merged_from, ${levelOf('part_name', 'partition_id')} AS level
  FROM ${table('part_log', cluster)} WHERE ${instancesIn(instances)} AND ${range(start, end)} AND error = 0 AND event_type IN ${PART_CREATED}),
ran AS ${as}
  SELECT ${shardOf(peers)} AS shard, database, table, part_name, any(event_type) AS kind, any(merged_from) AS merged_from
  FROM ${table('part_log', cluster)} WHERE ${instancesIn(all)} AND ${range(before, end)} AND error = 0 AND event_type IN ('MergeParts', 'MutatePart')
    AND part_name GLOBAL IN (SELECT part_name FROM created WHERE event_type = 'DownloadPart')
  GROUP BY shard, database, table, part_name),
fetched AS ${as}
  SELECT c.host AS host, c.shard AS shard, c.database AS database, c.table AS table, c.partition_id AS partition_id, c.event_time AS event_time, c.part_name AS part_name,
    c.size_in_bytes AS size_in_bytes, c.rows AS rows, c.level AS level, r.merged_from AS merged_from, r.kind AS kind
  FROM (SELECT * FROM created WHERE event_type = 'DownloadPart') AS c
  INNER JOIN ran AS r ON r.shard = c.shard AND r.database = c.database AND r.table = c.table AND r.part_name = c.part_name),
merges AS ${as}
  SELECT shard, database, table, partition_id, event_time, part_name, size_in_bytes, level, merged_from, 0 AS error, '' AS exception FROM created WHERE event_type = 'MergeParts'
  UNION ALL
  SELECT shard, database, table, partition_id, event_time, part_name, size_in_bytes, level, merged_from, 0 AS error, '' AS exception FROM fetched WHERE kind = 'MergeParts'),
replaced AS ${as}
  SELECT host, shard, database, table, partition_id, event_time, part_name, rows, merged_from, event_type AS kind, 0 AS is_fetched FROM created WHERE event_type IN ('MergeParts', 'MutatePart')
  UNION ALL
  SELECT host, shard, database, table, partition_id, event_time, part_name, rows, merged_from, kind, 1 AS is_fetched FROM fetched),
failed AS ${as}
  SELECT ${shardOf(peers)} AS shard, database, table, partition_id, event_time, part_name, size_in_bytes, ${levelOf('part_name', 'partition_id')} AS level, merged_from, error, exception
  FROM ${table('part_log', cluster)} WHERE ${instancesIn(all)} AND ${range(start, end)} AND event_type = 'MergeParts' AND error NOT IN (0, 236)),
candidates AS ${as}
  SELECT host, shard, database, table, partition_id, event_time, part_name, rows, kind, is_fetched, arrayJoin(merged_from) AS src FROM replaced),
present AS ${as}
  SELECT DISTINCT host, database, table, name FROM (
    SELECT hostName() AS host, database, table, part_name AS name FROM ${table('part_log', cluster)}
    WHERE ${instancesIn(instances)} AND event_date >= toDate(${utcDateTimeLiteral(new Date(start.getTime() - 8 * 86400000))}) AND event_time <= ${utcDateTimeLiteral(end)}
      AND error = 0 AND rows > 0 AND event_type IN ${PART_CREATED} AND part_name GLOBAL IN (SELECT src FROM candidates WHERE is_fetched = 1)
    UNION ALL
    SELECT hostName() AS host, database, table, name FROM ${table('parts', cluster)}
    WHERE ${instancesIn(instances)} AND name GLOBAL IN (SELECT src FROM candidates WHERE is_fetched = 1))),
sources AS ${as}
  SELECT c.*, c.is_fetched = 0 OR p.name != '' AS present FROM candidates AS c
  LEFT JOIN present AS p ON p.host = c.host AND p.database = c.database AND p.table = c.table AND p.name = c.src),
dropped AS ${as}
  SELECT hostName() AS host, ${shardOf(peers)} AS shard, database, table, partition_id, event_time, part_name, size_in_bytes, ${levelOf('part_name', 'partition_id')} AS level
  FROM ${table('part_log', cluster)} WHERE ${instancesIn(instances)} AND ${range(start, end)} AND event_type = 'RemovePart' AND rows > 0
    AND (${shardOf(peers)}, database, table, part_name) GLOBAL NOT IN (
      SELECT ${shardOf(peers)}, database, table, arrayJoin(merged_from) FROM ${table('part_log', cluster)}
      WHERE ${instancesIn(all)} AND event_date >= toDate(${utcDateTimeLiteral(new Date(start.getTime() - 2 * 86400000))}) AND event_time > ${utcDateTimeLiteral(new Date(start.getTime() - 86400000))} AND event_time <= ${utcDateTimeLiteral(end)}
        AND error = 0 AND event_type IN ('MergeParts', 'MutatePart'))),
sizes AS ${as}
  SELECT shard, database, table, name, any(bytes) AS bytes FROM (
    SELECT ${shardOf(peers)} AS shard, database, table, part_name AS name, size_in_bytes AS bytes FROM ${table('part_log', cluster)}
    WHERE ${instancesIn(all)} AND event_date >= toDate(${utcDateTimeLiteral(new Date(start.getTime() - 8 * 86400000))}) AND event_time <= ${utcDateTimeLiteral(end)}
      AND error = 0 AND event_type IN ${PART_CREATED}
      AND part_name GLOBAL IN (SELECT src FROM sources UNION ALL SELECT arrayJoin(merged_from) FROM failed)
    UNION ALL
    SELECT ${shardOf(peers)} AS shard, database, table, name, bytes_on_disk AS bytes FROM ${table('parts', cluster)}
    WHERE ${instancesIn(all)} AND name GLOBAL IN (SELECT src FROM sources UNION ALL SELECT arrayJoin(merged_from) FROM failed)
  ) GROUP BY shard, database, table, name)`;
}

/**
 * End of every interval: the server's time minus 15 s. system.part_log is written in batches (flush interval 7.5 s by
 * default), so its last seconds lag system.parts; ending a little back keeps both sources complete at the end.
 */
export const LOG_LAG_MS = 15000;
export const serverNowQuery = () => tagged(`SELECT toUnixTimestamp64Milli(now64(3)) - ${LOG_LAG_MS} AS now_ms`, 'serverNow');

/** Parts active at `end`: created by then and not yet inactive. Parts deactivated since stay listed as outdated for old_parts_lifetime. */
const activeAt = (end: Date) => `rows > 0 AND modification_time <= ${utcDateTimeLiteral(end)} AND (active OR remove_time > ${utcDateTimeLiteral(end)})`;
export function activeAtQuery(instances: Scope[], end: Date) {
  const cluster = clusterOf(instances);
  return tagged(`SELECT ${sizeGroup('level', 'bytes_on_disk')} AS grp, count() AS parts FROM ${table('parts', cluster)}
WHERE ${activeAt(end)} AND ${instancesIn(instances)} GROUP BY grp ORDER BY grp`, 'activeAt');
}

/** Active parts now, per size group. */
export function currentQuery(instances: Scope[]) {
  const cluster = clusterOf(instances);
  return tagged(`SELECT ${sizeGroup('level', 'bytes_on_disk')} AS grp, count() AS parts, sum(bytes_on_disk) AS bytes
FROM ${table('parts', cluster)} WHERE active AND ${instancesIn(instances)}
GROUP BY grp ORDER BY grp`, 'current');
}

/**
 * Active parts per size group at the end of each minute, counted per part: each part on a counted instance is active from
 * its creation (or the window start, if older) until the minute a merge, mutation or drop removed it (or to the end, if
 * active in system.parts at `end`). A part with no removal in part_log that is not active at `end`, or of unknown size,
 * is left out; a missing part_log row affects only the parts it names.
 * `end` is a little before the current time (LOG_LAG_MS) so part_log is complete up to it.
 */
export const PART_EVENT_COLUMNS = 'host String, name String, grp Int8, born Nullable(UInt32), died Nullable(UInt32), alive UInt8';
const partEvents = (instances: Scope[], end: Date) => {
  const cluster = clusterOf(instances);
  const second = (time: string) => `toNullable(toUInt32(toUnixTimestamp(${time})))`;
  const none = `CAST(NULL, 'Nullable(UInt32)')`;
  return `SELECT host, part_name AS name, toInt8(${sizeGroup('level', 'size_in_bytes')}) AS grp, ${second('event_time')} AS born, ${none} AS died, toUInt8(0) AS alive FROM created WHERE rows > 0
  UNION ALL
  SELECT s.host, s.src, toInt8(multiIf(s.src_level = 0, 0, z.bytes > 0, ${sizeGroup('s.src_level', 'z.bytes')}, -1)), ${none}, ${second('s.event_time')}, toUInt8(0)
  FROM (SELECT *, ${levelOf('src', 'partition_id')} AS src_level FROM sources WHERE present) AS s
  LEFT JOIN sizes AS z ON z.shard = s.shard AND z.database = s.database AND z.table = s.table AND z.name = s.src
  UNION ALL
  SELECT host, part_name, toInt8(${sizeGroup('level', 'size_in_bytes')}), ${none}, ${second('event_time')}, toUInt8(0) FROM dropped
  UNION ALL
  SELECT hostName(), name, toInt8(${sizeGroup('level', 'bytes_on_disk')}), ${none}, ${none}, toUInt8(1) FROM ${table('parts', cluster)} WHERE ${activeAt(end)} AND ${instancesIn(instances)}`;
};
/**
 * Active parts per minute from part events (PART_EVENT_COLUMNS; born/died are event times in Unix seconds, NULL when
 * unknown). One row per minute with three arrays, one entry per size group:
 * - avg: time-weighted average; a part counts for the seconds of the minute it was active (created at :15, it adds 0.75)
 * - high / low: counts at the second the total was highest / lowest in the minute (so their entries add up to that total)
 * Changes in the same second are applied together. Parts created before the interval enter in the minute before it.
 */
export function historyFromEvents(events: string, start: Date, end: Date) {
  const minutes = Math.round((end.getTime() - start.getTime()) / 60000);
  const first = `toUInt32(toUnixTimestamp(${firstMinute(start)}))`, before = `(${first} - 1)`;
  const zeros = '[0, 0, 0, 0, 0, 0]';
  // One row per part: its size group, creation and removal time; kept when its size is known and its removal or presence at `end` is.
  const life = `(SELECT if(countIf(grp >= 0) > 0, anyIf(grp, grp >= 0), -1) AS grp, min(born) AS born, min(died) AS died, max(alive) AS alive
      FROM (${events}) GROUP BY host, name HAVING grp >= 0 AND (died IS NOT NULL OR alive = 1))`;
  const perSecond = `SELECT ts, sumForEach(d) AS d FROM (
      SELECT change.1 AS ts, arrayMap(g -> toInt64(g = grp) * change.2, range(6)) AS d FROM (
        SELECT grp, arrayJoin(arrayConcat([(greatest(ifNull(born, 0), ${before}), toInt64(1))], if(died IS NULL, [], [(greatest(assumeNotNull(died), ${before}), toInt64(-1))]))) AS change
        FROM ${life})) GROUP BY ts`;
  const running = `SELECT ts, intDiv(ts, 60) * 60 AS minute, d, sumForEach(d) OVER (ORDER BY ts ROWS UNBOUNDED PRECEDING) AS after FROM (${perSecond})`;
  const perMinute = `SELECT minute, count() AS n, sumForEach(d) AS delta, sumForEach(arrayMap(v -> v * toInt64(minute + 60 - ts), d)) AS weighted,
      argMax(after, arraySum(after)) AS hi, argMin(after, arraySum(after)) AS lo FROM (${running}) GROUP BY minute`;
  const grid = `SELECT arrayJoin(arrayMap(i -> toUInt32(${first} + i * 60), range(-1, ${minutes}))) AS minute`;
  return `SELECT toInt64(minute) * 1000 AS minute_ms,
  arrayMap((s, w) -> round(s + w / 60, 2), start, weighted) AS avg,
  if(n = 0 OR arraySum(hi) < arraySum(start), start, hi) AS high,
  if(n = 0 OR arraySum(lo) > arraySum(start), start, lo) AS low
FROM (
  SELECT g.minute AS minute, m.n AS n, if(m.n = 0, ${zeros}, m.weighted) AS weighted, m.hi AS hi, m.lo AS lo,
    arrayMap((e, d) -> e - d, sumForEach(if(m.n = 0, ${zeros}, m.delta)) OVER (ORDER BY g.minute ROWS UNBOUNDED PRECEDING), if(m.n = 0, ${zeros}, m.delta)) AS start
  FROM (${grid}) AS g LEFT JOIN (${perMinute}) AS m ON m.minute = g.minute
)
WHERE minute >= ${first}
ORDER BY minute`;
}
const historySelect = (instances: Scope[], start: Date, end: Date) => historyFromEvents(partEvents(instances, end), start, end);
export function historyQuery(instances: Scope[], peers: Scope[][], start: Date, end: Date) {
  return tagged(`${ctes(instances, peers, start, end, false)}
${historySelect(instances, start, end)}`, 'history');
}

/**
 * Per minute, on the counted instances: parts arriving (NewPart; a DownloadPart that no merge or mutation produced, since
 * inserted parts can already be level 1; or a fetched merged part none of whose sources the replica held) and parts
 * removed by merges and mutations (sources on the instance − 1). `merges` counts MergeParts and `merged_parts` their source parts on
 * the instance (MergeParts merges `merged_parts` parts into `merges` parts).
 * Parts dropped without a merge (`dropped`). On all replicas of the counted shards: NewPart (`inserted_parts`, every insert creates it on the replica that received it;
 * table level in a partition scope, like the INSERT queries it is divided by)
 * and failed merges; `failed_groups[g + 1]` counts failed merges whose largest source part is in size group g (unknown sizes not counted).
 */
function ratesSelect(instances: Scope[], peers: Scope[][], start: Date, end: Date) {
  const cluster = clusterOf(instances);
  return `SELECT toUnixTimestamp(minute) * 1000 AS minute_ms, new_parts, downloaded, removed, failed, failed_groups, inserted_parts, dropped, merges, merged_parts FROM (
  SELECT minute, sum(new_parts) AS new_parts, sum(downloaded) AS downloaded, sum(removed) AS removed, sum(failed) AS failed, sumForEach(failed_groups) AS failed_groups, sum(inserted_parts) AS inserted_parts, sum(dropped) AS dropped, sum(merges) AS merges, sum(merged_parts) AS merged_parts FROM (
    SELECT toStartOfMinute(event_time) AS minute, countIf(event_type = 'NewPart' AND rows > 0) AS new_parts, countIf(event_type = 'DownloadPart' AND rows > 0 AND (shard, database, table, part_name) NOT IN (SELECT shard, database, table, part_name FROM ran)) AS downloaded, 0 AS removed, 0 AS failed, CAST([0, 0, 0, 0, 0, 0], 'Array(UInt64)') AS failed_groups, 0 AS inserted_parts, 0 AS dropped, 0 AS merges, 0 AS merged_parts FROM created GROUP BY minute
    UNION ALL
    SELECT toStartOfMinute(event_time) AS minute, 0, countIf(present_sources = 0 AND rows > 0), sum(present_sources) - countIf(present_sources > 0 AND rows > 0), 0, CAST([0, 0, 0, 0, 0, 0], 'Array(UInt64)'), 0, 0,
      countIf(kind = 'MergeParts' AND present_sources > 0), sumIf(present_sources, kind = 'MergeParts')
    FROM (SELECT host, part_name, event_time, any(rows) AS rows, any(kind) AS kind, countIf(present) AS present_sources FROM sources GROUP BY host, part_name, event_time) GROUP BY minute
    UNION ALL
    SELECT toStartOfMinute(event_time) AS minute, 0, 0, 0, count(), sumForEach(arrayMap(g -> toUInt64(g = from_grp), range(6))), 0, 0, 0, 0 FROM (
      SELECT f.event_time AS event_time,
        if(min(f.src_level = 0 OR z.bytes > 0) = 1, ${sizeGroup('argMax(f.src_level, z.bytes)', 'max(z.bytes)')}, -1) AS from_grp
      FROM (SELECT *, arrayJoin(merged_from) AS src, ${levelOf('src', 'partition_id')} AS src_level FROM failed) AS f
      LEFT JOIN sizes AS z ON z.shard = f.shard AND z.database = f.database AND z.table = f.table AND z.name = f.src
      GROUP BY f.shard, f.event_time, f.part_name, f.error)
    GROUP BY minute
    UNION ALL
    SELECT toStartOfMinute(event_time) AS minute, 0, 0, 0, 0, CAST([0, 0, 0, 0, 0, 0], 'Array(UInt64)'), 0, count(), 0, 0 FROM dropped GROUP BY minute
    UNION ALL
    SELECT toStartOfMinute(event_time) AS minute, 0, 0, 0, 0, CAST([0, 0, 0, 0, 0, 0], 'Array(UInt64)'), count(), 0, 0, 0 FROM ${table('part_log', cluster)}
    WHERE ${instancesIn(tableLevel(peers.flat()))} AND ${range(start, end)} AND event_type = 'NewPart' AND error = 0 AND rows > 0 GROUP BY minute
  ) GROUP BY minute HAVING minute >= ${firstMinute(start)} ORDER BY minute ${fill(start, end)})`;
}
export function ratesQuery(instances: Scope[], peers: Scope[][], start: Date, end: Date) {
  return tagged(`${ctes(instances, peers, start, end, false)}
${ratesSelect(instances, peers, start, end)}`, 'rates');
}

/**
 * Merges between size groups: largest source part's group → result group. from_grp = -1 when a source size is unknown.
 * last_merge_ms: latest successful merge in the interval (0 when none).
 */
const transitionsSelect = () => `SELECT from_grp, to_grp, countIf(error = 0) AS merges, countIf(error != 0) AS failed_merges, errorCodeToName(toUInt32(anyIf(error, error != 0))) AS error_name,
  trim(TRAILING ' ,' FROM splitByString(' Stack trace', anyIf(exception, error != 0))[1]) AS exception,
  toUnixTimestamp(minIf(event_time, error != 0)) * 1000 AS first_failed_ms,
  toUnixTimestamp(maxIf(event_time, error = 0)) * 1000 AS last_merge_ms
FROM (
  SELECT m.event_time AS event_time, m.error AS error, any(m.exception) AS exception,
    if(m.error = 0, ${sizeGroup('any(m.level)', 'any(m.size_in_bytes)')}, -1) AS to_grp,
    if(min(m.src_level = 0 OR z.bytes > 0) = 1, ${sizeGroup('argMax(m.src_level, z.bytes)', 'max(z.bytes)')}, -1) AS from_grp
  FROM (SELECT *, arrayJoin(merged_from) AS src, ${levelOf('src', 'partition_id')} AS src_level FROM (SELECT * FROM merges UNION ALL SELECT * FROM failed)) AS m
  LEFT JOIN sizes AS z ON z.shard = m.shard AND z.database = m.database AND z.table = m.table AND z.name = m.src
  GROUP BY m.shard, m.event_time, m.part_name, m.error
) GROUP BY from_grp, to_grp ORDER BY from_grp, to_grp`;
export function transitionsQuery(instances: Scope[], peers: Scope[][], start: Date, end: Date) {
  return tagged(`${ctes(instances, peers, start, end, false)}
${transitionsSelect()}`, 'transitions');
}

/**
 * History, rates and transitions in one query on MATERIALIZED CTEs: each part_log CTE runs once for all three.
 * One row per result row: `section` names the result, `row` is that row as JSON, in each section's own order.
 * Needs the materialized_cte capability.
 */
export function partLogQuery(instances: Scope[], peers: Scope[][], start: Date, end: Date) {
  return tagged(`${ctes(instances, peers, start, end, true)}
SELECT section, row FROM (
  SELECT 'history' AS section, toInt64(minute_ms) AS k1, toInt64(0) AS k2, formatRowNoNewline('JSONEachRow', *) AS row FROM (${historySelect(instances, start, end)})
  UNION ALL
  SELECT 'rates', toInt64(minute_ms), 0, formatRowNoNewline('JSONEachRow', *) FROM (${ratesSelect(instances, peers, start, end)})
  UNION ALL
  SELECT 'transitions', toInt64(from_grp), toInt64(to_grp), formatRowNoNewline('JSONEachRow', *) FROM (${transitionsSelect()})
) ORDER BY section, k1, k2
SETTINGS enable_materialized_cte = 1`, 'partLog');
}

/**
 * Insert queries writing to the counted shards (any replica), per minute, with DelayedInserts / RejectedInserts.
 * An INSERT into a Distributed table is logged on the initiator for its own shard and as a secondary INSERT on the others.
 */
export function insertsQuery(peers: Scope[][], start: Date, end: Date) {
  const all = peers.flat(), cluster = clusterOf(all);
  const writes = all.map(i => `(hostName() = ${q(i.host)} AND has(tables, ${q(`${i.database}.${i.table}`)}))`).join(' OR ');
  return tagged(`SELECT toUnixTimestamp(minute) * 1000 AS minute_ms, inserts, delayed, rejected FROM (
  SELECT toStartOfMinute(event_time) AS minute, countIf(type = 'QueryFinish') AS inserts,
    sum(ProfileEvents['DelayedInserts']) AS delayed, sum(ProfileEvents['RejectedInserts']) AS rejected
  FROM ${table('query_log', cluster)}
  WHERE (${writes}) AND query_kind = 'Insert' AND type IN ('QueryFinish', 'ExceptionWhileProcessing') AND ${range(start, end)}
  GROUP BY minute HAVING minute >= ${firstMinute(start)} ORDER BY minute ${fill(start, end)})`, 'inserts');
}

/**
 * SELECT entries that read the table on any replica of the counted shards: per-minute p95 of SelectedParts and duration,
 * plus the preceding equal interval. Shard queries of a Distributed SELECT are logged per shard (secondary); the initiator's
 * own entry is included too, and whether its counters also contain other shards' reads is not established.
 */
export function readsQuery(peers: Scope[][], start: Date, end: Date) {
  const instances = peers.flat(), cluster = clusterOf(instances);
  const previous = new Date(start.getTime() - (end.getTime() - start.getTime()));
  const reads = instances.map(i => `(hostName() = ${q(i.host)} AND has(tables, ${q(`${i.database}.${i.table}`)}))`).join(' OR ');
  const where = `(${reads}) AND query_kind = 'Select' AND type = 'QueryFinish'`;
  return {
    series: tagged(`SELECT toUnixTimestamp(minute) * 1000 AS minute_ms, queries, p95_parts, p95_ms FROM (
  SELECT toStartOfMinute(event_time) AS minute, count() AS queries,
    quantileIf(0.95)(ProfileEvents['SelectedParts'], mapContains(ProfileEvents, 'SelectedParts')) AS p95_parts,
    quantile(0.95)(query_duration_ms) AS p95_ms
  FROM ${table('query_log', cluster)} WHERE ${where} AND ${range(start, end)}
  GROUP BY minute HAVING minute >= ${firstMinute(start)} ORDER BY minute ${fill(start, end)})`, 'readsSeries'),
    summary: tagged(`SELECT event_time > ${utcDateTimeLiteral(start)} AS current, count() AS queries,
  quantileIf(0.95)(ProfileEvents['SelectedParts'], mapContains(ProfileEvents, 'SelectedParts')) AS p95_parts,
  quantile(0.95)(query_duration_ms) AS p95_ms
FROM ${table('query_log', cluster)} WHERE ${where} AND ${range(previous, end)}
GROUP BY current`, 'readsSummary'),
  };
}

/**
 * The 5 partitions with max active parts on any replica of the counted shards (a lagging replica can hold more parts; limits apply on each replica),
 * its parts per size group, and the effective part limits for that table instance.
 */
export function limitsQuery(instances: Scope[]) {
  const cluster = clusterOf(instances);
  // Table-level SETTINGS override the server default; the leading character class keeps inactive_parts_to_* out.
  const override = (name: string) => `toUInt64OrZero(extract(engine_full, '[^_a-z]${name} = ([0-9]+)'))`;
  return tagged(`SELECT p.host AS host, p.database AS database, p.table AS table, p.partition_id AS partition_id, p.total AS total,
  [p.g0, p.g1, p.g2, p.g3, p.g4, p.g5] AS groups,
  if(t.delay_override > 0, t.delay_override, s.delay_default) AS parts_to_delay_insert,
  if(t.throw_override > 0, t.throw_override, s.throw_default) AS parts_to_throw_insert
FROM (
  SELECT host, database, table, partition_id, count() AS total,
    countIf(grp = 0) AS g0, countIf(grp = 1) AS g1, countIf(grp = 2) AS g2, countIf(grp = 3) AS g3, countIf(grp = 4) AS g4, countIf(grp = 5) AS g5
  FROM (SELECT hostName() AS host, database, table, partition_id, ${sizeGroup('level', 'bytes_on_disk')} AS grp FROM ${table('parts', cluster)} WHERE active AND ${instancesIn(instances)})
  GROUP BY host, database, table, partition_id ORDER BY total DESC, partition_id LIMIT 5
) AS p
LEFT JOIN (SELECT hostName() AS host, database, name AS table, ${override('parts_to_delay_insert')} AS delay_override, ${override('parts_to_throw_insert')} AS throw_override
  FROM ${table('tables', cluster)} WHERE ${instancesIn(instances, 'name')}) AS t ON t.host = p.host AND t.database = p.database AND t.table = p.table
LEFT JOIN (SELECT hostName() AS host, toUInt64OrZero(anyIf(value, name = 'parts_to_delay_insert')) AS delay_default, toUInt64OrZero(anyIf(value, name = 'parts_to_throw_insert')) AS throw_default
  FROM ${table('merge_tree_settings', cluster)} WHERE ${hostsIn(instances)} GROUP BY host) AS s ON s.host = p.host`, 'limits');
}

/** Merges running now on the counted shards and the background merge pool of the server using most of it. */
export function mergeStateQuery(instances: Scope[], peers: Scope[][]) {
  const cluster = clusterOf(instances), all = peers.flat();
  return tagged(`SELECT
  (SELECT count() FROM ${table('merges', cluster)} WHERE ${instancesIn(all)}) AS running,
  pool.host AS pool_host, pool.task AS pool_task, pool.size AS pool_size
FROM (SELECT hostName() AS host, sumIf(value, metric = 'BackgroundMergesAndMutationsPoolTask') AS task, sumIf(value, metric = 'BackgroundMergesAndMutationsPoolSize') AS size
  FROM ${table('metrics', cluster)} WHERE ${hostsIn(all)} GROUP BY host ORDER BY task DESC, host LIMIT 1) AS pool`, 'mergeState');
}

/** Active parts per size group and merge level, on the counted instances. */
export function levelsQuery(instances: Scope[]) {
  const cluster = clusterOf(instances);
  return tagged(`SELECT ${sizeGroup('level', 'bytes_on_disk')} AS grp, level, count() AS parts
FROM ${table('parts', cluster)} WHERE active AND ${instancesIn(instances)} GROUP BY grp, level ORDER BY grp, level`, 'levels');
}

/** Largest active parts of one size group. */
export function groupPartsQuery(instances: Scope[], group: number) {
  const cluster = clusterOf(instances);
  return tagged(`SELECT hostName() AS host, name, partition_id, bytes_on_disk AS bytes, rows, level, toUnixTimestamp(modification_time) * 1000 AS modified_ms
FROM ${table('parts', cluster)} WHERE active AND ${instancesIn(instances)} AND ${sizeGroup('level', 'bytes_on_disk')} = ${Math.trunc(group)}
ORDER BY bytes_on_disk DESC LIMIT 10`, 'groupParts');
}

/**
 * Parts of one size group active at some point in [start, end): created before `end` (part_log, up to 8 days back, or
 * system.parts) and either active now or removed at or after `start`: its first removal, as the source of a merge or
 * mutation or by RemovePart (which also cleans up merged parts later, so merges are read from the same lookback).
 * Parts with no removal in part_log that are no longer active are left out, as in the history.
 */
export function groupPartsAtQuery(instances: Scope[], group: number, start: Date, end: Date) {
  const cluster = clusterOf(instances), lookback = new Date(start.getTime() - 8 * 86400000);
  const since = `event_date >= toDate(${utcDateTimeLiteral(lookback)})`;
  return tagged(`SELECT host, database, table, name, part_partition AS partition_id, part_bytes AS bytes, part_rows AS rows, part_level AS level,
  toUnixTimestamp(born_at) * 1000 AS born_ms, if(is_alive = 1, NULL, toUnixTimestamp(died_at) * 1000) AS died_ms, into_part AS merged_into, count() OVER () AS total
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
GROUP BY host, database, table, name)
WHERE born_at IS NOT NULL AND (is_alive = 1 OR died_at >= ${utcDateTimeLiteral(start)}) AND ${sizeGroup('part_level', 'part_bytes')} = ${Math.trunc(group)}
ORDER BY part_bytes DESC LIMIT 50`, 'groupPartsAt');
}

/** Active parts per host for every instance of the table (shard and replica chips). */
export function hostPartsQuery(instances: Scope[]) {
  const cluster = clusterOf(instances);
  return tagged(`SELECT host, count() AS parts FROM (SELECT hostName() AS host FROM ${table('parts', cluster)} WHERE active AND ${instancesIn(instances)}) GROUP BY host`, 'hostParts');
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

/** Partitions (up to 200) by max active parts on any of the instances, with that max and the replica holding it. */
export function partitionsQuery(instances: Scope[]) {
  const cluster = clusterOf(instances);
  return tagged(`SELECT partition_id, max(host_parts) AS parts, argMax(host, host_parts) AS host FROM (
  SELECT hostName() AS host, partition_id, count() AS host_parts FROM ${table('parts', cluster)} WHERE active AND ${instancesIn(instances)} GROUP BY host, partition_id)
GROUP BY partition_id ORDER BY parts DESC, partition_id LIMIT 200`, 'partitions');
}
