import { escapeValue, tagQuery, utcDateTimeLiteral } from '@tracehouse/core';
import type { Scope } from './model';

const q = (value: string) => `'${escapeValue(value)}'`;
export const tagged = (sql: string, operation: string) => tagQuery(sql, `TraceHouse:Analytics:partLifecycle:${operation}`);
export const tableRef = (name: string, cluster?: string) => cluster ? `clusterAllReplicas(${q(cluster)}, system.${name})` : `{{cluster_aware:system.${name}}}`;
const forScope = (scope: Scope, sql: string, operation: string) => tagged(scope.cluster ? sql.replace(/\{\{cluster_aware:system\.(\w+)\}\}/g, (_, name: string) => tableRef(name, scope.cluster)) : sql, operation);
export const catalogQuery = (cluster?: string) => tagged(`SELECT hostName() AS host, database, name AS table, toString(uuid) AS uuid, engine, engine_full
  FROM ${tableRef('tables', cluster)}
  WHERE (engine LIKE '%MergeTree' OR engine = 'Distributed')
    AND database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema') ORDER BY database, table, host`, 'catalog');
const scopeWhere = (scope: Scope) => `hostName() = ${q(scope.host)} AND database = ${q(scope.database)} AND table = ${q(scope.table)}`;
const partitionWhere = (partition: string) => partition ? ` AND partition_id = ${q(partition)}` : '';
const partScope = (scope: Scope, partition: string) => `${scopeWhere(scope)}${partitionWhere(partition)}`;
const logScope = (scope: Scope, partition: string) => `${partScope(scope, partition)} AND table_uuid = toUUID(${q(scope.uuid)})`;
const sameInstance = (scope: Scope) => `${q(scope.uuid)} IN (SELECT toString(uuid) FROM {{cluster_aware:system.tables}} WHERE hostName() = ${q(scope.host)} AND database = ${q(scope.database)} AND name = ${q(scope.table)})`;
const range = (start: Date, end: Date) => `event_date >= toDate(${utcDateTimeLiteral(new Date(start.getTime() - 86400000))}) AND event_time > ${utcDateTimeLiteral(start)} AND event_time <= ${utcDateTimeLiteral(end)}`;
const sizeGroup = `multiIf(level = 0, 0, bytes_on_disk < 10485760, 1, bytes_on_disk < 104857600, 2, bytes_on_disk < 1073741824, 3, bytes_on_disk < 10737418240, 4, 5)`;
export const currentQuery = (scope: Scope, partition: string) => forScope(scope, `SELECT ${sizeGroup} AS bucket, count() AS parts,
  sum(bytes_on_disk) AS bytes, sum(rows) AS rows, quantileExact(0.5)(bytes_on_disk) AS p50_bytes, quantileExact(0.95)(bytes_on_disk) AS p95_bytes,
  toUnixTimestamp(now()) * 1000 AS captured_ms
  FROM {{cluster_aware:system.parts}} WHERE active AND ${partScope(scope, partition)}
  AND ${sameInstance(scope)}
  GROUP BY bucket`, 'currentParts');
/** Sources of failed or long-running merges usually remain on disk; their names are immutable within one table instance. */
export const diskSourcesQuery = (scope: Scope, partition: string, names: string[]) => forScope(scope, `SELECT name, partition_id, bytes_on_disk AS bytes
  FROM {{cluster_aware:system.parts}} WHERE ${partScope(scope, partition)} AND ${sameInstance(scope)}
  AND name IN (${names.map(q).join(',')})`, 'diskSources');
export const instanceQuery = (scope: Scope) => forScope(scope, `SELECT count() AS matches FROM {{cluster_aware:system.tables}}
  WHERE hostName() = ${q(scope.host)} AND database = ${q(scope.database)} AND name = ${q(scope.table)} AND uuid = toUUID(${q(scope.uuid)})`, 'instance');
export const partitionsQuery = (scope: Scope) => forScope(scope, `SELECT DISTINCT partition_id FROM {{cluster_aware:system.parts}} WHERE active AND ${scopeWhere(scope)} ORDER BY partition_id`, 'partitions');
export const LIMIT = 2000;
export const operationsQuery = (scope: Scope, partition: string, start: Date, end: Date) => forScope(scope, `SELECT toString(event_type) AS kind,
  part_name AS name, partition_id, toUnixTimestamp(event_time) * 1000 AS time_ms, duration_ms,
  size_in_bytes AS bytes, rows, merged_from AS sources, error, exception
  FROM {{cluster_aware:system.part_log}} WHERE ${logScope(scope, partition)} AND ${range(start, end)}
  AND event_type IN ('MergeParts', 'MutatePart', 'DownloadPart') ORDER BY event_time DESC, part_name LIMIT ${LIMIT + 1}`, 'operations');
export const metadataQuery = (scope: Scope, partition: string, names: string[], start: Date, end: Date) => forScope(scope, `SELECT part_name AS name, partition_id,
  argMin(size_in_bytes, event_time) AS bytes, min(toUnixTimestamp(event_time) * 1000) AS created_ms
  FROM {{cluster_aware:system.part_log}} WHERE ${logScope(scope, partition)} AND ${range(start, end)}
  AND event_type IN ('NewPart', 'MergeParts', 'MutatePart', 'DownloadPart') AND error = 0
  AND part_name IN (${names.map(q).join(',')}) GROUP BY partition_id, name`, 'sourceMetadata');
export const runningQuery = (scope: Scope) => forScope(scope, `SELECT result_part_name AS name, is_mutation, elapsed, progress, memory_usage, source_part_names AS sources
  FROM {{cluster_aware:system.merges}} WHERE ${scopeWhere(scope)}`, 'running');
export const mutationQuery = (scope: Scope) => forScope(scope, `SELECT mutation_id, command, parts_to_do, is_done, latest_fail_reason
  FROM {{cluster_aware:system.mutations}} WHERE ${scopeWhere(scope)} AND NOT is_done ORDER BY create_time DESC LIMIT 100`, 'mutations');
export const readsQuery = (scope: Scope, start: Date, end: Date) => {
  const previous = new Date(start.getTime() - (end.getTime() - start.getTime()));
  return forScope(scope, `SELECT query, user, Settings['final'] AS final_setting, event_time > ${utcDateTimeLiteral(start)} AS current,
    count() AS executions, countIf(type != 'QueryFinish') AS failures,
    countIf(type = 'QueryFinish' AND mapContains(ProfileEvents, 'SelectedParts')) AS covered,
    quantileExactIf(0.95)(ProfileEvents['SelectedParts'], type = 'QueryFinish' AND mapContains(ProfileEvents, 'SelectedParts')) AS p95_parts,
    quantileExactIf(0.5)(ProfileEvents['SelectedParts'], type = 'QueryFinish' AND mapContains(ProfileEvents, 'SelectedParts')) AS p50_parts,
    quantileExactIf(0.95)(query_duration_ms, type = 'QueryFinish') AS p95_ms,
    quantileExactIf(0.95)(memory_usage, type = 'QueryFinish') AS p95_memory
    FROM {{cluster_aware:system.query_log}} WHERE hostName() = ${q(scope.host)} AND ${range(previous, end)}
    AND query_kind = 'Select' AND is_initial_query = 1 AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
    AND length(tables) = 1 AND tables[1] = ${q(`${scope.database}.${scope.table}`)}
    GROUP BY query, user, final_setting, current ORDER BY executions DESC LIMIT 201`, 'reads');
};

const instancesWhere = (scopes: Scope[], logs = false) => scopes.map(scope => `(${scopeWhere(scope)}${logs ? ` AND table_uuid = toUUID(${q(scope.uuid)})` : ''})`).join(' OR ');
export function overviewQueries(scopes: Scope[], partition: string, start: Date, end: Date) {
  if (!scopes.length) throw new Error('Overview requires storage instances');
  const scope = scopes[0];
  if (scopes.some(item => item.cluster !== scope.cluster)) throw new Error('Overview instances must share a discovery cluster');
  const where = `(${instancesWhere(scopes)})`;
  return {
    coverage: forScope(scope, `SELECT hostName() AS host, database, name AS table, toString(uuid) AS instance_uuid FROM {{cluster_aware:system.tables}} WHERE ${scopes.map(item => `(hostName() = ${q(item.host)} AND database = ${q(item.database)} AND name = ${q(item.table)} AND uuid = toUUID(${q(item.uuid)}))`).join(' OR ')}`, 'overviewCoverage'),
    parts: forScope(scope, `SELECT hostName() AS host, database, table, partition_id, count() AS parts, sum(bytes_on_disk) AS bytes
      FROM {{cluster_aware:system.parts}} WHERE active AND ${where}${partitionWhere(partition)} GROUP BY host, database, table, partition_id`, 'overviewParts'),
    activity: forScope(scope, `SELECT hostName() AS host, database, table,
      countIf(event_type = 'MergeParts' AND error = 0) AS successful,
      countIf(event_type = 'MergeParts' AND error NOT IN (0,236)) AS failed,
      countIf(event_type = 'MutatePart' AND error NOT IN (0,236)) AS mutation_failed
      FROM {{cluster_aware:system.part_log}} WHERE (${instancesWhere(scopes, true)})${partitionWhere(partition)} AND ${range(start, end)}
      AND event_type IN ('MergeParts','MutatePart') GROUP BY host, database, table`, 'overviewActivity'),
  };
}
