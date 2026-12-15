import type { IClickHouseAdapter } from '@tracehouse/core';
import type { Row, Scope } from './model';
import { catalogQuery, tagged, tableRef } from './queries';

export interface CatalogTable extends Scope { definition: string }
export interface Catalog { tables: CatalogTable[]; replicas: Row[]; placements: Row[]; issues: string[] }
export interface LogicalTable { key: string; database: string; table: string; instances: CatalogTable[] }
export interface StorageGroup { key: string; label: string; evidence: string; instances: Scope[] }
export interface Topology { logical: LogicalTable; groups: StorageGroup[]; issues: string[]; route?: { cluster: string; database: string; table: string }; unsupported?: string }
export const instanceKey = (scope: Scope) => JSON.stringify([scope.cluster ?? '', scope.host, scope.database, scope.table, scope.uuid]);

export function logicalTables(tables: CatalogTable[]): LogicalTable[] {
  const entries = new Map<string, LogicalTable>();
  for (const instance of tables) {
    // Namespace grouping is navigation only. Storage identity is established below.
    const key = JSON.stringify([instance.database, instance.table]);
    const entry = entries.get(key) ?? { key, database: instance.database, table: instance.table, instances: [] };
    entry.instances.push(instance);
    entries.set(key, entry);
  }
  return [...entries.values()].sort((a, b) => `${a.database}.${a.table}`.localeCompare(`${b.database}.${b.table}`));
}

/** Read only direct string/identifier arguments. Expressions, macros and named collections stay unresolved.
 * A conservative scanner avoids executing a stored definition or guessing with comma splitting. */
export function distributedTarget(definition: string): Topology['route'] | null {
  const open = /^Distributed\s*\(/i.exec(definition);
  if (!open) return null;
  let offset = open[0].length;
  const args: string[] = [];
  for (let argument = 0; argument < 3; argument++) {
    while (/\s/.test(definition[offset] ?? '') && offset < definition.length) offset++;
    const quote = definition[offset];
    let value = '';
    if (quote === "'" || quote === '`' || quote === '"') {
      offset++;
      let closed = false;
      while (offset < definition.length) {
        const char = definition[offset++];
        if (char === '\\') {
          const escaped = definition[offset++];
          if (escaped === undefined) return null;
          value += ({ n: '\n', t: '\t', r: '\r', '0': '\0' } as Record<string, string>)[escaped] ?? escaped;
        } else if (char === quote) {
          if (definition[offset] === quote) { value += quote; offset++; }
          else { closed = true; break; }
        } else value += char;
      }
      if (!closed) return null;
    } else {
      const identifier = /^[A-Za-z_][A-Za-z_0-9]*/.exec(definition.slice(offset));
      if (!identifier) return null;
      value = identifier[0]; offset += value.length;
    }
    while (/\s/.test(definition[offset] ?? '') && offset < definition.length) offset++;
    if (!value || /[{}]/.test(value) || (argument < 2 ? definition[offset] !== ',' : ![',', ')'].includes(definition[offset]))) return null;
    args.push(value); offset++;
  }
  return { cluster: args[0], database: args[1], table: args[2] };
}

export async function loadCatalog(adapter: IClickHouseAdapter, cluster?: string): Promise<Catalog> {
  const issues: string[] = [];
  const optional = async (name: string, sql: string) => {
    try { return await adapter.executeQuery<Row>(tagged(sql, name)); }
    catch (error) { issues.push(`${name}: ${error instanceof Error ? error.message : String(error)}`); return []; }
  };
  const [tables, replicas, placements] = await Promise.all([
    adapter.executeQuery<Row>(catalogQuery(cluster)),
    optional('Replication identity', `SELECT hostName() AS host, database, table, zookeeper_name, zookeeper_path, replica_name, total_replicas, absolute_delay FROM ${tableRef('replicas', cluster)}`),
    optional('Shard placement', `SELECT DISTINCT hostName() AS observer, cluster, shard_num, replica_num, is_local FROM ${tableRef('clusters', cluster)}`),
  ]);
  return { tables: tables.map(row => ({ host: String(row.host), database: String(row.database), table: String(row.table), uuid: String(row.uuid), engine: String(row.engine), definition: String(row.engine_full ?? ''), ...(cluster ? { cluster } : {}) })), replicas, placements, issues };
}

export function storageGroups(tables: CatalogTable[], catalog: Catalog, cluster?: string): StorageGroup[] {
  const groups = new Map<string, StorageGroup>();
  for (const scope of tables) {
    const replica = catalog.replicas.find(row => row.host === scope.host && row.database === scope.database && row.table === scope.table);
    const placements = [...new Map(catalog.placements.filter(row => row.observer === scope.host && Number(row.is_local) === 1 && row.cluster === cluster).map(row => [JSON.stringify([row.shard_num, row.replica_num]), row])).values()];
    const placement = placements.length === 1 ? placements[0] : undefined;
    // Keeper identity corroborates replication; a common table name or cluster replica slot does not.
    const replicated = scope.engine.startsWith('Replicated');
    const replicationIdentity = replicated && replica?.zookeeper_path && replica?.zookeeper_name !== undefined
      ? JSON.stringify([cluster ?? '', replica.zookeeper_name, replica.zookeeper_path]) : null;
    const key = replicationIdentity ? `replication:${replicationIdentity}` : placement ? `configured-shard:${JSON.stringify([cluster, placement.shard_num, scope.database, scope.table, replicated])}` : `instance:${instanceKey(scope)}`;
    const group = groups.get(key) ?? {
      key,
      label: placement ? `Shard ${placement.shard_num}${!replicationIdentity && replicated ? ' · replication unresolved' : ''}` : replicationIdentity ? 'Replication group · shard unresolved' : replicated ? 'Table instance · replication unresolved' : tables.length === 1 ? 'Local table' : 'Independent instance · shard unresolved',
      evidence: replicationIdentity ? `Reported Keeper identity: ${replica!.zookeeper_name || 'default'}:${replica!.zookeeper_path}. Counts remain per replica.` : replicated ? 'Replication identity unavailable. Configured shard membership, where present, is navigation only; counts remain independent.' : 'Configured shard membership is navigation only. These local tables are not assumed to contain replica copies; counts remain independent.',
      instances: [],
    };
    group.instances.push({ ...scope, ...(placement ? { shard: Number(placement.shard_num) } : {}), ...(replica ? { replica: String(replica.replica_name), replicaDelay: Number(replica.absolute_delay), expectedReplicas: Number(replica.total_replicas) } : {}) });
    groups.set(key, group);
  }
  return [...groups.values()].map(group => {
    const shards = [...new Set(group.instances.flatMap(scope => scope.shard === undefined ? [] : [scope.shard]))];
    return shards.length > 1 ? { ...group, label: 'Replication group · conflicting shard placement', evidence: `${group.evidence} Configured shard numbers disagree: ${shards.join(', ')}.` } : group;
  });
}

export async function resolveTopology(adapter: IClickHouseAdapter, logical: LogicalTable, catalog: Catalog, cluster?: string): Promise<Topology> {
  if (logical.instances.some(scope => scope.engine.startsWith('Shared'))) return { logical, groups: [], issues: catalog.issues, unsupported: 'SharedMergeTree uses shared part metadata. Compute-node copies cannot be combined as independent replica parts. Shared-state introspection is not implemented yet.' };
  const routing = logical.instances.filter(scope => scope.engine === 'Distributed');
  if (!routing.length) return { logical, groups: storageGroups(logical.instances, catalog, cluster), issues: catalog.issues };
  const targets = routing.map(scope => distributedTarget(scope.definition));
  if (routing.length !== logical.instances.length || targets.some(target => !target) || new Set(targets.map(target => JSON.stringify(target))).size !== 1) return { logical, groups: [], issues: catalog.issues, unsupported: 'Distributed destinations are unresolved or differ between instances. Literal cluster/database/table arguments and a consistent destination are required.' };
  const route = targets[0]!;
  if (!catalog.placements.some(row => row.cluster === route.cluster)) return { logical, groups: [], issues: catalog.issues, route, unsupported: `Cluster ${route.cluster} is not visible in system.clusters; its destination cannot be verified.` };
  const destination = await loadCatalog(adapter, route.cluster);
  const tables = destination.tables.filter(scope => scope.database === route.database && scope.table === route.table);
  if (!tables.length || tables.some(scope => scope.engine === 'Distributed' || scope.engine.startsWith('Shared'))) return { logical, route, groups: [], issues: destination.issues, unsupported: 'The destination is missing, another Distributed table, or SharedMergeTree. No physical part aggregation is available for this route.' };
  return { logical, route, groups: storageGroups(tables, destination, route.cluster), issues: destination.issues };
}
