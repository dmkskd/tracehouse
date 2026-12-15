import { describe, expect, it, vi } from 'vitest';
import { distributedTarget, instanceKey, logicalTables, resolveTopology, storageGroups, type Catalog, type CatalogTable } from './topology';
import { currentQuery } from './queries';

const table = (host: string, extra: Partial<CatalogTable> = {}): CatalogTable => ({ host, database: 'app', table: 'events', uuid: `${host}-uuid`, engine: 'ReplicatedMergeTree', definition: '', ...extra });
const replica = (host: string, path: string) => ({ host, database: 'app', table: 'events', zookeeper_name: 'default', zookeeper_path: path, replica_name: host, total_replicas: 2, absolute_delay: 0 });
const placement = (host: string, shard: number) => ({ observer: host, cluster: 'prod', shard_num: shard, replica_num: 1, is_local: 1 });
describe('logical table topology', () => {
  it('shows one navigation entry for a table without treating matching names as replica identity', () => {
    const tables = [table('a'), table('b')];
    expect(logicalTables(tables)).toHaveLength(1);
    expect(storageGroups(tables, { tables, replicas: [], placements: [], issues: [] })).toHaveLength(2);
  });
  it('uses reported Keeper identity to compare replicas and retains distinct shard groups', () => {
    const tables = [table('a'), table('b'), table('c')];
    const catalog = { tables, replicas: [replica('a', '/shard1'), replica('b', '/shard1'), replica('c', '/shard2')], placements: [placement('a', 1), placement('b', 1), placement('c', 2)], issues: [] };
    const groups = storageGroups(tables, catalog, 'prod');
    expect(groups.map(group => group.instances.length)).toEqual([2, 1]);
    expect(groups.map(group => group.label)).toEqual(['Shard 1', 'Shard 2']);
    expect(groups[0].instances[1].replica).toBe('b');
    expect(instanceKey(groups[0].instances[0])).not.toBe(instanceKey(groups[0].instances[1]));
  });
  it('does not infer replication for ordinary MergeTree from cluster replica slots', () => {
    const tables = [table('a', { engine: 'MergeTree' }), table('b', { engine: 'MergeTree' })];
    const groups = storageGroups(tables, { tables, replicas: [], placements: [placement('a', 1), placement('a', 1), placement('b', 1)], issues: [] }, 'prod');
    expect(groups).toHaveLength(1);
    expect(groups[0].label).toBe('Shard 1');
    expect(groups[0].instances).toHaveLength(2);
    expect(groups[0].instances.every(scope => !scope.replica)).toBe(true);
    expect(groups[0].evidence).toContain('not assumed to contain replica copies');
  });
  it('exposes a disagreement between replication identity and configured shard placement', () => {
    const tables = [table('a'), table('b')];
    const groups = storageGroups(tables, { tables, replicas: [replica('a', '/shared'), replica('b', '/shared')], placements: [placement('a', 1), placement('b', 2)], issues: [] }, 'prod');
    expect(groups).toHaveLength(1);
    expect(groups[0].label).toContain('conflicting shard placement');
  });
  it('parses literal Distributed destinations, including quoted commas, and rejects dynamic destinations', () => {
    expect(distributedTarget("Distributed('prod', 'app', 'events', cityHash64(id)) SETTINGS x=1")).toEqual({ cluster: 'prod', database: 'app', table: 'events' });
    expect(distributedTarget("Distributed(prod, `my,db`, 'ev\\'ents', rand())")).toEqual({ cluster: 'prod', database: 'my,db', table: "ev'ents" });
    expect(distributedTarget("Distributed('prod', currentDatabase(), 'events')")).toBeNull();
    expect(distributedTarget("Distributed('{cluster}', 'app', 'events')")).toBeNull();
    expect(distributedTarget('Distributed(named_collection)')).toBeNull();
  });
  it('resolves routing tables in their destination cluster and keeps that cluster in detail queries', async () => {
    const tables = [table('router', { engine: 'Distributed', definition: "Distributed('storage', 'app', 'events_local', rand())" })];
    const catalog: Catalog = { tables, replicas: [], placements: [{ cluster: 'storage' }], issues: [] };
    const query = vi.fn().mockImplementation(async (sql: string) => sql.includes(':catalog') ? [{ host: 'remote', database: 'app', table: 'events_local', uuid: '00000000-0000-0000-0000-000000000001', engine: 'MergeTree', engine_full: 'MergeTree ORDER BY id' }] : []);
    const topology = await resolveTopology({ executeQuery: query }, logicalTables(tables)[0], catalog);
    const scope = topology.groups[0].instances[0];
    expect(scope.cluster).toBe('storage');
    expect(scope.table).toBe('events_local');
    expect(query.mock.calls.every(([sql]) => sql.includes("clusterAllReplicas('storage',"))).toBe(true);
    expect(currentQuery(scope, '')).toContain("clusterAllReplicas('storage', system.parts)");
    expect(currentQuery(scope, '')).not.toContain('{{cluster_aware:');
  });
  it('keeps Cloud shared state and inconsistent Distributed destinations explicit', async () => {
    const query = vi.fn();
    const shared = [table('a', { engine: 'SharedMergeTree' }), table('b', { engine: 'SharedMergeTree' })];
    const result = await resolveTopology({ executeQuery: query }, logicalTables(shared)[0], { tables: shared, replicas: [], placements: [], issues: [] });
    expect(result.groups).toEqual([]);
    expect(result.unsupported).toContain('shared part metadata');
    const routes = [table('a', { engine: 'Distributed', definition: "Distributed('one','app','local')" }), table('b', { engine: 'Distributed', definition: "Distributed('two','app','local')" })];
    expect((await resolveTopology({ executeQuery: query }, logicalTables(routes)[0], { tables: routes, replicas: [], placements: [], issues: [] })).unsupported).toContain('differ');
    expect(query).not.toHaveBeenCalled();
  });
});
