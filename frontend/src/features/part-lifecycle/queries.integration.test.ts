import { execFileSync } from 'node:child_process';
import { describe, expect, it } from 'vitest';
import { currentQuery, diskSourcesQuery, instanceQuery, metadataQuery, operationsQuery, overviewQueries, readsQuery } from './queries';

// Opt in with CLICKHOUSE_LOCAL_BINARY=/path/to/clickhouse. No server or writes to user tables.
const binary = process.env.CLICKHOUSE_LOCAL_BINARY;
const scope = { host: 'fixture', database: 'app', table: 'events', uuid: '00000000-0000-0000-0000-000000000001', engine: 'MergeTree' };
const start = new Date('2026-12-12T09:00:00Z'), end = new Date('2026-12-12T10:00:00Z');
const schema = `
CREATE TABLE fixture_tables (database String, name String, uuid UUID) ENGINE=Memory;
INSERT INTO fixture_tables VALUES ('app','events','${scope.uuid}');
CREATE TABLE fixture_parts (database String, table String, partition_id String, active UInt8, level UInt32, bytes_on_disk UInt64, rows UInt64, name String) ENGINE=Memory;
INSERT INTO fixture_parts VALUES ('app','events','p',1,0,2147483648,10,'p_1_1_0'),('app','events','p',1,1,10485760,20,'p_2_3_1'),('app','events','q',1,1,1024,30,'q_1_2_1'),('app','events','p',0,0,10,1,'p_9_9_0');
CREATE TABLE fixture_part_log (database String, table String, table_uuid UUID, partition_id String, event_date Date, event_time DateTime('UTC'), event_type String, part_name String, duration_ms UInt64, size_in_bytes UInt64, rows UInt64, merged_from Array(String), error UInt16, exception String) ENGINE=Memory;
INSERT INTO fixture_part_log VALUES
('app','events','${scope.uuid}','p','2026-12-12','2026-12-12 09:15:00','MergeParts','p_1_2_1',500,10000,20,['p_1_1_0','p_2_2_0'],0,''),
('app','events','${scope.uuid}','p','2026-12-12','2026-12-12 09:16:00','MergeParts','p_3_4_1',100,0,0,['p_3_3_0'],241,'Memory'),
('app','events','${scope.uuid}','p','2026-12-12','2026-12-12 08:59:00','NewPart','p_1_1_0',0,5000,10,[],0,'');
CREATE TABLE fixture_query_log (event_date Date, event_time DateTime('UTC'), query String, user String, Settings Map(String,String), ProfileEvents Map(String,UInt64), type String, query_duration_ms UInt64, memory_usage UInt64, query_kind String, is_initial_query UInt8, tables Array(String)) ENGINE=Memory;
INSERT INTO fixture_query_log VALUES
('2026-12-12','2026-12-12 09:30:00','SELECT count() FROM app.events','default',map('final','0'),map('SelectedParts',50),'QueryFinish',100,1000,'Select',1,['app.events']),
('2026-12-12','2026-12-12 08:30:00','SELECT count() FROM app.events','default',map('final','0'),map('SelectedParts',20),'QueryFinish',50,500,'Select',1,['app.events']),
('2026-12-12','2026-12-12 09:31:00','SELECT count() FROM app.events','default',map('final','0'),map(),'QueryFinish',100,1000,'Select',1,['app.events']),
('2026-12-12','2026-12-12 09:32:00','SELECT count() FROM app.events','default',map('final','0'),map('SelectedParts',999),'QueryFinish',100,1000,'Select',0,['app.events']);
`;
function execute(query: string) {
  const sql = query.replace(/\{\{cluster_aware:system\.(\w+)\}\}/g, 'fixture_$1').replaceAll('hostName()', "'fixture'");
  return execFileSync(binary!, ['local', '--tmp', '--multiquery', '--query', `${schema}\n${sql} FORMAT JSONEachRow`], { encoding: 'utf8' }).trim().split('\n').filter(Boolean).map(line => JSON.parse(line));
}
describe.skipIf(!binary)('ClickHouse local query execution', () => {
  it('groups current parts exclusively and applies the partition filter', () => {
    const rows = execute(currentQuery(scope, 'p'));
    expect(rows.map(row => Number(row.bucket)).sort()).toEqual([0, 2]);
    expect(rows.reduce((sum, row) => sum + Number(row.parts), 0)).toBe(2);
  });
  it('retains failed attempts and looks up source creations outside the activity interval', () => {
    expect(execute(operationsQuery(scope, 'p', start, end))).toHaveLength(2);
    const rows = execute(metadataQuery(scope, 'p', ['p_1_1_0'], new Date('2026-12-05T00:00:00Z'), end));
    expect(rows[0].name).toBe('p_1_1_0');
    expect(Number(rows[0].bytes)).toBe(5000);
  });
  it('finds on-disk source sizes and checks the discovered table instance', () => {
    const rows = execute(diskSourcesQuery(scope, 'p', ['p_9_9_0', 'missing']));
    expect(rows.map(row => [row.name, row.partition_id, Number(row.bytes)])).toEqual([['p_9_9_0', 'p', 10]]);
    expect(Number(execute(instanceQuery(scope))[0].matches)).toBe(1);
    expect(Number(execute(instanceQuery({ ...scope, uuid: '00000000-0000-0000-0000-000000000002' }))[0].matches)).toBe(0);
  });
  it('excludes secondary executions and absent SelectedParts counters from the percentile', () => {
    const rows = execute(readsQuery(scope, start, end));
    const current = rows.find(row => row.current === 1);
    const previous = rows.find(row => row.current === 0);
    expect(Number(current.executions)).toBe(2);
    expect(Number(current.covered)).toBe(1);
    expect(Number(current.p95_parts)).toBe(50);
    expect(Number(previous.p95_parts)).toBe(20);
  });
  it('preserves instance/partition scope in the topology overview', () => {
    const queries = overviewQueries([scope], '', start, end);
    const parts = execute(queries.parts);
    expect(parts.map(row => row.partition_id).sort()).toEqual(['p', 'q']);
    expect(parts.reduce((sum, row) => sum + Number(row.parts), 0)).toBe(3);
    expect(execute(queries.coverage)[0].instance_uuid).toBe(scope.uuid);
    const activity = execute(queries.activity)[0];
    expect(Number(activity.successful)).toBe(1);
    expect(Number(activity.failed)).toBe(1);
  });
});
