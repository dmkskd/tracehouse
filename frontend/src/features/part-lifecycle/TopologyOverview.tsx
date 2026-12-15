import { useEffect, useMemo, useState } from 'react';
import type { IClickHouseAdapter } from '@tracehouse/core';
import { countLabel, num, type Row, type Scope } from './model';
import { chooseFocus, measureInstances, type SceneScope } from './focus';
import { overviewQueries } from './queries';
import { instanceKey, type Topology } from './topology';
import * as styles from './styles';

interface Overview { contextKey: string; parts: Row[] | null; activity: Row[] | null; coverage: Row[] | null; errors: string[]; start: Date; end: Date }
interface Props { adapter: IClickHouseAdapter; topology: Topology; selected: Scope | null; partition: string; minutes: number; pinned: number | null; revision: number; onSelect: (scope: Scope | null) => void; onPartition: (partition: string) => void; onPartitions: (partitions: string[]) => void; onRecommend: (scope: Scope, reason: string) => void; automatic: boolean; reason: string; onSceneScopes: (scopes: SceneScope[]) => void }

export function TopologyOverview({ adapter, topology, selected, partition, minutes, pinned, revision, onSelect, onPartition, onPartitions, onRecommend, automatic, reason, onSceneScopes }: Props) {
  const [loaded, setData] = useState<Overview | null>(null);
  const contextKey = JSON.stringify([topology.logical.key, partition, minutes, pinned, revision]);
  const data = loaded?.contextKey === contextKey ? loaded : null;
  const scopes = useMemo(() => topology.groups.flatMap(group => group.instances), [topology]);
  useEffect(() => {
    let cancelled = false;
    setData(null);
    if (!scopes.length) return;
    const end = new Date(Math.floor((pinned ?? Date.now()) / 1000) * 1000), start = new Date(end.getTime() - minutes * 60000);
    const queries = overviewQueries(scopes, partition, start, end);
    const errors: string[] = [];
    const read = async (name: string, sql: Parameters<IClickHouseAdapter['executeQuery']>[0]) => {
      try { return await adapter.executeQuery<Row>(sql); }
      catch (error) { errors.push(`${name}: ${error instanceof Error ? error.message : String(error)}`); return null; }
    };
    void Promise.all([pinned === null ? read('Current parts', queries.parts) : Promise.resolve(null), read('Recorded activity', queries.activity), read('Instance coverage', queries.coverage)]).then(([parts, activity, coverage]) => {
      if (!cancelled) {
        setData({ contextKey, parts, activity, coverage, errors, start, end });
        const focus = chooseFocus(measureInstances(scopes, coverage, parts, activity));
        if (focus) onRecommend(focus.scope, focus.reason);
        onPartitions([...new Set((parts ?? []).map(row => String(row.partition_id)))].sort());
      }
    });
    return () => { cancelled = true; };
  }, [adapter, scopes, partition, minutes, pinned, revision, onPartitions, onRecommend, contextKey]);
  const measurements = useMemo(() => measureInstances(scopes, data?.coverage ?? null, data?.parts ?? null, data?.activity ?? null), [scopes, data]);
  useEffect(() => {
    onSceneScopes(topology.groups.map(group => ({ key: group.key, label: group.label, instances: measurements.filter(row => group.instances.some(scope => instanceKey(scope) === instanceKey(row.scope))) })));
  }, [topology, measurements, onSceneScopes]);
  const complete = data && measurements.length > 0 && measurements.every(row => row.failures !== null);
  const failures = measurements.reduce((sum, row) => sum + (row.failures ?? 0), 0);
  const selectedGroup = selected && topology.groups.find(group => group.instances.some(scope => instanceKey(scope) === instanceKey(selected)));
  return <section aria-label="Lifecycle scope" style={{ margin: '8px 0' }}>
    {topology.unsupported && <div className={styles.notice}>{topology.unsupported}</div>}
    {data && <p style={{ fontSize: 12, margin: '4px 0', color: failures ? '#cf485a' : undefined }}>
      {failures ? `${failures} failed merge/mutation attempts recorded across the observed servers.` : complete ? 'No merge/mutation failures recorded in the selected window.' : 'Merge/mutation failure history is partially unavailable.'}
      {selected && <span className={styles.muted}> Diagram: {selectedGroup?.label}, {selected.replica ? `replica ${selected.replica}` : 'one server'}.</span>}
    </p>}
    {!data && scopes.length > 1 && <p role="status">Checking merge activity across servers…</p>}
    <details className={styles.muted} style={{ fontSize: 11, margin: '4px 0' }}>
      <summary>Compare servers</summary>
      <p>{automatic ? 'Automatic selection' : 'Manual selection'}: {selectedGroup?.label}{selected?.replica ? ` · replica ${selected.replica}` : ''}. {automatic ? reason : ''}</p>
      {!automatic && <button onClick={() => onSelect(null)}>Return to automatic focus</button>}
      <div className={styles.replicaChoices}>{measurements.map(row => <button key={instanceKey(row.scope)} aria-label={`Inspect ${topology.groups.find(group => group.instances.some(scope => instanceKey(scope) === instanceKey(row.scope)))?.label}, ${row.scope.replica ? `replica ${row.scope.replica}` : `instance ${row.scope.host}`}`} onClick={() => onSelect(row.scope)}>{row.scope.host}{row.scope.replica ? ` · replica ${row.scope.replica}` : ''}</button>)}</div>
      <p>{topology.logical.database}.{topology.logical.table}{topology.route ? ` → ${topology.route.cluster} / ${topology.route.database}.${topology.route.table}` : ''}. Counts stay per instance; replica copies are not added as logical parts. Failed attempts are physical execution work.</p>
      {data && <p>Compared interval: ({data.start.toLocaleString()}, {data.end.toLocaleString()}]. {pinned !== null ? 'Topology is current; historical active-part counts are unavailable.' : 'Part counts are current; observed failure totals come from retained logs.'}</p>}
      <div style={{ overflowX: 'auto' }}><table><thead><tr><th>Storage group</th><th>Replica / server</th><th>Active parts</th><th>Busiest partition</th><th>Failed attempts</th></tr></thead><tbody>{measurements.map(row => <tr key={instanceKey(row.scope)}>
        <td>{topology.groups.find(group => group.instances.some(scope => instanceKey(scope) === instanceKey(row.scope)))?.label}</td><td>{row.scope.replica ?? 'Independent instance'} · {row.scope.host}</td><td>{row.parts === null ? 'Unavailable' : countLabel(row.parts)}</td>
        <td>{row.busiest ? <button className={styles.partitionLink} onClick={() => { onPartition(String(row.busiest!.partition_id)); onSelect(row.scope); }}>{String(row.busiest.partition_id)} · {num(row.busiest.parts)} parts →</button> : 'Unavailable'}</td><td>{row.failures ?? 'Unavailable'}</td>
      </tr>)}</tbody></table></div>
      {topology.groups.map(group => <p key={group.key}>{group.label}: {group.evidence}</p>)}
      {topology.issues.map((issue, index) => <p key={index}>{issue}</p>)}
    </details>
    {data?.errors.map((error, index) => <details className={styles.errorNotice} key={index}><summary>Comparison data unavailable</summary>{error}</details>)}
  </section>;
}
