import { useEffect, useMemo, useState } from 'react';
import { css } from '@emotion/css';
import { useClickHouseServices } from '../../providers/ClickHouseProvider';
import { useClusterStore } from '../../stores/clusterStore';
import { PermissionGate } from '../../components/shared/PermissionGate';
import { bytesLabel, countLabel } from '../part-lifecycle/model';
import { instanceKey, loadCatalog, logicalTables, resolveTopology, type Catalog, type Topology } from '../part-lifecycle/topology';
import { FlowScene } from './FlowScene';
import { GROUPS, num, selectInstances, selectPeers, summarize, type FlowScope } from './model';
import { useGroupParts, usePartFlow } from './usePartFlow';

const WINDOWS = [[15, '15 min'], [60, '1 hour'], [180, '3 hours'], [1440, '24 hours']] as const;
const page = css`
  flex: 1; overflow: auto; min-height: 0; padding: 12px 24px 32px; color: var(--text-primary); font-size: 13px;
  button, select { font: inherit; color: var(--text-primary); background: var(--bg-secondary); border: 1px solid var(--border-primary); border-radius: 5px; padding: 5px 10px; cursor: pointer; }
  button[aria-pressed='true'] { border-color: #417cdf; background: rgba(65,124,223,.12); }
  button:focus-visible, select:focus-visible { outline: 2px solid #417cdf; outline-offset: 2px; }
  .bar { display: flex; align-items: center; flex-wrap: wrap; gap: 8px; margin: 6px 0; }
  .muted { color: var(--text-muted); }
  .chip { text-align: left; padding: 6px 12px; line-height: 1.35; }
  .chip small { display: block; color: var(--text-muted); font-size: 11px; }
  .finding { font-size: 15px; font-weight: 500; padding: 10px 14px; border-left: 4px solid #278d81; background: var(--bg-secondary); margin: 10px 0 12px; }
  .finding.warn { border-color: #a87525; } .finding.bad { border-color: #c64c59; }
  .canvas { border: 1px solid var(--border-primary); border-radius: 8px; overflow-x: auto; padding: 10px 0; }
  .strip { display: flex; flex-wrap: wrap; gap: 10px 48px; padding: 14px 20px; border: 1px solid var(--border-primary); border-radius: 8px; margin-top: 12px; }
  .strip b { display: block; font-size: 24px; font-weight: 600; }
  .strip span { color: var(--text-muted); font-size: 12px; }
  .detail { margin-top: 12px; border: 1px solid var(--border-primary); border-radius: 8px; padding: 14px 18px; }
  .detail h3 { margin: 0 0 10px; font-size: 15px; }
  .detail table { width: 100%; border-collapse: collapse; font-size: 12px; }
  .detail th, .detail td { text-align: left; padding: 6px 8px; border-bottom: 1px solid var(--border-primary); }
  .detail th { color: var(--text-muted); font-weight: 500; }
  .err { color: #c64c59; overflow-wrap: anywhere; }
  .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
  .flow-card:hover .flow-card-frame, .flow-card:focus-visible .flow-card-frame { stroke: #417cdf; stroke-width: 2; }
`;

export default function PartFlow() {
  const services = useClickHouseServices();
  const cluster = useClusterStore(state => state.clusterName) ?? undefined;
  const [catalog, setCatalog] = useState<{ cluster?: string; catalog: Catalog | null; error: string | null } | null>(null);
  const [tableKey, setTableKey] = useState('');
  const [topology, setTopology] = useState<{ key: string; topology: Topology | null; error: string | null } | null>(null);
  const [scope, setScope] = useState<FlowScope>({ group: 'all', replica: null });
  const [minutes, setMinutes] = useState(60);
  const [revision, setRevision] = useState(0);
  const [selectedGroup, setSelectedGroup] = useState<number | null>(null);

  useEffect(() => {
    if (!services) return;
    let cancelled = false;
    loadCatalog(services.adapter, cluster).then(
      result => { if (!cancelled) setCatalog({ cluster, catalog: result, error: null }); },
      error => { if (!cancelled) setCatalog({ cluster, catalog: null, error: String(error) }); });
    return () => { cancelled = true; };
  }, [services, cluster]);
  // Distributed routing tables resolve to their MergeTree destination; list the MergeTree tables directly.
  const tables = useMemo(() => logicalTables((catalog?.catalog?.tables ?? []).filter(item => item.engine.includes('MergeTree'))), [catalog]);
  const logical = tables.find(item => item.key === tableKey) ?? tables[0] ?? null;

  useEffect(() => {
    if (!services || !logical || !catalog?.catalog) return;
    let cancelled = false;
    resolveTopology(services.adapter, logical, catalog.catalog, cluster).then(
      result => { if (!cancelled) setTopology({ key: logical.key, topology: result, error: null }); },
      error => { if (!cancelled) setTopology({ key: logical.key, topology: null, error: String(error) }); });
    return () => { cancelled = true; };
  }, [services, logical, catalog, cluster]);
  const resolved = topology?.key === logical?.key ? topology : null;
  const groups = useMemo(() => resolved?.topology?.groups ?? [], [resolved]);
  const instances = useMemo(() => selectInstances(groups, scope), [groups, scope]);
  const peers = useMemo(() => selectPeers(groups, instances), [groups, instances]);
  const { flow, loading } = usePartFlow(services?.adapter, instances, peers, minutes, revision);
  const groupParts = useGroupParts(services?.adapter, instances, selectedGroup, flow?.key ?? '');
  const summary = flow ? summarize(flow.data) : null;
  const focusedGroup = groups.find(group => group.key === scope.group);

  const finding = (() => {
    if (!flow || !summary) return null;
    const { limits } = flow.data;
    const per = (v: number | null) => ((v ?? 0) / Math.max(1, flow.data.minutes.length)).toFixed(1);
    const parts = [`+${(summary.addedPerMinute ?? 0).toFixed(1)}/min new parts`, `${per(summary.merges)} merges/min: ${per(summary.mergedParts)} → ${per(summary.merges)} parts (−${(summary.removedPerMinute ?? 0).toFixed(1)}/min)`];
    if (summary.dropped) parts.push(`${countLabel(summary.dropped)} parts dropped`);
    if (summary.failedMerges) parts.push(`${countLabel(summary.failedMerges)} failed merges`);
    if (summary.delayed || summary.rejected) parts.push(`${countLabel(summary.delayed ?? 0)} delayed · ${countLabel(summary.rejected ?? 0)} rejected inserts`);
    if (limits) parts.push(`busiest partition ${countLabel(limits.total)} active parts (parts_to_delay_insert ${countLabel(limits.delay)})`);
    const level = summary.failedMerges || summary.rejected || (limits && limits.total >= limits.delay) ? 'bad' : summary.delayed || (limits && limits.total >= limits.delay * .7) ? 'warn' : '';
    return { level, text: parts.join(' · ') };
  })();

  return <div className={page}>
    <div className="bar">
      <label>Table <select aria-label="Table" value={logical?.key ?? ''} onChange={event => { setTableKey(event.target.value); setScope({ group: 'all', replica: null }); setSelectedGroup(null); }} disabled={!tables.length}>
        {!tables.length && <option>{catalog ? 'No MergeTree tables' : 'Loading tables…'}</option>}
        {tables.map(item => <option key={item.key} value={item.key}>{item.database}.{item.table}</option>)}
      </select></label>
      <span style={{ marginLeft: 12 }}>Window</span>
      {WINDOWS.map(([value, label]) => <button key={value} aria-pressed={minutes === value} onClick={() => setMinutes(value)}>{label}</button>)}
      <span className="muted" title="part_log is written in batches; ending 15 s back keeps it complete">ending 15 s ago</span>
      <button onClick={() => setRevision(value => value + 1)} disabled={loading}>Refresh</button>
      {flow && <span className="muted">{flow.start.toLocaleString()} → {flow.end.toLocaleTimeString()} · every chart, count and arrow uses this interval</span>}
    </div>

    {groups.length > 0 && <div className="bar">
      <span className="muted" style={{ width: 52 }}>Scope</span>
      <button className="chip" aria-pressed={scope.group === 'all'} onClick={() => setScope({ group: 'all', replica: null })}>All {groups.length > 1 ? `${groups.length} shards` : 'instances'}<small>{groups.some(g => g.instances.length > 1) ? 'one replica per shard' : 'every instance'}</small></button>
      {groups.length > 1 && groups.map(group => <button key={group.key} className="chip" aria-pressed={scope.group === group.key} onClick={() => setScope({ group: group.key, replica: null })}>{group.label}<small>{group.instances.length} {group.instances.length === 1 ? 'instance' : 'replicas'}</small></button>)}
      {focusedGroup && focusedGroup.instances.length > 1 && <>
        <span className="muted" style={{ marginLeft: 12 }}>Replica</span>
        {focusedGroup.instances.map(instance => <button key={instanceKey(instance)} aria-pressed={instanceKey(instances[0]) === instanceKey(instance)} onClick={() => setScope({ group: focusedGroup.key, replica: instanceKey(instance) })}>{instance.replica ?? instance.host}</button>)}
      </>}
      <span className="muted">{instances.map(instance => instance.host).join(', ')}</span>
    </div>}

    {catalog?.error && <PermissionGate error={catalog.error} title="Tables" />}
    {resolved?.error && <PermissionGate error={resolved.error} title="Table topology" />}
    {resolved?.topology?.unsupported && <p className="muted">{resolved.topology.unsupported}</p>}
    {(!catalog || (logical && !resolved) || (loading && !flow)) && <p role="status" className="muted">Loading part activity…</p>}

    {flow && <>
      {finding && <div className={`finding ${finding.level}`}>{finding.text}</div>}
      {Object.entries(flow.data.errors).map(([name, error]) => <details key={name} className="err"><summary>{name} unavailable</summary>{error}</details>)}
      <div className="canvas"><FlowScene flow={flow} selectedGroup={selectedGroup} onSelectGroup={setSelectedGroup} /></div>
      {selectedGroup !== null && <section className="detail" aria-label={`${GROUPS[selectedGroup]} details`}>
        <h3>{GROUPS[selectedGroup]} · details</h3>
        <div className="strip" style={{ marginTop: 0, border: 'none', padding: '0 0 10px' }}>
          <div><b>{flow.data.current ? countLabel(flow.data.current[selectedGroup].parts) : '—'}</b><span>active parts now</span></div>
          <div><b>{flow.data.current ? bytesLabel(flow.data.current[selectedGroup].bytes) : '—'}</b><span>bytes on disk</span></div>
          <div><b>{countLabel((flow.data.transitions ?? []).filter(t => t.to === selectedGroup && t.from >= 0).reduce((sum, t) => sum + t.merges, 0))}</b><span>merges into this group</span></div>
          <div><b>{countLabel((flow.data.transitions ?? []).filter(t => t.from === selectedGroup).reduce((sum, t) => sum + t.merges, 0))}</b><span>merges from this group</span></div>
        </div>
        {(flow.data.transitions ?? []).filter(t => t.from === selectedGroup && t.failed > 0).map((t, i) =>
          <p key={i} className="err"><b>{countLabel(t.failed)} failed merges</b>{t.firstFailedMs ? ` since ${new Date(t.firstFailedMs).toLocaleTimeString()}` : ''}: <span className="mono">{t.exception}</span></p>)}
        {!groupParts ? <p className="muted">Loading largest parts…</p> : groupParts.error ? <p className="err">{groupParts.error}</p> :
          <table><thead><tr><th>Largest active parts</th><th>Host</th><th>Partition</th><th>Size</th><th>Rows</th><th>Level</th><th>Modified</th></tr></thead>
            <tbody>{(groupParts.rows ?? []).map(row => <tr key={`${row.host}-${row.name}`}><td className="mono">{String(row.name)}</td><td>{String(row.host)}</td><td>{String(row.partition_id)}</td><td>{bytesLabel(num(row.bytes))}</td><td>{countLabel(num(row.rows))}</td><td>{num(row.level)}</td><td>{new Date(num(row.modified_ms)).toLocaleString()}</td></tr>)}
              {!groupParts.rows?.length && <tr><td colSpan={7} className="muted">No active parts in this group</td></tr>}</tbody></table>}
      </section>}
      <div className="strip">
        <div><b style={{ color: '#278d81' }}>−{(summary?.removedPerMinute ?? 0).toFixed(1)}</b><span>active parts / min from merges (MergeParts: merged_from → 1)</span></div>
        <div><b style={{ color: summary?.failedMerges ? '#c64c59' : undefined }}>{summary?.failedMerges === null ? '—' : countLabel(summary?.failedMerges ?? 0)}</b><span>failed merges</span></div>
        <div><b>{flow.data.merging ? countLabel(flow.data.merging.running) : '—'}</b><span>merges running now</span></div>
        <div><b style={{ color: flow.data.merging && flow.data.merging.poolTask >= flow.data.merging.poolSize ? '#a87525' : undefined }}>{flow.data.merging ? `${countLabel(flow.data.merging.poolTask)}/${countLabel(flow.data.merging.poolSize)}` : '—'}</b><span>merge pool in use{flow.data.merging ? ` · busiest server ${flow.data.merging.poolHost}` : ''}</span></div>
      </div>
      <p className="muted" style={{ fontSize: 11 }}>Active parts: system.parts now; earlier minutes estimated back using part_log. Size groups: L0 = level 0, others by bytes_on_disk. All shards: one replica per shard, because replicas hold copies. Limits: parts_to_delay_insert / parts_to_throw_insert from the table settings or server default, per partition on each replica. Inserts and SELECT: query_log on the same servers.</p>
    </>}
  </div>;
}
