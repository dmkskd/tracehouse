import { useEffect, useMemo, useState } from 'react';
import { css } from '@emotion/css';
import { useClickHouseServices } from '../../providers/ClickHouseProvider';
import { useClusterStore } from '../../stores/clusterStore';
import { PermissionGate } from '../../components/shared/PermissionGate';
import { bytesLabel, countLabel } from '../part-lifecycle/model';
import { instanceKey, loadCatalog, logicalTables, resolveTopology, type Catalog, type Topology } from '../part-lifecycle/topology';
import { FlowScene } from './FlowScene';
import { GROUPS, num, selectInstances, selectPeers, summarize, type FlowScope, type TableRow } from './model';
import { useGroupParts, useHostParts, usePartFlow, useTables } from './usePartFlow';
import { TablesOverview } from './TablesOverview';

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
  .crumbs { font-size: 15px; } .crumbs > button:not(.pill) { border: none; background: none; padding: 0; color: #417cdf; }
  .crumbs > button:not(.pill):hover { text-decoration: underline; }
  .crumbs .pill { font-size: 12px; padding: 3px 9px; border-radius: 12px; } 
  .crumbs select { font-size: 12px; padding: 3px 6px; }
  .tables table { border-collapse: collapse; }
  .tables table { width: 100%; }
  .tables th, .tables td { text-align: left; padding: 7px 10px; border-bottom: 1px solid var(--border-primary); }
  .tables th { color: var(--text-muted); font-weight: 500; font-size: 12px; }
  .tables .num { text-align: right; font-variant-numeric: tabular-nums; }
  .tables tr.open { cursor: pointer; }
  .tables tr.open:hover { background: rgba(65,124,223,.08); }
  .tables .link { color: #417cdf; } .tables tr.open:hover .link { text-decoration: underline; }
  .dot { display: inline-block; width: 9px; height: 9px; border-radius: 50%; margin-right: 8px; }
  .flow-card:hover .flow-card-frame, .flow-card:focus-visible .flow-card-frame { stroke: #417cdf; stroke-width: 2; }
`;

export default function PartFlow() {
  const services = useClickHouseServices();
  const cluster = useClusterStore(state => state.clusterName) ?? undefined;
  const [catalog, setCatalog] = useState<{ cluster?: string; catalog: Catalog | null; error: string | null } | null>(null);
  const [tableKey, setTableKey] = useState<string | null>(null);
  const [topology, setTopology] = useState<{ key: string; topology: Topology | null; error: string | null } | null>(null);
  const [scope, setScope] = useState<FlowScope>({ group: 'all', replica: null, partition: null });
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
  const logical = tables.find(item => item.key === tableKey) ?? null;
  const overview = useTables(services?.adapter, cluster, minutes, revision);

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
  const limitsOn = useMemo(() => scope.replica ? instances : peers.flat(), [scope.replica, instances, peers]);
  const allInstances = useMemo(() => groups.flatMap(group => group.instances), [groups]);
  const hostParts = useHostParts(services?.adapter, logical ? allInstances : [], revision);
  const { flow, loading } = usePartFlow(services?.adapter, logical ? instances : [], peers, limitsOn, minutes, revision);
  const groupParts = useGroupParts(services?.adapter, instances, selectedGroup, flow?.key ?? '');
  const summary = flow ? summarize(flow.data) : null;
  const focusedGroup = groups.find(group => group.key === scope.group);

  const openTable = (key: string | null) => { setTableKey(key); setScope({ group: 'all', replica: null, partition: null }); setSelectedGroup(null); };
  // A partition's limits belong to one replica: opening it also picks that replica and its shard.
  const openPartition = (host: string, partition: string) => {
    const group = groups.find(item => item.instances.some(instance => instance.host === host));
    const instance = group?.instances.find(item => item.host === host);
    if (group && instance) { setScope({ group: group.key, replica: instanceKey(instance), partition }); setSelectedGroup(null); }
  };
  const tableFor = (row: TableRow) => tables.find(item => item.database === row.database && item.table === row.table);

  const finding = (() => {
    if (!flow || !summary) return null;
    const { limits } = flow.data;
    const per = (v: number | null) => ((v ?? 0) / Math.max(1, flow.data.minutes.length)).toFixed(1);
    const parts = [`+${(summary.addedPerMinute ?? 0).toFixed(1)}/min new parts`, `${per(summary.merges)} merges/min: ${per(summary.mergedParts)} → ${per(summary.merges)} parts (−${(summary.removedPerMinute ?? 0).toFixed(1)}/min)`];
    if (summary.dropped) parts.push(`${countLabel(summary.dropped)} parts dropped`);
    if (summary.failedMerges) parts.push(`${countLabel(summary.failedMerges)} failed merges`);
    if (summary.delayed || summary.rejected) parts.push(`${countLabel(summary.delayed ?? 0)} delayed · ${countLabel(summary.rejected ?? 0)} rejected inserts`);
    if (limits) parts.push(`max ${countLabel(limits.total)} active parts per partition (parts_to_delay_insert ${countLabel(limits.delay)})`);
    const level = summary.failedMerges || summary.rejected || (limits && limits.total >= limits.delay) ? 'bad' : summary.delayed || (limits && limits.total >= limits.delay * .7) ? 'warn' : '';
    return { level, text: parts.join(' · ') };
  })();

  return <div className={page}>
    <div className="bar">
      <span>Window</span>
      {WINDOWS.map(([value, label]) => <button key={value} aria-pressed={minutes === value} onClick={() => setMinutes(value)}>{label}</button>)}
      <span className="muted" title="part_log is written in batches; ending 15 s back keeps it complete">ending 15 s ago</span>
      <button onClick={() => setRevision(value => value + 1)} disabled={logical ? loading : !overview}>Refresh</button>
      {logical && flow && <span className="muted">{flow.start.toLocaleString()} → {flow.end.toLocaleTimeString()}</span>}
      {!logical && overview?.value && <span className="muted">{overview.value.start.toLocaleString()} → {overview.value.end.toLocaleTimeString()}</span>}
    </div>

    <div className="bar crumbs">
      {logical ? <button onClick={() => openTable(null)}>All tables</button> : <span>All tables</span>}
      {logical && <><span className="muted">›</span>{scope.group === 'all' ? <span>{logical.database}.{logical.table}</span> : <button onClick={() => setScope({ group: 'all', replica: null, partition: null })}>{logical.database}.{logical.table}</button>}</>}
      {logical && scope.group === 'all' && groups.length > 1 && <><span className="muted">›</span><span>All shards</span></>}
      {focusedGroup && groups.length > 1 && <><span className="muted">›</span>{scope.replica || scope.partition ? <button onClick={() => setScope({ group: focusedGroup.key, replica: null, partition: null })}>{focusedGroup.label}</button> : <span>{focusedGroup.label}</span>}</>}
      {scope.replica && instances[0] && <><span className="muted">›</span>{scope.partition ? <button onClick={() => setScope({ ...scope, partition: null })}>{instances[0].host}</button> : <span>{instances[0].host}</span>}</>}
      {scope.partition && <><span className="muted">›</span><span>partition <span className="mono">{scope.partition}</span></span></>}
      {logical && !scope.replica && (() => {
        const shardLevel = scope.group === 'all' && groups.length > 1;
        const group = focusedGroup ?? groups[0];
        const options = shardLevel ? groups.map(item => ({ key: item.key, label: item.label, host: item.instances[0].host, pick: () => setScope({ group: item.key, replica: null, partition: null }) }))
          : (group?.instances.length ?? 0) > 1 ? group.instances.map(instance => ({ key: instanceKey(instance), label: instance.host, host: instance.host, pick: () => setScope({ group: group.key, replica: instanceKey(instance), partition: null }) })) : [];
        return options.length > 0 && <><span className="muted">›</span>{options.map(option => { const count = hostParts?.value?.get(option.host);
          return <button key={option.key} className="pill" onClick={option.pick} title="active parts">{option.label} <b>{count === undefined ? '…' : countLabel(count)}</b></button>; })}</>;
      })()}
      {logical && !scope.partition && flow?.data.partitions && flow.data.partitions.length > 0 && <>{scope.replica && <span className="muted">›</span>}
        <select aria-label="Partition" value="" onChange={event => { const p = flow.data.partitions![Number(event.target.value)]; if (p) openPartition(p.host, p.partition); }}>
          <option value="">Partition…</option>
          {flow.data.partitions.map((p, i) => <option key={`${p.host}-${p.partition}`} value={i}>{p.partition}{scope.replica ? '' : ` · ${p.host}`} · {countLabel(p.total)} active parts</option>)}
        </select></>}
    </div>


    {catalog?.error && <PermissionGate error={catalog.error} title="Tables" />}
    {resolved?.error && <PermissionGate error={resolved.error} title="Table topology" />}
    {resolved?.topology?.unsupported && <p className="muted">{resolved.topology.unsupported}</p>}
    {!logical && (overview?.error ? <PermissionGate error={overview.error} title="Tables" /> : !overview ? <p role="status" className="muted">Loading tables…</p> :
      <TablesOverview rows={overview.value?.rows ?? []} minutes={minutes} canOpen={row => !!tableFor(row)} onOpen={row => openTable(tableFor(row)!.key)} />)}
    {logical && (!catalog || !resolved || (loading && !flow)) && <p role="status" className="muted">Loading part activity…</p>}

    {logical && flow && <>
      {finding && <div className={`finding ${finding.level}`}>{finding.text}</div>}
      {Object.entries(flow.data.errors).map(([name, error]) => <details key={name} className="err"><summary>{name} unavailable</summary>{error}</details>)}
      <div className="canvas"><FlowScene flow={flow} selectedGroup={selectedGroup} onSelectGroup={setSelectedGroup} partition={scope.partition} /></div>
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
        <div><b style={{ color: flow.data.merging && flow.data.merging.poolTask >= flow.data.merging.poolSize ? '#a87525' : undefined }}>{flow.data.merging ? `${countLabel(flow.data.merging.poolTask)}/${countLabel(flow.data.merging.poolSize)}` : '—'}</b><span>merge pool in use{flow.data.merging ? ` · max on ${flow.data.merging.poolHost}` : ''}</span></div>
      </div>
      <p className="muted" style={{ fontSize: 11 }}>Active parts: system.parts now; earlier minutes estimated back using part_log. Size groups: L0 = level 0, others by bytes_on_disk. All shards: one replica per shard, because replicas hold copies. Limits: parts_to_delay_insert / parts_to_throw_insert from the table settings or server default, per partition on each replica. Inserts and SELECT: query_log on the same servers.</p>
    </>}
  </div>;
}
