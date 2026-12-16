import { useMemo, useState } from 'react';
import { css } from '@emotion/css';
import { GROUPS, groupMerges, instanceKey, logicalTables, num, selectInstances, selectPeers, sharedHostPrefix, snapshotHostParts, snapshotPartitions, snapshotGroupParts, type FlowScope, type LoadStep, type PartsValue, type PartFlowScope, type TableRow } from '@tracehouse/core';
import { useClickHouseServices } from '../../providers/ClickHouseProvider';
import { useClusterStore } from '../../stores/clusterStore';
import { usePartFlow, usePartFlowCatalog, usePartFlowTables, usePartFlowTopology } from '../../hooks/usePartFlow';
import { PermissionGate } from '../shared/PermissionGate';
import { segmentsStyle } from '../timeline/TimeTravelSegments.styles';
import { FlowScene } from './FlowScene';
import { TablesOverview } from './TablesOverview';
import { FlowLoading } from './FlowLoading';
import { PartitionPicker } from './PartitionPicker';
import { bytesLabel, countLabel } from './format';

const VALUES: [PartsValue, string, string][] = [['avg', 'Avg', 'time-weighted average active parts per minute'], ['max', 'Max', 'highest active parts in each minute'], ['min', 'Min', 'lowest active parts in each minute']];
const WINDOWS = [[15, '15 min'], [60, '1 hour'], [180, '3 hours'], [1440, '24 hours']] as const;
const page = css`
  flex: 1; overflow: auto; min-height: 0; color: var(--text-primary); font-size: 13px;
  .pf-header { padding: 12px 16px 10px; border-bottom: 1px solid var(--border-primary); background: var(--bg-secondary); }
  .pf-body { padding: 16px 16px 32px; }
  > .bar > button, > .bar select, .detail button { font: inherit; color: var(--text-primary); background: var(--bg-secondary); border: 1px solid var(--border-primary); border-radius: 5px; padding: 5px 10px; cursor: pointer; }
  > .bar > button[aria-pressed='true'] { border-color: #417cdf; background: rgba(65,124,223,.12); }
  button:focus-visible, select:focus-visible { outline: 2px solid #417cdf; outline-offset: 2px; }
  .bar { display: flex; align-items: center; flex-wrap: wrap; gap: 8px; margin: 6px 0; }
  .muted { color: var(--text-muted); }
  .chip { text-align: left; padding: 6px 12px; line-height: 1.35; }
  .chip small { display: block; color: var(--text-muted); font-size: 11px; }
  .finding { font-size: 15px; font-weight: 500; padding: 10px 14px; border-left: 4px solid #278d81; background: var(--bg-secondary); margin: 10px 0 12px; }
  .finding.warn { border-color: #a87525; } .finding.bad { border-color: #c64c59; }
  .canvas { border: 1px solid var(--border-primary); border-radius: 10px; background: var(--bg-secondary); box-shadow: 0 1px 3px rgba(0,0,0,.2); overflow-x: auto; padding: 12px 0 4px; }
  .scope-summary { margin: -12px 0 8px; padding: 9px 20px; display: flex; gap: 18px; font-size: 12px; border-bottom: 1px solid var(--border-secondary); background: var(--bg-tertiary, var(--bg-card)); border-radius: 10px 10px 0 0; }
  .scope-summary .k { color: var(--text-muted); margin-right: 6px; }
  .strip { display: flex; flex-wrap: wrap; gap: 10px 48px; padding: 14px 20px; border: 1px solid var(--border-primary); border-radius: 8px; margin-top: 12px; }
  .strip b { display: block; font-size: 24px; font-weight: 600; }
  .strip span { color: var(--text-muted); font-size: 12px; }
  .detail { margin-top: 12px; border: 1px solid var(--border-primary); border-radius: 10px; background: var(--bg-secondary); box-shadow: 0 1px 3px rgba(0,0,0,.2); padding: 14px 18px; }
  .detail h3 { margin: 0 0 10px; font-size: 15px; }
  .detail table { width: 100%; border-collapse: collapse; font-size: 12px; }
  .detail th, .detail td { text-align: left; padding: 6px 8px; border-bottom: 1px solid var(--border-primary); }
  .detail th { color: var(--text-muted); font-weight: 500; }
  .err { color: #c64c59; overflow-wrap: anywhere; }
  .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
  .head { gap: 12px; } .head h2 { margin: 0; font-size: 18px; font-weight: 600; color: var(--text-primary); } .head .grow { flex: 1; }
  .title-row { min-height: 44px; margin: 0 0 8px; } .toolbar { margin: 0; }
  .head > .back { border: none; background: none; padding: 0; color: #417cdf; font-size: 13px; } .head > .back:hover { text-decoration: underline; }
  .scope-box { display: inline-flex; align-items: center; flex-wrap: wrap; gap: 4px; padding: 3px; border: 1px solid var(--border-primary); border-radius: 8px; background: var(--bg-card); }
  .scope-box .sep { width: 1px; align-self: stretch; margin: 2px 4px; background: var(--border-primary); }
  .card { border: 1px solid var(--border-primary); border-radius: 10px; background: var(--bg-secondary); box-shadow: 0 1px 3px rgba(0,0,0,.2); overflow: hidden; }
  .tables table { width: 100%; border-collapse: collapse; }
  .tables th { text-align: left; padding: 12px 14px 8px; border-bottom: 1px solid var(--border-primary); font-size: 10.5px; font-weight: 600; letter-spacing: 1.1px; color: var(--text-muted); white-space: nowrap; }
  .tables td { text-align: left; padding: 9px 14px; border-bottom: 1px solid var(--border-primary); white-space: nowrap; font-variant-numeric: tabular-nums; }
  .tables tr:last-child td { border-bottom: none; }
  .tables .num { text-align: right; }
  .tables tr.open { cursor: pointer; }
  .tables tr.open:hover td { background: rgba(65,124,223,.06); }
  .tables .link { color: #417cdf; } .tables tr.open:hover .link { text-decoration: underline; }
  .tables .muted { color: var(--text-muted); opacity: .8; }
  .gauge { display: inline-flex; align-items: center; gap: 10px; }
  .gauge .track { position: relative; height: 6px; border-radius: 3px; background: var(--bg-tertiary); }
  .gauge .fill { position: absolute; left: 0; top: 0; height: 6px; border-radius: 3px; }
  .gauge .tick { position: absolute; top: -4px; width: 2px; height: 14px; border-radius: 1px; }
  .dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 10px; vertical-align: 1px; }
`;

export default function PartFlow() {
  const services = useClickHouseServices();
  const cluster = useClusterStore(state => state.clusterName) ?? undefined;
  const service = services?.partFlowService;
  const [tableKey, setTableKey] = useState<string | null>(null);
  const [scope, setScope] = useState<FlowScope>({ group: 'all', replica: null, partition: null });
  const [minutes, setMinutes] = useState(60);
  const [value, setValue] = useState<PartsValue>('avg');
  const [revision, setRevision] = useState(0);
  const [selectedGroup, setSelectedGroup] = useState<number | null>(null);

  const catalog = usePartFlowCatalog(service, cluster);
  // Distributed routing tables resolve to their MergeTree destination; list the MergeTree tables directly.
  const tables = useMemo(() => logicalTables((catalog?.value?.tables ?? []).filter(item => item.engine.includes('MergeTree'))), [catalog]);
  const logical = tables.find(item => item.key === tableKey) ?? null;
  const overview = usePartFlowTables(service, cluster, minutes, revision);
  const resolved = usePartFlowTopology(service, logical, catalog?.value ?? null, cluster);
  const groups = useMemo(() => resolved?.value?.groups ?? [], [resolved]);
  const instances = useMemo(() => selectInstances(groups, scope), [groups, scope]);
  const peers = useMemo(() => selectPeers(groups, instances), [groups, instances]);
  const limitsOn = useMemo(() => scope.replica ? instances : peers.flat(), [scope.replica, instances, peers]);
  const { flow, snapshot, loading, steps } = usePartFlow(service, groups, logical ? instances : [], peers, limitsOn, minutes, revision);
  const hostParts = useMemo(() => snapshot ? { value: snapshotHostParts(snapshot) } : null, [snapshot]);
  const partitionList = useMemo(() => snapshot ? { value: snapshotPartitions(snapshot, limitsOn), error: snapshot.errors['Active parts'] ?? null } : null, [snapshot, limitsOn]);
  const groupParts = useMemo(() => snapshot && selectedGroup !== null ? { value: snapshotGroupParts(snapshot, instances, selectedGroup), error: snapshot.errors['Active parts'] ?? null } : null, [snapshot, instances, selectedGroup]);
  const focusedGroup = groups.find(group => group.key === scope.group);

  const step = (label: string, detail: string, done: boolean, failed = false): LoadStep => ({ label, detail, state: failed ? 'error' : done ? 'done' : 'running', ms: null });
  const catalogStep = step('Tables', 'tables, replicas, clusters', !!catalog, !!catalog?.error);
  const loadSteps: LoadStep[] | null = !logical
    ? (!catalog || !overview ? [catalogStep, step('MergeTree tables', 'parts, part_log, query_log, merge_tree_settings', !!overview, !!overview?.error)] : null)
    : (!catalog || !resolved || (loading && !flow) ? [catalogStep, step('Table topology', 'clusters, replicas', !!resolved, !!resolved?.error),
        ...steps.map(item => resolved ? item : { ...item, state: 'pending' as const })] : null);
  const hosts = instances.map(instance => instance.host).join(', ');
  const scopeHint = `${hosts} · ${scope.partition ? `partition_id ${scope.partition}` : 'all partitions'}`;
  const scopeItems: [string, string, boolean?][] = [
    ...(scope.group === 'all'
      ? [['Shards', String(groups.length)], ['Replica', 'one per shard']] as [string, string][]
      : [['Shard', instances[0]?.shard !== undefined ? String(instances[0].shard) : (focusedGroup?.label ?? '')], ['Replica', instances[0]?.host ?? '', true]] as [string, string, boolean][]),
    ['partition_id', scope.partition ?? 'all', !!scope.partition],
  ];
  const limitAppliesToHistory = instances.length === 1 && !!scope.partition && flow?.data.limits?.host === instances[0].host;

  const range = logical ? flow : overview?.value ?? null;
  // Replica names without the prefix all hosts share; the full name is in the hover.
  const prefix = sharedHostPrefix(groups.flatMap(group => group.instances.map(instance => instance.host)));
  const scopeControls = logical && groups.length > 0 ? (() => {
      const parts = (host: string) => { const count = hostParts?.value?.get(host); return count === undefined ? '' : `${countLabel(count)} active parts`; };
      const counted = new Set(instances.map(instanceKey));
      const replicas = scope.group === 'all' ? groups.flatMap(group => group.instances) : focusedGroup?.instances ?? [];
      const pickReplica = (instance: PartFlowScope) => { const group = groups.find(item => item.instances.some(other => instanceKey(other) === instanceKey(instance))); if (group) setScope({ group: group.key, replica: instanceKey(instance), partition: scope.partition }); };
      const options = partitionList?.value ?? [];
      const shown = scope.partition && !options.some(p => p.partition === scope.partition) ? [...options, { partition: scope.partition, parts: 0, host: '' }] : options;
      return <div className="scope-box">
        {groups.length > 1 && <div className={segmentsStyle} role="group" aria-label="Shard">
          <button aria-pressed={scope.group === 'all'} title="one replica per shard" onClick={() => setScope({ group: 'all', replica: null, partition: scope.partition })}>All shards</button>
          {groups.map(group => <button key={group.key} aria-pressed={scope.group === group.key} title={parts(group.instances[0].host)} onClick={() => setScope({ group: group.key, replica: null, partition: scope.partition })}>{group.label}</button>)}
        </div>}
        {replicas.length > 1 && <><span className="sep" /><div className={segmentsStyle} role="group" aria-label="Replica">
          {replicas.map(instance => <button key={instanceKey(instance)} aria-pressed={counted.has(instanceKey(instance))} title={`${instance.host}${parts(instance.host) ? ` · ${parts(instance.host)}` : ''}${counted.has(instanceKey(instance)) ? ' · counted' : ''}`} onClick={() => pickReplica(instance)}>{instance.host.slice(prefix.length) || instance.host}</button>)}
        </div></>}
        {partitionList?.error && <><span className="sep" /><span className="err" title={partitionList.error}>partitions: query failed</span></>}
        {shown.length > 0 && <><span className="sep" /><PartitionPicker options={shown} value={scope.partition ?? null} onChange={partition => setScope({ ...scope, partition })} /></>}
      </div>;
  })() : null;
  const openTable = (key: string | null) => { setTableKey(key); setScope({ group: 'all', replica: null, partition: null }); setSelectedGroup(null); };

  const tableFor = (row: TableRow) => tables.find(item => item.database === row.database && item.table === row.table);


  return <div className={page}>
    <header className="pf-header">
    <div className="bar head title-row">
      {logical ? <><button className="back" onClick={() => openTable(null)}>← All tables</button><h2>{logical.database}.{logical.table}</h2></> : <h2>All tables</h2>}
      <span className="grow" />
    </div>
    <div className="bar head toolbar">
      {scopeControls}
      <span className="grow" />
      {logical && <div className="scope-box"><div className={segmentsStyle} role="group" aria-label="Active parts per minute">
        {VALUES.map(([key, label, hint]) => <button key={key} aria-pressed={value === key} title={hint} onClick={() => setValue(key)}>{label}</button>)}
      </div></div>}
      <div className="scope-box" title={range ? `${range.start.toLocaleString()} → ${range.end.toLocaleTimeString()} · ends 15 s ago: part_log is written in batches` : undefined}>
        <div className={segmentsStyle} role="group" aria-label="Window">
          {WINDOWS.map(([value, label]) => <button key={value} aria-pressed={minutes === value} onClick={() => setMinutes(value)}>{label}</button>)}
        </div>
        <span className="sep" />
        <div className={segmentsStyle}><button onClick={() => setRevision(value => value + 1)} disabled={logical ? loading : !overview} title="Refresh">↻</button></div>
      </div>
    </div>
    </header>
    <div className="pf-body">


    {catalog?.error && <PermissionGate error={catalog.error} title="Tables" />}
    {resolved?.error && <PermissionGate error={resolved.error} title="Table topology" />}
    {resolved?.value?.unsupported && <p className="muted">{resolved.value.unsupported}</p>}
    {loadSteps && !catalog?.error && !resolved?.error && !overview?.error && <FlowLoading key={logical?.key ?? 'tables'} title={logical ? `Loading ${logical.database}.${logical.table}` : 'Loading MergeTree tables'} steps={loadSteps} />}
    {!logical && (overview?.error ? <PermissionGate error={overview.error} title="Tables" /> : !overview ? null :
      <TablesOverview rows={overview.value?.rows ?? []} minutes={minutes} canOpen={row => !!tableFor(row)} onOpen={row => openTable(tableFor(row)!.key)} />)}

    {logical && flow && <>
      {Object.entries(flow.data.errors).map(([name, error]) => <details key={name} className="err"><summary>{name} unavailable</summary>{error}</details>)}
      <div className="canvas">
        <div className="scope-summary" aria-label="Chart scope" title={`Counted: ${hosts}\nInsert limits: per partition, every replica of the shards${scope.replica ? ' (selected replica only)' : ''}\nFailed merges, INSERT, SELECT: every replica of the shards`}>
          {scopeItems.map(([key, text, mono]) => <span key={key}><span className="k">{key}</span><span className={mono ? 'mono' : undefined}>{text}</span></span>)}
        </div>
        <FlowScene flow={flow} value={value} selectedGroup={selectedGroup} onSelectGroup={setSelectedGroup} partition={scope.partition} scopeHint={scopeHint} limitAppliesToHistory={limitAppliesToHistory} />
      </div>
      {selectedGroup !== null && (() => { const merges = groupMerges(flow.data.transitions, selectedGroup); return <section className="detail" aria-label={`${GROUPS[selectedGroup]} details`}>
        <h3>{GROUPS[selectedGroup]} · details</h3>
        <div className="strip" style={{ marginTop: 0, border: 'none', padding: '0 0 10px' }}>
          <div><b>{flow.data.current ? countLabel(flow.data.current[selectedGroup].parts) : '—'}</b><span>active parts now</span></div>
          <div><b>{flow.data.current ? bytesLabel(flow.data.current[selectedGroup].bytes) : '—'}</b><span>bytes on disk</span></div>
          <div><b>{countLabel(merges.into)}</b><span>merges into this group</span></div>
          <div><b>{countLabel(merges.from)}</b><span>merges from this group</span></div>
        </div>
        {merges.failed.map((t, i) =>
          <p key={i} className="err" title={t.exception}><b>{countLabel(t.failed)} failed merge{t.failed === 1 ? '' : 's'}</b>{t.firstFailedMs ? ` since ${new Date(t.firstFailedMs).toLocaleTimeString()}` : ''} · <span className="mono">{t.errorName}</span></p>)}
        {!groupParts ? <p className="muted">Loading largest parts…</p> : groupParts.error ? <p className="err">{groupParts.error}</p> :
          <table><thead><tr><th>Largest active parts</th><th>Host</th><th>Partition</th><th>Size</th><th>Rows</th><th>Level</th><th>Modified</th></tr></thead>
            <tbody>{(groupParts.value ?? []).map(row => <tr key={`${row.host}-${row.name}`}><td className="mono">{String(row.name)}</td><td>{String(row.host)}</td><td>{String(row.partition_id)}</td><td>{bytesLabel(num(row.bytes))}</td><td>{countLabel(num(row.rows))}</td><td>{num(row.level)}</td><td>{new Date(num(row.modified_ms)).toLocaleString()}</td></tr>)}
              {!groupParts.value?.length && <tr><td colSpan={7} className="muted">No active parts in this group</td></tr>}</tbody></table>}
      </section>; })()}
    </>}
    </div>
  </div>;
}
