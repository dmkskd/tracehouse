import { useEffect, useMemo, useRef, useState } from 'react';
import { css } from '@emotion/css';
import { Link, useLocation } from 'react-router-dom';
import { DEFAULT_FLOW_WINDOW, GROUPS, flowColumns, flowWindow, groupMerges, instanceKey, limitsMatchHistory, logicalTables, mergeOfPart, mergesAtSummary, num, selectInstances, selectLimitInstances, selectPeers, sharedHostPrefix, snapshotLoad, type FlowScope, type GroupPartSort, type HostLoad, type LoadStep, type PartsValue, type PartFlowScope, type TableRow } from '@tracehouse/core';
import { useClickHouseServices } from '../../providers/ClickHouseProvider';
import { useClusterStore } from '../../stores/clusterStore';
import { useUrlState } from '../../hooks/useUrlState';
import { useReturnToOrigin } from '../../hooks/useReturnToOrigin';
import { BackLink } from '../common/BackLink';
import { defineShareSchema } from '../../share/shareSchema';
import { useGroupPartsAt, useLargestParts, useMergesAt, usePartFlow, usePartFlowCatalog, usePartFlowTables, usePartFlowTopology } from '../../hooks/usePartFlow';
import { PermissionGate } from '../shared/PermissionGate';
import { useCapabilityCheck } from '../shared/RequiresCapability';
import { segmentsStyle } from '../timeline/TimeTravelSegments.styles';
import { COLOURS, FlowScene, type BlockSelection } from './FlowScene';
import { LoadBar, TablesOverview } from './TablesOverview';
import { FlowLoading } from './FlowLoading';
import { PartitionPicker } from './PartitionPicker';
import { PartHover, type HoverPart } from './PartHover';
import { WindowPicker } from './WindowPicker';
import { MergeStatusCell } from './MergeStatusCell';
import { bytesLabel, clock, columnTimeLabel, countLabel, durationLabel, timeOn } from './format';
import { mergeDetailUrl, mergesUrl } from './links';

const VALUES: [PartsValue, string, string][] = [['avg', 'Avg', 'time-weighted average active parts per minute'], ['max', 'Max', 'highest active parts in each minute'], ['min', 'Min', 'lowest active parts in each minute']];
/** Part flow coordinates in the Analytics URL, so a link back (or a shared link) reopens the same chart and block. */
export const PART_FLOW_URL = defineShareSchema({
  pf_table: { type: 'string' }, pf_shard: { type: 'string' }, pf_replica: { type: 'string' }, pf_partition: { type: 'string' },
  pf_range: { type: 'string' }, pf_unzoom: { type: 'string' }, pf_value: { type: 'string' },
  pf_group: { type: 'number' }, pf_at: { type: 'number' },
});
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
  .scope-summary .reset-zoom { margin: -4px 0 -4px auto; display: inline-flex; align-items: center; gap: 6px; padding: 3px 8px; border: none; border-radius: 4px; font-family: inherit; font-size: 11px; font-weight: 600; line-height: 1.4; color: #fff; background: #417cdf; cursor: pointer; }
  .scope-summary .reset-zoom kbd { font: inherit; font-size: 9px; font-weight: 500; line-height: inherit; padding: 0 4px; border: none; border-radius: 3px; box-shadow: none; color: inherit; background: rgba(0,0,0,.2); }
  .strip { display: flex; flex-wrap: wrap; gap: 10px 48px; padding: 14px 20px; border: 1px solid var(--border-primary); border-radius: 8px; margin-top: 12px; }
  .strip b { display: block; font-size: 24px; font-weight: 600; }
  .strip span { color: var(--text-muted); font-size: 12px; }
  .detail { margin-top: 12px; border: 1px solid var(--border-primary); border-radius: 10px; background: var(--bg-secondary); box-shadow: 0 1px 3px rgba(0,0,0,.2); padding: 14px 18px; }
  .detail h3 { margin: 0 0 10px; font-size: 15px; }
  .detail table { width: 100%; border-collapse: collapse; font-size: 12px; }
  .detail th, .detail td { text-align: left; padding: 6px 8px; border-bottom: 1px solid var(--border-primary); }
  .detail th { color: var(--text-muted); font-weight: 500; }
  .detail th button.sort { all: unset; cursor: pointer; } .detail th button.sort:hover, .detail th[aria-sort] button.sort { color: var(--text-primary); }
  .detail th .arrow { margin-left: 3px; opacity: 0; } .detail th button.sort:hover .arrow { opacity: .45; } .detail th[aria-sort] .arrow { opacity: 1; }
  .merges-link { color: #417cdf; font-weight: 600; text-decoration: none; } .merges-link:hover { text-decoration: underline; }
  .pager { display: flex; align-items: center; justify-content: flex-end; gap: 6px; margin-top: 8px; font-size: 12px; }
  .pager button { padding: 2px 9px; } .pager button:disabled { opacity: .4; cursor: default; }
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
  .scope-box button.loaded { display: inline-flex; flex-direction: column; justify-content: center; gap: 3px; padding-top: 3px; }
  .dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 10px; vertical-align: 1px; }
`;

export default function PartFlow() {
  const services = useClickHouseServices();
  const cluster = useClusterStore(state => state.clusterName) ?? undefined;
  const service = services?.partFlowService;
  const { state: url, update: updateUrl } = useUrlState(PART_FLOW_URL);
  const tableKey = url.pf_table ?? null;
  const scope = useMemo<FlowScope>(() => ({ group: url.pf_shard ?? 'all', replica: url.pf_replica ?? null, partition: url.pf_partition ?? null }), [url.pf_shard, url.pf_replica, url.pf_partition]);
  const setScope = (next: FlowScope) => updateUrl({ pf_shard: next.group === 'all' ? undefined : next.group, pf_replica: next.replica ?? undefined, pf_partition: next.partition ?? undefined });
  // A preset ends at server time; a custom range ends at its end, at most 24 hours long.
  const timeRange = url.pf_range ?? DEFAULT_FLOW_WINDOW;
  const window = useMemo(() => flowWindow(timeRange), [timeRange]);
  const minutes = window.minutes;
  const setTimeRange = (next: string) => updateUrl({ pf_range: next === DEFAULT_FLOW_WINDOW ? undefined : next, pf_unzoom: undefined });
  // A drag on the chart zooms into a custom range; reset returns to the range before the first zoom. Each is a history entry.
  const unzoom = url.pf_unzoom;
  const zoomTo = (next: string) => updateUrl({ pf_range: next, pf_unzoom: unzoom ?? timeRange }, { push: true });
  const resetZoom = () => { if (unzoom) updateUrl({ pf_range: unzoom === DEFAULT_FLOW_WINDOW ? undefined : unzoom, pf_unzoom: undefined }, { push: true }); };
  const value = VALUES.find(([v]) => v === url.pf_value)?.[0] ?? 'avg';
  const setValue = (next: PartsValue) => updateUrl({ pf_value: next === 'avg' ? undefined : next });
  // Refresh reloads only the view on screen: the open table, or All tables.
  const [revision, setRevision] = useState(0);
  const [tablesRevision, setTablesRevision] = useState(0);
  const setSelected = (next: BlockSelection | null) => updateUrl({ pf_group: next?.group, pf_at: next?.column?.startMs });
  // The details panel sits below the chart: bring it into view when a block or size group is picked.
  const detailRef = useRef<HTMLElement>(null);
  const location = useLocation();
  // Opened by a link from a dashboard: the origin, read on mount; Part flow's own URL updates drop it.
  const { from: cameFrom } = useReturnToOrigin();

  const catalog = usePartFlowCatalog(service, cluster);
  // Distributed routing tables resolve to their MergeTree destination; list the MergeTree tables directly.
  const tables = useMemo(() => logicalTables((catalog?.value?.tables ?? []).filter(item => item.engine.includes('MergeTree'))), [catalog]);
  const logical = tables.find(item => item.key === tableKey) ?? null;
  const overview = usePartFlowTables(service, cluster, window, tablesRevision);
  const resolved = usePartFlowTopology(service, logical, catalog?.value ?? null, cluster);
  const groups = useMemo(() => resolved?.value?.groups ?? [], [resolved]);
  const instances = useMemo(() => selectInstances(groups, scope), [groups, scope]);
  const peers = useMemo(() => selectPeers(groups, instances), [groups, instances]);
  const limitsOn = useMemo(() => selectLimitInstances(scope, instances, peers), [scope, instances, peers]);
  // One snapshot of every replica and partition; shard, replica and partition choices project it without reloading.
  // Pages render after the first capability probe; metric_log holds the merge pool history.
  const metricLog = useCapabilityCheck(['metric_log']).available;
  const { flow, snapshot, loading, steps } = usePartFlow(service, groups, logical ? instances : [], peers, limitsOn, window, revision, metricLog);
  // Active parts and max active parts per partition of every replica and shard, for the scope buttons.
  const load = useMemo(() => snapshot ? snapshotLoad(snapshot, groups) : null, [snapshot, groups]);
  // Partitions of the counted replicas, with their activity in the window.
  const partitionList = flow ? { value: flow.data.partitionOptions, error: flow.data.errors['Active parts'] ?? null } : null;
  // The selection from the URL: a size group, and a block's column by its start; a column no longer in the window drops it.
  const selected = useMemo<BlockSelection | null>(() => {
    if (url.pf_group === undefined || url.pf_group < 0 || url.pf_group >= GROUPS.length) return null;
    if (url.pf_at === undefined) return { group: url.pf_group, column: null };
    const column = flow ? flowColumns(flow.data, 90, value).find(c => c.startMs === url.pf_at) : undefined;
    return column ? { group: url.pf_group, column } : null;
  }, [url.pf_group, url.pf_at, flow, value]);
  const selectedGroup = selected?.group ?? null;
  useEffect(() => { if (selected) detailRef.current?.scrollIntoView({ behavior: 'smooth', block: 'nearest' }); }, [selected]);
  // Escape resets the zoom, as in Time Travel. On window, after document-level handlers: a key already used
  // (popovers, dialogs, Grafana's own) or typed in a field is left alone.
  useEffect(() => {
    if (!unzoom) return;
    const onKey = (event: KeyboardEvent) => {
      if (event.key !== 'Escape' || event.defaultPrevented || document.querySelector('[role="dialog"]')) return;
      if ((event.target as HTMLElement | null)?.closest?.('input, textarea, select')) return;
      updateUrl({ pf_range: unzoom === DEFAULT_FLOW_WINDOW ? undefined : unzoom, pf_unzoom: undefined }, { push: true });
    };
    // `window` here is the flow window: the browser's is globalThis.
    globalThis.addEventListener('keydown', onKey);
    return () => globalThis.removeEventListener('keydown', onKey);
  }, [unzoom, updateUrl]);
  // A block's minute: the parts of its size group active in that minute; a legend size group: its active parts now.
  const minute = selected?.column ? { startMs: selected.column.startMs, endMs: selected.column.endMs + 60_000 } : null;
  const groupParts = useLargestParts(service, instances, minute ? null : selectedGroup, snapshot ? snapshot.end.getTime() : null);
  // Parts of the block's minute, one page at a time; another block or scope starts again at the first page.
  const PAGE_SIZE = 20;
  // Sorted on the server across pages; none: failed first, then largest.
  const [partSort, setPartSort] = useState<{ by: GroupPartSort; descending: boolean } | undefined>(undefined);
  const sortParts = (by: GroupPartSort) => setPartSort(current => current?.by === by ? { by, descending: !current.descending } : { by, descending: by === 'bytes' || by === 'failed' });
  const pageKey = `${selectedGroup}-${minute?.startMs}-${instances.map(i => `${i.host}/${i.partition ?? ''}`).join(',')}-${partSort?.by}-${partSort?.descending}`;
  const [paging, setPaging] = useState({ key: pageKey, page: 0 });
  const partsPage = paging.key === pageKey ? paging.page : 0;
  const groupPartsAt = useGroupPartsAt(service, instances, selectedGroup, minute, partsPage, PAGE_SIZE, partSort);
  // Merges with a part of the page as a source, running in the block's minute or later (the merge that replaced it).
  const pageParts = useMemo(() => (groupPartsAt?.value ?? []).map(row => String(row.name)), [groupPartsAt]);
  // Pointer over a block table row: its part and position.
  const [rowHover, setRowHover] = useState<{ part: HoverPart; x: number; y: number } | null>(null);
  const partMerges = useMergesAt(service, instances, minute && pageParts.length ? minute : null, pageParts, snapshot ? snapshot.end.getTime() : null);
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
  const limitAppliesToHistory = limitsMatchHistory(instances, scope.partition, flow?.data.limits ?? null);

  const range = logical ? flow : overview?.value ?? null;
  // Replica names without the prefix all hosts share; the full name is in the hover.
  const prefix = sharedHostPrefix(groups.flatMap(group => group.instances.map(instance => instance.host)));
  const scopeControls = logical && groups.length > 0 ? (() => {
      const hint = (l: HostLoad | undefined) => l ? `${countLabel(l.parts)} active parts · max ${countLabel(l.maxParts)} per partition (partition_id ${l.partition}${l.host ? ` on ${l.host}` : ''}) · parts_to_delay_insert ${countLabel(l.delay)}` : '';
      const bar = (l: HostLoad | undefined) => l ? <LoadBar parts={l.maxParts} delay={l.delay} scale={Math.max(l.throw, l.maxParts)} /> : null;
      const counted = new Set(instances.map(instanceKey));
      const replicas = scope.group === 'all' ? groups.flatMap(group => group.instances) : focusedGroup?.instances ?? [];
      const pickReplica = (instance: PartFlowScope) => { const group = groups.find(item => item.instances.some(other => instanceKey(other) === instanceKey(instance))); if (group) setScope({ group: group.key, replica: instanceKey(instance), partition: scope.partition }); };
      const options = partitionList?.value ?? [];
      const shown = scope.partition && !options.some(p => p.partition === scope.partition) ? [...options, { partition: scope.partition, parts: 0, host: '', delta: 0, newParts: 0, lastNewPartMs: null, failed: 0, delay: 0 }] : options;
      return <div className="scope-box">
        {groups.length > 1 && <div className={segmentsStyle} role="group" aria-label="Shard">
          <button aria-pressed={scope.group === 'all'} title="one replica per shard" onClick={() => setScope({ group: 'all', replica: null, partition: scope.partition })}>All shards</button>
          {groups.map(group => <button key={group.key} aria-pressed={scope.group === group.key} className="loaded" title={hint(load?.shards.get(group.key))} onClick={() => setScope({ group: group.key, replica: null, partition: scope.partition })}><span>{group.label}</span>{bar(load?.shards.get(group.key))}</button>)}
        </div>}
        {replicas.length > 1 && <><span className="sep" /><div className={segmentsStyle} role="group" aria-label="Replica">
          {replicas.map(instance => <button key={instanceKey(instance)} aria-pressed={counted.has(instanceKey(instance))} className="loaded" title={`${instance.host}${load?.hosts.get(instance.host) ? ` · ${hint(load.hosts.get(instance.host))}` : ''}${counted.has(instanceKey(instance)) ? ' · counted' : ''}`} onClick={() => pickReplica(instance)}><span>{instance.host.slice(prefix.length) || instance.host}</span>{bar(load?.hosts.get(instance.host))}</button>)}
        </div></>}
        {partitionList?.error && <><span className="sep" /><span className="err" title={partitionList.error}>partitions: query failed</span></>}
        {shown.length > 0 && <><span className="sep" /><PartitionPicker options={shown} value={scope.partition ?? null} minutes={minutes} endMs={flow?.end.getTime() ?? null} onChange={partition => setScope({ ...scope, partition })} /></>}
      </div>;
  })() : null;
  const openTable = (key: string | null) => updateUrl({ pf_table: key ?? undefined, pf_shard: undefined, pf_replica: undefined, pf_partition: undefined, pf_group: undefined, pf_at: undefined }, { push: true });

  const tableFor = (row: TableRow) => tables.find(item => item.database === row.database && item.table === row.table);


  return <div className={page}>
    <header className="pf-header">
    <div className="bar head title-row">
      <BackLink from={cameFrom} />
      {logical ? <><button className="back" onClick={() => openTable(null)}>← All tables</button><h2>{logical.database}.{logical.table}</h2></> : <h2>All tables</h2>}
      <span className="grow" />
    </div>
    <div className="bar head toolbar">
      {scopeControls}
      <span className="grow" />
      {logical && <div className="scope-box"><div className={segmentsStyle} role="group" aria-label="Active parts per minute">
        {VALUES.map(([key, label, hint]) => <button key={key} aria-pressed={value === key} title={hint} onClick={() => setValue(key)}>{label}</button>)}
      </div></div>}
      <div className="scope-box" title={range ? `${range.start.toLocaleString()} → ${range.end.toLocaleTimeString()}${window.endMs === undefined ? ' · ends 15 s ago: part_log is written in batches' : ''}` : undefined}>
        <WindowPicker value={timeRange} onChange={setTimeRange} />
        <span className="sep" />
        <div className={segmentsStyle}><button onClick={() => logical ? setRevision(value => value + 1) : setTablesRevision(value => value + 1)} disabled={logical ? loading : !overview} title="Refresh">↻</button></div>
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
        <div className="scope-summary" aria-label="Chart scope" title={`Counted: ${hosts}\nFailure outlines and block details: counted replicas\nInsert limits: per partition, every replica of the shards${scope.replica ? ' (selected replica only)' : ''}\nColumn failed-attempt totals, INSERT, SELECT: every replica of the shards`}>
          {scopeItems.map(([key, text, mono]) => <span key={key}><span className="k">{key}</span><span className={mono ? 'mono' : undefined}>{text}</span></span>)}
          {unzoom && <button type="button" className="reset-zoom" title="Esc or double-click the chart" onClick={resetZoom}>Reset zoom<kbd>Esc</kbd></button>}
        </div>
        <FlowScene flow={flow} value={value} selected={selected} onSelect={setSelected} partition={scope.partition} scopeHint={scopeHint} limitAppliesToHistory={limitAppliesToHistory} onZoom={zoomTo} onResetZoom={resetZoom} />
      </div>
      {selectedGroup !== null && (() => { const merges = groupMerges(flow.data.transitions, selectedGroup); return <section ref={detailRef} className="detail" aria-label={`${GROUPS[selectedGroup]} details`}>
        {selected?.column ? (() => {
          const c = selected.column, g = selectedGroup, at = columnTimeLabel(c), rows = groupPartsAt?.value ?? [];
          // The merge with the part as a source, in the minute or after it, on a bar spanning the minute and those merges.
          const minuteMerges = partMerges?.value ?? [], span = mergesAtSummary(minuteMerges, minute!.startMs, minute!.endMs).span;
          const pct = (ms: number) => ((ms - span.startMs) / Math.max(1, span.endMs - span.startMs)) * 100;
          const sortTh = (by: GroupPartSort, label: string, title?: string) => <th aria-sort={partSort?.by === by ? (partSort.descending ? 'descending' : 'ascending') : undefined} title={title}>
            <button type="button" className="sort" onClick={() => sortParts(by)}>{label}<span className="arrow">{partSort?.by === by ? (partSort.descending ? '▾' : '▴') : '▾'}</span></button></th>;
          // Times of the block's minute day; another day shows its date.
          const time = (ms: number) => timeOn(ms, c.startMs);
          const from = { from: { path: `${location.pathname}${location.search}`, label: 'Part flow' } };
          // A part name opens the merge that created it on that host; L0 parts come from INSERT, so they have none.
          const partLink = (row: typeof rows[number], part: string) => <Link className="merges-link mono" state={from} title="Open merge"
            to={mergeDetailUrl(String(row.database), String(row.table), part, String(row.host))}>{part}</Link>;
          return <>
            <h3>{`${GROUPS[g]} · ${at}`}</h3>
            <div className="strip" style={{ marginTop: 0, border: 'none', padding: '0 0 10px' }} aria-label={`${GROUPS[g]} at ${at}`}>
              <div><b>{c.groups ? countLabel(c.groups[g]) : '—'}</b><span>{`${value} active parts`}</span></div>
              <div><b>{c.merge ? countLabel(c.merge.active[g]) : groupPartsAt?.value ? countLabel(rows.length ? num(rows[0].total) : 0) : '—'}</b><span title="Distinct physical parts active at any point in the selected interval, on the counted replicas">distinct parts active in interval</span></div>
              {g === 0 && <div><b>{c.newParts === null ? '—' : countLabel(Math.round(c.newParts))}</b><span>new parts /min</span></div>}
              {c.merge && <>
                <div><b className={c.merge.affected[g] ? 'err' : undefined}>{`${countLabel(c.merge.affected[g])} / ${countLabel(c.merge.active[g])}`}</b><span>source parts in failed merges</span></div>
                <div><b className={c.merge.failedAttempts[g] ? 'err' : undefined}>{countLabel(c.merge.failedAttempts[g])}</b><span>failed merge attempts with sources in this group</span></div>
                <div><b>{c.merge.lastSuccessfulMs[g] === null ? 'Not observed' : `${durationLabel(c.endMs + 60000 - c.merge.lastSuccessfulMs[g]!)} before interval end`}</b><span title="Successful MergeParts with source parts in this size group, on the counted replicas and selected partition; absence means none observed in loaded history">last successful merge from this group</span></div>
              </>}
              {c.pool && <div><b>{`${c.pool.tasks.toFixed(1)} / ${countLabel(c.pool.size)}`}</b><span title="metric_log BackgroundMergesAndMutationsPoolTask, average; BackgroundMergesAndMutationsPoolSize">{`merge pool tasks${flow.data.pool ? ` · ${flow.data.pool.host}` : ''}`}</span></div>}
            </div>
            {partMerges?.error && <details className="err"><summary>Merges unavailable</summary>{partMerges.error}</details>}
            {!groupPartsAt ? <p className="muted">Loading parts…</p> : groupPartsAt.error ? <p className="err">{groupPartsAt.error}</p> :
              <table><thead><tr>{sortTh('name', 'Part')}{sortTh('host', 'Host')}{sortTh('partition', 'Partition')}{sortTh('bytes', 'Size')}{sortTh('born', 'Created')}{sortTh('died', 'State', 'system.parts active, or the part_log event that removed the part')}
                {sortTh('failed', 'Failed attempts in interval', 'Attempts during the selected interval with this part as a source; retries count separately')}
                <th title="Latest merge with the part as a source, which may occur after the selected interval; the selected interval is boxed">{`Merge ${clock(span.startMs)} → ${clock(span.endMs)}`}</th><th style={{ textAlign: 'right' }}>Duration</th><th title="Outcome of the displayed merge; it may be after the selected interval">Latest merge outcome</th></tr></thead>
                <tbody>{rows.map(row => {
                  const m = mergeOfPart(minuteMerges, String(row.host), String(row.name));
                  const colour = m && m.error && m.error !== 236 ? '#c64c59' : m && m.sizeGroup >= 0 ? COLOURS[m.sizeGroup] : 'var(--text-muted)';
                  const hoverPart: HoverPart = { name: String(row.name), host: String(row.host), partition: String(row.partition_id), bytes: num(row.bytes), rows: num(row.rows), level: num(row.level),
                    bornMs: num(row.born_ms), diedMs: row.died_ms === null ? null : num(row.died_ms), mergedInto: String(row.merged_into ?? '') };
                  return <tr key={`${row.host}-${row.name}`} onMouseMove={event => setRowHover({ part: hoverPart, x: event.clientX, y: event.clientY })} onMouseLeave={() => setRowHover(null)}><td className="mono">{num(row.level) > 0 ? partLink(row, String(row.name)) : String(row.name)}</td><td>{String(row.host)}</td><td>{String(row.partition_id)}</td><td>{bytesLabel(num(row.bytes))}</td>
                  <td>{time(num(row.born_ms))}</td>
                  <td>{row.died_ms === null ? 'active' : row.merged_into ? <>{`merged ${time(num(row.died_ms))} → `}{partLink(row, String(row.merged_into))}</> : `removed ${time(num(row.died_ms))}`}</td>
                  <td className={num(row.failed) > 0 ? 'err' : undefined} style={{ textAlign: 'right' }}>{countLabel(num(row.failed))}</td>
                  <td>{m && <div style={{ position: 'relative', width: 200, height: 12, background: 'rgba(127,127,127,.12)', borderRadius: 3 }}>
                    <i style={{ position: 'absolute', top: 2, height: 8, borderRadius: 2, left: `${pct(m.startMs)}%`, width: `${Math.max(.6, pct(m.endMs) - pct(m.startMs))}%`, background: colour, opacity: m.running ? .6 : 1 }} />
                    <i style={{ position: 'absolute', top: -3, bottom: -3, left: `${pct(minute!.startMs)}%`, width: `${Math.max(.4, pct(minute!.endMs) - pct(minute!.startMs))}%`, borderLeft: '1px solid var(--text-primary)', borderRight: '1px solid var(--text-primary)' }} />
                  </div>}</td>
                  <td style={{ textAlign: 'right' }}>{m ? `${durationLabel(m.endMs - m.startMs)}${m.running ? '+' : ''}` : ''}</td>
                  <MergeStatusCell merge={m} failedInMinute={num(row.failed)} errorCode={num(row.error_code)} errorName={String(row.error_name)} /></tr>; })}
                  {!rows.length && <tr><td colSpan={10} className="muted">No parts in this group in this interval</td></tr>}</tbody></table>}
            {/* Only while the part is still listed: a reload or page change can remove the row under the pointer without a mouseleave. */}
            {rowHover && rows.some(row => String(row.host) === rowHover.part.host && String(row.name) === rowHover.part.name) && <PartHover part={rowHover.part} merge={mergeOfPart(minuteMerges, rowHover.part.host, rowHover.part.name)} mergesLoaded={!!partMerges} refMs={c.startMs} x={rowHover.x} y={rowHover.y} />}
            {rows.length > 0 && num(rows[0].total) > PAGE_SIZE && (() => {
              const total = num(rows[0].total), last = Math.ceil(total / PAGE_SIZE) - 1;
              return <div className="pager" aria-label="Parts pages">
                <span className="muted">{`${countLabel(partsPage * PAGE_SIZE + 1)}–${countLabel(Math.min(total, (partsPage + 1) * PAGE_SIZE))} of ${countLabel(total)}`}</span>
                <button aria-label="Previous page" disabled={partsPage === 0} onClick={() => setPaging({ key: pageKey, page: partsPage - 1 })}>‹</button>
                <button aria-label="Next page" disabled={partsPage >= last} onClick={() => setPaging({ key: pageKey, page: partsPage + 1 })}>›</button>
              </div>;
            })()}
          </>;
        })() : <>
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
        </>}
        {(() => {
          // The block's minute, or the whole window for a size group picked from the legend.
          const c = selected?.column, startMs = c ? c.startMs : flow.start.getTime(), endMs = c ? c.endMs + 60_000 : flow.end.getTime();
          return <p style={{ margin: '12px 0 0' }}>
            <Link className="merges-link" to={mergesUrl(instances, startMs, endMs)} state={{ from: { path: `${location.pathname}${location.search}`, label: 'Part flow' } }}
              title={`part_log merges · ${hosts}${scope.partition ? ' · all partitions' : ''}`}>
              {`Merges · ${c ? columnTimeLabel(c) : 'this window'} →`}
            </Link></p>;
        })()}
      </section>; })()}
    </>}
    </div>
  </div>;
}
