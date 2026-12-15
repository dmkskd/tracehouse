import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useClickHouseServices } from '../../providers/ClickHouseProvider';
import { useClusterStore } from '../../stores/clusterStore';
import { PermissionGate } from '../../components/shared/PermissionGate';
import { LifecycleCanvas } from './LifecycleCanvas';
import { GROUPS, bytesLabel, countLabel, durationLabel, mergeResultsByGroup, num, resultCounts, summarize, type Row, type Scope } from './model';
import { instanceKey, loadCatalog, logicalTables, resolveTopology, type Catalog, type Topology } from './topology';
import { TopologyOverview } from './TopologyOverview';
import { usePartLifecycle } from './usePartLifecycle';
import * as styles from './styles';
import type { SceneScope } from './focus';
import { OperationRecords } from './OperationRecords';

const dateLabel = (date: Date) => date.toLocaleString();
function localInput(time: number) {
  const date = new Date(time);
  return new Date(time - date.getTimezoneOffset() * 60000).toISOString().slice(0, 16);
}
const cohortKey = (row: Row) => JSON.stringify([row.query, row.user, row.final_setting]);

export default function PartLifecycle() {
  const services = useClickHouseServices();
  const cluster = useClusterStore(state => state.clusterName) ?? undefined;
  const [catalog, setCatalog] = useState<Catalog | null>(null);
  const [catalogError, setCatalogError] = useState<string | null>(null);
  const [catalogLoading, setCatalogLoading] = useState(true);
  const [logicalKey, setLogicalKey] = useState('');
  const [resolvedTopology, setTopology] = useState<Topology | null>(null);
  const [topologyError, setTopologyError] = useState<string | null>(null);
  const [topologyLoading, setTopologyLoading] = useState(false);
  const [drillKey, setDrillKey] = useState<string | null>(null);
  const [recommendation, setRecommendation] = useState<{ key: string; reason: string } | null>(null);
  const [sceneScopes, setSceneScopes] = useState<SceneScope[]>([]);
  const [overviewPartitions, setOverviewPartitions] = useState<string[]>([]);
  const [partitionDraft, setPartitionDraft] = useState('');
  const [partition, setPartition] = useState('');
  const [minutes, setMinutes] = useState(60);
  const [pinned, setPinned] = useState<number | null>(null);
  const [timeDraft, setTimeDraft] = useState(() => localInput(Date.now()));
  const [revision, setRevision] = useState(0);
  const [selected, setSelected] = useState(0);
  const [groupDetailsOpen, setGroupDetailsOpen] = useState(false);
  const [readDetailsOpen, setReadDetailsOpen] = useState(false);
  const [magnitude, setMagnitude] = useState<'parts' | 'bytes' | 'rows'>('parts');
  const [motion, setMotion] = useState(true);
  const [pickTime, setPickTime] = useState(false);
  const [cohort, setCohort] = useState('');
  const readsRef = useRef<HTMLDetailsElement>(null);
  useEffect(() => {
    let cancelled = false;
    setCatalog(null); setLogicalKey(''); setCatalogError(null); setCatalogLoading(true); setTopology(null); setDrillKey(null);
    if (!services) { setCatalogLoading(false); return; }
    void loadCatalog(services.adapter, cluster).then(result => {
      if (cancelled) return;
      setCatalog(result); setLogicalKey(logicalTables(result.tables)[0]?.key ?? ''); setCatalogLoading(false);
    }).catch(error => { if (!cancelled) { setCatalogError(String(error)); setCatalogLoading(false); } });
    return () => { cancelled = true; };
  }, [services, cluster]);
  const tables = useMemo(() => logicalTables(catalog?.tables ?? []), [catalog]);
  const logical = useMemo(() => tables.find(table => table.key === logicalKey) ?? null, [tables, logicalKey]);
  useEffect(() => {
    let cancelled = false;
    setTopology(null); setTopologyError(null); setDrillKey(null); setRecommendation(null); setOverviewPartitions([]); setSceneScopes([]);
    if (!services || !logical || !catalog) { setTopologyLoading(false); return; }
    setTopologyLoading(true);
    void resolveTopology(services.adapter, logical, catalog, cluster).then(result => {
      if (cancelled) return;
      setTopology(result); setTopologyLoading(false);
    }).catch(error => { if (!cancelled) { setTopologyError(String(error)); setTopologyLoading(false); } });
    return () => { cancelled = true; };
  }, [services, logical, catalog, cluster]);
  const topology = resolvedTopology?.logical.key === logicalKey ? resolvedTopology : null;
  const scope = useMemo(() => {
    const instances = topology?.groups.flatMap(group => group.instances) ?? [];
    // With several instances, wait for the comparison's focus instead of loading the first instance and then reloading.
    if (instances.length > 1 && drillKey === null && recommendation?.key === undefined) return null;
    return instances.find(item => instanceKey(item) === (drillKey ?? recommendation?.key)) ?? instances[0] ?? null;
  }, [topology, drillKey, recommendation?.key]);
  const selectInstance = useCallback((instance: Scope | null) => { setDrillKey(instance ? instanceKey(instance) : null); setCohort(''); }, []);
  const recommend = useCallback((instance: Scope, reason: string) => setRecommendation({ key: instanceKey(instance), reason }), []);
  const { data, loading } = usePartLifecycle(services?.adapter, scope, partition, minutes, pinned, revision);
  const cohorts = useMemo(() => [...new Map((data?.reads ?? []).map(row => [cohortKey(row), row])).entries()], [data]);
  const selectedCohort = cohorts.some(([key]) => key === cohort) ? cohort : cohorts[0]?.[0];
  const read = data?.reads?.find(row => cohortKey(row) === selectedCohort && num(row.current) === 1);
  const previousRead = data?.reads?.find(row => cohortKey(row) === selectedCohort && num(row.current) === 0);
  const readCovered = read && num(read.covered) > 0;
  const previousCovered = previousRead && num(previousRead.covered) > 0;
  const operations = data?.operations ?? [];
  const allStats = summarize(operations);
  const groupOperations = operations.filter(op => op.workGroup === selected);
  const stats = summarize(groupOperations);
  const current = data?.current?.find(row => num(row.bucket) === selected);
  const unattributed = operations.filter(op => op.workGroup === null && op.kind !== 'download');
  const totalParts = data?.current?.reduce((sum, row) => sum + num(row.parts), 0);
  const outputs = mergeResultsByGroup(operations)[selected];
  const results = resultCounts(operations, selected);
  return <div className={styles.page}>
    <div className={styles.toolbar}>
      <label>Table <select aria-label="Logical table" value={logicalKey} onChange={event => { setLogicalKey(event.target.value); setPartition(''); setPartitionDraft(''); setCohort(''); }} disabled={!tables.length}>
        {!tables.length && <option>{catalogLoading ? 'Loading tables…' : 'No tables'}</option>}
        {tables.map(item => <option key={item.key} value={item.key}>{item.database}.{item.table}</option>)}
      </select></label>
      <form style={{ display: 'flex', gap: 6 }} onSubmit={event => { event.preventDefault(); setPartition(partitionDraft); }}>
        <label><input aria-label="Partition" placeholder="All partitions" list="lifecycle-partitions" style={{ width: 120 }} value={partitionDraft} onChange={event => setPartitionDraft(event.target.value)} /></label>
        <datalist id="lifecycle-partitions">{[...new Set([...(data?.partitions.map(row => String(row.partition_id)) ?? []), ...overviewPartitions])].map(value => <option key={value} value={value} />)}</datalist>
        <button type="submit" disabled={partition === partitionDraft}>Apply</button>
      </form>
      <label>Window <select aria-label="Observation window" value={minutes} onChange={event => setMinutes(Number(event.target.value))}>{[1, 15, 60, 180].map(value => <option key={value} value={value}>{value < 60 ? `${value} min` : `${value / 60} hour${value > 60 ? 's' : ''}`}</option>)}</select></label>
      <button aria-pressed={pinned === null} onClick={() => setPinned(null)}>Current</button>
      <button aria-expanded={pickTime} onClick={() => setPickTime(value => !value)}>Choose time</button>
      <button onClick={() => setRevision(value => value + 1)} disabled={loading || topologyLoading || !topology?.groups.length}>Refresh</button>
      {scope && <label style={{ marginLeft: 'auto' }}>Magnitude <select aria-label="Block magnitude" value={magnitude} onChange={event => setMagnitude(event.target.value as typeof magnitude)}><option value="parts">Parts</option><option value="bytes">Bytes on disk</option><option value="rows">Rows</option></select></label>}
    </div>
    {pickTime && <div className={styles.toolbar}>
      <label>Interval end <input aria-label="End time" type="datetime-local" value={timeDraft} max={localInput(Date.now())} onChange={event => setTimeDraft(event.target.value)} /></label>
      <button disabled={!timeDraft || !Number.isFinite(new Date(timeDraft).getTime()) || new Date(timeDraft).getTime() > Date.now()} onClick={() => { setPinned(new Date(timeDraft).getTime()); setPickTime(false); }}>Inspect interval</button>
    </div>}
    <div className={styles.toolbar}>
      {pinned !== null && <><button aria-label="Previous interval" onClick={() => { setPinned(pinned - minutes * 60000); setTimeDraft(localInput(pinned - minutes * 60000)); }}>←</button><button aria-label="Next interval" disabled={pinned + minutes * 60000 > Date.now()} onClick={() => { setPinned(pinned + minutes * 60000); setTimeDraft(localInput(pinned + minutes * 60000)); }}>→</button></>}
    </div>
    {catalogError && <PermissionGate error={catalogError} title="Part lifecycle tables" />}
    {topologyError && <PermissionGate error={topologyError} title="Table topology" />}
    {(catalogLoading || topologyLoading) && <p role="status">Discovering table storage topology…</p>}
    {!catalogLoading && !catalogError && !tables.length && <p>No MergeTree or Distributed tables are visible on this connection.</p>}
    {topology && services && <TopologyOverview adapter={services.adapter} topology={topology} selected={scope} partition={partition} minutes={minutes} pinned={pinned} revision={revision} onSelect={selectInstance} onPartition={value => { setPartition(value); setPartitionDraft(value); }} onPartitions={setOverviewPartitions} onRecommend={recommend} automatic={drillKey === null} reason={recommendation?.reason ?? 'Initial instance while comparing shard activity.'} onSceneScopes={setSceneScopes} />}
    {loading && <p role="status">Loading parts and retained log activity…</p>}
    {data && scope && <>
      <p className={styles.muted} style={{ fontSize: 11, margin: '4px 0' }}>Activity: ({dateLabel(data.start)}, {dateLabel(data.end)}] · {partition ? `Partition ${partition}` : 'All partitions'} · {scope.engine}{pinned === null ? ` · Current state received ${data.received.toLocaleTimeString()}` : ''}</p>
      {pinned !== null && <div className={styles.notice}>Historical activity: blocks show successful local merge results produced during this interval. Active-part counts and accumulation at that time were not captured.</div>}
      {Object.entries(data.errors).map(([key, error]) => <div key={key}><p>{key}: unavailable</p><PermissionGate title={key} error={error} /></div>)}
      {data.truncated && <div className={styles.errorNotice}>Partial activity: only the newest 2,000 operation rows are shown. Narrow the interval or partition; all operation totals and transitions below describe this subset.</div>}
      {data.readsTruncated && <div className={styles.notice}>Query cohort results are truncated to 200 rows. A missing comparison may be outside this result limit.</div>}
      <div className={styles.compactSummary}>
        {pinned === null && <span><strong>{totalParts === undefined ? '—' : countLabel(totalParts)}</strong>active parts now</span>}
        <span><strong>{data.operations ? countLabel(allStats.successful) : '—'}</strong>successful merges</span>
        <span><strong style={{ color: allStats.failed ? '#cf485a' : undefined }}>{data.operations ? countLabel(allStats.failed) : '—'}</strong>failed merges</span>
        <span><strong>{data.operations ? countLabel(allStats.mutations) : '—'}</strong>mutation attempts{allStats.mutationFailures ? ` · ${allStats.mutationFailures} failed` : ''}</span>
        {pinned === null && <span><strong>{data.running ? countLabel(data.running.length) : '—'}</strong>running now · table-wide</span>}
        <button style={{ marginLeft: 'auto', padding: '3px 8px', fontSize: 11 }} onClick={() => setMotion(value => !value)}>{motion ? 'Pause flow' : 'Show flow'}</button>
      </div>
      <LifecycleCanvas data={data} historical={pinned !== null} magnitude={magnitude} selected={selected} onSelect={group => { setSelected(group); setGroupDetailsOpen(true); }} readParts={readCovered ? num(read.p95_parts) : null} motion={motion} scopes={sceneScopes} focusedScope={scope} onSelectScope={selectInstance} onSelectReads={() => { setReadDetailsOpen(true); requestAnimationFrame(() => readsRef.current?.scrollIntoView({ behavior: window.matchMedia('(prefers-reduced-motion: reduce)').matches ? 'instant' : 'smooth', block: 'center' })); }} />
      {unattributed.length > 0 && <div className={unattributed.some(op => op.outcome === 'failed') ? styles.errorNotice : styles.notice}>{unattributed.length} attempts have unresolved largest-source groups · {unattributed.filter(op => op.outcome === 'failed').length} failed. Included in totals and the attempt list.</div>}
      <details open={groupDetailsOpen} onToggle={event => setGroupDetailsOpen(event.currentTarget.open)} style={{ marginTop: 14 }}>
        <summary>{GROUPS[selected]} · part and merge details</summary>
        <div className={styles.details}>
        {pinned !== null ? <section><h3>{GROUPS[selected]} · local merge results in interval</h3><dl>
          <dt>Successful merge results</dt><dd>{data.operations ? countLabel(outputs.parts) : 'Unavailable'}</dd>
          <dt>Result bytes written</dt><dd>{data.operations ? bytesLabel(outputs.bytes) : 'Unavailable'}</dd>
          <dt>Result rows written</dt><dd>{data.operations ? countLabel(outputs.rows) : 'Unavailable'}</dd>
        </dl><small>These are completed local merge outputs, not active parts. Rows can be rewritten by several merges.</small></section> : <section><h3>{GROUPS[selected]} · current active parts</h3><dl>
          <dt>Count / rows</dt><dd>{data.current ? `${countLabel(num(current?.parts))} / ${countLabel(num(current?.rows))}` : 'Unavailable'}</dd>
          <dt>Bytes on disk</dt><dd>{data.current ? bytesLabel(num(current?.bytes)) : 'Unavailable'}</dd>
          <dt>Part size p50 / p95</dt><dd>{current ? `${bytesLabel(num(current.p50_bytes))} / ${bytesLabel(num(current.p95_bytes))}` : 'Unavailable'}</dd>
        </dl><small>{selected === 0 ? 'L0 includes every level-0 part, including large inserts and level-preserving mutations.' : 'Membership uses bytes on disk. Size groups stay fixed across observation windows.'}</small></section>}
        <section><h3>{GROUPS[selected]} · work attributed by largest source</h3><dl>
          <dt>Successful / failed merges</dt><dd>{data.operations ? `${stats.successful} / ${stats.failed}` : 'Unavailable'}</dd>
          <dt>Mean successful merge duration</dt><dd>{durationLabel(stats.meanDuration)}</dd>
          <dt>Mean matched source age at successful merge</dt><dd>{durationLabel(stats.meanSourceAge)} · {stats.matchedSources}/{stats.totalSources} sources matched</dd>
          <dt>Repeated attempts on the same source set</dt><dd>{data.operations ? stats.retries : 'Unavailable'}</dd>
        </dl><small>Age uses the earliest retained local creation/download event. Lookup starts {dateLabel(data.sourceStart)}; original remote creation time is unavailable.</small></section>
        <section><h3>Mutation and replica work</h3><dl>
          <dt>Mutation attempts / failed</dt><dd>{data.operations ? `${stats.mutations} / ${stats.mutationFailures}` : 'Unavailable'}</dd>
          <dt>Successful merge results / downloaded merged results</dt><dd>{data.operations ? `${results.local} / ${results.downloaded}` : 'Unavailable'}</dd>
          {(stats.failed > 0 || stats.mutationFailures > 0) && <><dt>CPU on failed attempts</dt><dd>Unavailable</dd></>}
        </dl><small>Both result counts use result size. Downloads measure replica transfer, not local merge execution. Patch-part coverage is not established.</small></section>
        </div>
      </details>
      <details ref={readsRef} open={readDetailsOpen} onToggle={event => setReadDetailsOpen(event.currentTarget.open)} style={{ marginTop: 14 }}>
        <summary>Query cost{readCovered ? ` · ${countLabel(num(read.p95_parts))} selected parts per query, p95` : ' · unavailable for this view'}</summary>
        {!cohorts.length ? <p className={styles.muted}>{data.reads === null ? 'Query log unavailable.' : 'No matching single-table SELECT executions were found in the retained logs for this view. Distributed coordinator queries are not included.'}</p> : <>
        <p className={styles.muted}>Same exact SQL, user and final setting on this server; initial single-table executions only. Changes are associations, not evidence of merge-induced latency.</p>
        <label>Query cohort <select aria-label="Query cohort" style={{ maxWidth: '85%' }} value={selectedCohort ?? ''} onChange={event => setCohort(event.target.value)}>{!cohorts.length && <option>No recorded query cohort</option>}{cohorts.map(([key, row]) => <option key={key} value={key}>{String(row.user)} · {String(row.query).slice(0, 120)}</option>)}</select></label>
        <div className={styles.summary} style={{ border: 'none' }}>
          <span>Selected parts p50 / p95<strong>{readCovered ? `${countLabel(num(read.p50_parts))} / ${countLabel(num(read.p95_parts))}` : 'Unavailable'}</strong>{previousCovered ? `Previous interval: ${countLabel(num(previousRead.p50_parts))} / ${countLabel(num(previousRead.p95_parts))}` : 'Previous interval unavailable'}</span>
          <span>Query latency p95<strong>{read && num(read.executions) > num(read.failures) ? durationLabel(num(read.p95_ms)) : 'Unavailable'}</strong>Successful executions</span>
          <span>Memory usage p95<strong>{read && num(read.executions) > num(read.failures) ? bytesLabel(num(read.p95_memory)) : 'Unavailable'}</strong>Successful executions</span>
          <span>Executions / failures<strong>{read ? `${read.executions} / ${read.failures}` : 'Unavailable'}</strong>{read ? `${read.covered} executions with SelectedParts` : 'No matching interval rows'}</span>
        </div>
        <details><summary>Query text and comparison scope</summary><pre>{String((read ?? previousRead)?.query ?? 'No retained executions')}</pre><p>Comparison interval: ({dateLabel(new Date(data.start.getTime() - minutes * 60000))}, {dateLabel(data.start)}]. Other settings, external data and application context can still differ. Partition pruning cannot be inferred from SelectedParts alone.</p></details>
        </>}
      </details>
      <OperationRecords key={data.contextKey} operations={data.operations} />
      {data.mutations && data.mutations.length > 0 && <><h3 style={{ marginTop: 24 }}>Current incomplete mutations · all table partitions</h3>{data.mutations.map(row => <details key={String(row.mutation_id)}><summary>{String(row.mutation_id)} · {String(row.parts_to_do)} parts remaining</summary><pre>{String(row.command)}{'\n'}{String(row.latest_fail_reason)}</pre></details>)}</>}
      <details className={styles.muted} style={{ marginTop: 14 }}><summary>Data coverage</summary><p>Current parts come from system.parts; interval activity comes from retained logs. Historical active-part counts and accumulation were not captured. Part-limit settings, insert impact and failed-attempt CPU are not available in this view.</p></details>
    </>}
  </div>;
}
