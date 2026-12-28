import { css } from '@emotion/css';
import { Link } from 'react-router-dom';
import { buildPartFlowLinkUrl, flowWindow, landingAttemptStacks, landingPartStacks, landingReason, landingUrl, type LandingSegment, type LandingSeries } from '@tracehouse/core';
import { useClickHouseServices } from '../../providers/ClickHouseProvider';
import { useClusterStore } from '../../stores/clusterStore';
import { useUserPreferenceStore } from '../../stores/userPreferenceStore';
import { CollapseToggle } from '../common/CollapseToggle';
import { InfoPopover } from '../common/InfoPopover';
import { usePartFlowLanding, type LandingRow } from '../../hooks/usePartFlow';
import { LimitBar } from './LoadBars';
import { COLOURS, FAILED, RED, STATE_COLOURS, UNKNOWN } from './palette';

const W = 300, H = 30;
/** Help behind the (?) next to the PART FLOW title. */
const HELP = <>
  <div>Part flow compares, for each MergeTree table, the parts that inserts create (NewPart) with the parts that merges remove (MergeParts). The number of active parts stays constant while the two are equal. When inserts create more parts than merges remove, active parts grow, each SELECT reads more parts (SelectedParts), and ClickHouse delays inserts (DelayedInserts) and then rejects them with <code>TOO_MANY_PARTS</code>.</div>
  <div style={{ marginTop: 8 }}>The dot is red when the max active parts per partition reach <code>parts_to_delay_insert</code> or a MergeParts event has an error. It is amber when they reach half of <code>parts_to_delay_insert</code> or an insert was delayed.</div>
  <div style={{ marginTop: 8 }}>Active parts and merge activity count one replica per shard and all partitions. Selecting a row opens the table in Part flow.</div>
</>;

const style = css`
  margin-top: 12px; border: 1px solid var(--border-primary); border-radius: 8px; background: var(--bg-secondary); padding: 12px 16px 6px; font-size: 13px; color: var(--text-primary);
  .lh { display: flex; align-items: center; gap: 4px; margin-bottom: 6px; }
  .lh h3 { margin: 0; font-size: 10.5px; font-weight: 600; letter-spacing: 1.1px; color: var(--text-muted); }
  &.collapsed { padding-bottom: 12px; } &.collapsed .lh { margin-bottom: 0; }
  .lh a { margin-left: auto; color: #417cdf; font-weight: 600; text-decoration: none; white-space: nowrap; }
  .lh a:hover { text-decoration: underline; }
  .row { display: grid; grid-template-columns: 10px minmax(180px, 1.2fr) 170px 1fr 1fr; gap: 14px; align-items: center; padding: 8px 6px; border-top: 1px solid var(--border-primary); color: inherit; text-decoration: none; }
  a.row:hover { background: rgba(65,124,223,.06); }
  .row.head { border-top: none; padding-top: 0; font-size: 10.5px; font-weight: 600; letter-spacing: 1px; color: var(--text-muted); }
  .dot { width: 8px; height: 8px; border-radius: 50%; }
  .name b { font-weight: 600; } .name span { display: block; font-size: 11.5px; color: var(--text-muted); }
  .muted { color: var(--text-muted); font-size: 12px; }
  .placeholder { height: ${H}px; border-bottom: 1px solid var(--border-primary); }
  .message { padding: 8px 6px 10px; }
`;

const fill = (s: LandingSegment) => s.group === null ? (s.failed ? RED : UNKNOWN) : (s.failed ? FAILED : COLOURS)[s.group];

/** One column per series entry, segments stacked from the bottom on a shared scale. */
function Mini({ columns, title }: { columns: LandingSegment[][]; title: string }) {
  const top = Math.max(1, ...columns.map(segments => segments.reduce((sum, s) => sum + s.value, 0)));
  const width = W / Math.max(1, columns.length);
  return <svg viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none" style={{ width: '100%', height: H, display: 'block' }} role="img" aria-label={title}>
    <title>{title}</title>
    {columns.map((segments, i) => {
      let y = H;
      return segments.filter(s => s.value > 0).map((s, k) => {
        const h = s.value / top * H; y -= h;
        return <rect key={`${i}-${k}`} x={i * width + .5} y={y} width={Math.max(.5, width - 1.5)} height={Math.max(.5, h - .8)} rx={1} fill={fill(s)} />;
      });
    })}
    <line x1={0} x2={W} y1={H - .5} y2={H - .5} stroke="var(--border-primary)" />
  </svg>;
}


function Row({ item, timeRange }: { item: LandingRow; timeRange: string }) {
  const { row, scope, series, error } = item;
  const where = `${row.host} · partition_id ${row.partition}`;
  const chart = (draw: (s: LandingSeries) => LandingSegment[][], title: string) => error ? <span className="muted" title={error}>unavailable</span>
    : series ? <Mini columns={draw(series)} title={`${title} · all shards, all partitions`} />
    : scope ? <div className="placeholder" aria-label="Loading" /> : <span className="muted">open in Part flow</span>;
  return <Link className="row" to={landingUrl(row, timeRange)}>
    <span className="dot" style={{ background: STATE_COLOURS[row.state] }} />
    <span className="name"><b>{row.database}.{row.table}</b><span>{landingReason(row, series)}</span></span>
    <span title={where}><LimitBar parts={row.maxParts} delay={row.delay} max={row.throw} width={110} /></span>
    {chart(landingPartStacks, 'Active parts by size group, average')}
    {chart(landingAttemptStacks, 'Merge activity by size group of the largest source part · failed in red')}
  </Link>;
}

/**
 * Part flow summary above the Merges filters: the first tables of All tables order in the time range, each opening the
 * Part flow tab. `revision` reloads it. Closed by default (the open state is kept across sessions); closed, it shows the title row and runs no queries.
 */
export function MergesLanding({ timeRange, revision }: { timeRange: string; revision: number }) {
  const services = useClickHouseServices();
  const cluster = useClusterStore(state => state.clusterName) ?? undefined;
  const collapsed = !useUserPreferenceStore(state => state.mergesLandingOpen);
  const toggle = useUserPreferenceStore(state => state.toggleMergesLanding);
  const { rows, error } = usePartFlowLanding(collapsed ? undefined : services?.partFlowService, cluster, flowWindow(timeRange), revision);
  return <section className={`${style}${collapsed ? ' collapsed' : ''}`} aria-label="Part flow">
    <div className="lh"><CollapseToggle collapsed={collapsed} onToggle={toggle}><h3>PART FLOW</h3></CollapseToggle><InfoPopover id="part-flow-landing-help" label="About Part flow" align="left">{HELP}</InfoPopover><Link to={buildPartFlowLinkUrl({ range: timeRange })}>All tables →</Link></div>
    {collapsed ? null : error ? <p className="muted message" title={error}>Part flow unavailable</p>
      : !rows ? <p className="muted message">Loading MergeTree tables…</p>
      : !rows.length ? <p className="muted message">No NewPart or MergeParts in this time range</p>
      : <>
        <div className="row head"><span /><span>TABLE</span><span>MAX ACTIVE PARTS / PARTITION</span><span>ACTIVE PARTS BY SIZE GROUP</span><span>MERGE ACTIVITY · FAILED IN RED</span></div>
        {rows.map(item => <Row key={`${item.row.database}.${item.row.table}`} item={item} timeRange={timeRange} />)}
      </>}
  </section>;
}
