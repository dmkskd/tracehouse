import { useId, useMemo, useRef, useState, type MouseEvent, type ReactNode, type CSSProperties } from 'react';
import { GROUPS, axisTicks, flowColumns, knownFrom, loggedMinutes, limitState, poolHostsLabel, sinceLabel, summarize, trend, windowGroupChange, windowLabel, zoomRange, type FlowColumn, type LoadedFlow, type PartsValue } from '@tracehouse/core';
import { COLOURS, FAILED, UNKNOWN } from './palette';
import { laneHeights } from './layout';
import { useWidth } from './useFitHeight';
import { aheadLabel, clock, columnTimeLabel as timeLabel, countLabel, durationLabel, perHourLabel, rateLabel as rate, signedCount } from './format';

const VIEW_WIDTH = 1256;
const POOL_OTHER = '#9aa3b5', BLUE = '#417cdf', TEAL = '#278d81', PURPLE = '#8454ce', RED = '#c64c59', AMBER = '#a87525', NEW = '#d08f2a', MERGED = '#3d6ca8';
const MUTED = 'var(--text-muted)', TEXT = 'var(--text-primary)', LINE = 'var(--border-primary)';
/** Rate with a sign; zero has none. */
const signedRate = (value: number | null, sign: '+' | '−') => value === null || value === 0 ? rate(value) : `${sign}${rate(value)}`;

/** A size group picked from the legend (column null) or one block: the group in one column. */
export interface BlockSelection { group: number; column: FlowColumn | null }
interface Props { flow: LoadedFlow; value: PartsValue; selected: BlockSelection | null; onSelect: (selection: BlockSelection | null) => void; partition?: string | null; scopeHint: string; limitAppliesToHistory?: boolean;
  /** A drag across columns: their custom range. */ onZoom?: (range: string) => void; /** Double-click on the chart. */ onResetZoom?: () => void;
  /** Height in px the chart fits into: the active-parts lane takes what the other lanes leave. Unset: the default lane height. */ fitHeight?: number | null }

function T({ x, y, children, size = 12, weight = 400, fill = TEXT, anchor = 'start', style }: { x: number; y: number; children: ReactNode; size?: number; weight?: number; fill?: string; anchor?: 'start' | 'middle' | 'end'; style?: CSSProperties }) {
  // Fill as a style too: the light theme's `svg text` rule overrides the fill attribute.
  return <text x={x} y={y} fontSize={size} fontWeight={weight} fill={fill} textAnchor={anchor} style={{ fill, ...style }}>{children}</text>;
}
/** Column index and SVG y under the pointer, from screen to SVG coordinates. */
function pointAt(event: MouseEvent<SVGRectElement>, x: number, w: number, n: number) {
  const svg = event.currentTarget.ownerSVGElement, matrix = svg?.getScreenCTM();
  if (!svg || !matrix) return null;
  const point = new DOMPoint(event.clientX, event.clientY).matrixTransform(matrix.inverse());
  return { col: Math.min(n - 1, Math.max(0, Math.floor(((point.x - x) / w) * n))), y: point.y };
}
/**
 * Stacked bars of one column, largest size group at the bottom: base and height in blocks of k parts.
 */
function stackOf(groups: number[], k: number) {
  let stacked = 0;
  return [5, 4, 3, 2, 1, 0].map(g => { const blocks = Math.round(groups[g] / k), base = stacked; stacked += blocks; return { g, base, blocks }; }).filter(bar => bar.blocks > 0);
}
/** Lane title above a plot, Time Travel style: spaced capitals, the measure in the lane colour. */
function LaneTitle({ x, y, name, unit, colour, hint }: { x: number; y: number; name: string; unit: string; colour: string; hint: string }) {
  return <text x={x} y={y} fontSize={10.5} fontWeight={600} letterSpacing={1.1} fill={MUTED}><title>{hint}</title>{name} <tspan fill={colour}>{unit}</tspan></text>;
}
/** Approximate text width in px at a font size, for laying out inline legends. */
const textWidth = (text: string, size: number) => text.length * size * .58;

interface AxisHint { side: 'left' | 'right'; y: number; lines: string[] }
function AxisTick({ x, y, label, fill = MUTED, side, lines, onShow, onHide }: { x: number; y: number; label: string; fill?: string; side: AxisHint['side']; lines: string[]; onShow: (hint: AxisHint) => void; onHide: () => void }) {
  return <g data-change-axis-tick={`${side}-${label}`} tabIndex={0} role="img" aria-label={lines.join('. ')} pointerEvents="all" style={{ cursor: 'help' }}
    onMouseEnter={() => onShow({ side, y, lines })} onMouseLeave={onHide} onFocus={() => onShow({ side, y, lines })} onBlur={onHide}>
    <rect x={side === 'left' ? x - 32 : x - 4} y={y - 9} width={36} height={18} fill="transparent" />
    <T x={x} y={y + 3.5} size={10} fill={fill} anchor={side === 'left' ? 'end' : 'start'}>{label}</T>
  </g>;
}

export function FlowScene({ flow, value, selected, onSelect, partition, scopeHint, limitAppliesToHistory = false, onZoom, onResetZoom, fitHeight = null }: Props) {
  const id = useId().replace(/:/g, '');
  // Pointer column, and the size group when it is over a block; null group: the space above the stack.
  const [hover, setHover] = useState<{ col: number; group: number | null } | null>(null);
  const [pinnedMs, setPinnedMs] = useState<number | null>(null);
  const selectedGroup = selected?.group ?? null;
  const [limitsOpen, setLimitsOpen] = useState(false);
  const [axisHint, setAxisHint] = useState<AxisHint | null>(null);
  // Drag to zoom: first and current column; moved once the pointer travels past a click.
  const [drag, setDrag] = useState<{ from: number; to: number; x: number; moved: boolean } | null>(null);
  const dragged = useRef(false);
  const dragging = !!drag?.moved;
  const { data } = flow;
  const s = summarize(data);
  const limits = data.limits;
  // One white card, Time Travel style: five lanes on one time axis, a title row above each, y-axis numbers left of the plot.
  const svgRef = useRef<SVGSVGElement>(null);
  const width = useWidth(svgRef);
  const cx = 64, cw = 1160;
  const cols = useMemo(() => flowColumns(data, 90, value), [data, value]);
  const n = Math.max(1, cols.length), colW = cw / n, bw = Math.max(2, colW - 2);
  const colX = (i: number) => cx + i * colW;
  const TITLE = 26;                           // title row above each plot
  // Plot heights fitted to fitHeight; the rest is titles, gaps and the time axis: 16 + 12 + (TITLE + 8 + 14) + 3 × (TITLE + 4 + 12) + 20 + 14.
  const lanes = laneHeights(fitHeight, width, VIEW_WIDTH, 16 + 12 + TITLE + 8 + 14 + 3 * (TITLE + 4 + 12) + 20 + 14);
  const ih = lanes.insert, ah = lanes.active, rh = lanes.attempts, ph = lanes.pool, sh = lanes.select;
  const it = 16, iy = it + 12;                // INSERT
  const at = iy + ih + TITLE + 8, ay = at + 14; // active parts
  const rt = ay + ah + TITLE + 4, ry = rt + 12;    // merge attempts
  const pt = ry + rh + TITLE + 4, py = pt + 12;    // merge pool
  const st = py + ph + TITLE + 4, sy = st + 12;    // SELECT
  const I0 = iy, END = sy + sh;
  const lane = END + 20;
  const height = lane + 14;

  const failedFrom = GROUPS.map((_, g) => data.mergeActivity?.failures.filter(f => f.groups.includes(g)).length ?? 0);
  const endMs = (data.minutes[data.minutes.length - 1] ?? flow.end.getTime()) + 60000;
  const lastMerge = cols[cols.length - 1]?.merge?.lastSuccessfulMs ?? GROUPS.map(() => null);
  // Changes and rates cover the minutes from the first part_log row.
  const window = windowLabel(loggedMinutes(data));

  // Blocks: one block = k active parts. With one partition the dashed insert limits are drawn when within reach.
  const totals = cols.map(c => c.groups ? c.groups.reduce((a, b) => a + b, 0) : 0);
  const peak = Math.max(1, ...totals);
  const showLimits = !!(limitAppliesToHistory && partition && limits && peak >= limits.delay * .4);
  const top = Math.max(peak * 1.05, showLimits && limits ? limits.delay * 1.1 : 0);
  // Blocks resize to fill the height: few parts give tall blocks (up to 10 px), many give 5 px blocks of k parts each.
  const k = Math.max(1, Math.ceil(top / Math.floor(ah / 5))), blockH = Math.min(10, ah / Math.max(1, Math.ceil(top / k)));
  const blockY = (parts: number) => ay + ah - (parts / k) * blockH;
  // Columns before the first with known active parts; every column when none is known.
  const known = cols.findIndex(c => c.groups !== null), unknown = known < 0 ? cols.length : known;
  const unknownCause = knownFrom(data).cause;
  const now = cols[cols.length - 1]?.groups ?? null;

  // Each row's scale ends on a round tick so its y-axis numbers are round.
  const ceilTick = (v: number) => { const t = axisTicks(Math.max(1, v)); return t[t.length - 1]; };
  // With a partition selected, the first lane shows new parts in it (part_log has partition_id; query_log does not).
  const firstLane = (c: FlowColumn) => partition ? c.newParts : c.insertQueries;
  const firstLaneData = partition ? data.rates : data.inserts;
  const imax = ceilTick(Math.max(...cols.map(c => firstLane(c) ?? 0)));
  const windowChange = windowGroupChange(cols);
  // Merge attempts per column, stacked by size group of the largest source part: successful, then that group's failed.
  const sumOf = (values: number[]) => values.reduce((a, b) => a + b, 0);
  const attemptsIn = (c: FlowColumn) => c.merge ? sumOf(c.merge.attempts.successful) + sumOf(c.merge.attempts.failed) + c.merge.attempts.unknownSuccessful + c.merge.attempts.unknownFailed : 0;
  const amax = ceilTick(Math.max(0, ...cols.map(attemptsIn)));
  const failedGroups = [0, 1, 2, 3, 4, 5].filter(g => cols.some(c => (c.merge?.attempts.failed[g] ?? 0) > 0));
  const unknownFailed = cols.some(c => (c.merge?.attempts.unknownFailed ?? 0) > 0);
  // Columns span equal minutes except when the window does not divide evenly.
  const spans = new Set(cols.map(c => (c.endMs - c.startMs) / 60000 + 1)), perColumn = spans.size === 1 ? `PER ${[...spans][0]} MIN` : 'PER COLUMN';
  const minutesInWindow = loggedMinutes(data);
  const partitionTrend = data.direction?.partition ? trend(data.direction.partition.parts, data.direction.partition.delta, minutesInWindow, data.direction.partition.delay) : null;
  const replica = data.direction?.replica ?? null, replicaTrend = replica ? trend(replica.parts, replica.delta, minutesInWindow, replica.maxTotal) : null;
  // Merge pool summed over the counted hosts: the largest summed pool size of the columns; with one host, the dashed line at
  // pool size − number_of_free_entries_in_pool_to_lower_max_size_of_merge.
  const poolMax = Math.max(0, ...cols.map(c => c.pool?.size ?? 0));
  const pool = data.pool && poolMax > 0 ? {
    hosts: poolHostsLabel(data.pool.hosts), max: poolMax,
    lowerAt: data.pool.freeToLower ? poolMax - data.pool.freeToLower : 0,
  } : null;
  const poolY = (v: number) => py + ph - (v / (pool?.max ?? 1)) * ph;
  const scopeName = partition ? 'selected partition' : 'this table';
  const poolScope = cols.some(c => c.pool?.scope !== null && c.pool?.scope !== undefined);
  const smax = ceilTick(Math.max(...cols.map(c => c.p95Parts ?? 0)));
  /** y-axis numbers left of the plot with dashed gridlines; the zero line solid. */
  const axis = (y0: number, h: number, hi: number, ticks: number[] = [0, hi / 2, hi]) => ticks.map(v => { const y = y0 + h - (v / hi) * h; return <g key={v}>
    <line x1={cx} x2={cx + cw} y1={y} y2={y} stroke={LINE} strokeDasharray={v > 0 ? '3 4' : undefined} />
    <T x={cx - 8} y={y + 3.5} size={10} fill={MUTED} anchor="end">{Number.isInteger(v) ? countLabel(v) : v.toFixed(1)}</T>
  </g>; });

  const newPartsHint = 'New parts per minute in the selected partition on the hosts in Servers: part_log NewPart and DownloadPart (fetched from another replica), rows > 0. INSERT queries per minute are table level (query_log has no partition_id): column hover.';
  const insertHint = `INSERT queries per minute writing to this table (query_log QueryFinish, table level, all replicas of the shards). Each creates one or more new parts: NewPart below. Amber mark: DelayedInserts; red: RejectedInserts. ${s.partsPerInsert === null ? '' : `${s.partsPerInsert.toFixed(1)} new parts per INSERT · `}${countLabel(s.delayed ?? 0)} delayed · ${countLabel(s.rejected ?? 0)} rejected inserts`;
  const pinned = pinnedMs === null ? -1 : cols.findIndex(c => c.startMs === pinnedMs);
  // A pinned column holds the column tooltip; a block under the pointer still shows its own.
  const block = hover?.group != null ? { col: hover.col, group: hover.group } : null;
  const shown = block ? null : pinned >= 0 ? pinned : hover?.col ?? null;
  const hovered = shown !== null ? cols[shown] : null;
  /** Size group of the block at SVG y in a column; null above the stack or outside the plot. */
  const groupAt = (col: number, y: number) => {
    const groups = cols[col]?.groups;
    if (!groups || y < ay || y > ay + ah) return null;
    const offset = (ay + ah - y) / blockH;
    return stackOf(groups, k).find(bar => offset >= bar.base && offset < bar.base + bar.blocks)?.g ?? null;
  };
  const isSelectedBlock = (i: number, g: number) => selected?.group === g && selected.column?.startMs === cols[i].startMs;
  const selectHint = [
    'Parts read per SELECT on this table: ProfileEvents SelectedParts in query_log (QueryFinish).',
    'Line: 95th percentile per minute; gaps: minutes without SELECT.',
    'Rises with active parts: each extra part in the read range is one more part to open.',
    data.readsNow ? `This interval: ${countLabel(data.readsNow.queries)} queries, p95 ${countLabel(Math.round(data.readsNow.p95Parts))} parts, ${countLabel(Math.round(data.readsNow.p95Ms))} ms.` : 'No SELECT in this interval.',
    data.readsPrevious ? `Previous interval: p95 ${countLabel(Math.round(data.readsPrevious.p95Parts))} parts, ${countLabel(Math.round(data.readsPrevious.p95Ms))} ms.` : '',
    partition ? 'Table level: query_log has no partition_id.' : '',
  ].filter(Boolean).join('\n');

  return <svg ref={svgRef} viewBox={`0 0 ${VIEW_WIDTH} ${height}`} role="img" aria-label="Inserts add parts, merges remove them, SELECT reads them" style={{ display: 'block', width: '100%', minWidth: 1100 }}>
    <defs>{[['blue', BLUE], ['teal', TEAL], ['purple', PURPLE], ['red', RED]].map(([name, colour]) =>
      <marker key={name} id={`${id}-${name}`} viewBox="0 0 10 10" refX={8} refY={5} markerWidth={10} markerHeight={10} markerUnits="userSpaceOnUse" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill={colour} /></marker>)}    </defs>

    {/* INSERT queries per minute (table level), or with a partition selected NewPart and DownloadPart in it per minute.
        DelayedInserts / RejectedInserts (table level) marked at the foot of the INSERT bar. */}
    <LaneTitle x={cx} y={it} name={partition ? 'NEW PARTS' : 'INSERT'} unit={partition ? 'PER MIN · SELECTED PARTITION' : 'QUERIES/MIN'} colour={NEW} hint={partition ? newPartsHint : insertHint} />
    {firstLaneData && axis(iy, ih, imax)}
    {cols.map((c, i) => { const v = firstLane(c); return <g key={i} data-first-lane={v ?? undefined}>
      {v !== null && v > 0 && <rect x={colX(i) + 1} y={iy + ih - (v / imax) * ih} width={bw} height={(v / imax) * ih} rx={1.5} fill={NEW} opacity={.8} />}
      {!partition && (c.rejected > 0 || c.delayed > 0) && <rect x={colX(i) + 1} y={iy + ih - 5} width={bw} height={4} fill={c.rejected > 0 ? RED : AMBER}><title>{c.rejected > 0 ? `${countLabel(c.rejected)} RejectedInserts` : `${countLabel(c.delayed)} DelayedInserts`}</title></rect>}
    </g>; })}
    {!firstLaneData && <T x={cx + cw / 2} y={iy + ih / 2} anchor="middle" fill={MUTED}>{partition ? 'New parts unavailable (part_log)' : 'INSERT queries unavailable'}</T>}

    {/* Active parts as blocks: one column per bucket, largest size group at the bottom, L0 on top. */}
    <LaneTitle x={cx} y={at} name="ACTIVE PARTS" unit="BY SIZE GROUP" colour={TEXT} hint={`${scopeHint}. Per minute from part_log, avg (time-weighted), max or min: each part from its creation to its merge or drop; parts active now from system.parts. Parts with no merge or drop in part_log that are no longer active are left out.`} />
    {data.history && axisTicks(top).map(v => { const y = blockY(v); return y >= ay - 2 && <g key={v}>
      <line x1={cx} x2={cx + cw} y1={y} y2={y} stroke={LINE} strokeDasharray={v > 0 ? '3 4' : undefined} />
      <T x={cx - 8} y={y + 3.5} size={10} fill={MUTED} anchor="end">{countLabel(v)}</T>
    </g>; })}
    {cols.map((c, i) => {
      if (!c.groups) return null;
      return <g key={i}>{stackOf(c.groups, k).map(({ g, base, blocks }) => {
        // A hovered block dims every other block; otherwise a legend selection dims the other groups.
        const dim = block ? !(block.col === i && block.group === g) : selectedGroup !== null && selectedGroup !== g && !selected?.column;
        const outlined = (block?.col === i && block.group === g) || isSelectedBlock(i, g);
        return <g key={g} opacity={dim ? .3 : 1}>
          {/* One bar per size group; faint lines mark each block; a gap separates groups. */}
          <rect x={colX(i) + 1} y={ay + ah - (base + blocks) * blockH + 1.5} width={bw} height={blocks * blockH - 1.5} rx={2} fill={COLOURS[g]} />
          {Array.from({ length: blocks - 1 }, (_, b) => { const y = ay + ah - (base + b + 1) * blockH; return <line key={b} x1={colX(i) + 1} x2={colX(i) + 1 + bw} y1={y} y2={y} stroke="#fff" strokeOpacity={.35} />; })}
          {outlined && <rect x={colX(i) + .5} y={ay + ah - (base + blocks) * blockH + 1} width={bw + 1} height={blocks * blockH - .5} rx={2.5} fill="none" stroke={TEXT} strokeWidth={1.5} data-outlined-block={GROUPS[g]} />}
        </g>;
      })}</g>;
    })}
    {data.history && unknown > 0 && <g data-unknown={unknownCause ?? undefined}><rect x={cx} y={ay} width={(unknown < cols.length ? colX(unknown) : cx + cw) - cx} height={ah} fill="var(--bg-secondary)" opacity={.8} />
      <T x={cx + 8} y={ay + ah / 2} size={10} fill={MUTED}>
        <title>{unknownCause === 'part_log' ? 'part_log has no rows before this time (pruned or not yet written): active parts cannot be rebuilt' : 'Parts removed without a logged event'}</title>
        {unknownCause === 'part_log' ? (unknown < cols.length && data.partLogStartMs ? `no part_log before ${clock(data.partLogStartMs)}` : 'no part_log in the range') : unknown < cols.length ? `unknown before ${clock(cols[unknown].startMs)}` : 'unknown'}
      </T></g>}
    {!data.history && <T x={cx + cw / 2} y={ay + ah / 2} anchor="middle" fill={MUTED}>Active-part history unavailable</T>}
    {showLimits && limits && ([[limits.delay, 'parts_to_delay_insert', AMBER], [limits.throw, 'parts_to_throw_insert', RED]] as const).map(([v, name, colour]) => blockY(v) >= ay && <g key={name}>
      <line x1={cx} x2={cx + cw} y1={blockY(v)} y2={blockY(v)} stroke={colour} strokeDasharray="5 4" strokeWidth={1.5} />
      <T x={cx + 4} y={blockY(v) - 5} size={10} fill={colour}>{`${name} ${countLabel(v)}`}</T>
    </g>)}
    {/* Title row, inline: block scale, then per size group colour, name, active parts now, change over the window and time since
        its last successful merge (red when its merges failed). Click a group for details. */}
    {(() => {
      let x = cx + textWidth('ACTIVE PARTS BY SIZE GROUP', 10.5) + 36;
      const scale = <g key="scale"><rect x={x} y={at - 8} width={14} height={Math.min(blockH - 1, 7)} rx={2} fill="#9ca3af" />
        <T x={x + 19} y={at} size={10.5} fill={MUTED}>{`= ${countLabel(k)} part${k === 1 ? '' : 's'}`}</T></g>;
      x += 19 + textWidth(`= ${countLabel(k)} parts`, 10.5) + 22;
      const items = now ? [0, 1, 2, 3, 4, 5].filter(g => now[g] > 0 || Math.round(windowChange?.[g] ?? 0) !== 0).map(g => {
        const bad = failedFrom[g] > 0, last = lastMerge[g];
        const ago = g === 0 ? '' : sinceLabel(last, endMs, window);
        const sel = selectedGroup === g, activate = () => onSelect(sel && !selected?.column ? null : { group: g, column: null });
        const change = windowChange && Math.round(windowChange[g]) !== 0 ? signedCount(windowChange[g]) : '';
        const x0 = x, label = `${GROUPS[g]} ${countLabel(now[g])}${change ? ` ${change}` : ''}${ago ? ` · ${ago}` : ''}`, w = 14 + textWidth(label, 10.5) + 8;
        x += w + 10;
        return <g key={g} role="button" tabIndex={0} aria-pressed={sel} aria-label={`${GROUPS[g]}: ${sel ? 'close' : 'open'} details`} style={{ cursor: 'pointer' }}
          onClick={activate} onKeyDown={event => { if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); activate(); } }}>
          <title>{`${GROUPS[g]}: ${countLabel(now[g])} active parts${change ? ` · ${change} over ${window}` : ''}${g > 0 ? ` · ${last === null ? 'no successful merge from this group observed in loaded history' : `last successful merge from this group ${clock(last)}`}` : ''}${bad ? ` · ${countLabel(failedFrom[g])} failed merge attempts with sources in this group` : ''} · hosts in Servers · click for details`}</title>
          <rect x={x0 - 4} y={at - 12} width={w + 4} height={17} rx={4} fill={sel ? 'rgba(65,124,223,.14)' : 'transparent'} />
          <rect x={x0} y={at - 8} width={9} height={9} rx={2} fill={COLOURS[g]} />
          <T x={x0 + 14} y={at} size={10.5} fill={bad ? RED : TEXT}>{`${GROUPS[g]} `}<tspan fontWeight={700}>{countLabel(now[g])}</tspan>{change && <tspan fontWeight={700} fill={windowChange![g] > 0 ? AMBER : MERGED}>{` ${change}`}<title>{`Change in active parts over ${window}`}</title></tspan>}{ago && <tspan fill={bad ? RED : MUTED} fontWeight={bad ? 700 : 400}>{` · ${ago}`}</tspan>}</T>
        </g>;
      }) : [];
      return <g>{scale}{items}</g>;
    })()}

    {/* Merge attempts per column, stacked by size group of the largest source part (largest at the bottom): each group's
        successful attempts in its colour, then its failed attempts in its shade of red. */}
    <LaneTitle x={cx} y={rt} name="MERGE ACTIVITY" unit={`BY SIZE GROUP · ${perColumn}`} colour={TEXT} hint={`MergeParts in part_log ending in the column, on the hosts in Servers${partition ? ' and the selected partition' : ''}. One per attempt, in the size group of its largest source part. Successful: error = 0. Failed: error other than 0 and 236 (ABORTED); retries count again.`} />
    {data.mergeActivity ? <>
      {[0, amax / 2, amax].map(v => { const y = ry + rh - (v / amax) * rh; return <g key={v}>
        <line x1={cx} x2={cx + cw} y1={y} y2={y} stroke={LINE} strokeDasharray={v > 0 ? '3 4' : undefined} />
        <AxisTick x={cx - 8} y={y} side="left" label={Number.isInteger(v) ? countLabel(v) : v.toFixed(1)} lines={[`${countLabel(v)} merge attempts per column`, 'Size-group colour: successful · red shade: failed', 'Size group of the largest source part · hosts in Servers']} onShow={setAxisHint} onHide={() => setAxisHint(null)} />
      </g>; })}
      {cols.map((c, i) => { const at = c.merge?.attempts; if (!at) return null;
        let top = ry + rh;
        const seg = (count: number, fill: string, key: string) => { if (!count) return null; const h = (count / amax) * rh; top -= h;
          return <rect key={key} x={colX(i) + 1} y={top} width={bw} height={Math.max(.5, h - 1)} rx={1.5} fill={fill} />; };
        return <g key={i} data-merge-attempts={`${sumOf(at.successful)}/${sumOf(at.failed)}`}>
          {[5, 4, 3, 2, 1, 0].flatMap(g => [seg(at.successful[g], COLOURS[g], `s${g}`), seg(at.failed[g], FAILED[g], `f${g}`)])}
          {seg(at.unknownSuccessful, UNKNOWN, 'su')}{seg(at.unknownFailed, RED, 'fu')}
        </g>; })}
      {/* Title row, right: failed attempts' shade per size group present in the window. */}
      {(() => { let x = cx + cw;
        const items = [...failedGroups.map(g => ({ key: `${g}`, label: GROUPS[g], fill: FAILED[g] })), ...(unknownFailed ? [{ key: 'u', label: 'size unknown', fill: RED }] : [])]
          .reverse().map(item => { x -= 14 + textWidth(item.label, 10.5) + 12; return { ...item, x }; }).reverse();
        const failedX = x - textWidth('Failed', 10.5) - 8, sep = failedX - 12, okX = sep - 12 - textWidth('Successful', 10.5);
        return <g data-merge-legend>
          <T x={okX} y={rt} size={10.5}><title>Successful merge attempts: size-group colours, as active parts</title>Successful</T>
          {items.length > 0 && <>
            <line x1={sep} x2={sep} y1={rt - 10} y2={rt + 2} stroke={LINE} />
            <T x={failedX} y={rt} size={10.5} weight={600} fill={RED}>Failed</T>
            {items.map(item => <g key={item.key}><rect x={item.x} y={rt - 8} width={9} height={9} rx={2} fill={item.fill} /><T x={item.x + 14} y={rt} size={10.5}>{item.label}</T></g>)}
          </>}
        </g>; })()}
    </> : <T x={cx + cw / 2} y={ry + rh / 2} anchor="middle" fill={MUTED}>Merge activity unavailable (part_log)</T>}

    {/* Merge pool of the counted hosts: per column, tasks of the scope at the bottom, other pool tasks above; scale 0 to the summed pool size;
        amber mark: a host above its lowering threshold. */}
    <LaneTitle x={cx} y={pt} name="MERGE POOL" unit={pool ? `TASKS · ${pool.hosts}` : 'TASKS'} colour={TEXT} hint={pool ? `metric_log BackgroundMergesAndMutationsPoolTask summed on ${pool.hosts}, average per column, of BackgroundMergesAndMutationsPoolSize. ${poolScope ? `Blue: merges and mutations of ${scopeName} running (part_log duration_ms, system.merges elapsed). ` : ''}${pool.lowerAt > 0 ? `Dashed: above ${countLabel(pool.lowerAt)} tasks the maximum merge size is lowered (number_of_free_entries_in_pool_to_lower_max_size_of_merge). ` : ''}Amber mark: a host above pool size − number_of_free_entries_in_pool_to_lower_max_size_of_merge in a minute of the column.` : 'metric_log unavailable'} />
    {pool ? <g data-merge-pool>
      {cols.map((c, i) => { if (!c.pool) return null;
        const scope = c.pool.scope ?? 0, all = Math.max(c.pool.tasks, scope);
        return <g key={i}>
          {all > scope && <rect x={colX(i) + 1} y={poolY(all)} width={bw} height={Math.max(.5, poolY(scope) - poolY(all) - (scope > 0 ? 1 : 0))} rx={1.5} fill={POOL_OTHER} opacity={.6} />}
          {scope > 0 && <rect x={colX(i) + 1} y={poolY(scope)} width={bw} height={py + ph - poolY(scope)} rx={1.5} fill={BLUE} />}
          {c.pool.lowered.length > 0 && <rect x={colX(i) + 1} y={py + 1} width={bw} height={3} fill={AMBER} />}
        </g>; })}
      <line x1={cx} x2={cx + cw} y1={poolY(pool.max)} y2={poolY(pool.max)} stroke={TEXT} strokeOpacity={.5} />
      <line x1={cx} x2={cx + cw} y1={py + ph} y2={py + ph} stroke={LINE} />
      {pool.lowerAt > 0 && <line x1={cx} x2={cx + cw} y1={poolY(pool.lowerAt)} y2={poolY(pool.lowerAt)} stroke={AMBER} strokeDasharray="4 3" />}
      <AxisTick x={cx - 8} y={poolY(pool.max)} side="left" label={countLabel(pool.max)} lines={['Merge / mutation pool capacity', `${countLabel(pool.max)} concurrent task slots`, `BackgroundMergesAndMutationsPoolSize summed on ${pool.hosts}`]} onShow={setAxisHint} onHide={() => setAxisHint(null)} />
      {pool.lowerAt > 0 && pool.max - pool.lowerAt >= pool.max / 4 && <AxisTick x={cx - 8} y={poolY(pool.lowerAt)} side="left" label={countLabel(pool.lowerAt)} fill={AMBER} lines={['Merge-size reduction threshold', `Above ${countLabel(pool.lowerAt)} concurrent tasks,`, 'ClickHouse reduces the maximum merge size.']} onShow={setAxisHint} onHide={() => setAxisHint(null)} />}
      <AxisTick x={cx - 8} y={py + ph} side="left" label="0" lines={['Concurrent merge / mutation tasks', `Average per column, summed on ${pool.hosts}`, poolScope ? `Blue: ${scopeName} · gray: other pool tasks` : 'Gray: all pool tasks']} onShow={setAxisHint} onHide={() => setAxisHint(null)} />
      {(() => { const items = [...(poolScope ? [{ label: scopeName[0].toUpperCase() + scopeName.slice(1), fill: BLUE }] : []), { label: 'Other pool tasks', fill: POOL_OTHER }];
        let x = cx + cw; const placed = items.reverse().map(item => { x -= 14 + textWidth(item.label, 10.5) + 12; return { ...item, x }; }).reverse();
        return <g>{placed.map(item => <g key={item.label}><rect x={item.x} y={pt - 8} width={9} height={9} rx={2} fill={item.fill} /><T x={item.x + 14} y={pt} size={10.5}>{item.label}</T></g>)}</g>; })()}
    </g> : <T x={cx + cw / 2} y={py + ph / 2} anchor="middle" fill={MUTED}>Merge pool unavailable (metric_log)</T>}

    {/* SELECT: parts read per query, p95, as a line over a soft area; gaps where no SELECT ran. */}
    <LaneTitle x={cx} y={st} name="SELECT" unit="PARTS READ · P95" colour={PURPLE} hint={selectHint} />
    {data.reads && axis(sy, sh, smax)}
    {data.reads ? (() => {
      const runs: { i: number; v: number }[][] = [];
      cols.forEach((c, i) => { if (c.p95Parts === null) return; const last = runs[runs.length - 1]; if (last && last[last.length - 1].i === i - 1) last.push({ i, v: c.p95Parts }); else runs.push([{ i, v: c.p95Parts }]); });
      return runs.map((run, r) => { const pts = run.map(p => `${colX(p.i) + colW / 2},${sy + sh - (p.v / smax) * sh}`);
        return <g key={r}>
          {run.length > 1 && <polygon points={`${pts.join(' ')} ${colX(run[run.length - 1].i) + colW / 2},${sy + sh} ${colX(run[0].i) + colW / 2},${sy + sh}`} fill={PURPLE} opacity={.12} />}
          {run.length > 1 ? <polyline points={pts.join(' ')} fill="none" stroke={PURPLE} strokeWidth={1.8} /> : <circle cx={colX(run[0].i) + colW / 2} cy={sy + sh - (run[0].v / smax) * sh} r={2} fill={PURPLE} />}
        </g>; });
    })() : <T x={cx + cw / 2} y={sy + sh / 2} anchor="middle" fill={MUTED}>SELECT history unavailable</T>}

    {/* Time axis: five ticks across the window. */}
    {cols.length > 0 && [0, 1, 2, 3, 4].map(j => { const i = Math.round(j * (n - 1) / 4), x = j === 4 ? cx + cw : colX(i) + (j === 0 ? 0 : colW / 2);
      return <T key={j} x={x} y={lane} size={10} fill={MUTED} anchor={j === 0 ? 'start' : j === 4 ? 'end' : 'middle'}>{clock(j === 4 ? cols[n - 1].endMs : cols[i].startMs)}</T>; })}

    {/* Zoom band: the columns under a drag. */}
    {dragging && drag && (() => { const a = Math.min(drag.from, drag.to), b = Math.max(drag.from, drag.to);
      return <g pointerEvents="none" data-zoom-band>
        <rect x={colX(a)} y={I0} width={colX(b + 1) - colX(a)} height={END - I0} fill={BLUE} opacity={.12} stroke={BLUE} strokeOpacity={.6} />
        <T x={(colX(a) + colX(b + 1)) / 2} y={I0 - 4} size={10} weight={600} fill={BLUE} anchor="middle">{`${clock(cols[a].startMs)} – ${clock(cols[b].endMs + 60_000)}`}</T>
      </g>; })()}

    {/* Pointer layer: a block shows its size group in that column, click opens its details; elsewhere the column tooltip, click pins the column.
        Drag across columns zooms into them; double-click resets the zoom. */}
    <rect x={cx} y={I0} width={cw} height={END - I0} fill="transparent" data-pointer-layer style={{ cursor: dragging ? 'ew-resize' : block ? 'pointer' : 'crosshair' }}
      onPointerDown={event => {
        dragged.current = false;
        if (!onZoom || event.button !== 0) return;
        const p = pointAt(event, cx, cw, n);
        if (!p) return;
        event.currentTarget.setPointerCapture(event.pointerId);
        setDrag({ from: p.col, to: p.col, x: event.clientX, moved: false });
      }}
      onMouseMove={event => {
        const p = pointAt(event, cx, cw, n);
        if (drag && p && (drag.moved || Math.abs(event.clientX - drag.x) > 4)) { setDrag({ ...drag, to: p.col, moved: true }); setHover(null); return; }
        setHover(p ? { col: p.col, group: groupAt(p.col, p.y) } : null);
      }}
      onPointerUp={() => {
        if (!drag) return;
        setDrag(null);
        if (!drag.moved) return;
        dragged.current = true;
        const range = zoomRange(cols, drag.from, drag.to);
        if (range) onZoom?.(range);
      }}
      onPointerCancel={() => setDrag(null)}
      onMouseLeave={() => { if (!drag) setHover(null); }}
      onDoubleClick={() => onResetZoom?.()}
      onClick={() => {
        // The click that ends a drag neither pins nor selects.
        if (dragged.current) { dragged.current = false; return; }
        if (block) { onSelect(isSelectedBlock(block.col, block.group) ? null : { group: block.group, column: cols[block.col] }); return; }
        if (hover) setPinnedMs(pinned === hover.col ? null : cols[hover.col].startMs);
      }} />

    {/* Insert limits: a chip at the right of the ACTIVE PARTS title row; hover for both limits on a linear gauge, and below it the
        direction over the window toward the limits. */}
    {limits && (() => {
      const state = { bad: RED, warn: AMBER, ok: TEAL }[limitState(limits.total, limits.delay)];
      const partitionLabel = partition ? 'selected partition' : 'largest partition';
      // The chip adds the direction of the indicated partition over the window when part_log has it.
      const arrow = partitionTrend && Math.abs(partitionTrend.perHour) >= .05 ? ` · ${partitionTrend.perHour > 0 ? '↗' : '↘'} ${perHourLabel(partitionTrend.perHour)}` : '';
      const w = 192 + textWidth(partitionLabel, 10.5) - textWidth('largest partition', 10.5) + (arrow ? textWidth(arrow, 10.5) + 4 : 0), x = cx + cw - w, y = at - 14;
      const pw = 300, px = cx + cw - pw, py = y + 26, gx = px + 16, gw = pw - 32, gy = py + 58;
      const lx = (v: number) => gx + Math.min(1, v / limits.throw) * gw;
      const rows = [
        [partitionLabel, countLabel(limits.total), TEXT],
        ['parts_to_delay_insert', countLabel(limits.delay), AMBER],
        ['parts_to_throw_insert', countLabel(limits.throw), RED],
      ] as const;
      return <g onMouseEnter={() => setLimitsOpen(true)} onMouseLeave={() => setLimitsOpen(false)} style={{ cursor: 'default' }}>
        <rect x={x} y={y} width={w} height={20} rx={10} fill="var(--bg-secondary)" stroke={LINE} />
        <circle cx={x + 12} cy={y + 10} r={3.5} fill={state} />
        <T x={x + 21} y={y + 14} size={10.5}><tspan fontWeight={700}>{countLabel(limits.total)}</tspan>{` / ${countLabel(limits.delay)} · ${partitionLabel}`}{arrow && <tspan fill={partitionTrend!.perHour > 0 ? AMBER : MUTED} fontWeight={700}>{arrow}</tspan>}</T>
        {limitsOpen && <g>
          <rect x={px} y={py} width={pw} height={142} rx={8} fill="var(--bg-secondary)" stroke={LINE} style={{ filter: 'drop-shadow(0 2px 8px rgba(0,0,0,.18))' }} />
          <T x={px + 16} y={py + 20} size={11} weight={700}><title>Limits apply per partition on each replica</title>Per-partition limits</T>
          <T x={px + 16} y={py + 36} size={10} fill={MUTED}><title>{`${partitionLabel}: active parts on ${limits.host}; maximum across replicas in scope`}</title>{`partition_id ${limits.partition} · ${limits.host.split('-').slice(-3).join('-')}`}</T>
          {/* Linear, 0 to parts_to_throw_insert: the gap to the limits at true scale. */}
          <rect x={gx} y={gy - 4} width={gw} height={8} rx={4} fill="var(--bg-tertiary, #eceef2)" />
          <rect x={gx} y={gy - 4} width={Math.max(3, lx(limits.total) - gx)} height={8} rx={4} fill={state} />
          <line x1={lx(limits.delay)} x2={lx(limits.delay)} y1={gy - 9} y2={gy + 9} stroke={AMBER} strokeWidth={2} />
          <line x1={lx(limits.throw) - 1} x2={lx(limits.throw) - 1} y1={gy - 9} y2={gy + 9} stroke={RED} strokeWidth={2} />
          {rows.map(([name, value, colour], i) => { const ry0 = py + 92 + i * 17; return <g key={name}>
            <rect x={px + 16} y={ry0 - 8} width={8} height={8} rx={2} fill={i === 0 ? state : colour} />
            <T x={px + 30} y={ry0} size={10.5} fill={i === 0 ? TEXT : colour}>{name}</T>
            <T x={px + pw - 16} y={ry0} size={10.5} weight={700} fill={i === 0 ? TEXT : colour} anchor="end">{value}</T>
          </g>; })}
        </g>}
      </g>;
    })()}

    {/* Hover: one line across every row; beside it a box with the column's values, numbers right-aligned. */}
    {hovered && shown !== null && !dragging && (() => {
      const hx = colX(shown) + colW / 2, groups = hovered.groups;
      // split: a square half one colour, half the other (net = new parts − merged parts).
      type Row = { label: string; value: string; chip?: string; split?: [string, string]; colour?: string; bold?: boolean; sub?: boolean } | 'rule';
      const net = hovered.newParts !== null && hovered.merged !== null ? hovered.newParts - hovered.merged : null;
      const rows: Row[] = [
        // Lane order: INSERT first, with DelayedInserts and RejectedInserts under it.
        { label: partition ? 'INSERT queries /min · table' : 'INSERT queries /min', value: rate(hovered.insertQueries), chip: NEW },
        ...(hovered.delayed ? [{ label: 'DelayedInserts', value: countLabel(hovered.delayed), colour: AMBER, sub: true }] : []),
        ...(hovered.rejected ? [{ label: 'RejectedInserts', value: countLabel(hovered.rejected), colour: RED, sub: true }] : []),
        'rule',
        ...(groups ? [0, 1, 2, 3, 4, 5].filter(g => groups[g] > 0).map(g => ({ label: GROUPS[g], value: countLabel(groups[g]), chip: COLOURS[g] })) : [{ label: 'active parts unknown', value: '' }]),
        'rule',
        { label: 'new parts /min', value: signedRate(hovered.newParts, '+'), chip: NEW },
        { label: 'merged parts /min', value: signedRate(hovered.merged, '−'), chip: MERGED },
        ...(net !== null ? [{ label: 'net /min', value: signedRate(Math.abs(net), net >= 0 ? '+' : '−'), split: [NEW, MERGED] as [string, string], bold: true }] : []),
        // Merge attempts as in the MERGE ACTIVITY lane: counted replicas, size group of the largest source part.
        ...(hovered.merge ? (() => { const at = hovered.merge.attempts, ok = sumOf(at.successful) + at.unknownSuccessful, failed = sumOf(at.failed) + at.unknownFailed;
          return ['rule' as const,
            { label: 'successful merge attempts', value: countLabel(ok), bold: true },
            ...at.successful.flatMap((count, g) => count > 0 ? [{ label: GROUPS[g], value: countLabel(count), chip: COLOURS[g], sub: true }] : []),
            ...(at.unknownSuccessful ? [{ label: 'size unknown', value: countLabel(at.unknownSuccessful), chip: UNKNOWN, sub: true }] : []),
            { label: 'failed merge attempts', value: countLabel(failed), colour: failed ? RED : undefined, bold: true },
            ...at.failed.flatMap((count, g) => count > 0 ? [{ label: GROUPS[g], value: countLabel(count), chip: FAILED[g], colour: RED, sub: true }] : []),
            ...(at.unknownFailed ? [{ label: 'size unknown', value: countLabel(at.unknownFailed), chip: RED, colour: RED, sub: true }] : []),
          ]; })() : []),
        ...(hovered.pool && pool ? ['rule' as const,
          { label: `merge pool tasks /${countLabel(hovered.pool.size)}`, value: hovered.pool.tasks.toFixed(1), chip: POOL_OTHER, colour: pool.lowerAt > 0 && hovered.pool.tasks > pool.lowerAt ? AMBER : undefined },
          ...(hovered.pool.scope !== null ? [{ label: scopeName, value: hovered.pool.scope.toFixed(1), sub: true }] : []),
          ...(hovered.pool.lowered.length ? [{ label: 'max merge size lowered', value: countLabel(hovered.pool.lowered.length), colour: AMBER, bold: true },
            ...hovered.pool.lowered.map(h => ({ label: h.host, value: `${h.tasks.toFixed(1)} / ${countLabel(h.size)}`, colour: AMBER, sub: true }))] : []),
        ] : []),
        'rule',
        { label: 'SELECT p95 parts read', value: hovered.p95Parts !== null ? countLabel(Math.round(hovered.p95Parts)) : '—', chip: PURPLE },
      ];
      // Header: time on the left, total on the right; the box widens to fit both (bold 12 px runs wider than the estimate).
      const title = `${timeLabel(hovered)}${shown === pinned ? ' · pinned' : ''}`, total = groups ? `${countLabel(groups.reduce((a, b) => a + b, 0))} ${value} active parts` : '';
      const w = Math.max(220, Math.ceil((textWidth(title, 12) + textWidth(total, 12)) * 1.15) + 40), lineH = 16, h = 44 + rows.reduce((t, r) => t + (r === 'rule' ? 12 : lineH), 0);
      const bx = hx + w + 14 > cx + cw ? hx - w - 10 : hx + 10, by0 = I0 + 6;
      let y = by0 + 42;
      return <g pointerEvents="none">
        <line x1={hx} x2={hx} y1={I0} y2={END} stroke={TEXT} opacity={.4} />
        <rect x={bx} y={by0} width={w} height={h} rx={8} fill="var(--bg-secondary)" stroke={LINE} style={{ filter: 'drop-shadow(0 2px 8px rgba(0,0,0,.15))' }} />
        <T x={bx + 12} y={by0 + 20} size={12} weight={700}>{title}</T>
        <T x={bx + w - 12} y={by0 + 20} size={12} weight={700} anchor="end">{total}</T>
        <line x1={bx + 12} x2={bx + w - 12} y1={by0 + 28} y2={by0 + 28} stroke={LINE} />
        {rows.map((r, i) => {
          // Separator nearer the row above: more space between it and the row below.
          if (r === 'rule') { y += 12; return <line key={i} x1={bx + 12} x2={bx + w - 12} y1={y - 18} y2={y - 18} stroke={LINE} strokeDasharray="2 3" />; }
          const at = y; y += lineH;
          return <g key={i}>
            {r.chip && <rect x={bx + 12} y={at - 8} width={8} height={8} rx={2} fill={r.chip} />}
            {r.split && <><rect x={bx + 12} y={at - 8} width={4} height={8} rx={1} fill={r.split[0]} /><rect x={bx + 16} y={at - 8} width={4} height={8} rx={1} fill={r.split[1]} /></>}
            {/* Every label starts after the square slot, with or without a square, so the labels line up; size groups of failed merges indent under it. */}
            <T x={bx + (r.sub && !r.chip ? 38 : 26)} y={at} size={11} weight={r.bold ? 700 : 400} fill={r.colour ?? MUTED}>{r.label}</T>
            <T x={bx + w - 12} y={at} size={11} weight={r.bold ? 700 : 600} fill={r.colour ?? TEXT} anchor="end">{r.value}</T>
          </g>;
        })}
      </g>;
    })()}
    {/* Direction over the window, under the limits box, from hovering the limits chip. */}
    {limitsOpen && (partitionTrend || replicaTrend) && (() => {
      type Row = { label: string; value: string; colour: string; sub?: boolean };
      const rising = (v: number) => v > 0 ? AMBER : v < 0 ? MERGED : MUTED;
      const ahead = (t: { hoursToLimit: number | null }) => t.hoursToLimit === null ? 'not rising' : `in ${aheadLabel(t.hoursToLimit)}`;
      const p = data.direction?.partition, rows: Row[] = [
        ...(p && partitionTrend ? [
          { label: partition ? 'selected partition active parts' : 'max active parts per partition', value: countLabel(p.parts), colour: TEXT },
          { label: `change in ${window}`, value: `${signedCount(p.delta)} · ${perHourLabel(partitionTrend.perHour)}`, colour: rising(p.delta), sub: true },
          ...(p.delay > 0 ? [{ label: `parts_to_delay_insert ${countLabel(p.delay)} at this rate`, value: ahead(partitionTrend), colour: MUTED, sub: true }] : []),
        ] : []),
        ...(replica && replicaTrend ? [
          { label: `active parts · ${replica.host}`, value: countLabel(replica.parts), colour: TEXT },
          { label: `change in ${window}`, value: `${signedCount(replica.delta)} · ${perHourLabel(replicaTrend.perHour)}`, colour: rising(replica.delta), sub: true },
          ...(replica.maxTotal > 0 ? [{ label: `max_parts_in_total ${countLabel(replica.maxTotal)} at this rate`, value: ahead(replicaTrend), colour: MUTED, sub: true }] : []),
        ] : []),
      ];
      const pw = 340, px = cx + cw - pw, by = at - 14 + 26 + 142 + 8, h = 40 + rows.length * 17;
      return <g pointerEvents="none" data-direction-box>
        <rect x={px} y={by} width={pw} height={h} rx={8} fill="var(--bg-secondary)" stroke={LINE} style={{ filter: 'drop-shadow(0 2px 8px rgba(0,0,0,.15))' }} />
        <T x={px + 14} y={by + 20} size={11} weight={700}>{`Direction over ${window}`}</T>
        <T x={px + pw - 14} y={by + 20} size={10} fill={MUTED} anchor="end"><title>{`${flow.start.toLocaleString()} → ${flow.end.toLocaleString()}`}</title>part_log</T>
        <line x1={px + 14} x2={px + pw - 14} y1={by + 28} y2={by + 28} stroke={LINE} />
        {rows.map((r, i) => { const y = by + 44 + i * 17; return <g key={i}>
          <T x={px + (r.sub ? 24 : 14)} y={y} size={10.5} fill={r.sub ? MUTED : TEXT}>{r.label}</T>
          <T x={px + pw - 14} y={y} size={10.5} weight={600} fill={r.colour} anchor="end">{r.value}</T>
        </g>; })}
      </g>;
    })()}
    {/* Block hover: one size group in one column. */}
    {block && cols[block.col]?.groups && (() => {
      const c = cols[block.col], g = block.group, merge = c.merge;
      const last = merge?.lastSuccessfulMs[g] ?? null;
      const rows: { label: string; value: string; colour?: string; chip?: string }[] = [
        { label: `${value} active parts`, value: countLabel(c.groups![g]) },
        ...(g === 0 ? [{ label: 'new parts /min', value: signedRate(c.newParts, '+'), chip: NEW }] : []),
        ...(merge ? [
          { label: 'Distinct parts active in interval', value: countLabel(merge.active[g]) },
          { label: 'Source parts in failed merges', value: `${countLabel(merge.affected[g])} / ${countLabel(merge.active[g])}`, colour: merge.affected[g] ? RED : MUTED },
          { label: 'Failed merge attempts with sources in this group', value: countLabel(merge.failedAttempts[g]), colour: merge.failedAttempts[g] ? RED : MUTED },
        ] : []),
      ];
      // Beside the block, centred on it vertically, kept inside the chart.
      const w = 330, h = 48 + rows.length * 16 + 52;
      const bar = stackOf(c.groups!, k).find(item => item.g === g), mid = bar ? ay + ah - (bar.base + bar.blocks / 2) * blockH : ay + ah / 2;
      const bx = colX(block.col + 1) + w + 10 > cx + cw ? colX(block.col) - w - 6 : colX(block.col + 1) + 6;
      const by0 = Math.min(END - h, Math.max(I0, mid - h / 2));
      return <g pointerEvents="none" data-block-tooltip>
        <rect x={bx} y={by0} width={w} height={h} rx={8} fill="var(--bg-secondary)" stroke={LINE} style={{ filter: 'drop-shadow(0 2px 8px rgba(0,0,0,.15))' }} />
        <rect x={bx + 12} y={by0 + 12} width={9} height={9} rx={2} fill={COLOURS[g]} />
        <T x={bx + 26} y={by0 + 20} size={12} weight={700}>{GROUPS[g]}</T>
        <T x={bx + w - 12} y={by0 + 20} size={12} weight={700} anchor="end">{timeLabel(c)}</T>
        <line x1={bx + 12} x2={bx + w - 12} y1={by0 + 28} y2={by0 + 28} stroke={LINE} />
        {rows.map((r, i) => { const y = by0 + 44 + i * 16; return <g key={r.label}>
          {r.chip && <rect x={bx + 12} y={y - 8} width={8} height={8} rx={2} fill={r.chip} />}
          <T x={bx + (r.chip ? 26 : 12)} y={y} size={10.5} fill={r.colour ?? MUTED}>{r.label}</T>
          <T x={bx + w - 12} y={y} size={11} weight={600} fill={r.colour ?? TEXT} anchor="end">{r.value}</T>
        </g>; })}
        <T x={bx + 12} y={by0 + h - 42} size={10.5} fill={MUTED}>Last successful merge from this group</T>
        <T x={bx + 12} y={by0 + h - 27} size={10.5}>{last === null ? 'Not observed in loaded history' : `${durationLabel(c.endMs + 60000 - last)} before interval end (${clock(last)})`}</T>
        <T x={bx + 12} y={by0 + h - 10} size={10} fill={MUTED}>click for details</T>
      </g>;
    })()}
    {s.unattributedMerges ? <T x={cx + cw} y={height - 6} size={10} fill={MUTED} anchor="end"><title>Source part size unknown (created over 8 days ago)</title>{`${countLabel(s.unattributedMerges)} merges not drawn`}</T> : null}
    {axisHint && (() => {
      const w = Math.max(240, ...axisHint.lines.map(line => textWidth(line, 10.5) + 28)), h = 20 + axisHint.lines.length * 17;
      const x = axisHint.side === 'left' ? cx + 8 : cx + cw - w - 8, y = Math.min(END - h, axisHint.y + 8);
      return <g role="tooltip" data-change-axis-tooltip pointerEvents="none">
        <rect x={x} y={y} width={w} height={h} rx={6} fill="var(--bg-secondary)" stroke={LINE} />
        {axisHint.lines.map((line, i) => <T key={i} x={x + 12} y={y + 19 + i * 17} size={10.5} weight={i === 0 ? 600 : 400} fill={i === 0 ? TEXT : MUTED}>{line}</T>)}
      </g>;
    })()}
  </svg>;
}
