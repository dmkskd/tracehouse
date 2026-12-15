import { useId, useState, type MouseEvent, type ReactNode } from 'react';
import { bytesLabel, countLabel } from '../part-lifecycle/model';
import { GROUPS, axisTicks, firstConsistentMinute, stageStates, summarize, type StageState, type Transition } from './model';
import type { LoadedFlow } from './usePartFlow';

const COLOURS = ['#e0a24a', '#c9d8f2', '#a3bce6', '#7d9fd9', '#5a82c6', '#3d64a8'];
const LINE_COLOURS = ['#c98a2e', '#9fb6e0', '#8ba6d8', '#6a8fd0', '#5a82c6', '#3d64a8'];
const BLUE = '#417cdf', TEAL = '#278d81', PURPLE = '#8454ce', RED = '#c64c59', AMBER = '#a87525';
const MUTED = 'var(--text-muted)', TEXT = 'var(--text-primary)', LINE = 'var(--border-primary)';
const STATE_COLOUR: Record<StageState, string> = { ok: TEAL, warn: AMBER, bad: RED };
const clock = (ms: number) => new Date(ms).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
const rate = (value: number | null) => value === null ? '—' : value < 10 ? value.toFixed(1) : countLabel(Math.round(value));

interface Props { flow: LoadedFlow; selectedGroup: number | null; onSelectGroup: (group: number | null) => void; partition?: string | null; scope: string; scopeHint: string }

function T({ x, y, children, size = 12, weight = 400, fill = TEXT, anchor = 'start' }: { x: number; y: number; children: ReactNode; size?: number; weight?: number; fill?: string; anchor?: 'start' | 'middle' | 'end' }) {
  return <text x={x} y={y} fontSize={size} fontWeight={weight} fill={fill} textAnchor={anchor}>{children}</text>;
}
function Pill({ x, y, label, fill }: { x: number; y: number; label: string; fill: string }) {
  const width = label.length * 6.3 + 16;
  return <g><rect x={x} y={y - 13} width={width} height={19} rx={9.5} fill={fill} /><T x={x + width / 2} y={y + 1} size={11} weight={600} fill="#fff" anchor="middle">{label}</T></g>;
}
/** Minute index under the pointer, from screen to SVG coordinates. */
function indexAt(event: MouseEvent<SVGRectElement>, x: number, w: number, n: number) {
  const svg = event.currentTarget.ownerSVGElement, matrix = svg?.getScreenCTM();
  if (!svg || !matrix) return null;
  const point = new DOMPoint(event.clientX, event.clientY).matrixTransform(matrix.inverse());
  return Math.round(Math.min(1, Math.max(0, (point.x - x) / w)) * n);
}
const tickLabel = (v: number) => Number.isInteger(v) ? countLabel(v) : v.toFixed(1);

/** Small time series with a y axis; tick labels sit on the gridlines inside the chart; minutes without a value (null) break the line. */
function Spark({ x, y, w, h, values, colour, reference, start, end, hover, onHover, format }: { x: number; y: number; w: number; h: number; values: (number | null)[]; colour: string; reference?: number; start: number; end: number; hover: number | null; onHover: (index: number | null) => void; format: (v: number) => string }) {
  const known = values.filter((v): v is number => v !== null);
  const ticks = axisTicks(Math.max(...known, reference ?? 0)), hi = ticks[ticks.length - 1], n = Math.max(1, values.length - 1);
  const px = (i: number) => x + (i / n) * w, py = (v: number) => y + h - (v / hi) * h;
  const runs: [number, number][][] = [];
  values.forEach((v, i) => { if (v === null) return; if (i === 0 || values[i - 1] === null) runs.push([]); runs[runs.length - 1].push([px(i), py(v)]); });
  return <g>
    {ticks.map(t => <g key={t}>
      <line x1={x} x2={x + w} y1={py(t)} y2={py(t)} stroke={LINE} strokeDasharray={t === 0 ? undefined : '2 3'} />
      {t > 0 && <T x={x + 3} y={py(t) + 11} size={10} fill={MUTED}>{tickLabel(t)}</T>}
    </g>)}
    {runs.map((run, i) => <g key={i}>
      <path d={`M${run[0][0]},${y + h} L${run.map(([a, b]) => `${a},${b}`).join(' L')} L${run[run.length - 1][0]},${y + h} Z`} fill={colour} opacity={.18} />
      {run.length > 1 ? <path d={`M${run.map(([a, b]) => `${a},${b}`).join(' L')}`} fill="none" stroke={colour} strokeWidth={2} /> : <circle cx={run[0][0]} cy={run[0][1]} r={1.5} fill={colour} />}
    </g>)}
    {reference !== undefined && <line x1={x} x2={x + w} y1={py(reference)} y2={py(reference)} stroke={colour} strokeDasharray="5 3" strokeWidth={1.5} opacity={.8} />}
    {hover !== null && hover < values.length && <g pointerEvents="none">
      <line x1={px(hover)} x2={px(hover)} y1={y} y2={y + h} stroke={TEXT} strokeWidth={1} opacity={.5} />
      <T x={Math.min(Math.max(px(hover), x + 30), x + w - 30)} y={y - 4} size={11} weight={600} anchor="middle">{values[hover] === null ? 'no data' : format(values[hover]!)}</T>
    </g>}
    <rect x={x} y={y} width={w} height={h} fill="transparent" onMouseMove={event => onHover(indexAt(event, x, w, n))} onMouseLeave={() => onHover(null)} />
    <T x={x} y={y + h + 20} size={9} fill={MUTED}>{clock(start)}</T>
    {known.length < values.length && <T x={x + w / 2} y={y + h + 20} size={9} fill={MUTED} anchor="middle">gaps: no queries</T>}
    <T x={x + w} y={y + h + 20} size={9} fill={MUTED} anchor="end">{clock(end)}</T>
  </g>;
}
function Stage({ x, w, title, note, value, state, colour, tip, first, hint }: { x: number; w: number; title: string; note: string; value?: string; state: StageState; colour: string; tip: boolean; first: boolean; hint: string }) {
  const y = 6, h = 40, c = STATE_COLOUR[state], filled = state === 'bad';
  const d = `M${x},${y} L${x + w - (tip ? 14 : 0)},${y} L${x + w},${y + h / 2} L${x + w - (tip ? 14 : 0)},${y + h} L${x},${y + h} ${first ? '' : `L${x + 14},${y + h / 2}`} Z`;
  const tx = x + (first ? 12 : 24);
  return <g>
    <title>{hint}</title>
    <path d={d} fill={filled ? c : 'none'} stroke={c} strokeWidth={state === 'ok' ? 1.2 : 2} />
    <T x={tx} y={y + 17} weight={700} fill={filled ? '#fff' : colour}>{title}</T>
    <T x={tx} y={y + 32} size={11} weight={600} fill={filled ? '#fff' : c}>{note}</T>
    {value && <T x={x + w - (tip ? 22 : 12)} y={y + 25} size={15} weight={700} fill={filled ? '#fff' : colour} anchor="end">{value}</T>}
  </g>;
}

export function FlowScene({ flow, selectedGroup, onSelectGroup, partition, scope, scopeHint }: Props) {
  const id = useId().replace(/:/g, '');
  const [hover, setHover] = useState<number | null>(null);
  const { data, start, end } = flow;
  const s = summarize(data), states = stageStates(data);
  const t0 = data.minutes[0] ?? start.getTime(), t1 = data.minutes[data.minutes.length - 1] ?? end.getTime();
  const x0 = 272, right = 930, limits = data.limits;
  // Column boxes: INSERT 20..230, active parts x0-16..right+16, SELECT right+44..1220. Each stage chevron spans its column.
  const midL = x0 - 16, midR = right + 16, selL = right + 44;

  // Lane: INSERT and SELECT panels start level with the limits bar; the chart sits below the bar.
  const lane = 62, laneH = 98 + 192 + 32;
  const by = lane + 20, bh = 22;
  const cx = x0, cy = lane + 98, cw = right - x0, ch = 192;

  // Size-group cards, with merge arrows in the gaps between neighbours.
  const ky = lane + laneH + 40, gap = 46, kw = (1200 - 5 * gap) / 6, kh = 96, kx = (g: number) => 20 + g * (kw + gap);
  const transitions = (data.transitions ?? []).filter(t => t.from >= 0);
  const sumOf = (rows: Transition[], pick: (t: Transition) => number) => rows.reduce((total, t) => total + pick(t), 0);
  const failedFrom = GROUPS.map((_, g) => sumOf(transitions.filter(t => t.from === g), t => t.failed));
  const next = GROUPS.map((_, g) => sumOf(transitions.filter(t => t.from === g && t.to === g + 1), t => t.merges));
  const jumps = transitions.filter(t => t.merges > 0 && t.to >= 0 && t.to !== t.from && t.to !== t.from + 1);

  const from = data.history ? firstConsistentMinute(data.history) : 0;
  const shown = data.history?.slice(from) ?? null;
  const totals = shown?.map(row => row.reduce((a, b) => a + b, 0)) ?? [];
  const max = axisTicks(Math.max(1, ...totals))[2], n = Math.max(1, (data.history?.length ?? 1) - 1);
  const cpx = (i: number) => cx + ((i + from) / n) * cw, cpy = (v: number) => cy + ch - (v / max) * ch;
  const bands = shown && shown.length ? GROUPS.map((_, g) => {
    const lower = shown.map(row => row.slice(0, g).reduce((a, b) => a + b, 0));
    const upper = shown.map((row, i) => lower[i] + row[g]);
    return `M${upper.map((v, i) => `${cpx(i)},${cpy(v)}`).join(' L')} L${lower.map((v, i) => `${cpx(i)},${cpy(v)}`).reverse().join(' L')} Z`;
  }) : [];
  const delayedMinutes = data.inserts?.map(row => row.delayed + row.rejected > 0) ?? [];
  const failedMinutes = data.rates?.map(row => row.failed > 0) ?? [];
  const lmax = limits ? limits.throw * 1.04 : 1, lx = (v: number) => x0 + Math.min(1, v / lmax) * (right - x0);
  const readsWorse = states.select !== 'ok';
  const height = ky + kh + 34;
  const insertHint = `${s.insertsPerMinute === null ? 'insert queries unavailable' : `${rate(s.insertsPerMinute)} insert queries / min`} · ${s.partsPerInsert === null ? `${countLabel(s.downloaded ?? 0)} parts received from replicas` : `${s.partsPerInsert.toFixed(1)} new parts per insert`} · ${countLabel(s.delayed ?? 0)} delayed · ${countLabel(s.rejected ?? 0)} rejected inserts`;
  const merging = data.merging;
  const mergeHint = `${countLabel(s.failedMerges ?? 0)} failed merges · ${merging ? `${countLabel(merging.running)} merges running · merge pool ${countLabel(merging.poolTask)}/${countLabel(merging.poolSize)} on ${merging.poolHost}` : 'merge state unavailable'}`;
  const selectHint = (() => { const now = data.readsNow, previous = data.readsPrevious;
    return now ? `${countLabel(now.queries)} queries · duration p95 ${countLabel(Math.round(now.p95Ms))} ms${previous ? ` · previous interval: ${countLabel(Math.round(previous.p95Parts))} parts, ${countLabel(Math.round(previous.p95Ms))} ms (dashed)` : ' · no previous interval'}` : 'no SELECT on this table'; })();

  return <svg viewBox={`0 0 1240 ${height}`} role="img" aria-label="Inserts add parts, merges remove them, SELECT reads them" style={{ display: 'block', width: '100%', minWidth: 1100 }}>
    <defs>{[['blue', BLUE], ['teal', TEAL], ['purple', PURPLE], ['red', RED]].map(([name, colour]) =>
      <marker key={name} id={`${id}-${name}`} viewBox="0 0 10 10" refX={8} refY={5} markerWidth={10} markerHeight={10} markerUnits="userSpaceOnUse" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill={colour} /></marker>)}</defs>

    {/* Stage strip: measured state of each stage. */}
    <Stage x={20} w={230 - 20 + 14} first tip title={`INSERT · in +${rate(s.addedPerMinute)}/min`} note={s.rejected ? `${countLabel(s.rejected)} rejected inserts` : s.delayed ? `${countLabel(s.delayed)} delayed inserts` : 'no delayed inserts'} state={states.insert} colour={BLUE} hint={insertHint} />
    <Stage x={midL - 6} w={midR - (midL - 6) + 14} tip first={false} title="ACTIVE PARTS · MERGES" value={`out −${rate(s.removedPerMinute)}/min`}
      note={s.failedMerges ? `${countLabel(s.failedMerges)} failed merges` : limits && limits.total >= limits.delay ? 'over parts_to_delay_insert' : states.merges === 'warn' ? 'close to limit or merge pool full' : 'merges keeping up'} state={states.merges} colour={TEAL} hint={mergeHint} />
    <Stage x={selL - 10} w={1220 - (selL - 10)} tip={false} first={false} title="SELECT" note={readsWorse ? 'more parts per query than before' : 'parts per query unchanged'} state={states.select} colour={PURPLE} hint={selectHint} />

    <rect x={midL} y={lane} width={midR - midL} height={laneH} rx={10} fill="rgba(36,50,72,.035)" stroke={states.merges === 'ok' ? 'none' : STATE_COLOUR[states.merges]} strokeWidth={2} />
    {/* Limits: max active parts per partition, on one replica. */}
    {limits ? <g>
      <T x={x0} y={by - 7} size={10} fill={MUTED}><title>Max active parts per partition. Limits apply per partition on each replica.</title>{`partition_id ${limits.partition} · ${limits.host}`}</T>
      <rect x={x0} y={by} width={right - x0} height={bh} rx={4} fill="none" stroke={LINE} />
      {limits.groups.map((count, g) => { const from = limits.groups.slice(0, g).reduce((a, b) => a + b, 0); return <rect key={g} x={lx(from)} y={by} width={Math.max(0, lx(from + count) - lx(from))} height={bh} fill={COLOURS[g]} stroke={failedFrom[g] ? RED : 'none'} strokeWidth={2} />; })}
      {([[limits.delay, 'parts_to_delay_insert', AMBER, 'middle'], [limits.throw, 'parts_to_throw_insert', RED, 'end']] as const).map(([v, name, colour, anchor]) => <g key={name}>
        <line x1={lx(v)} x2={lx(v)} y1={by - 5} y2={by + bh + 5} stroke={colour} strokeWidth={2.5} />
        <T x={lx(v)} y={by + bh + 17} size={10} weight={600} fill={colour} anchor={anchor}>{`${name} ${countLabel(v)}`}</T>
      </g>)}
      <T x={lx(limits.total) + 10} y={by + 16} size={14} weight={700} fill={limits.total >= limits.delay ? RED : limits.total >= limits.delay * .7 ? AMBER : TEXT}>{`${countLabel(limits.total)} active parts`}</T>
    </g> : <T x={x0} y={by + 16} fill={MUTED}>{data.errors.Limits ? 'Limits unavailable' : 'No active parts'}</T>}

    {/* INSERT panel. */}
    <rect x={20} y={lane} width={210} height={laneH} rx={10} fill="rgba(65,124,223,.07)" stroke={states.insert === 'ok' ? 'none' : STATE_COLOUR[states.insert]} strokeWidth={2} />
    <T x={36} y={lane + 26} size={12} weight={700} fill={BLUE}>{partition && <title>query_log: table level</title>}INSERT</T>
    <T x={36} y={lane + 58} size={24} weight={650} fill={BLUE}><title>{insertHint}</title>{`+${rate(s.addedPerMinute)}`}</T>
    {(s.delayed || s.rejected) ? (() => { const label = s.rejected ? `${countLabel(s.rejected)} rejected` : `${countLabel(s.delayed ?? 0)} delayed`; return <Pill x={218 - (label.length * 6.3 + 16)} y={lane + 26} label={label} fill={s.rejected ? RED : AMBER} />; })() : null}
    <T x={36} y={lane + 76} size={11} fill={MUTED}><title>NewPart, or DownloadPart of an inserted part</title>new parts / min</T>
    {data.rates && <Spark x={36} y={cy} w={178} h={ch} values={data.rates.map(r => r.newParts + r.downloaded)} colour={BLUE} start={t0} end={t1} hover={hover} onHover={setHover} format={v => `${countLabel(v)} parts`} />}
    {delayedMinutes.map((on, i) => on ? <rect key={i} x={36 + (i / Math.max(1, delayedMinutes.length - 1)) * 178 - 1.5} y={cy + ch + 4} width={3} height={5} fill={AMBER} /> : null)}

    {/* Stacked active parts, all size groups. */}
    <T x={cx} y={cy - 10} size={13} weight={600}><title>{`${scopeHint}. Stacked by size group. Before now: estimated back from system.parts using part_log.`}</title>{`Active parts · ${scope}`}</T>
    <T x={cx + cw} y={cy - 10} size={13} weight={700} anchor="end">{s.totalNow === null ? '—' : `${countLabel(s.totalNow)} now`}</T>
    <rect x={cx} y={cy} width={cw} height={ch} fill="none" stroke={LINE} />
    <clipPath id={`${id}-chart`}><rect x={cx} y={cy} width={cw} height={ch} /></clipPath>
    {from > 0 && <g>
      <rect x={cx} y={cy} width={cpx(0) - cx} height={ch} fill="var(--bg-secondary)" opacity={.8} />
      <T x={cx + 8} y={cy + ch / 2} size={10} fill={MUTED}><title>Parts removed without a logged event</title>{`unknown before ${clock(data.minutes[from])}`}</T>
    </g>}
    {bands.map((d, g) => <path key={g} clipPath={`url(#${id}-chart)`} d={d} fill={COLOURS[g]} opacity={selectedGroup === null || selectedGroup === g ? .92 : .3} stroke={failedFrom[g] ? RED : 'none'} strokeWidth={1.5} />)}
    {!data.history && <T x={cx + cw / 2} y={cy + ch / 2} anchor="middle" fill={MUTED}>Active-part history unavailable</T>}
    {axisTicks(Math.max(1, ...totals)).map(t => <g key={t}>
      <line x1={cx} x2={cx + cw} y1={cpy(t)} y2={cpy(t)} stroke={LINE} strokeDasharray={t === 0 ? undefined : '2 3'} />
      {t > 0 && <T x={cx + 5} y={cpy(t) + 12} size={10} fill={MUTED}>{tickLabel(t)}</T>}
    </g>)}
    {delayedMinutes.map((on, i) => on ? <rect key={i} x={cx + (i / Math.max(1, delayedMinutes.length - 1)) * cw - 3} y={cy + ch + 4} width={6} height={6} fill={AMBER} /> : null)}
    {failedMinutes.map((on, i) => on ? <rect key={i} x={cx + (i / Math.max(1, failedMinutes.length - 1)) * cw - 1} y={cy + ch + 12} width={2} height={6} fill={RED} /> : null)}
    {(() => {
      const n = Math.max(1, (data.history?.length ?? 1) - 1);
      const box = hover !== null && data.history && hover < data.history.length ? (() => {
        const hx = cx + (hover / n) * cw, row = data.history[hover], known = hover >= from;
        const lines = known ? [`${countLabel(row.reduce((a, b) => a + b, 0))} active parts`, ...GROUPS.map((name, g) => `${name}: ${countLabel(row[g])}`).filter((_, g) => row[g] > 0)] : ['unknown'];
        const rt = data.rates?.[hover];
        if (rt) {
          lines.push(`+${countLabel(rt.newParts + rt.downloaded)} new parts`);
          if (rt.merges) lines.push(`${countLabel(rt.merges)} merges: ${countLabel(rt.mergedParts)} → ${countLabel(rt.merges)} parts`);
          if (rt.dropped) lines.push(`${countLabel(rt.dropped)} dropped`);
        }
        const bw = 170, bx = hx + bw + 12 > cx + cw ? hx - bw - 8 : hx + 8;
        return <g pointerEvents="none">
          <line x1={hx} x2={hx} y1={cy} y2={cy + ch} stroke={TEXT} opacity={.5} />
          <rect x={bx} y={cy + 6} width={bw} height={22 + lines.length * 15} rx={5} fill="var(--bg-primary, #111)" stroke={LINE} opacity={.95} />
          <T x={bx + 10} y={cy + 22} size={11} weight={700}>{clock(data.minutes[hover])}</T>
          {lines.map((text, i) => <T key={i} x={bx + 10} y={cy + 38 + i * 15} size={11} fill={i === 0 ? TEXT : MUTED}>{text}</T>)}
        </g>;
      })() : null;
      return <>{box}<rect x={cx} y={cy} width={cw} height={ch} fill="transparent" onMouseMove={event => setHover(indexAt(event, cx, cw, n))} onMouseLeave={() => setHover(null)} /></>;
    })()}
    <T x={cx} y={cy + ch + 20} size={9} fill={MUTED}>{clock(t0)}</T>
    <T x={cx + cw} y={cy + ch + 20} size={9} fill={MUTED} anchor="end">{clock(t1)}</T>
    <path d={`M232,${cy + ch - 12} L${midL - 4},${cy + ch - 12}`} stroke={BLUE} strokeWidth={Math.min(12, 3 + (s.addedPerMinute ?? 0) / 12)} opacity={.55} markerEnd={`url(#${id}-blue)`} />

    {/* SELECT panel. */}
    {(() => {
      const sx = selL, sw = 1220 - sx, now = data.readsNow, previous = data.readsPrevious;
      return <g>
        <rect x={sx} y={lane} width={sw} height={laneH} rx={10} fill="rgba(132,84,206,.07)" stroke={readsWorse ? AMBER : 'none'} strokeWidth={2} />
        <path d={`M${midR + 2},${cy + ch / 2} L${sx - 4},${cy + ch / 2}`} stroke={PURPLE} strokeWidth={2} strokeDasharray="4 3" markerEnd={`url(#${id}-purple)`} />
        <T x={sx + 16} y={lane + 26} size={12} weight={700} fill={PURPLE}>{partition && <title>query_log: table level</title>}SELECT</T>
        <T x={sx + 16} y={lane + 58} size={24} weight={650} fill={readsWorse ? AMBER : PURPLE}><title>{selectHint}</title>{now ? countLabel(Math.round(now.p95Parts)) : '—'}</T>
        <T x={sx + 16} y={lane + 76} size={11} fill={MUTED}><title>SelectedParts in query_log, all size groups</title>parts read per query, p95</T>
        {data.reads && <Spark x={sx + 16} y={cy} w={sw - 32} h={ch} values={data.reads.map(r => r.queries > 0 ? r.p95Parts : null)} colour={readsWorse ? AMBER : PURPLE} reference={previous?.p95Parts} start={t0} end={t1} hover={hover} onHover={setHover} format={v => `${countLabel(Math.round(v))} parts / query`} />}
      </g>;
    })()}

    {/* Size-group cards, click for details. Merges to the next group sit in the gap between cards. */}
    <T x={20} y={ky - 12} size={12} weight={600} fill={MUTED}><title>{`Colours as in the chart. L0 = level 0, others by bytes_on_disk. Arrows: merges ${clock(t0)}–${clock(t1)}, largest source part's group → result group.`}</title>Size groups</T>
    {GROUPS.map((name, g) => {
      const x = kx(g), sel = selectedGroup === g, failing = failedFrom[g] > 0;
      const values = data.history?.map(row => row[g]) ?? [], nowN = data.current?.[g].parts ?? values[values.length - 1] ?? 0, delta = values.length ? values[values.length - 1] - values[0] : 0;
      const growing = delta > Math.max(20, (values[0] ?? 0) * .5);
      const activate = () => onSelectGroup(sel ? null : g);
      const levels = data.levels?.[g] ?? [], most = Math.max(1, ...levels.map(l => l.parts)), bw = 8, hx = x + kw - 12 - levels.length * bw, hb = ky + 58;
      const into = jumps.filter(t => t.to === g).map(t => `${countLabel(t.merges)} merges from ${GROUPS[t.from]}`);
      return <g key={name} role="button" tabIndex={0} aria-pressed={sel} aria-label={`${name}: ${sel ? 'close' : 'open'} details`} className="flow-card" style={{ cursor: 'pointer' }} onClick={activate} onKeyDown={event => { if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); activate(); } }}>
        <title>{`${data.current ? `${bytesLabel(data.current[g].bytes)} · ` : ''}${into.length ? `${into.join(' · ')} · ` : ''}${sel ? 'close details' : 'click for details'}`}</title>
        <rect className="flow-card-frame" x={x} y={ky} width={kw} height={kh} rx={8} fill={failing ? 'rgba(198,76,89,.07)' : sel ? 'rgba(65,124,223,.08)' : 'var(--bg-secondary)'} stroke={sel ? BLUE : failing ? RED : LINE} strokeWidth={sel || failing ? 2 : 1} />
        <rect x={x + 10} y={ky + 10} width={24} height={4} rx={2} fill={COLOURS[g]} />
        <T x={x + 10} y={ky + 30} size={11} weight={600} fill={failing ? RED : TEXT}>{name}</T>
        <T x={x + 10} y={ky + 56} size={22} weight={600} fill={failing ? RED : TEXT}>{data.current ? countLabel(nowN) : '—'}</T>
        <T x={x + 10} y={ky + 72} size={10} weight={growing ? 600 : 400} fill={growing ? (failing ? RED : AMBER) : MUTED}>{values.length ? `${delta >= 0 ? '+' : ''}${countLabel(delta)} in window` : ''}</T>
        {/* Active parts per minute in the window, between the count and the level bars. */}
        {values.length > 1 && (() => { const lo = Math.min(...values, 0), hi = Math.max(...values, lo + 1), sx = x + 70, sw = Math.max(20, hx - 10 - sx);
          return <path d={`M${values.map((v, i) => `${sx + (i / (values.length - 1)) * sw},${ky + 60 - ((v - lo) / (hi - lo)) * 20}`).join(' L')}`} fill="none" stroke={growing ? (failing ? RED : AMBER) : LINE_COLOURS[g]} strokeWidth={1.5} />; })()}
        {/* Active parts by merge level, right of the count: one bar per level present. */}
        {levels.length > 0 && <g>
          {levels.map((l, i) => { const h = Math.max(2, (l.parts / most) * 26); return <rect key={l.level} x={hx + i * bw} y={hb - h} width={bw - 2} height={h} fill={COLOURS[g]}><title>{`L${l.level}: ${countLabel(l.parts)} active parts`}</title></rect>; })}
          <T x={x + kw - 12} y={hb + 12} size={9} fill={MUTED} anchor="end">{levels.length === 1 ? `L${levels[0].level}` : `L${levels[0].level}–${levels[levels.length - 1].level}`}</T>
        </g>}
        {/* Footer: the details control. */}
        <path d={`M${x},${ky + kh - 20} H${x + kw} V${ky + kh - 8} a8,8 0 0 1 -8,8 H${x + 8} a8,8 0 0 1 -8,-8 Z`} fill={sel ? 'rgba(65,124,223,.18)' : 'rgba(65,124,223,.08)'} />
        <T x={x + kw / 2} y={ky + kh - 6} size={10} weight={600} fill={BLUE} anchor="middle">{sel ? 'close ▴' : 'details ▾'}</T>
      </g>;
    })}
    {/* Merges into the next group, and failed merges, in the gap after each card. */}
    {GROUPS.map((_, g) => {
      if (g === GROUPS.length - 1 && !failedFrom[g]) return null;
      const gx = kx(g) + kw, my = ky + kh / 2;
      return <g key={`gap-${g}`}>
        {next[g] > 0 && <><path d={`M${gx + 4},${my} L${gx + gap - 4},${my}`} stroke={TEAL} strokeWidth={Math.min(5, 1.5 + Math.log10(next[g] + 1))} markerEnd={`url(#${id}-teal)`} />
          <T x={gx + gap / 2} y={my - 8} size={10} weight={600} fill={TEAL} anchor="middle">{countLabel(next[g])}</T></>}
        {failedFrom[g] > 0 && <T x={gx + gap / 2} y={my + 20} size={10} weight={700} fill={RED} anchor="middle">{`✕ ${countLabel(failedFrom[g])}`}</T>}
      </g>;
    })}
    {s.unattributedMerges ? <T x={20} y={height - 6} size={10} fill={MUTED}><title>Source part size unknown (created over 8 days ago)</title>{`${countLabel(s.unattributedMerges)} merges not drawn`}</T> : null}
  </svg>;
}
