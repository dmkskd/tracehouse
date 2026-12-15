import { useId, type ReactNode } from 'react';
import { bytesLabel, countLabel } from '../part-lifecycle/model';
import { GROUPS, stageStates, summarize, type StageState, type Transition } from './model';
import type { LoadedFlow } from './usePartFlow';

const COLOURS = ['#e0a24a', '#c9d8f2', '#a3bce6', '#7d9fd9', '#5a82c6', '#3d64a8'];
const LINE_COLOURS = ['#c98a2e', '#9fb6e0', '#8ba6d8', '#6a8fd0', '#5a82c6', '#3d64a8'];
const BLUE = '#417cdf', TEAL = '#278d81', PURPLE = '#8454ce', RED = '#c64c59', AMBER = '#a87525';
const MUTED = 'var(--text-muted)', TEXT = 'var(--text-primary)', LINE = 'var(--border-primary)';
const STATE_COLOUR: Record<StageState, string> = { ok: TEAL, warn: AMBER, bad: RED };
const clock = (ms: number) => new Date(ms).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
const rate = (value: number | null) => value === null ? '—' : value < 10 ? value.toFixed(1) : countLabel(Math.round(value));

interface Props { flow: LoadedFlow; selectedGroup: number | null; onSelectGroup: (group: number | null) => void }

function T({ x, y, children, size = 12, weight = 400, fill = TEXT, anchor = 'start' }: { x: number; y: number; children: ReactNode; size?: number; weight?: number; fill?: string; anchor?: 'start' | 'middle' | 'end' }) {
  return <text x={x} y={y} fontSize={size} fontWeight={weight} fill={fill} textAnchor={anchor}>{children}</text>;
}
function Pill({ x, y, label, fill }: { x: number; y: number; label: string; fill: string }) {
  const width = label.length * 6.3 + 16;
  return <g><rect x={x} y={y - 13} width={width} height={19} rx={9.5} fill={fill} /><T x={x + width / 2} y={y + 1} size={11} weight={600} fill="#fff" anchor="middle">{label}</T></g>;
}
function Spark({ x, y, w, h, values, colour, reference, start, end }: { x: number; y: number; w: number; h: number; values: number[]; colour: string; reference?: number; start: number; end: number }) {
  const hi = Math.max(...values, reference ?? 0, 1) * 1.1, n = Math.max(1, values.length - 1);
  const px = (i: number) => x + (i / n) * w, py = (v: number) => y + h - (v / hi) * h;
  const points = values.map((v, i) => `${px(i)},${py(v)}`).join(' L');
  return <g>
    {values.length > 0 && <path d={`M${x},${y + h} L${points} L${x + w},${y + h} Z`} fill={colour} opacity={.18} />}
    {values.length > 0 && <path d={`M${points}`} fill="none" stroke={colour} strokeWidth={2} />}
    {reference !== undefined && <line x1={x} x2={x + w} y1={py(reference)} y2={py(reference)} stroke={colour} strokeDasharray="3 3" opacity={.7} />}
    <T x={x} y={y + h + 13} size={9} fill={MUTED}>{clock(start)}</T><T x={x + w} y={y + h + 13} size={9} fill={MUTED} anchor="end">{clock(end)}</T>
  </g>;
}
function Stage({ x, w, title, note, value, state, colour, tip, first }: { x: number; w: number; title: string; note: string; value?: string; state: StageState; colour: string; tip: boolean; first: boolean }) {
  const y = 6, h = 40, c = STATE_COLOUR[state], filled = state === 'bad';
  const d = `M${x},${y} L${x + w - (tip ? 14 : 0)},${y} L${x + w},${y + h / 2} L${x + w - (tip ? 14 : 0)},${y + h} L${x},${y + h} ${first ? '' : `L${x + 14},${y + h / 2}`} Z`;
  const tx = x + (first ? 12 : 24);
  return <g>
    <path d={d} fill={filled ? c : 'none'} stroke={c} strokeWidth={state === 'ok' ? 1.2 : 2} />
    <T x={tx} y={y + 17} weight={700} fill={filled ? '#fff' : colour}>{title}</T>
    <T x={tx} y={y + 32} size={11} weight={600} fill={filled ? '#fff' : c}>{note}</T>
    {value && <T x={x + w - (tip ? 22 : 12)} y={y + 25} size={15} weight={700} fill={filled ? '#fff' : colour} anchor="end">{value}</T>}
  </g>;
}

export function FlowScene({ flow, selectedGroup, onSelectGroup }: Props) {
  const id = useId().replace(/:/g, '');
  const { data, start, end } = flow;
  const s = summarize(data), states = stageStates(data);
  const t0 = data.minutes[0] ?? start.getTime(), t1 = data.minutes[data.minutes.length - 1] ?? end.getTime();
  const x0 = 262, right = 940, limits = data.limits;

  // Lane: INSERT and SELECT panels start level with the limits bar; the chart sits below the bar.
  const lane = 62, laneH = 322;
  const by = lane + 20, bh = 22;
  const cx = x0, cy = lane + 98, cw = right - x0, ch = 192;

  // Size-group cards, with merge arrows in the gaps between neighbours.
  const ky = lane + laneH + 40, gap = 46, kw = (1200 - 5 * gap) / 6, kh = 96, kx = (g: number) => 20 + g * (kw + gap);
  const transitions = (data.transitions ?? []).filter(t => t.from >= 0);
  const sumOf = (rows: Transition[], pick: (t: Transition) => number) => rows.reduce((total, t) => total + pick(t), 0);
  const within = GROUPS.map((_, g) => sumOf(transitions.filter(t => t.from === g && t.to === g), t => t.merges));
  const failedFrom = GROUPS.map((_, g) => sumOf(transitions.filter(t => t.from === g), t => t.failed));
  const next = GROUPS.map((_, g) => sumOf(transitions.filter(t => t.from === g && t.to === g + 1), t => t.merges));
  const jumps = transitions.filter(t => t.merges > 0 && t.to >= 0 && t.to !== t.from && t.to !== t.from + 1);

  const totals = data.history?.map(row => row.reduce((a, b) => a + b, 0)) ?? [];
  const max = Math.max(1, ...totals) * 1.15, n = Math.max(1, totals.length - 1);
  const cpx = (i: number) => cx + (i / n) * cw, cpy = (v: number) => cy + ch - (v / max) * ch;
  const bands = data.history ? GROUPS.map((_, g) => {
    const lower = data.history!.map(row => row.slice(0, g).reduce((a, b) => a + b, 0));
    const upper = data.history!.map((row, i) => lower[i] + row[g]);
    return `M${upper.map((v, i) => `${cpx(i)},${cpy(v)}`).join(' L')} L${lower.map((v, i) => `${cpx(i)},${cpy(v)}`).reverse().join(' L')} Z`;
  }) : [];
  const delayedMinutes = data.inserts?.map(row => row.delayed + row.rejected > 0) ?? [];
  const failedMinutes = data.rates?.map(row => row.failed > 0) ?? [];
  const lmax = limits ? limits.throw * 1.04 : 1, lx = (v: number) => x0 + Math.min(1, v / lmax) * (right - x0);
  const readsWorse = states.select !== 'ok';
  const height = ky + kh + (jumps.length ? 70 : 34);

  return <svg viewBox={`0 0 1240 ${height}`} role="img" aria-label="Inserts add parts, merges remove them, SELECT reads them" style={{ display: 'block', width: '100%', minWidth: 1100 }}>
    <defs>{[['blue', BLUE], ['teal', TEAL], ['purple', PURPLE], ['red', RED]].map(([name, colour]) =>
      <marker key={name} id={`${id}-${name}`} viewBox="0 0 10 10" refX={8} refY={5} markerWidth={10} markerHeight={10} markerUnits="userSpaceOnUse" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill={colour} /></marker>)}</defs>

    {/* Stage strip: measured state of each stage. */}
    <Stage x={20} w={232} first tip title={`INSERT · in +${rate(s.addedPerMinute)}/min`} note={s.rejected ? `${countLabel(s.rejected)} rejected inserts` : s.delayed ? `${countLabel(s.delayed)} delayed inserts` : 'no delayed inserts'} state={states.insert} colour={BLUE} />
    <Stage x={x0 - 14} w={right - x0 + 30} tip first={false} title="ACTIVE PARTS · MERGES" value={`out −${rate(s.removedPerMinute)}/min`}
      note={s.failedMerges ? `${countLabel(s.failedMerges)} failed merges` : limits && limits.total >= limits.delay ? 'over parts_to_delay_insert' : states.merges === 'warn' ? 'close to limit or merge pool full' : 'merges keeping up'} state={states.merges} colour={TEAL} />
    <Stage x={right + 20} w={1220 - right - 20} tip={false} first={false} title="SELECT" note={readsWorse ? 'more parts per query than before' : 'parts per query unchanged'} state={states.select} colour={PURPLE} />

    {/* Limits: busiest partition on one replica. */}
    {limits ? <g>
      <T x={x0} y={by - 7} size={10} fill={MUTED}>{`Limits · busiest partition ${limits.partition} on ${limits.host} · limits apply per partition on each replica`}</T>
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
    <T x={36} y={lane + 26} size={14} weight={700} fill={BLUE}>INSERT</T>
    <T x={36} y={lane + 72} size={38} weight={650} fill={BLUE}>{`+${rate(s.addedPerMinute)}`}</T>
    <T x={36} y={lane + 92} size={11} fill={MUTED}>new parts / min</T>
    <T x={36} y={lane + 106} size={10} fill={MUTED}>NewPart, or DownloadPart of an inserted part</T>
    {data.rates && <Spark x={36} y={lane + 126} w={178} h={66} values={data.rates.map(r => r.newParts + r.downloaded)} colour={BLUE} start={t0} end={t1} />}
    {delayedMinutes.map((on, i) => on ? <rect key={i} x={36 + (i / Math.max(1, delayedMinutes.length - 1)) * 178 - 1.5} y={lane + 194} width={3} height={6} fill={AMBER} /> : null)}
    <T x={36} y={lane + 236} size={11} fill={MUTED}>{s.insertsPerMinute === null ? 'insert queries unavailable' : `${rate(s.insertsPerMinute)} insert queries / min`}</T>
    <T x={36} y={lane + 252} size={11} fill={s.partsPerInsert && s.partsPerInsert > 2 ? AMBER : MUTED}>{s.partsPerInsert === null ? `${countLabel(s.downloaded ?? 0)} parts received from replicas` : `${s.partsPerInsert.toFixed(1)} new parts per insert`}</T>
    {(s.delayed || s.rejected) ? <Pill x={36} y={lane + 290} label={`${countLabel(s.delayed ?? 0)} delayed · ${countLabel(s.rejected ?? 0)} rejected`} fill={s.rejected ? RED : AMBER} />
      : <T x={36} y={lane + 290} size={11} fill={MUTED}>0 delayed · 0 rejected inserts</T>}

    {/* Stacked active parts, all size groups. */}
    <T x={cx} y={cy - 10} size={13} weight={600}>Active parts, all size groups</T>
    <T x={cx + cw} y={cy - 10} size={13} weight={700} anchor="end">{s.totalNow === null ? '—' : `${countLabel(s.totalNow)} now`}</T>
    <rect x={cx} y={cy} width={cw} height={ch} fill="none" stroke={LINE} />
    {bands.map((d, g) => <path key={g} d={d} fill={COLOURS[g]} opacity={selectedGroup === null || selectedGroup === g ? .92 : .3} stroke={failedFrom[g] ? RED : 'none'} strokeWidth={1.5} />)}
    {!data.history && <T x={cx + cw / 2} y={cy + ch / 2} anchor="middle" fill={MUTED}>Active-part history unavailable</T>}
    <T x={cx + 6} y={cy + 14} size={9} fill={MUTED}>{countLabel(Math.round(max))}</T>
    {delayedMinutes.map((on, i) => on ? <rect key={i} x={cx + (i / Math.max(1, delayedMinutes.length - 1)) * cw - 3} y={cy + ch + 4} width={6} height={6} fill={AMBER} /> : null)}
    {failedMinutes.map((on, i) => on ? <rect key={i} x={cx + (i / Math.max(1, failedMinutes.length - 1)) * cw - 1} y={cy + ch + 12} width={2} height={6} fill={RED} /> : null)}
    <T x={cx} y={cy + ch + 30} size={10} fill={MUTED}>{clock(t0)}</T>
    <T x={cx + cw} y={cy + ch + 30} size={10} fill={MUTED} anchor="end">{clock(t1)}</T>
    <T x={cx + 60} y={cy + ch + 30} size={10} fill={MUTED}>■ delayed inserts · | failed merges · before now: estimated back from system.parts using part_log</T>
    <path d={`M232,${cy + ch - 12} L${cx - 6},${cy + ch - 12}`} stroke={BLUE} strokeWidth={Math.min(12, 3 + (s.addedPerMinute ?? 0) / 12)} opacity={.55} markerEnd={`url(#${id}-blue)`} />

    {/* SELECT panel. */}
    {(() => {
      const sx = right + 34, sw = 1220 - sx, now = data.readsNow, previous = data.readsPrevious;
      return <g>
        <rect x={sx} y={lane} width={sw} height={laneH} rx={10} fill="rgba(132,84,206,.07)" stroke={readsWorse ? AMBER : 'none'} strokeWidth={2} />
        <path d={`M${right + 4},${cy + ch / 2} L${sx - 6},${cy + ch / 2}`} stroke={PURPLE} strokeWidth={2} strokeDasharray="4 3" markerEnd={`url(#${id}-purple)`} />
        <T x={sx + 16} y={lane + 26} size={14} weight={700} fill={PURPLE}>SELECT</T>
        <T x={sx + 16} y={lane + 72} size={38} weight={650} fill={readsWorse ? AMBER : PURPLE}>{now ? countLabel(Math.round(now.p95Parts)) : '—'}</T>
        <T x={sx + 16} y={lane + 92} size={11} fill={MUTED}>parts read per query, p95</T>
        <T x={sx + 16} y={lane + 106} size={10} fill={MUTED}>SelectedParts · reads all groups</T>
        {data.reads && <Spark x={sx + 16} y={lane + 126} w={sw - 32} h={66} values={data.reads.map(r => r.p95Parts)} colour={readsWorse ? AMBER : PURPLE} reference={previous?.p95Parts} start={t0} end={t1} />}
        <T x={sx + 16} y={lane + 236} size={11} fill={MUTED}>{previous ? `previous interval: ${countLabel(Math.round(previous.p95Parts))} (dashed)` : 'no previous interval'}</T>
        <T x={sx + 16} y={lane + 252} size={11} fill={MUTED}>{now ? `duration p95 ${countLabel(Math.round(now.p95Ms))} ms${previous ? ` · was ${countLabel(Math.round(previous.p95Ms))} ms` : ''}` : 'no SELECT on this table'}</T>
        <T x={sx + 16} y={lane + 290} size={11} fill={MUTED}>{now ? `${countLabel(now.queries)} queries` : ''}</T>
      </g>;
    })()}

    {/* Size-group cards, click for details. Merges to the next group sit in the gap between cards. */}
    <T x={20} y={ky - 12} size={12} weight={600} fill={MUTED}>{`By size group · arrows: merges ${clock(t0)}–${clock(t1)}, largest source part's group → result group · click a group for details`}</T>
    {GROUPS.map((name, g) => {
      const x = kx(g), sel = selectedGroup === g, failing = failedFrom[g] > 0;
      const values = data.history?.map(row => row[g]) ?? [], nowN = data.current?.[g].parts ?? values[values.length - 1] ?? 0, delta = values.length ? values[values.length - 1] - values[0] : 0;
      const growing = delta > Math.max(20, (values[0] ?? 0) * .5);
      const lo = Math.min(...values, 0), hi = Math.max(...values, lo + 1), sx = x + 84, sw = kw - 96;
      const activate = () => onSelectGroup(sel ? null : g);
      return <g key={name} role="button" tabIndex={0} aria-pressed={sel} aria-label={`${name} details`} style={{ cursor: 'pointer' }} onClick={activate} onKeyDown={event => { if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); activate(); } }}>
        <rect x={x} y={ky} width={kw} height={kh} rx={8} fill={failing ? 'rgba(198,76,89,.07)' : sel ? 'rgba(65,124,223,.08)' : 'var(--bg-secondary)'} stroke={sel ? BLUE : failing ? RED : LINE} strokeWidth={sel || failing ? 2 : 1} />
        <rect x={x + 10} y={ky + 10} width={24} height={4} rx={2} fill={COLOURS[g]} />
        <T x={x + 10} y={ky + 30} size={11} weight={600} fill={failing ? RED : TEXT}>{name}</T>
        {within[g] > 0 && <T x={x + kw - 10} y={ky + 30} size={10} fill={TEAL} anchor="end">{`↻ ${countLabel(within[g])}`}</T>}
        <T x={x + 10} y={ky + 58} size={22} weight={600} fill={failing ? RED : TEXT}>{data.current ? countLabel(nowN) : '—'}</T>
        <T x={x + 10} y={ky + 74} size={10} fill={MUTED}>{data.current ? bytesLabel(data.current[g].bytes) : ''}</T>
        {values.length > 1 && <path d={`M${values.map((v, i) => `${sx + (i / (values.length - 1)) * sw},${ky + 70 - ((v - lo) / (hi - lo)) * 30}`).join(' L')}`} fill="none" stroke={growing ? (failing ? RED : AMBER) : LINE_COLOURS[g]} strokeWidth={1.5} />}
        <T x={x + 10} y={ky + 89} size={10} weight={growing ? 600 : 400} fill={growing ? (failing ? RED : AMBER) : MUTED}>{values.length ? `${delta >= 0 ? '+' : ''}${countLabel(delta)} in window` : ''}</T>
        <T x={x + kw - 10} y={ky + 89} size={10} fill={BLUE} anchor="end">{sel ? 'close' : 'details'}</T>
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
    {/* Merges that skip a group or go to a smaller group. */}
    {jumps.map((t, i) => {
      const a = kx(t.from) + kw / 2, b = kx(t.to) + kw / 2, y = ky + kh + 4, depth = 22 + (i % 3) * 10;
      return <g key={`jump-${i}`}>
        <path d={`M${a},${y} C${a},${y + depth} ${b},${y + depth} ${b},${y + 2}`} fill="none" stroke={TEAL} strokeWidth={1.2} strokeDasharray="4 3" markerEnd={`url(#${id}-teal)`} opacity={.8} />
        <T x={(a + b) / 2} y={y + depth - 2} size={10} fill={TEAL} anchor="middle">{`${countLabel(t.merges)} ${GROUPS[t.from]} → ${GROUPS[t.to]}`}</T>
      </g>;
    })}
    {s.unattributedMerges ? <T x={20} y={height - 6} size={10} fill={MUTED}>{`${countLabel(s.unattributedMerges)} merges with an unknown source size are not drawn`}</T> : null}
  </svg>;
}
