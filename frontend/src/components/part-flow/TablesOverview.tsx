import { limitState, type TableRow, type TableState } from '@tracehouse/core';
import { countLabel, rateLabel as rate } from './format';

const COLOUR: Record<TableState, string> = { bad: '#c64c59', warn: '#a87525', ok: '#278d81' };
const NEW = '#d08f2a', MERGED = '#3d6ca8', RED = '#c64c59', AMBER = '#a87525';

/** Max active parts per partition on a linear scale to parts_to_throw_insert; amber tick at parts_to_delay_insert, red at the end. */
export function LimitBar({ parts, delay, max, width = 180 }: { parts: number; delay: number; max: number; width?: number }) {
  const scale = Math.max(max, parts, 1), colour = COLOUR[limitState(parts, delay)];
  return <span className="gauge" title={`${countLabel(parts)} active parts · parts_to_delay_insert ${countLabel(delay)} · parts_to_throw_insert ${countLabel(max)}`}>
    <span className="track" style={{ width }}>
      <span className="fill" style={{ width: Math.max(2, parts / scale * width), background: colour }} />
      {delay > 0 && <span className="tick" style={{ left: delay / scale * width - 1, background: AMBER }} />}
      <span className="tick" style={{ left: width - 2, background: RED }} />
    </span>
    <span><b style={{ color: delay > 0 && parts >= delay ? COLOUR.bad : undefined }}>{countLabel(parts)}</b> <span className="muted">/ {countLabel(delay)}</span></span>
  </span>;
}

/** Compact bar of active parts on `scale`, coloured by parts_to_delay_insert. */
export function LoadBar({ parts, delay, scale, width }: { parts: number; delay: number; scale: number; width?: number }) {
  return <span aria-hidden="true" style={{ display: 'block', flex: 'none', width: width ?? '100%', height: 3, borderRadius: 2, background: 'var(--bg-tertiary)', overflow: 'hidden' }}>
    <span style={{ display: 'block', height: 3, width: `${Math.min(100, Math.max(2, parts / Math.max(1, scale) * 100))}%`, background: COLOUR[limitState(parts, delay)] }} />
  </span>;
}

/** NewPart (dashed amber) vs MergeParts (blue) per bucket over the window, on one scale. */
function Spark({ created, merged, width = 130, height = 26 }: { created: number[]; merged: number[]; width?: number; height?: number }) {
  const top = Math.max(1, ...created, ...merged), n = Math.max(2, created.length);
  const points = (values: number[]) => values.map((v, i) => `${(i / (n - 1)) * width},${height - 1 - (v / top) * (height - 3)}`).join(' ');
  return <svg width={width} height={height} aria-hidden="true" style={{ display: 'block' }}>
    <polygon points={`${points(merged)} ${width},${height} 0,${height}`} fill={MERGED} opacity={.12} />
    <polyline points={points(merged)} fill="none" stroke={MERGED} strokeWidth={1.5} />
    <polyline points={points(created)} fill="none" stroke={NEW} strokeWidth={1.4} strokeDasharray="3 2" />
  </svg>;
}

const Title = ({ name, unit, colour, right }: { name: string; unit?: string; colour?: string; right?: boolean }) =>
  <th className={right ? 'num' : undefined}>{name}{unit && <> <span style={{ color: colour }}>{unit}</span></>}</th>;

export function TablesOverview({ rows, minutes, canOpen, onOpen }: { rows: TableRow[]; minutes: number; canOpen: (row: TableRow) => boolean; onOpen: (row: TableRow) => void }) {
  const zero = (value: number, text: string, colour?: string) => value ? <span style={{ color: colour }}>{text}</span> : <span className="muted">0</span>;
  const line = (row: TableRow) => {
    const open = canOpen(row), active = row.newParts + row.mergedParts > 0;
    return <tr key={`${row.database}.${row.table}`} className={open ? 'open' : undefined} tabIndex={open ? 0 : undefined}
      onClick={open ? () => onOpen(row) : undefined} onKeyDown={open ? event => { if (event.key === 'Enter') onOpen(row); } : undefined}>
      <td><span className="dot" style={{ background: COLOUR[row.state] }} /><span className="muted">{row.database}.</span><span className={open ? 'link' : undefined}>{row.table}</span></td>
      <td title={`partition_id ${row.partition} on ${row.host}`}><LimitBar parts={row.maxParts} delay={row.delay} max={row.throw} /></td>
      <td title={`On ${row.host}`}>{active ? <Spark created={row.newSeries} merged={row.mergedSeries} /> : <span className="muted">—</span>}</td>
      <td className="num">{zero(row.newParts, rate(row.newParts / minutes))}</td>
      <td className="num">{zero(row.mergedParts, rate(row.mergedParts / minutes))}</td>
      <td className="num">{zero(row.failedMerges, countLabel(row.failedMerges), RED)}</td>
      <td className="num">{zero(row.delayedInserts, countLabel(row.delayedInserts), AMBER)}</td>
    </tr>;
  };
  return <section className="tables card">
    <table>
      <thead><tr>
        <Title name="TABLE" />
        <Title name="MAX ACTIVE PARTS" unit="PER PARTITION / parts_to_delay_insert" colour="var(--text-primary)" />
        <Title name="NEWPART VS" unit="MERGEPARTS" colour={MERGED} />
        <Title name="NEW" unit="PARTS/MIN" colour={NEW} right />
        <Title name="MERGED" unit="PARTS/MIN" colour={MERGED} right />
        <Title name="FAILED" unit="MERGES" colour={RED} right />
        <Title name="DELAYED" unit="INSERTS" colour={AMBER} right />
      </tr></thead>
      <tbody>{rows.map(line)}</tbody>
    </table>
    {!rows.length && <p className="muted" style={{ padding: '12px 14px' }}>No active parts in MergeTree tables</p>}
  </section>;
}
