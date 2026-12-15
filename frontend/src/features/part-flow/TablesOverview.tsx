import { countLabel } from '../part-lifecycle/model';
import type { TableRow, TableState } from './model';

const COLOUR: Record<TableState, string> = { bad: '#c64c59', warn: '#a87525', ok: '#278d81' };

/** Active parts against parts_to_delay_insert (amber tick) and parts_to_throw_insert (bar end). */
export function LimitBar({ parts, delay, max, width = 200 }: { parts: number; delay: number; max: number; width?: number }) {
  const scale = Math.max(max, parts, 1), colour = delay > 0 && parts >= delay ? COLOUR.bad : delay > 0 && parts >= delay / 2 ? COLOUR.warn : COLOUR.ok;
  return <span title={`${countLabel(parts)} active parts · parts_to_delay_insert ${countLabel(delay)} · parts_to_throw_insert ${countLabel(max)}`}
    style={{ position: 'relative', display: 'inline-block', width, height: 12, border: '1px solid var(--border-primary)', borderRadius: 3, verticalAlign: 'middle' }}>
    <span style={{ position: 'absolute', left: 0, top: 0, bottom: 0, width: `${Math.max(1, parts / scale * 100)}%`, background: colour, borderRadius: 2 }} />
    {delay > 0 && <span style={{ position: 'absolute', top: -3, bottom: -3, width: 2, left: `${delay / scale * 100}%`, background: COLOUR.warn }} />}
  </span>;
}

export function TablesOverview({ rows, minutes, canOpen, onOpen }: { rows: TableRow[]; minutes: number; canOpen: (row: TableRow) => boolean; onOpen: (row: TableRow) => void }) {
  const line = (row: TableRow) => {
    const open = canOpen(row);
    return <tr key={`${row.database}.${row.table}`} className={open ? 'open' : undefined} tabIndex={open ? 0 : undefined}
      onClick={open ? () => onOpen(row) : undefined} onKeyDown={open ? event => { if (event.key === 'Enter') onOpen(row); } : undefined}>
      <td><span className="dot" style={{ background: COLOUR[row.state] }} /><span className={open ? 'link' : undefined}>{row.database}.{row.table}</span></td>
      <td><LimitBar parts={row.maxParts} delay={row.delay} max={row.throw} /></td>
      <td className="num" style={{ color: row.delay > 0 && row.maxParts >= row.delay ? COLOUR.bad : undefined }}>{countLabel(row.maxParts)}</td>
      <td className="num">{(row.newParts / minutes).toFixed(1)}</td>
      <td className="num" style={{ color: row.failedMerges ? COLOUR.bad : undefined }}>{row.failedMerges ? countLabel(row.failedMerges) : ''}</td>
      <td className="num" style={{ color: row.delayedInserts ? COLOUR.warn : undefined }}>{row.delayedInserts ? countLabel(row.delayedInserts) : ''}</td>
    </tr>;
  };
  return <section className="tables">
    <table>
      <thead><tr><th>Table</th><th colSpan={2}>Max active parts per partition, against limits</th><th className="num">New parts / min</th><th className="num">Failed merges</th><th className="num">Delayed inserts</th></tr></thead>
      <tbody>{rows.map(line)}</tbody>
    </table>
    {!rows.length && <p className="muted">No active parts in MergeTree tables</p>}
  </section>;
}
