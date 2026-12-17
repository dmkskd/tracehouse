import { css } from '@emotion/css';
import type { MinuteMerge } from '@tracehouse/core';
import { createTracehousePortal } from '../../providers/TracehousePortal';
import { COLOURS } from './FlowScene';
import { bytesLabel, countLabel, durationLabel, timeOn } from './format';

/** A part of the block table, as the hover shows it. */
export interface HoverPart { name: string; host: string; partition: string; bytes: number; rows: number; level: number; bornMs: number; diedMs: number | null; mergedInto: string }
type Row = { label: string; value: string; colour?: string; chip?: string } | 'rule';

const box = css`
  position: fixed; z-index: 1000; pointer-events: none; min-width: 280px; max-width: 420px; visibility: hidden;
  background: var(--bg-secondary); border: 1px solid var(--border-primary); border-radius: 8px; box-shadow: 0 2px 8px rgba(0,0,0,.15);
  padding: 10px 12px; font-size: 11px; color: var(--text-primary);
  .h { display: flex; justify-content: space-between; gap: 16px; font-size: 12px; font-weight: 700; padding-bottom: 7px; border-bottom: 1px solid var(--border-primary); margin-bottom: 6px; }
  .r { display: flex; justify-content: space-between; gap: 16px; padding: 1.5px 0; color: var(--text-muted); }
  .r b { font-weight: 600; color: var(--text-primary); text-align: right; overflow-wrap: anywhere; }
  .r i { display: inline-block; width: 8px; height: 8px; border-radius: 2px; margin-right: 6px; }
  .rule { border-top: 1px dashed var(--border-primary); margin: 6px 0; }
  .mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; }
`;

/** Hover of a block table row: the part, then the merge running in the minute with it as a source. Fixed at the pointer, kept in the viewport. */
export function PartHover({ part, merge, mergesLoaded, refMs, x, y }: { part: HoverPart; merge: MinuteMerge | null; mergesLoaded: boolean; /** The block's minute: times on another day show their date. */ refMs: number; x: number; y: number }) {
  const time = (ms: number) => timeOn(ms, refMs);
  const failed = merge && merge.error !== 0 && merge.error !== 236;
  const rows: Row[] = [
    { label: 'rows', value: countLabel(part.rows) },
    { label: 'level', value: String(part.level) },
    { label: 'partition_id', value: part.partition },
    { label: 'host', value: part.host },
    { label: 'created', value: time(part.bornMs) },
    { label: 'state', value: part.diedMs === null ? 'active' : `${part.mergedInto ? 'merged' : 'removed'} ${time(part.diedMs)}` },
    'rule',
    ...(merge ? [
      { label: merge.kind, value: merge.kind === 'MutatePart' ? '' : merge.reason, chip: failed ? '#c64c59' : merge.sizeGroup >= 0 ? COLOURS[merge.sizeGroup] : undefined },
      { label: 'source parts', value: countLabel(merge.sources) },
      { label: 'result part', value: merge.part },
      { label: 'started', value: time(merge.startMs) },
      merge.running ? { label: 'running', value: `${Math.round(merge.progress * 100)}%` } : { label: 'ended', value: time(merge.endMs) },
      { label: 'duration', value: `${durationLabel(merge.endMs - merge.startMs)}${merge.running ? '+' : ''}` },
      ...(merge.error ? [{ label: merge.error === 236 ? 'cancelled' : 'error', value: `${merge.error} ${merge.errorName}`, colour: failed ? '#c64c59' : undefined }] : []),
    ] : [{ label: mergesLoaded ? 'no merge with this source part' : 'loading merges…', value: '' }]),
  ];
  const place = (element: HTMLDivElement | null) => {
    if (!element) return;
    const w = element.offsetWidth, h = element.offsetHeight;
    element.style.left = `${x + 14 + w > window.innerWidth - 8 ? x - w - 14 : x + 14}px`;
    element.style.top = `${Math.max(8, Math.min(y + 14, window.innerHeight - h - 8))}px`;
    element.style.visibility = 'visible';
  };
  return createTracehousePortal(<div ref={place} className={box} role="tooltip">
    <div className="h"><span className="mono">{part.name}</span><span>{bytesLabel(part.bytes)}</span></div>
    {rows.map((r, i) => r === 'rule' ? <div key={i} className="rule" /> : <div key={i} className="r">
      <span>{r.chip && <i style={{ background: r.chip }} />}{r.label}</span><b className={r.label === 'result part' ? 'mono' : undefined} style={r.colour ? { color: r.colour } : undefined}>{r.value}</b>
    </div>)}
    {merge?.exception && <div className="r" style={{ marginTop: 4, color: '#c64c59', display: 'block' }}>{merge.exception}</div>}
  </div>, document.body);
}
