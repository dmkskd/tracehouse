import { useEffect, useId, useRef, useState } from 'react';
import { css } from '@emotion/css';
import { sortPartitions, type PartitionOption, type PartitionSort } from '@tracehouse/core';
import { serverSelectorStyle } from '../timeline/TimeTravelServerSelector.styles';
import { segmentsStyle } from '../timeline/TimeTravelSegments.styles';
import { LoadBar } from './TablesOverview';
import { countLabel, rateLabel } from './format';

const SORTS: [PartitionSort, string, string][] = [
  ['parts', 'Active parts', 'active parts now'],
  ['delta', 'Δ', 'active parts at the end of the window − at its start'],
  ['newParts', 'NewPart/min', 'NewPart per minute in the window'],
];
const panel = css`
  & .tt-server-panel { width: min(520px, calc(100vw - 48px)); }
  & .pp-row { display: grid; grid-template-columns: minmax(0, 1.4fr) minmax(0, 1.6fr) 0.7fr 0.9fr 0.7fr; align-items: center; gap: 10px; padding: 6px; font-size: 12px; }
  & .pp-head { color: var(--text-muted); font-size: 11px; padding-top: 8px; }
  & .pp-option { cursor: pointer; } & .pp-option:hover, & .pp-option:focus-visible { background: var(--bg-tertiary); }
  & .pp-num { text-align: right; font-variant-numeric: tabular-nums; }
  & .pp-mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; overflow: hidden; text-overflow: ellipsis; }
  & .pp-parts { display: flex; align-items: center; gap: 8px; }
  & .pp-muted { color: var(--text-muted); }
  & .pp-sort { display: flex; align-items: center; gap: 8px; padding: 8px 0 2px; font-size: 11px; color: var(--text-muted); }
`;

const signed = (value: number) => value > 0 ? `+${countLabel(value)}` : value < 0 ? `−${countLabel(-value)}` : '0';

/** Single-choice partition_id picker: each partition on the counted replica holding the most active parts of it. */
export function PartitionPicker({ options, value, minutes, onChange }: { options: PartitionOption[]; value: string | null; minutes: number; onChange: (partition: string | null) => void }) {
  const [open, setOpen] = useState(false);
  const [search, setSearch] = useState('');
  const [sort, setSort] = useState<PartitionSort>('parts');
  const rootRef = useRef<HTMLDivElement>(null);
  const searchRef = useRef<HTMLInputElement>(null);
  const panelId = useId();
  useEffect(() => {
    if (!open) return;
    searchRef.current?.focus();
    const close = (event: PointerEvent) => { if (!rootRef.current?.contains(event.target as Node)) setOpen(false); };
    document.addEventListener('pointerdown', close, true);
    return () => document.removeEventListener('pointerdown', close, true);
  }, [open]);
  const pick = (partition: string | null) => { onChange(partition); setOpen(false); };
  const matching = sortPartitions(options.filter(option => option.partition.toLowerCase().includes(search.toLowerCase())), sort);
  const top = Math.max(1, ...options.map(option => Math.max(option.parts, option.delay)));
  return <div className={`${serverSelectorStyle} ${panel}`} ref={rootRef} onKeyDown={event => { if (event.key === 'Escape') setOpen(false); }}>
    <div className="tt-server-dropdown">
      <button type="button" className="tt-server-trigger" aria-expanded={open} aria-controls={panelId} onClick={() => { setSearch(''); setOpen(!open); }}>
        <span className="tt-server-summary">{value === null ? 'All partitions' : `partition_id ${value}`}</span><span aria-hidden="true">▾</span>
      </button>
      {open && <div id={panelId} className="tt-server-panel">
        <input ref={searchRef} className="tt-server-search" type="search" aria-label="Search partitions" placeholder="Search partition_id…" value={search} onChange={event => setSearch(event.target.value)} />
        <div className="pp-sort"><span>Sort</span>
          <div className={segmentsStyle} role="group" aria-label="Sort partitions">
            {SORTS.map(([key, label, hint]) => <button key={key} type="button" aria-pressed={sort === key} title={hint} onClick={() => setSort(key)}>{label}</button>)}
          </div>
        </div>
        <button type="button" className="tt-server-all" aria-pressed={value === null} onClick={() => pick(null)}>All partitions ({countLabel(options.length)})</button>
        <div className="pp-row pp-head" aria-hidden="true">
          <span>partition_id</span><span title="active parts now · parts_to_delay_insert">Active parts</span>
          <span className="pp-num" title={SORTS[1][2]}>Δ</span><span className="pp-num" title={SORTS[2][2]}>NewPart/min</span>
          <span className="pp-num" title="MergeParts with an error other than ABORTED, in the window">Failed merges</span>
        </div>
        <div className="tt-server-options">
          {matching.map(option => <div key={option.partition} className="pp-row pp-option" style={{ fontWeight: option.partition === value ? 600 : undefined }}
            role="button" tabIndex={0} title={option.host ? `${option.host} · parts_to_delay_insert ${countLabel(option.delay)}` : undefined}
            onClick={() => pick(option.partition)} onKeyDown={event => { if (event.key === 'Enter') pick(option.partition); }}>
            <span className="pp-mono">{option.partition}</span>
            <span className="pp-parts"><LoadBar parts={option.parts} delay={option.delay} scale={top} width={70} />{countLabel(option.parts)}</span>
            <span className={`pp-num${option.delta ? '' : ' pp-muted'}`}>{signed(option.delta)}</span>
            <span className={`pp-num${option.newParts ? '' : ' pp-muted'}`}>{rateLabel(option.newParts / minutes)}</span>
            <span className={`pp-num${option.failed ? '' : ' pp-muted'}`} style={{ color: option.failed ? '#c64c59' : undefined }}>{countLabel(option.failed)}</span>
          </div>)}
          {!matching.length && <div className="tt-server-empty">No matching partitions</div>}
        </div>
      </div>}
    </div>
  </div>;
}
