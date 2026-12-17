import { useEffect, useId, useRef, useState } from 'react';
import { css } from '@emotion/css';
import { filterPartitions, sinceLabel, sortPartitions, windowLabel, type PartitionFilter, type PartitionOption, type PartitionSort } from '@tracehouse/core';
import { serverSelectorStyle } from '../timeline/TimeTravelServerSelector.styles';
import { segmentsStyle } from '../timeline/TimeTravelSegments.styles';
import { LoadBar } from './TablesOverview';
import { countLabel, rateLabel } from './format';

/** Column headers, each sorts the list; a second click reverses it. `range`: the chart's time range, as 1h or 19m. */
const columns = (range: string): [PartitionSort, string, string, boolean][] => [
  ['partition', 'partition_id', '', false],
  ['parts', 'Active parts', 'active parts now · parts_to_delay_insert', false],
  ['delta', 'Δ', `active parts at the end of the ${range} range − at its start`, true],
  ['newParts', 'NewPart/min', `NewPart per minute in the last ${range}`, true],
  ['lastNewPart', 'Last NewPart', `time since the latest NewPart in the partition; >${range}: none in the last ${range}`, true],
  ['failed', 'Failed', `failed merges in the last ${range}: MergeParts with an error other than ABORTED`, true],
];
const panel = css`
  & .tt-server-panel { width: min(620px, calc(100vw - 48px)); }
  & .pp-row { display: grid; grid-template-columns: minmax(0, 1.4fr) minmax(0, 1.6fr) 0.6fr 0.9fr 0.9fr 0.7fr; align-items: center; gap: 10px; padding: 6px; font-size: 12px; }
  & .pp-head { color: var(--text-muted); font-size: 11px; padding-top: 8px; }
  & .pp-option { cursor: pointer; } & .pp-option:hover, & .pp-option:focus-visible { background: var(--bg-tertiary); }
  & .pp-num { text-align: right; font-variant-numeric: tabular-nums; }
  & .pp-mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; overflow: hidden; text-overflow: ellipsis; }
  & .pp-parts { display: flex; align-items: center; gap: 8px; }
  & .pp-muted { color: var(--text-muted); }
  & .pp-head button { font: inherit; color: inherit; background: none; border: none; padding: 0; cursor: pointer; text-align: inherit; }
  & .pp-head button:hover, & .pp-head button[aria-sort] { color: var(--text-primary); }
  & .pp-head .pp-arrow { margin-left: 3px; opacity: .45; } & .pp-head button[aria-sort] .pp-arrow, & .pp-head button:hover .pp-arrow { opacity: 1; }
  & .pp-filter { display: flex; align-items: center; flex-wrap: wrap; gap: 6px; padding: 8px 0 2px; font-size: 12px; color: var(--text-muted); }
  & .pp-filter .pp-gap { margin-left: 8px; }
  & .pp-segments { padding: 2px; border-radius: 7px; background: var(--bg-tertiary); }
  & .pp-segments button { font-size: 12px; color: var(--text-secondary); }
  & .pp-segments button[aria-pressed='true'] { color: var(--text-primary); }
  & .pp-segments button b { margin-left: 4px; color: var(--text-primary); font-weight: 600; }
`;

const signed = (value: number) => value > 0 ? `+${countLabel(value)}` : value < 0 ? `−${countLabel(-value)}` : '0';

/** Single-choice partition_id picker: each partition on the counted replica holding the most active parts of it. */
export function PartitionPicker({ options, value, minutes, endMs, onChange }: { options: PartitionOption[]; value: string | null; minutes: number; endMs: number | null; onChange: (partition: string | null) => void }) {
  const [open, setOpen] = useState(false);
  const [search, setSearch] = useState('');
  const [sort, setSort] = useState<PartitionSort>('parts');
  const [descending, setDescending] = useState(true);
  const [filter, setFilter] = useState<PartitionFilter>({});
  // A new column sorts in its natural order (partition_id ascending, the rest highest or latest first); the same column again reverses it.
  const sortBy = (key: PartitionSort) => { setDescending(key === sort ? !descending : key !== 'partition'); setSort(key); };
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
  const searched = options.filter(option => option.partition.toLowerCase().includes(search.toLowerCase()));
  const matching = sortPartitions(filterPartitions(searched, filter, endMs), sort, descending);
  // Each chip toggles; its count is what it would keep on its own.
  const count = (only: PartitionFilter) => filterPartitions(searched, only, endMs).length;
  const chip = (label: string, on: boolean, toggle: PartitionFilter, n: number, hint: string) =>
    // A filter that would keep nothing is off and disabled; one that is on can always be switched off.
    <button key={label} type="button" aria-pressed={on} disabled={!on && n === 0} title={hint} onClick={() => setFilter({ ...filter, ...(on ? Object.fromEntries(Object.keys(toggle).map(k => [k, undefined])) : toggle) })}>{label}<b>{countLabel(n)}</b></button>;
  const range = windowLabel(minutes);
  // NewPart in the last 5m, 15m, 1h shorter than the range, and the whole range.
  const spans = [...[5, 15, 60].filter(m => m < minutes), minutes];
  const top = Math.max(1, ...options.map(option => Math.max(option.parts, option.delay)));
  return <div className={`${serverSelectorStyle} ${panel}`} ref={rootRef} onKeyDown={event => { if (event.key === 'Escape') setOpen(false); }}>
    <div className="tt-server-dropdown">
      <button type="button" className="tt-server-trigger" aria-expanded={open} aria-controls={panelId} onClick={() => { setSearch(''); setOpen(!open); }}>
        <span className="tt-server-summary">{value === null ? 'All partitions' : `partition_id ${value}`}</span><span aria-hidden="true">▾</span>
      </button>
      {open && <div id={panelId} className="tt-server-panel">
        <input ref={searchRef} className="tt-server-search" type="search" aria-label="Search partitions" placeholder="Search partition_id…" value={search} onChange={event => setSearch(event.target.value)} />
        <div className="pp-filter" role="group" aria-label="Filter partitions">
          <span>NewPart in the last</span>
          <div className={`${segmentsStyle} pp-segments`}>
            {spans.map(m => chip(windowLabel(m), filter.withinMinutes === m, { withinMinutes: m }, count({ withinMinutes: m }), `partitions with a NewPart in the last ${windowLabel(m)}`))}
          </div>
          <div className={`${segmentsStyle} pp-segments pp-gap`}>
            {chip('failed merges', !!filter.failed, { failed: true }, count({ failed: true }), `partitions with failed merges in the last ${range}`)}
          </div>
        </div>
        <button type="button" className="tt-server-all" aria-pressed={value === null} onClick={() => pick(null)}>All partitions ({countLabel(options.length)}){matching.length < options.length ? ` · ${countLabel(matching.length)} shown` : ''}</button>
        <div className="pp-row pp-head" role="row">
          {columns(range).map(([key, label, hint, numeric]) => <button key={key} type="button" className={numeric ? 'pp-num' : undefined} title={`${hint ? `${hint} · ` : ''}click to sort`}
            aria-sort={sort === key ? (descending ? 'descending' : 'ascending') : undefined} onClick={() => sortBy(key)}>
            {/* Every header shows it sorts: ↕ until sorted, then the direction. */}
            {label}<span className="pp-arrow" aria-hidden="true">{sort === key ? (descending ? '▾' : '▴') : '↕'}</span>
          </button>)}
        </div>
        <div className="tt-server-options">
          {matching.map(option => <div key={option.partition} className="pp-row pp-option" style={{ fontWeight: option.partition === value ? 600 : undefined }}
            role="button" tabIndex={0} title={option.host ? `${option.host} · parts_to_delay_insert ${countLabel(option.delay)}` : undefined}
            onClick={() => pick(option.partition)} onKeyDown={event => { if (event.key === 'Enter') pick(option.partition); }}>
            <span className="pp-mono">{option.partition}</span>
            <span className="pp-parts"><LoadBar parts={option.parts} delay={option.delay} scale={top} width={70} />{countLabel(option.parts)}</span>
            <span className={`pp-num${option.delta ? '' : ' pp-muted'}`}>{signed(option.delta)}</span>
            <span className={`pp-num${option.newParts ? '' : ' pp-muted'}`}>{rateLabel(option.newParts / minutes)}</span>
            <span className={`pp-num${option.lastNewPartMs === null ? ' pp-muted' : ''}`} title={option.lastNewPartMs === null ? undefined : new Date(option.lastNewPartMs).toLocaleString()}>
              {endMs === null ? '—' : sinceLabel(option.lastNewPartMs, endMs, range)}</span>
            <span className={`pp-num${option.failed ? '' : ' pp-muted'}`} style={{ color: option.failed ? '#c64c59' : undefined }}>{countLabel(option.failed)}</span>
          </div>)}
          {!matching.length && <div className="tt-server-empty">No matching partitions</div>}
        </div>
      </div>}
    </div>
  </div>;
}
