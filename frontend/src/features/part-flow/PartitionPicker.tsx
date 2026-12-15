import { useEffect, useId, useRef, useState } from 'react';
import { serverSelectorStyle } from '../../components/timeline/TimeTravelServerSelector.styles';
import { countLabel } from '../part-lifecycle/model';

export interface PartitionOption { partition: string; parts: number; host: string }

/** Single-choice partition_id picker, same look as the Time Travel server picker. */
export function PartitionPicker({ options, value, onChange }: { options: PartitionOption[]; value: string | null; onChange: (partition: string | null) => void }) {
  const [open, setOpen] = useState(false);
  const [search, setSearch] = useState('');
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
  const matching = options.filter(option => option.partition.toLowerCase().includes(search.toLowerCase()));
  return <div className={serverSelectorStyle} ref={rootRef} onKeyDown={event => { if (event.key === 'Escape') setOpen(false); }}>
    <div className="tt-server-dropdown">
      <button type="button" className="tt-server-trigger" aria-expanded={open} aria-controls={panelId} onClick={() => { setSearch(''); setOpen(!open); }}>
        <span className="tt-server-summary">{value === null ? 'All partitions' : `partition_id ${value}`}</span><span aria-hidden="true">▾</span>
      </button>
      {open && <div id={panelId} className="tt-server-panel">
        <input ref={searchRef} className="tt-server-search" type="search" aria-label="Search partitions" placeholder="Search partition_id…" value={search} onChange={event => setSearch(event.target.value)} />
        <button type="button" className="tt-server-all" aria-pressed={value === null} onClick={() => pick(null)}>All partitions ({countLabel(options.length)})</button>
        <div className="tt-server-options">
          {matching.map(option => <div key={option.partition} className="tt-server-option" style={{ cursor: 'pointer', fontWeight: option.partition === value ? 600 : undefined }}
            role="button" tabIndex={0} title={option.host ? `max ${countLabel(option.parts)} active parts, on ${option.host}` : undefined}
            onClick={() => pick(option.partition)} onKeyDown={event => { if (event.key === 'Enter') pick(option.partition); }}>
            <span style={{ flex: 1, fontFamily: 'ui-monospace, SFMono-Regular, Menlo, monospace' }}>{option.partition}</span>
            {option.host && <span style={{ color: 'var(--text-muted)' }}>{countLabel(option.parts)} active parts</span>}
          </div>)}
          {!matching.length && <div className="tt-server-empty">No matching partitions</div>}
        </div>
      </div>}
    </div>
  </div>;
}
