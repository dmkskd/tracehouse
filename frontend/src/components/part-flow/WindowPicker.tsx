import { useEffect, useId, useRef, useState } from 'react';
import { css } from '@emotion/css';
import { FLOW_WINDOWS, MAX_FLOW_MINUTES } from '@tracehouse/core';
import { serverSelectorStyle } from '../timeline/TimeTravelServerSelector.styles';
import { segmentsStyle } from '../timeline/TimeTravelSegments.styles';
import { RangeSlider } from '../shared/RangeSlider';
import { createCustomTimeRange, customTimeRangeToLocalInputs, resolveCustomTimeRange, toLocalDateTimeInput } from '../../utils/customTimeRange';

const ZOOMS = [['1 day', 86400000], ['2 days', 2 * 86400000], ['7 days', 7 * 86400000]] as const;
const panel = css`
  & { position: relative; }
  & .tt-server-panel { right: 0; left: auto; width: min(560px, calc(100vw - 48px)); display: flex; flex-direction: column; gap: 10px; padding: 10px 12px; }
  & .wp-fields { display: grid; grid-template-columns: minmax(0, 1fr) minmax(0, 1fr) auto; align-items: end; gap: 10px; }
  & label { display: flex; flex-direction: column; gap: 4px; font-size: 11px; color: var(--text-muted); }
  & input { font: inherit; font-size: 12px; padding: 4px 6px; border: 1px solid var(--border-primary); border-radius: 5px; background: var(--bg-primary); color: var(--text-primary); }
  & .wp-note { font-size: 11px; color: var(--text-muted); }
`;
const short = (iso: string) => new Date(iso).toLocaleString(undefined, { day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit' });

/** Window presets ending now, and Custom: a start–end range, at most 24 hours, picked with fields or the slider. */
export function WindowPicker({ value, onChange }: { value: string; onChange: (range: string) => void }) {
  const [open, setOpen] = useState(false);
  const [start, setStart] = useState('');
  const [end, setEnd] = useState('');
  const [zoom, setZoom] = useState<number>(ZOOMS[0][1]);
  // The slider ends at the time the panel opened.
  const [openedAt, setOpenedAt] = useState(0);
  const rootRef = useRef<HTMLDivElement>(null);
  const panelId = useId();
  const custom = resolveCustomTimeRange(value);
  useEffect(() => {
    if (!open) return;
    const close = (event: PointerEvent) => { if (!rootRef.current?.contains(event.target as Node)) setOpen(false); };
    document.addEventListener('pointerdown', close, true);
    return () => document.removeEventListener('pointerdown', close, true);
  }, [open]);
  const toggle = () => {
    if (!open) {
      // A custom range reopens as it is; a preset opens as the same span ending now.
      const local = customTimeRangeToLocalInputs(value);
      const now = Date.now(), minutes = FLOW_WINDOWS.find(w => w.interval === value)?.minutes ?? 60;
      setStart(local?.start ?? toLocalDateTimeInput(now - minutes * 60000));
      setEnd(local?.end ?? toLocalDateTimeInput(now));
      setOpenedAt(now);
    }
    setOpen(!open);
  };
  const range = createCustomTimeRange(start, end);
  const apply = () => { if (range) { onChange(range); setOpen(false); } };
  return <div className={`${serverSelectorStyle} ${panel}`} ref={rootRef} onKeyDown={event => { if (event.key === 'Escape') setOpen(false); }}>
    <div className={segmentsStyle} role="group" aria-label="Window">
      {FLOW_WINDOWS.map(({ interval, label }) => <button key={interval} type="button" aria-pressed={value === interval} onClick={() => { setOpen(false); onChange(interval); }}>{label}</button>)}
      <button type="button" aria-pressed={!!custom || open} aria-expanded={open} aria-controls={panelId} onClick={toggle}
        title={custom ? `${new Date(custom.startTime).toLocaleString()} → ${new Date(custom.endTime).toLocaleString()}` : 'Pick a start and end'}>
        {custom ? `${short(custom.startTime)} → ${short(custom.endTime)}` : 'Custom'}
      </button>
    </div>
    {open && <div id={panelId} className="tt-server-panel" role="dialog" aria-label="Custom window">
      <div className="wp-fields">
        <label>From<input type="datetime-local" value={start} onChange={event => setStart(event.target.value)} /></label>
        <label>To<input type="datetime-local" value={end} onChange={event => setEnd(event.target.value)} /></label>
        <div className={segmentsStyle}><button type="button" aria-pressed={!!range} disabled={!range} onClick={apply}>Apply</button></div>
      </div>
      <div className={segmentsStyle} role="group" aria-label="Slider span" style={{ alignSelf: 'center' }}>
        {ZOOMS.map(([label, ms]) => <button key={label} type="button" aria-pressed={zoom === ms} onClick={() => setZoom(ms)}>{label}</button>)}
      </div>
      <RangeSlider rangeStartMs={openedAt - zoom} rangeEndMs={openedAt} start={start} end={end} onStartChange={setStart} onEndChange={setEnd} />
      <span className="wp-note">At most {MAX_FLOW_MINUTES / 60} hours: a longer range keeps its last {MAX_FLOW_MINUTES / 60} hours.</span>
    </div>}
  </div>;
}
