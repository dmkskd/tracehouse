/**
 * TimeRangePicker - compact segmented control for selecting a time range.
 *
 * Preset intervals (15m, 1h, 6h, …) override the query's default.
 * "Custom" opens inline datetime inputs for an absolute range.
 *
 * Styling mirrors the app-wide .tab / .tab.active pattern used in
 * MergeTracker and other views (subtle bg swap, no accent colours).
 */

import React, { useState, useRef, useEffect } from 'react';
import { TIME_RANGE_OPTIONS } from './time-range-options';
import { RangeSlider } from '../shared/RangeSlider';
import { compactSegmentsStyle, segmentsStyle } from './segments.styles';
import {
  createCustomTimeRange,
  customTimeRangeToLocalInputs,
  resolveCustomTimeRange,
  toLocalDateTimeInput,
} from '../../utils/customTimeRange';

interface Props {
  value: string | null;
  onChange: (interval: string | null) => void;
  /** Override the default preset list. Each entry needs a label and a ClickHouse interval string. */
  presets?: { label: string; interval: string }[];
  /** Align the custom popover with the picker edge nearest the available space. */
  popoverAlign?: 'left' | 'right';
  /** Shown as a zoom-out button after the presets when the caller has a range to return to. */
  onZoomOut?: () => void;
  /** Where the active custom range is written: beside the presets, or under them so the picker keeps its width. */
  customRangeLabel?: 'inline' | 'below';
  /** boxed: its own bordered box (filter bars). inline: plain segments inside a toolbar box, styled as the toolbar's other segments. */
  variant?: 'boxed' | 'inline';
  /** Inline variant only: compact segments for one-row toolbars. */
  compact?: boolean;
  /** Longest custom range the caller can load, in minutes; a longer one cannot be applied. */
  maxSpanMinutes?: number;
}

const SLIDER_ZOOMS = [
  { label: '15m', ms: 15 * 60000 },
  { label: '1h',  ms: 3600000 },
  { label: '6h',  ms: 6 * 3600000 },
  { label: '1d',  ms: 86400000 },
  { label: '2d',  ms: 2 * 86400000 },
  { label: '7d',  ms: 7 * 86400000 },
  { label: '30d', ms: 30 * 86400000 },
];

/** Map ClickHouse interval strings to milliseconds */
const INTERVAL_TO_MS: Record<string, number> = {
  '15 MINUTE': 15 * 60000,
  '1 HOUR':    3600000,
  '6 HOUR':    6 * 3600000,
  '1 DAY':     86400000,
  '2 DAY':     2 * 86400000,
  '7 DAY':     7 * 86400000,
  '30 DAY':    30 * 86400000,
};

export const TimeRangePicker: React.FC<Props> = ({
  value,
  onChange,
  presets,
  popoverAlign = 'right',
  onZoomOut,
  customRangeLabel = 'inline',
  variant = 'boxed',
  compact = false,
  maxSpanMinutes,
}) => {
  const inline = variant === 'inline';
  const effectivePresets = presets ?? TIME_RANGE_OPTIONS.map(o => ({ label: o.label, interval: o.interval! }));
  const [showCustom, setShowCustom] = useState(false);
  const [customStart, setCustomStart] = useState('');
  const [customEnd, setCustomEnd] = useState('');
  const [sliderZoomMs, setSliderZoomMs] = useState(SLIDER_ZOOMS[3].ms); // default 1d
  const popoverRef = useRef<HTMLDivElement>(null);

  // Close on click-outside or Escape
  useEffect(() => {
    if (!showCustom) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== 'Escape') return;
      e.preventDefault();
      e.stopPropagation();
      setShowCustom(false);
    };
    const onClick = (e: MouseEvent) => {
      if (popoverRef.current && !popoverRef.current.contains(e.target as Node)) setShowCustom(false);
    };
    document.addEventListener('keydown', onKey);
    document.addEventListener('mousedown', onClick);
    return () => { document.removeEventListener('keydown', onKey); document.removeEventListener('mousedown', onClick); };
  }, [showCustom]);

  const isCustomActive = value?.startsWith('CUSTOM:') ?? false;
  const isPresetActive = (interval: string) => value === interval;

  const handlePreset = (interval: string) => {
    setShowCustom(false);
    onChange(interval);
  };

  const handleCustomToggle = () => {
    if (showCustom) {
      setShowCustom(false);
    } else {
      setShowCustom(true);
      if (isCustomActive) {
        // Restore canonical or legacy values in the browser's local timezone.
        const local = customTimeRangeToLocalInputs(value);
        setCustomStart(local?.start ?? '');
        setCustomEnd(local?.end ?? '');
      } else {
        const presetMs = value ? (INTERVAL_TO_MS[value] ?? 86400000) : 86400000;
        const now = new Date();
        setCustomEnd(toLocalDateTimeInput(now));
        setCustomStart(toLocalDateTimeInput(new Date(now.getTime() - presetMs)));
        // Match slider zoom to preset (pick same or next-larger zoom)
        const zoom = SLIDER_ZOOMS.find(z => z.ms >= presetMs) ?? SLIDER_ZOOMS[SLIDER_ZOOMS.length - 1];
        setSliderZoomMs(zoom.ms);
      }
    }
  };

  const spanMinutes = customStart && customEnd ? (new Date(customEnd).getTime() - new Date(customStart).getTime()) / 60000 : 0;
  const tooLong = maxSpanMinutes !== undefined && spanMinutes > maxSpanMinutes;
  const canApply = !!customStart && !!customEnd && !tooLong;
  const maxSpanLabel = maxSpanMinutes === undefined ? '' : maxSpanMinutes % 1440 === 0 ? `${maxSpanMinutes / 1440} d` : maxSpanMinutes % 60 === 0 ? `${maxSpanMinutes / 60} h` : `${maxSpanMinutes} min`;

  const handleCustomApply = () => {
    if (!canApply) return;
    const canonical = createCustomTimeRange(customStart, customEnd);
    if (canonical) {
      onChange(canonical);
      setShowCustom(false);
    }
  };

  /* ── Tab-style button (matches .tab / .tab.active from index.css) ── */
  const tabStyle = (active: boolean): React.CSSProperties => ({
    padding: '3px 10px',
    fontSize: 10,
    fontWeight: 600,
    border: 'none',
    borderRadius: 5,
    cursor: 'pointer',
    fontFamily: "'Share Tech Mono',monospace",
    background: active ? 'var(--bg-primary)' : 'transparent',
    color: active ? 'var(--text-primary)' : 'var(--text-muted)',
    boxShadow: active ? '0 1px 3px rgba(0,0,0,0.1)' : 'none',
    transition: 'all 0.15s ease',
  });
  // Inline presets take the toolbar segment style.
  const btnStyle = (active: boolean): React.CSSProperties | undefined => inline ? undefined : tabStyle(active);

  return (
    <div style={{ display: 'flex', alignItems: 'center', gap: 6, position: 'relative' }}>
      <div className={inline ? `${segmentsStyle} ${compact ? compactSegmentsStyle : ''}` : undefined} style={inline ? undefined : {
        display: 'flex', gap: 2, padding: 3, borderRadius: 8,
        background: 'var(--bg-secondary)', border: '1px solid var(--border-primary)',
      }}>
        {effectivePresets.map(opt => (
          <button key={opt.label} type="button" aria-pressed={isPresetActive(opt.interval)} onClick={() => handlePreset(opt.interval)}
            style={btnStyle(isPresetActive(opt.interval))}
            title={`Set time range to ${opt.interval}`}>
            {opt.label}
          </button>
        ))}
        <button type="button" aria-pressed={isCustomActive || showCustom} onClick={handleCustomToggle}
          style={btnStyle(isCustomActive || showCustom)}
          title="Pick a custom date range">
          Custom
        </button>
        {onZoomOut && (
          <button onClick={onZoomOut}
            style={{ ...btnStyle(false), display: 'inline-flex', alignItems: 'center', paddingInline: 7 }}
            title="Zoom out: return to the time range before the last zoom"
            aria-label="Zoom out">
            <svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
              <circle cx="11" cy="11" r="7" />
              <path d="M8 11h6M21 21l-4.35-4.35" />
            </svg>
          </button>
        )}
      </div>

      {/* Active custom range label */}
      {isCustomActive && !showCustom && (() => {
        const range = resolveCustomTimeRange(value);
        const fmt = (iso: string) => {
          const d = new Date(iso);
          const pad = (n: number) => String(n).padStart(2, '0');
          return `${pad(d.getMonth() + 1)}/${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
        };
        return range ? (
          <span style={{
            fontSize: 9, color: 'var(--text-muted)', fontFamily: "'Share Tech Mono',monospace",
            whiteSpace: 'nowrap',
            ...(customRangeLabel === 'below'
              ? { position: 'absolute', top: 'calc(100% + 2px)', right: 4, pointerEvents: 'none' }
              : {}),
          }}>
            {fmt(range.startTime)} - {fmt(range.endTime)}
          </span>
        ) : null;
      })()}

      {/* Custom range popover */}
      {showCustom && (
        <div ref={popoverRef} role="dialog" aria-label="Custom time range" style={{
          position: 'absolute',
          top: 'calc(100% + 6px)',
          ...(popoverAlign === 'left' ? { left: 0 } : { right: 0 }),
          zIndex: 100,
          background: 'var(--bg-secondary)', border: '1px solid var(--border-primary)',
          borderRadius: 8, padding: '10px 12px', boxShadow: '0 4px 16px rgba(0,0,0,0.25)',
          display: 'flex', flexDirection: 'column', gap: 10,
          width: 600, maxWidth: 'calc(100vw - 32px)',
        }}>
          <div style={{
            display: 'grid',
            gridTemplateColumns: 'minmax(0, 1fr) minmax(0, 1fr) auto',
            alignItems: 'end',
            gap: 10,
          }}>
            <label style={dateFieldStyle}>
              <span>From</span>
              <input
                type="datetime-local"
                value={customStart}
                onChange={e => setCustomStart(e.target.value)}
                style={inputStyle}
              />
            </label>
            <label style={dateFieldStyle}>
              <span>To</span>
              <input
                type="datetime-local"
                value={customEnd}
                onChange={e => setCustomEnd(e.target.value)}
                style={inputStyle}
              />
            </label>
            <button onClick={handleCustomApply} disabled={!canApply}
              title={tooLong ? `At most ${maxSpanLabel}` : undefined}
              style={{
                height: 29, padding: '4px 14px', fontSize: 10, fontWeight: 600, borderRadius: 5, border: 'none',
                cursor: canApply ? 'pointer' : 'not-allowed',
                background: canApply ? 'var(--bg-primary)' : 'transparent',
                color: canApply ? 'var(--text-primary)' : 'var(--text-muted)',
                boxShadow: canApply ? '0 1px 3px rgba(0,0,0,0.1)' : 'none',
                transition: 'all 0.15s ease', whiteSpace: 'nowrap',
              }}>
              Apply
            </button>
          </div>
          {maxSpanMinutes !== undefined && (
            <div role={tooLong ? 'alert' : undefined} style={{ fontSize: 10, color: tooLong ? 'var(--color-error, #c64c59)' : 'var(--text-muted)' }}>
              At most {maxSpanLabel}
            </div>
          )}
          {/* Zoom level buttons */}
          <div style={{
            display: 'flex', gap: 2, padding: 2, borderRadius: 6,
            background: 'var(--bg-card)', alignSelf: 'center',
          }}>
            {SLIDER_ZOOMS.map(z => (
              <button key={z.label} onClick={() => setSliderZoomMs(z.ms)}
                style={tabStyle(sliderZoomMs === z.ms)}>
                {z.label}
              </button>
            ))}
          </div>
          {/* Slider - full width */}
          <RangeSlider
            rangeStartMs={Date.now() - sliderZoomMs} rangeEndMs={Date.now()}
            start={customStart} end={customEnd}
            onStartChange={setCustomStart} onEndChange={setCustomEnd}
          />
        </div>
      )}
    </div>
  );
};

const inputStyle: React.CSSProperties = {
  width: '100%', minWidth: 0, boxSizing: 'border-box',
  padding: '5px 8px', fontSize: 11, borderRadius: 4,
  border: '1px solid var(--border-primary)', background: 'var(--bg-card)',
  color: 'var(--text-primary)', fontFamily: "'Share Tech Mono',monospace",
};

const dateFieldStyle: React.CSSProperties = {
  minWidth: 0,
  display: 'flex',
  flexDirection: 'column',
  gap: 4,
  fontSize: 9,
  fontWeight: 600,
  color: 'var(--text-muted)',
};
