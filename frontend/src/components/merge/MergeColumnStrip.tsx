/**
 * MergeColumnStrip — vertical-merge stages (PK merge, then one band per column)
 * on the X-Ray time axis, with a magnifier lens over bands too narrow to read.
 *
 * Geometry, magnifier rule and per-stage resources come from core
 * (merge-xray-overlays.ts); this component only draws them.
 */

import React, { useEffect, useMemo, useRef, useState } from 'react';
import {
  layoutBandsInWindow,
  stripMagnifierAt,
  placeStripLens,
  narrowBandGroups,
  stageResources,
  STRIP_LENS_WIDTH_PX,
  type MergeColumnBand,
  type MergeCpuSeries,
} from '@tracehouse/core';
import { formatElapsed, formatNumberCompact, formatBytes } from '../../utils/formatters';

/** Plot area inset matching the recharts charts below: margin 5 + default YAxis width 60. */
const PLOT_INSET_LEFT = 65;
const PLOT_INSET_RIGHT = 5;
const STRIP_HEIGHT = 30;
const LABEL_MIN_PX = 70;
/** Lens border (2) + padding (3) around its STRIP_LENS_WIDTH_PX content */
const LENS_FRAME_PX = 5;

const BAND_COLORS = { horizontal: '#f0883e', gathered: '#58a6ff' } as const;

export const MergeColumnStrip: React.FC<{
  bands: MergeColumnBand[];
  axisMax: number;
  /** Band highlighted from outside (scrubber in Columns mode) */
  activeIndex: number | null;
  onHover: (index: number | null) => void;
  onSelect: (index: number) => void;
  cpu: MergeCpuSeries | null;
  samples: ReadonlyArray<{ t: number; memory_usage: number }>;
}> = ({ bands, axisMax, activeIndex, onHover, onSelect, cpu, samples }) => {
  const stripRef = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  const [pointer, setPointer] = useState<{ t: number; x: number } | null>(null);

  useEffect(() => {
    const el = stripRef.current;
    if (!el) return;
    const observer = new ResizeObserver(entries => setWidth(entries[0].contentRect.width));
    observer.observe(el);
    return () => observer.disconnect();
  }, []);

  const layout = useMemo(() => layoutBandsInWindow(bands, 0, axisMax), [bands, axisMax]);
  const groups = useMemo(() => narrowBandGroups(bands, axisMax, width), [bands, axisMax, width]);
  const view = pointer ? stripMagnifierAt(bands, pointer.t, axisMax, width) : null;
  const lens = pointer && view?.magnify
    ? placeStripLens(view.to - view.from, pointer.t, pointer.x, -PLOT_INSET_LEFT + LENS_FRAME_PX, width + PLOT_INSET_RIGHT - LENS_FRAME_PX)
    : null;
  const lensLayout = lens ? layoutBandsInWindow(bands, lens.from, lens.to) : [];
  const shownIndex = view?.hoveredIndex ?? activeIndex;
  const shown = shownIndex != null ? bands[shownIndex] : undefined;
  const resources = shown ? stageResources(shown, cpu, samples) : null;

  const move = (e: React.MouseEvent<HTMLDivElement>) => {
    if (!stripRef.current) return;
    // Handlers sit on the whole row, so the pointer over the insets clamps to the axis ends
    const rect = stripRef.current.getBoundingClientRect();
    const x = Math.max(0, Math.min(rect.width, e.clientX - rect.left));
    const t = rect.width > 0 ? (x / rect.width) * axisMax : 0;
    setPointer({ t, x });
    onHover(stripMagnifierAt(bands, t, axisMax, rect.width).hoveredIndex);
  };
  const leave = () => { setPointer(null); onHover(null); };
  const click = () => { if (view?.hoveredIndex != null) onSelect(view.hoveredIndex); };

  const captionLeft = pointer ? Math.max(-PLOT_INSET_LEFT, Math.min(width - 360, pointer.x - 60)) : 0;
  const caption = shown
    ? [
      shown.name,
      formatElapsed(shown.duration_sec),
      `${formatNumberCompact(shown.rows)} rows`,
      shown.bytes > 0 ? formatBytes(shown.bytes) : null,
      resources?.avgCores != null ? `${resources.avgCores.toFixed(2)} cores` : 'cores –',
      resources?.peakMemoryBytes != null ? `${formatBytes(resources.peakMemoryBytes)} peak` : 'peak –',
    ].filter(Boolean).join(' · ')
    : null;

  return (
    <div
      onMouseMove={move}
      onMouseLeave={leave}
      onClick={click}
      style={{ position: 'relative', padding: `2px ${PLOT_INSET_RIGHT}px 2px ${PLOT_INSET_LEFT}px` }}
    >
      <div
        ref={stripRef}
        style={{ position: 'relative', height: STRIP_HEIGHT, cursor: view?.magnify ? 'zoom-in' : 'pointer' }}
      >
        {layout.map(({ index, leftPct, widthPct }) => {
          const b = bands[index];
          const isActive = index === shownIndex;
          return (
            <div
              key={`${b.name}-${index}`}
              style={{
                position: 'absolute', top: 0, bottom: 0, left: `${leftPct}%`, width: `${widthPct}%`,
                background: BAND_COLORS[b.kind], opacity: isActive ? 0.9 : index % 2 === 0 ? 0.35 : 0.55,
                borderRight: '1px solid var(--bg-tertiary)', boxSizing: 'border-box',
                display: 'flex', alignItems: 'center', justifyContent: 'center', overflow: 'hidden',
                fontSize: 9, color: 'var(--text-primary)', whiteSpace: 'nowrap', pointerEvents: 'none',
              }}
            >
              {(widthPct * width) / 100 > LABEL_MIN_PX ? b.name : ''}
            </div>
          );
        })}

        {/* Hint: groups of stages too narrow to read; hidden while the lens is open */}
        {!view?.magnify && groups.map(g => {
          const left = (g.t_start / axisMax) * 100;
          const w = ((g.t_end - g.t_start) / axisMax) * 100;
          return (
            <React.Fragment key={g.t_start}>
              <div style={{ position: 'absolute', top: 0, bottom: 0, left: `${left}%`, width: `${w}%`, borderBottom: '2px dashed #1d4ed8', boxSizing: 'border-box', pointerEvents: 'none' }} />
              {g.count > 1 && (
                <div
                  title="Hover to magnify"
                  style={{
                    position: 'absolute', top: 6, left: `${left + w / 2}%`, transform: 'translateX(-50%)',
                    display: 'flex', alignItems: 'center', gap: 3, height: 18, padding: '0 6px',
                    fontSize: 10, fontWeight: 600, color: '#1d4ed8', background: 'var(--bg-primary)',
                    border: '1px solid #1d4ed8', borderRadius: 9, whiteSpace: 'nowrap', pointerEvents: 'none',
                  }}
                >
                  <svg width="11" height="11" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round" aria-hidden="true">
                    <circle cx="11" cy="11" r="7" /><path d="M16.5 16.5L21 21" /><path d="M11 8v6M8 11h6" />
                  </svg>
                  {g.count}
                </div>
              )}
            </React.Fragment>
          );
        })}

        {lens && view && (
          <>
            <div style={{ position: 'absolute', top: 0, bottom: 0, left: `${Math.max(0, (lens.from / axisMax) * 100)}%`, width: `${Math.max(0.3, ((lens.to - lens.from) / axisMax) * 100)}%`, background: 'rgba(37, 99, 235, 0.25)', border: '1px solid #2563eb', boxSizing: 'border-box', pointerEvents: 'none' }} />
            <div
              style={{
                position: 'absolute', top: -LENS_FRAME_PX, left: lens.left - LENS_FRAME_PX,
                width: STRIP_LENS_WIDTH_PX + 2 * LENS_FRAME_PX, height: STRIP_HEIGHT + 2 * LENS_FRAME_PX, zIndex: 20,
                boxSizing: 'border-box', background: 'var(--bg-primary)', border: '2px solid #2563eb', borderRadius: 6,
                boxShadow: '0 6px 18px rgba(0, 0, 0, 0.18)', padding: LENS_FRAME_PX - 2, pointerEvents: 'none',
              }}
            >
              <div style={{ position: 'relative', height: '100%' }}>
                {lensLayout.map(({ index, leftPct, widthPct }) => {
                  const b = bands[index];
                  return (
                    <div
                      key={`lens-${index}`}
                      style={{
                        position: 'absolute', top: 0, bottom: 0, left: `${leftPct}%`, width: `${widthPct}%`,
                        background: BAND_COLORS[b.kind], opacity: index === view.hoveredIndex ? 0.9 : index % 2 === 0 ? 0.35 : 0.55,
                        borderRight: '1px solid var(--bg-primary)', boxSizing: 'border-box',
                        display: 'flex', alignItems: 'center', justifyContent: 'center', overflow: 'hidden',
                        fontSize: 10, color: 'var(--text-primary)', whiteSpace: 'nowrap',
                      }}
                    >
                      {(widthPct * STRIP_LENS_WIDTH_PX) / 100 > 50 ? b.name : ''}
                    </div>
                  );
                })}
                <div style={{ position: 'absolute', top: -2, bottom: -2, left: `${lens.cursorPct}%`, width: 2, marginLeft: -1, background: '#1d4ed8' }} />
              </div>
            </div>
          </>
        )}
      </div>

      {pointer && caption && (
        <div
          style={{
            position: 'absolute', top: STRIP_HEIGHT + 10, left: PLOT_INSET_LEFT + captionLeft, zIndex: 21,
            fontSize: 10, fontFamily: 'monospace', color: 'var(--text-primary)', background: 'var(--bg-primary)',
            border: '1px solid var(--border-primary)', borderRadius: 4, padding: '2px 8px', whiteSpace: 'nowrap',
            boxShadow: '0 4px 10px rgba(0, 0, 0, 0.12)', pointerEvents: 'none',
          }}
        >
          {caption}
        </div>
      )}
    </div>
  );
};
