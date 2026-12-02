/**
 * TimeBreakdownPopover — the structured explanation behind the breakdown bar.
 *
 * Replaces a native `title` tooltip, which could not be styled and turned the
 * three-layer explanation into a wall of wrapped text. The content is
 * hierarchical — segments, then two independent layers explaining the parked
 * one, then caveats — and needs the structure to be readable.
 *
 * Rendered through a portal because the host card clips its content
 * (ExploreDestinationCard caps its slot height), and positioned against the
 * anchor's viewport rect. Colors are resolved explicitly from the detected
 * theme rather than CSS variables, which do not reach a body-level portal.
 */

import React from 'react';
import { createTracehousePortal as createPortal } from '../../../../providers/TracehousePortal';
import { useThemeDetection } from '../../../../hooks/useThemeDetection';

export interface PopoverSegment {
  label: string;
  color: string;
  pct: string;
  hint: string;
  source: string;
}

export interface PopoverLayer {
  /** e.g. "processors_profile_log" — the table the claim rests on. */
  source: string;
  /** What question this layer answers. */
  question: string;
  /** Present rows, or an explanation of why the layer is empty. */
  rows: { label: string; pct?: string; hint: string }[];
  unavailable?: string;
  /** Caveat about how this layer's numbers relate to the segment above. */
  note?: string;
}

/** A distributed execution that did not complete: what happened, and the error text. */
export interface PopoverStatus {
  /** The status name, e.g. "Propagated". */
  heading: string;
  color: string;
  /** query_log-style rows, e.g. exception_code and received from. */
  rows: { label: string; value: string }[];
  /** query_log.exception, wrapped to three lines; the full text is on the query's Overview. */
  exception?: string;
}

const THEME = {
  dark: {
    bg: '#161b22', veil: 'rgba(22, 27, 34, 0.82)', border: '#30363d', text: '#e6edf3',
    muted: '#8b949e', faint: '#6e7681', warn: '#FFA15A',
  },
  light: {
    bg: '#ffffff', veil: 'rgba(255, 255, 255, 0.82)', border: 'rgba(0,0,0,0.14)', text: '#1f2328',
    muted: '#57606a', faint: '#8c959f', warn: '#bc4c00',
  },
} as const;

export const TimeBreakdownPopover: React.FC<{
  /** Viewport rect of the element being hovered, captured on mouse enter. */
  anchor: DOMRect | null;
  title: string;
  /** Shown first, under its own heading, when the execution did not complete. */
  status?: PopoverStatus;
  /** Identity/metric rows shown above the composition, e.g. host and query_id. */
  facts?: { label: string; value: string }[];
  /** Heading over the facts; without it they follow the title directly. */
  factsHeading?: string;
  /** Numbers shown as a two-column grid, value over label, under "resources". */
  metrics?: { label: string; value: string }[];
  segments: PopoverSegment[];
  /**
   * One line naming the denominator behind the segment shares, e.g.
   * "6.8x parallel · 23 threads · 335ms thread / 49ms wall".
   *
   * Sits directly above the composition because it is what the percentages are
   * *of*: without it a wide Parked segment on a short query reads as a
   * measurement failure rather than as idle threads.
   */
  denominatorNote?: string;
  layers: PopoverLayer[];
  /** Heading tying the layers to the segment they explain, e.g. "Unaccounted 23%". */
  layersHeading?: string;
  caveats: string[];
  /** Keeps the panel open while the pointer is over it. */
  onPointerEnter?: () => void;
  onPointerLeave?: () => void;
  /**
   * Whether the panel accepts the pointer.
   *
   * True where the content is long enough to want reading or selecting. False
   * where the user is scanning a list and the panel would sit over the rows
   * they are comparing — there it must be transparent to the pointer so moving
   * on is never blocked by the explanation of what you just left.
   */
  interactive?: boolean;
  /**
   * Widest the panel may get. The default suits the three-layer explanation;
   * callers with only facts and segments pass something narrower so the panel
   * does not span half the screen to describe one node.
   */
  maxWidth?: number;
  /**
   * How the panel carries itself.
   *
   * 'panel' is the full explanation: solid, wide, every counter named. It is
   * what the three-layer breakdown needs.
   *
   * 'overlay' is for panels that open over the thing being read — a diagram, a
   * list of rows being compared. Frosted so what is underneath stays legible,
   * narrow, and without the ProfileEvent column, which is the widest thing in
   * the panel and the least useful when you are scanning.
   */
  variant?: 'panel' | 'overlay';
}> = ({
  anchor, title, status, facts = [], factsHeading, metrics = [], segments, denominatorNote, layers, layersHeading, caveats,
  onPointerEnter, onPointerLeave, interactive = true, variant = 'panel',
  maxWidth = variant === 'overlay' ? 360 : 680,
}) => {
  const overlay = variant === 'overlay';
  const theme = useThemeDetection();
  const c = THEME[theme];

  if (!anchor) return null;

  // Placed from the anchor's rect alone — no measuring of this element, so
  // there is no hidden-then-revealed step that can strand it off-screen.
  // Flips above the anchor in the lower half of the viewport, and clamps
  // horizontally so a card near the right edge still shows its explanation.
  const flipUp = anchor.bottom > window.innerHeight * 0.55;
  const placement: React.CSSProperties = flipUp
    ? { bottom: Math.max(8, window.innerHeight - anchor.top + 8) }
    : { top: anchor.bottom + 8 };
  const left = Math.min(anchor.left, Math.max(8, window.innerWidth - (maxWidth + 20)));
  const sectionHeading: React.CSSProperties = {
    color: c.muted, fontSize: 9, textTransform: 'uppercase', letterSpacing: '0.7px', marginBottom: 4,
  };
  const divider: React.CSSProperties = { borderTop: `1px solid ${c.border}`, paddingTop: 8 };

  return createPortal(
    <div
      role="tooltip"
      onMouseEnter={interactive ? onPointerEnter : undefined}
      onMouseLeave={interactive ? onPointerLeave : undefined}
      style={{
        position: 'fixed',
        ...placement,
        left,
        // Must clear ModalWrapper's 100000: this portals to body, so without
        // that it renders behind the very modal it belongs to.
        zIndex: 100_001,
        maxWidth,
        background: overlay ? c.veil : c.bg,
        backdropFilter: overlay ? 'blur(14px) saturate(1.4)' : undefined,
        WebkitBackdropFilter: overlay ? 'blur(14px) saturate(1.4)' : undefined,
        border: `1px solid ${c.border}`,
        borderRadius: 8,
        boxShadow: overlay ? '0 6px 20px rgba(0,0,0,0.16)' : '0 8px 28px rgba(0,0,0,0.28)',
        padding: '10px 12px',
        pointerEvents: interactive ? 'auto' : 'none',
        fontFamily: 'var(--font-mono, monospace)',
        fontSize: 11,
        lineHeight: 1.5,
        color: c.text,
      }}
    >
      <div style={{ color: c.muted, fontSize: 9, textTransform: 'uppercase', letterSpacing: '0.7px', marginBottom: 7 }}>
        {title}
      </div>

      {status && (
        <section style={{ marginBottom: 2 }}>
          <div style={{ ...sectionHeading, color: status.color }}>{status.heading}</div>
          <div
            style={{
              display: 'grid',
              gridTemplateColumns: 'minmax(78px, max-content) 1fr',
              columnGap: 7,
              marginBottom: 8,
            }}
          >
            {status.rows.map(row => (
              <React.Fragment key={row.label}>
                <span style={{ color: c.faint, whiteSpace: 'nowrap' }}>{row.label}</span>
                <span style={{ color: c.text, minWidth: 0, whiteSpace: 'nowrap', overflow: 'hidden', textOverflow: 'ellipsis' }}>
                  {row.value}
                </span>
              </React.Fragment>
            ))}
            {status.exception && (
              <>
                <span style={{ color: c.faint, whiteSpace: 'nowrap' }}>exception</span>
                <span
                  style={{
                    color: c.text,
                    minWidth: 0,
                    whiteSpace: 'normal',
                    overflowWrap: 'anywhere',
                    overflow: 'hidden',
                    display: '-webkit-box',
                    WebkitLineClamp: 3,
                    WebkitBoxOrient: 'vertical',
                  }}
                >
                  {status.exception}
                </span>
              </>
            )}
          </div>
        </section>
      )}

      {/* One grid for every fact rather than a grid per row, so the label
          column measures itself against the longest label and all the values
          still line up. A fixed column was narrower than labels like "bytes
          returned", which then ran into their own value; the 78px stays as a
          floor so a panel of short labels does not look cramped. */}
      {facts.length > 0 && (
        <section>
          {factsHeading && (
            <div style={{ ...sectionHeading, ...(status ? divider : {}) }}>{factsHeading}</div>
          )}
          <div
            style={{
              display: 'grid',
              gridTemplateColumns: 'minmax(78px, max-content) 1fr',
              columnGap: 7,
              marginBottom: segments.length > 0 || metrics.length > 0 ? 8 : 0,
              whiteSpace: 'nowrap',
            }}
          >
            {facts.map(fact => (
              <React.Fragment key={fact.label}>
                <span style={{ color: c.faint }}>{fact.label}</span>
                <span style={{ color: c.text, minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis' }}>
                  {fact.value}
                </span>
              </React.Fragment>
            ))}
          </div>
        </section>
      )}

      {/* Value over label, two to a row: four numbers take two lines, and the
          number is what the eye lands on. */}
      {metrics.length > 0 && (
        <section>
          <div style={{ ...sectionHeading, ...divider }}>resources</div>
          <div
            style={{
              display: 'grid',
              gridTemplateColumns: '1fr 1fr',
              columnGap: 12,
              rowGap: 6,
              marginBottom: segments.length > 0 ? 8 : 0,
            }}
          >
            {metrics.map(metric => (
              <div key={metric.label} style={{ minWidth: 0, whiteSpace: 'nowrap' }}>
                <div style={{ color: c.text, overflow: 'hidden', textOverflow: 'ellipsis' }}>{metric.value}</div>
                <div style={{ color: c.faint, fontSize: 9 }}>{metric.label}</div>
              </div>
            ))}
          </div>
        </section>
      )}

      {segments.length > 0 && (facts.length > 0 || metrics.length > 0 || status) && (
        <div style={{ ...sectionHeading, ...divider }}>time spent</div>
      )}

      {segments.length > 0 && denominatorNote && (
        <div style={{ color: c.faint, marginBottom: 6, whiteSpace: 'nowrap', overflow: 'hidden', textOverflow: 'ellipsis' }}>
          {denominatorNote}
        </div>
      )}

      {/* The composition as a bar lives here rather than on any timeline: this
          panel has no time axis, so left-to-right can safely mean proportion. */}
      {segments.length > 1 && (
        <div style={{ display: 'flex', height: 6, borderRadius: 999, overflow: 'hidden', marginBottom: 8 }}>
          {segments.map(s => (
            <div key={s.label} style={{ width: s.pct, background: s.color }} />
          ))}
        </div>
      )}

      {/* One line per segment. Aligned columns rather than run-on text: the
          percentage is the thing being scanned, so it gets its own column and
          tabular figures instead of floating at the end of a sentence. */}
      {segments.map(s => (
        <div
          key={s.label}
          style={{
            display: 'grid',
            gridTemplateColumns: overlay ? '8px 62px 44px auto' : '8px 62px 44px 1fr',
            gap: 7,
            alignItems: 'baseline',
            marginBottom: 3,
            whiteSpace: 'nowrap',
          }}
        >
          <span style={{ width: 8, height: 8, borderRadius: 2, background: s.color, transform: 'translateY(1px)' }} />
          <span style={{ color: c.text }}>{s.label}</span>
          <span style={{ color: c.text, textAlign: 'right', fontVariantNumeric: 'tabular-nums' }}>{s.pct}</span>
          <span style={{ minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis' }}>
            <span style={{ color: c.muted }}>{s.hint}</span>
            {!overlay && <span style={{ color: c.faint }}> · {s.source}</span>}
          </span>
        </div>
      ))}

      {/* The layers explain one segment, so they sit under a heading naming it.
          Without that they read as unrelated facts floating below the bar. */}
      {layers.length > 0 && layersHeading && (
        <div style={{ marginTop: 10, paddingTop: 8, borderTop: `1px solid ${c.border}`, color: c.muted, fontSize: 9, textTransform: 'uppercase', letterSpacing: '0.7px' }}>
          {layersHeading}
        </div>
      )}

      {layers.map(layer => (
        <div key={layer.source} style={{ marginTop: 8, paddingLeft: 10, borderLeft: `2px solid ${c.border}` }}>
          <div style={{ display: 'flex', justifyContent: 'space-between', gap: 8, marginBottom: 4 }}>
            <span style={{ color: c.text, fontSize: 10 }}>{layer.source}</span>
            <span style={{ color: c.faint, fontSize: 10 }}>{layer.question}</span>
          </div>
          {layer.note && (
            <div style={{ color: c.faint, fontSize: 9, marginBottom: 4 }}>{layer.note}</div>
          )}
          {layer.unavailable ? (
            <div style={{ color: c.faint, fontSize: 10 }}>{layer.unavailable}</div>
          ) : (
            layer.rows.map(row => (
              <div
                key={row.label}
                style={{
                  display: 'grid',
                  gridTemplateColumns: 'minmax(150px, max-content) 44px 1fr',
                  gap: 7,
                  alignItems: 'baseline',
                  marginBottom: 3,
                  whiteSpace: 'nowrap',
                }}
              >
                <span style={{ color: c.text, overflow: 'hidden', textOverflow: 'ellipsis' }}>{row.label}</span>
                <span style={{ color: c.text, textAlign: 'right', fontVariantNumeric: 'tabular-nums' }}>{row.pct ?? ''}</span>
                <span style={{ color: c.muted, minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis' }}>{row.hint}</span>
              </div>
            ))
          )}
        </div>
      ))}

      {caveats.length > 0 && (
        <div style={{ marginTop: 9, paddingTop: 8, borderTop: `1px solid ${c.border}`, color: c.warn, fontSize: 10 }}>
          {caveats.map(caveat => <div key={caveat}>{caveat}</div>)}
        </div>
      )}
    </div>,
    document.body,
  );
};
