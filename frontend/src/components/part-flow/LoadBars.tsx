import { css } from '@emotion/css';
import { limitState } from '@tracehouse/core';
import { countLabel } from './format';
import { AMBER, RED, STATE_COLOURS } from './palette';

const gauge = css`
  display: inline-flex; align-items: center; gap: 10px; font-variant-numeric: tabular-nums;
  .track { position: relative; height: 6px; border-radius: 3px; background: var(--bg-tertiary); }
  .fill { position: absolute; left: 0; top: 0; height: 6px; border-radius: 3px; }
  .tick { position: absolute; top: -4px; width: 2px; height: 14px; border-radius: 1px; }
  .gauge-muted { color: var(--text-muted); }
`;

/** Max active parts per partition on a linear scale to parts_to_throw_insert; amber tick at parts_to_delay_insert, red at the end. */
export function LimitBar({ parts, delay, max, width = 180 }: { parts: number; delay: number; max: number; width?: number }) {
  const scale = Math.max(max, parts, 1), colour = STATE_COLOURS[limitState(parts, delay)];
  return <span className={`gauge ${gauge}`} title={`${countLabel(parts)} active parts · parts_to_delay_insert ${countLabel(delay)} · parts_to_throw_insert ${countLabel(max)}`}>
    <span className="track" style={{ width }}>
      <span className="fill" style={{ width: Math.max(2, parts / scale * width), background: colour }} />
      {delay > 0 && <span className="tick" style={{ left: delay / scale * width - 1, background: AMBER }} />}
      <span className="tick" style={{ left: width - 2, background: RED }} />
    </span>
    <span><b style={{ color: delay > 0 && parts >= delay ? STATE_COLOURS.bad : undefined }}>{countLabel(parts)}</b> <span className="gauge-muted">/ {countLabel(delay)}</span></span>
  </span>;
}

/** Compact bar of active parts on `scale`, coloured by parts_to_delay_insert. */
export function LoadBar({ parts, delay, scale, width }: { parts: number; delay: number; scale: number; width?: number }) {
  return <span aria-hidden="true" style={{ display: 'block', flex: 'none', width: width ?? '100%', height: 3, borderRadius: 2, background: 'var(--bg-tertiary)', overflow: 'hidden' }}>
    <span style={{ display: 'block', height: 3, width: `${Math.min(100, Math.max(2, parts / Math.max(1, scale) * 100))}%`, background: STATE_COLOURS[limitState(parts, delay)] }} />
  </span>;
}
