import React from 'react';
import { css } from '@emotion/css';

const buttonClass = css`
  position: absolute;
  right: 16px;
  bottom: 16px;
  z-index: 10;
  width: 32px;
  height: 32px;
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 0;
  border: 1px solid var(--border-primary);
  border-radius: 6px;
  background: var(--bg-secondary);
  color: var(--text-secondary);
  cursor: pointer;

  &:hover {
    background: var(--bg-card-hover, var(--bg-secondary));
    color: var(--text-primary);
  }

  &:focus-visible {
    outline: 2px solid var(--accent-primary, #6366f1);
    outline-offset: 2px;
  }
`;

/** Anchor to the result viewport, outside its scrolling content. */
export const FullscreenButton: React.FC<{
  isFullscreen: boolean;
  onToggle: () => void;
  target?: 'table' | 'chart';
}> = ({ isFullscreen, onToggle, target = 'chart' }) => (
  <button
    type="button"
    className={buttonClass}
    onClick={onToggle}
    aria-label={isFullscreen ? `Exit ${target} fullscreen` : `Expand ${target} to fullscreen`}
    aria-pressed={isFullscreen}
    title={isFullscreen ? 'Exit fullscreen (Esc)' : 'Fullscreen (f)'}
  >
    <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      <path d={isFullscreen
        ? 'M8 3v5H3 M16 3v5h5 M3 16h5v5 M21 16h-5v5'
        : 'M8 3H3v5 M16 3h5v5 M3 16v5h5 M21 16v5h-5'} />
    </svg>
  </button>
);
