import React from 'react';

/**
 * Collapse / expand button for a section title: a boxed chevron (pointing down when open, right when collapsed)
 * followed by the title. Used by the Query Preview sections and the Merges Part flow summary.
 */
export const CollapseToggle: React.FC<{ collapsed: boolean; onToggle: () => void; children: React.ReactNode }> = ({ collapsed, onToggle, children }) => (
  <button
    type="button"
    aria-expanded={!collapsed}
    onClick={event => { event.stopPropagation(); onToggle(); }}
    style={{
      display: 'inline-flex', alignItems: 'center', gap: 7, padding: 0, margin: 0,
      border: 'none', background: 'none', cursor: 'pointer',
      font: 'inherit', color: 'inherit', letterSpacing: 'inherit', textTransform: 'inherit',
      flexShrink: 0, whiteSpace: 'nowrap',
    }}
  >
    <span
      aria-hidden="true"
      style={{
        display: 'inline-flex', alignItems: 'center', justifyContent: 'center',
        width: 16, height: 16, borderRadius: 4,
        border: '1px solid var(--border-primary)', background: 'var(--bg-tertiary)',
        color: 'var(--text-secondary)',
      }}
    >
      <svg width="10" height="10" viewBox="0 0 10 10" style={{ transform: collapsed ? 'rotate(-90deg)' : 'none', transition: 'transform 0.12s' }}>
        <path d="M2 3.5 L5 6.5 L8 3.5" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round" />
      </svg>
    </span>
    {children}
  </button>
);
