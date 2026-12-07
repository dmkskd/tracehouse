import React from 'react';
import { useUserPreferenceStore } from '../../stores/userPreferenceStore';

/** Renders the drag handle for a movable preview card, or null for any other section id. */
export const PreviewDragHandleContext = React.createContext<((id: string) => React.ReactNode) | null>(null);

/**
 * Title of a Query Preview section with a collapse/expand button. The state is
 * per section id and kept across sessions. Renders `children` only while open.
 */
export const PreviewSection: React.FC<{
  id: string;
  title: React.ReactNode;
  /** Right-hand detail of the title row (count, level, chip). */
  aside?: React.ReactNode;
  titleStyle: React.CSSProperties;
  children?: React.ReactNode;
}> = ({ id, title, aside, titleStyle, children }) => {
  const collapsed = useUserPreferenceStore(state => state.queryPreviewCollapsedSections.includes(id));
  const toggle = useUserPreferenceStore(state => state.toggleQueryPreviewSection);
  const dragHandle = React.useContext(PreviewDragHandleContext)?.(id);
  return (
    <>
      <div style={{ ...titleStyle, ...(collapsed ? { marginBottom: 0 } : {}) }}>
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6, flexShrink: 0 }}>
        {dragHandle}
        <button
          type="button"
          aria-expanded={!collapsed}
          onClick={event => { event.stopPropagation(); toggle(id); }}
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
          {title}
        </button>
        </span>
        {aside != null && aside !== false && (
          <span style={{ minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{aside}</span>
        )}
      </div>
      {!collapsed && children}
    </>
  );
};
