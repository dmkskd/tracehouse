import React from 'react';
import { useUserPreferenceStore } from '../../stores/userPreferenceStore';
import { CollapseToggle } from '../common/CollapseToggle';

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
        <CollapseToggle collapsed={collapsed} onToggle={() => toggle(id)}>{title}</CollapseToggle>
        </span>
        {aside != null && aside !== false && (
          <span style={{ minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{aside}</span>
        )}
      </div>
      {!collapsed && children}
    </>
  );
};
