import { useEffect, useId, useRef, useState, type ReactNode } from 'react';
import { DIAGRAM_STYLES } from './diagramStyles';
import { OBJECT_DIAGRAM_LINE_DEFAULTS, useUserPreferenceStore, type ObjectDiagramLines, type ObjectDiagramStyle } from '../../stores/userPreferenceStore';

/** Diagram options: label and what the option does. */
const OPTIONS: [keyof ObjectDiagramLines, string, string][] = [
  ['route', 'Route lines', 'Long lines run between cards'],
  ['highlight', 'Highlight on hover', 'Hovering a card dims unrelated objects and lines'],
  ['essential', 'Essential lines', 'Simplify database-wide and global privilege links'],
];

/** One "Diagram" button: the drawing style and the line options, kept per browser and
 * shared by catalog and focus. Styled like the Events filter popover. */
export function DiagramMenu({ children, graphOptions = true }: { children?: ReactNode; graphOptions?: boolean }) {
  const [open, setOpen] = useState(false);
  // The menu renders on the catalog page and in focus; ids and the radio group stay per instance.
  const id = useId();
  const root = useRef<HTMLDivElement>(null);
  const style = useUserPreferenceStore(s => s.objectDiagramStyle);
  const setStyle = useUserPreferenceStore(s => s.setObjectDiagramStyle);
  const lines = useUserPreferenceStore(s => s.objectDiagramLines);
  const toggleLine = useUserPreferenceStore(s => s.toggleObjectDiagramLine);
  const databaseColumn = useUserPreferenceStore(s => s.objectDatabaseColumn);
  const toggleDatabaseColumn = useUserPreferenceStore(s => s.toggleObjectDatabaseColumn);
  const minimap = useUserPreferenceStore(s => s.objectMinimap);
  const toggleMinimap = useUserPreferenceStore(s => s.toggleObjectMinimap);
  useEffect(() => {
    if (!open) return;
    const close = (event: PointerEvent) => { if (!root.current?.contains(event.target as Node)) setOpen(false); };
    const escape = (event: KeyboardEvent) => { if (event.key === 'Escape') { event.stopPropagation(); setOpen(false); } };
    document.addEventListener('pointerdown', close, true);
    document.addEventListener('keydown', escape, true);
    return () => { document.removeEventListener('pointerdown', close, true); document.removeEventListener('keydown', escape, true); };
  }, [open]);
  return <div className="diagram-menu" ref={root}>
    <button aria-haspopup="true" aria-expanded={open} data-active={open} onClick={() => setOpen(value => !value)}>Diagram</button>
    {open && <div className="diagram-panel" role="group" aria-label="Diagram options">
      {children}
      {graphOptions && <div className="menu-section" role="radiogroup" aria-labelledby={`${id}-style`}><span id={`${id}-style`} className="menu-heading">Style</span>
        {(Object.entries(DIAGRAM_STYLES) as [ObjectDiagramStyle, typeof DIAGRAM_STYLES[ObjectDiagramStyle]][]).map(([name, entry]) =>
          <label key={name} title={entry.hint}><input type="radio" name={`${id}-style`} checked={style === name} onChange={() => setStyle(name)} />{entry.label}</label>)}
      </div>}
      {graphOptions && <div className="menu-section" role="group" aria-labelledby={`${id}-columns`}><span id={`${id}-columns`} className="menu-heading">Columns</span>
        <label title="Show databases aligned with their tables · Default: off"><input type="checkbox" checked={databaseColumn} onChange={toggleDatabaseColumn} />Show Database</label>
      </div>}
      {/* Both renderers draw the minimap, so the toggle shows for either view. */}
      <div className="menu-section" role="group" aria-labelledby={`${id}-navigation`}><span id={`${id}-navigation`} className="menu-heading">Navigation</span>
        <label title="Overview of a diagram larger than the screen · Default: off"><input type="checkbox" checked={minimap} onChange={toggleMinimap} />Show minimap</label>
      </div>
      <div className="menu-section" role="group" aria-labelledby={`${id}-lines`}><span id={`${id}-lines`} className="menu-heading">Lines</span>
        {OPTIONS.filter(([name]) => graphOptions || name !== 'route').map(([name, label, hint]) => <label key={name} title={`${hint} · Default: ${OBJECT_DIAGRAM_LINE_DEFAULTS[name] ? 'on' : 'off'}`}>
          <input type="checkbox" checked={lines[name]} onChange={() => toggleLine(name)} />{label}
        </label>)}
      </div>
    </div>}
  </div>;
}
