import { useEffect, useRef, useState } from 'react';
import { css } from '@emotion/css';
import { showMenu } from '../common/showMenuStyles';
import {
  isDefaultQueryActivityColumns,
  isQueryActivityColumnRequired,
  dropPosition,
  moveQueryActivityColumn,
  moveQueryActivityColumnBy,
  QUERY_ACTIVITY_COLUMNS,
  type QueryActivityColumnId,
} from './queryActivityColumns';

const columnsMenu = css`
  .menu-panel { width: 230px; box-sizing: border-box; max-height: calc(100vh - 96px); overflow: auto; }
  .column-options { display: flex; flex-direction: column; margin: 0; padding: 0; list-style: none; }
  .column-options li { display: flex; align-items: center; gap: 6px; min-height: 26px; border-top: 2px solid transparent; border-radius: 4px; }
  .column-options li[data-drop-target="true"] { border-top-color: var(--border-accent); }
  .column-options li[data-dragging="true"] { opacity: 0.4; }
  .column-options label { display: flex; flex: 1; align-items: center; gap: 8px; cursor: pointer; }
  .column-options label[data-required="true"] { cursor: default; color: var(--text-muted); }
  .column-options input { margin: 0; }
  .column-options .handle { padding: 0 4px; border: none; background: none; color: var(--text-muted); cursor: grab; font-size: 12px; line-height: 1; letter-spacing: -2px; }
  .column-options .handle:focus-visible { outline: 2px solid var(--border-accent); border-radius: 3px; }
  .footer { white-space: nowrap; }
  .footer .reset { padding: 0; border: none; background: none; color: #58a6ff; cursor: pointer; }
  .footer .reset:hover { text-decoration: underline; }
`;

const labelOf = (id: QueryActivityColumnId): string =>
  QUERY_ACTIVITY_COLUMNS.find(column => column.id === id)!.label;

/** Show, hide and reorder query list columns; the list order is the table order. */
export function QueryColumnsMenu({ order, hidden, onOrderChange, onHiddenChange, onReset }: {
  order: QueryActivityColumnId[];
  hidden: string[];
  onOrderChange: (order: QueryActivityColumnId[]) => void;
  onHiddenChange: (hidden: string[]) => void;
  onReset: () => void;
}) {
  const [open, setOpen] = useState(false);
  const [dragging, setDragging] = useState<QueryActivityColumnId | null>(null);
  const [dropIndex, setDropIndex] = useState<number | null>(null);
  const root = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!open) return;
    const close = (event: MouseEvent) => { if (!root.current?.contains(event.target as Node)) setOpen(false); };
    const escape = (event: KeyboardEvent) => { if (event.key === 'Escape') setOpen(false); };
    document.addEventListener('mousedown', close);
    document.addEventListener('keydown', escape);
    return () => {
      document.removeEventListener('mousedown', close);
      document.removeEventListener('keydown', escape);
    };
  }, [open]);

  const shownCount = order.filter(id => isQueryActivityColumnRequired(id) || !hidden.includes(id)).length;
  const endDrag = () => { setDragging(null); setDropIndex(null); };

  return (
    <div className={`${showMenu} ${columnsMenu}`} ref={root}>
      <button type="button" className="filters-button" aria-expanded={open} aria-haspopup="dialog" onClick={() => setOpen(!open)}>
        <span className="filters-label">Columns</span>
        <span>{shownCount} / {order.length}</span>
        <span className="filters-caret" aria-hidden="true">▾</span>
      </button>
      {open && (
        <div className="menu-panel" role="dialog" aria-label="Query list columns">
          <ul className="column-options" aria-label="Columns, in table order">
            {order.map((id, index) => {
              const required = isQueryActivityColumnRequired(id);
              const label = labelOf(id);
              return (
                <li
                  key={id}
                  draggable
                  data-dragging={dragging === id}
                  data-drop-target={dragging !== null && dropIndex === index && dragging !== id}
                  onDragStart={event => { setDragging(id); event.dataTransfer.effectAllowed = 'move'; }}
                  onDragOver={event => { if (dragging) { event.preventDefault(); setDropIndex(index); } }}
                  onDrop={event => {
                    event.preventDefault();
                    if (dragging) onOrderChange(moveQueryActivityColumn(order, dragging, dropPosition(order, dragging, index)));
                    endDrag();
                  }}
                  onDragEnd={endDrag}
                >
                  <button
                    type="button"
                    className="handle"
                    aria-label={`Move ${label}, use arrow up or down`}
                    title="Drag, or focus and press ↑ / ↓"
                    onKeyDown={event => {
                      if (event.key !== 'ArrowUp' && event.key !== 'ArrowDown') return;
                      event.preventDefault();
                      onOrderChange(moveQueryActivityColumnBy(order, id, event.key === 'ArrowUp' ? -1 : 1));
                    }}
                  >
                    ⋮⋮
                  </button>
                  <label data-required={required} title={required ? 'Always shown' : undefined}>
                    <input
                      type="checkbox"
                      checked={required || !hidden.includes(id)}
                      disabled={required}
                      onChange={event => onHiddenChange(event.target.checked
                        ? hidden.filter(other => other !== id)
                        : [...hidden, id])}
                    />
                    {label}
                  </label>
                </li>
              );
            })}
          </ul>
          <div className="footer">
            <span>Saved in this browser</span>
            {!isDefaultQueryActivityColumns(order, hidden) && (
              <button type="button" className="reset" onClick={onReset}>Reset</button>
            )}
          </div>
        </div>
      )}
    </div>
  );
}
