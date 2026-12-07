export interface TableColumn<Id extends string = string> {
  id: Id;
  label: string;
  width: number;
  required?: boolean;
}

/** Drop unknown and duplicate IDs and insert new columns after their default predecessor. */
export function resolveColumnOrder<Id extends string>(
  columns: readonly TableColumn<Id>[],
  saved: readonly string[],
): Id[] {
  const defaults = columns.map(column => column.id);
  const ids = new Set<string>(defaults);
  const order = [...new Set(saved.filter((id): id is Id => ids.has(id)))];
  defaults.forEach((id, index) => {
    if (order.includes(id)) return;
    const previous = defaults[index - 1];
    order.splice(previous === undefined ? 0 : order.indexOf(previous) + 1, 0, id);
  });
  return order;
}

/** Move the column to its index in the resulting order. */
export function moveColumn<Id extends string>(order: readonly Id[], id: Id, toIndex: number): Id[] {
  const next = order.filter(other => other !== id);
  next.splice(Math.max(0, Math.min(toIndex, next.length)), 0, id);
  return next;
}

export function dropPosition<Id extends string>(order: readonly Id[], dragged: Id, targetIndex: number): number {
  return order.indexOf(dragged) < targetIndex ? targetIndex - 1 : targetIndex;
}

export function visibleColumns<Column extends TableColumn>(
  columns: readonly Column[],
  order: readonly Column['id'][],
  hidden: readonly string[],
): Column[] {
  const byId = new Map(columns.map(column => [column.id, column]));
  return order.flatMap(id => {
    const column = byId.get(id);
    return column && (column.required || !hidden.includes(id)) ? [column] : [];
  });
}

export function tableMinWidth(columns: readonly TableColumn[], extraWidth: number): number {
  return columns.reduce((sum, column) => sum + column.width, extraWidth);
}
