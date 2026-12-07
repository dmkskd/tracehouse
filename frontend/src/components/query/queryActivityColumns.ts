/** Columns of the query list, in default order. The Columns menu shows, hides and reorders them. */
export const QUERY_ACTIVITY_COLUMNS = [
  { id: 'shape', label: 'Shape', width: 48 },
  { id: 'id', label: 'ID', width: 90, required: true },
  { id: 'type', label: 'Type', width: 100 },
  { id: 'status', label: 'Status', width: 95 },
  { id: 'started', label: 'Started', width: 140 },
  { id: 'user', label: 'User', width: 90 },
  { id: 'server', label: 'Server', width: 125 },
  { id: 'query', label: 'Query', width: 320, required: true },
  { id: 'duration', label: 'Duration', width: 110 },
  { id: 'cpu', label: 'CPU', width: 80 },
  { id: 'calls', label: 'Calls', width: 70 },
  { id: 'memory', label: 'Memory', width: 110 },
  { id: 'latency', label: 'Latency', width: 85 },
  { id: 'rows_read', label: 'Rows Read', width: 105 },
  { id: 'bytes_read', label: 'Bytes Read', width: 105 },
  { id: 'result', label: 'Result', width: 90 },
  { id: 'pruning', label: 'Pruning', width: 90 },
] as const satisfies readonly { id: string; label: string; width: number; required?: boolean }[];

export type QueryActivityColumn = typeof QUERY_ACTIVITY_COLUMNS[number];
export type QueryActivityColumnId = QueryActivityColumn['id'];

const DEFAULT_ORDER: QueryActivityColumnId[] = QUERY_ACTIVITY_COLUMNS.map(column => column.id);

/** Hidden until turned on. A column added later is shown unless listed here. */
export const DEFAULT_HIDDEN_QUERY_ACTIVITY_COLUMNS: QueryActivityColumnId[] = [
  'rows_read', 'bytes_read', 'result', 'pruning',
];

/** ID and Query identify the row and cannot be hidden. */
export function isQueryActivityColumnRequired(id: string): boolean {
  return QUERY_ACTIVITY_COLUMNS.some(column => column.id === id && 'required' in column && column.required);
}

const isColumnId = (id: string): id is QueryActivityColumnId => (DEFAULT_ORDER as string[]).includes(id);

/**
 * Column order from a saved list. Unknown ids are dropped; a column missing
 * from the saved list (added in a later version) goes right after the column
 * that precedes it by default.
 */
export function resolveQueryActivityColumnOrder(saved: readonly string[]): QueryActivityColumnId[] {
  const order = [...new Set(saved.filter(isColumnId))];
  DEFAULT_ORDER.forEach((id, index) => {
    if (order.includes(id)) return;
    const previous = DEFAULT_ORDER.slice(0, index).reverse().find(other => order.includes(other));
    order.splice(previous ? order.indexOf(previous) + 1 : 0, 0, id);
  });
  return order;
}

export function isDefaultQueryActivityColumnOrder(order: readonly string[]): boolean {
  return order.length === DEFAULT_ORDER.length && order.every((id, index) => id === DEFAULT_ORDER[index]);
}

/** Move `id` to `toIndex`, the position it takes in the resulting order. */
export function moveQueryActivityColumn(
  order: readonly QueryActivityColumnId[],
  id: QueryActivityColumnId,
  toIndex: number,
): QueryActivityColumnId[] {
  const next = order.filter(other => other !== id);
  next.splice(Math.max(0, Math.min(toIndex, next.length)), 0, id);
  return next;
}

/** Visible columns in display order; required columns ignore the hidden list. */
export function visibleQueryActivityColumns(
  savedOrder: readonly string[],
  hidden: readonly string[],
): QueryActivityColumn[] {
  return resolveQueryActivityColumnOrder(savedOrder)
    .filter(id => isQueryActivityColumnRequired(id) || !hidden.includes(id))
    .map(id => QUERY_ACTIVITY_COLUMNS.find(column => column.id === id)!);
}

export function queryActivityTableMinWidth(visible: readonly QueryActivityColumn[], extraWidth: number): number {
  return visible.reduce((sum, column) => sum + column.width, extraWidth);
}

/**
 * Position for a drop onto the row at `targetIndex`: the dragged column lands
 * above that row, which is one place earlier once it is removed from above.
 */
export function dropPosition(
  order: readonly QueryActivityColumnId[],
  dragged: QueryActivityColumnId,
  targetIndex: number,
): number {
  return order.indexOf(dragged) < targetIndex ? targetIndex - 1 : targetIndex;
}

/** Keyboard move: one step up (-1) or down (+1), clamped at the ends. */
export function moveQueryActivityColumnBy(
  order: readonly QueryActivityColumnId[],
  id: QueryActivityColumnId,
  delta: -1 | 1,
): QueryActivityColumnId[] {
  return moveQueryActivityColumn(order, id, order.indexOf(id) + delta);
}

export function isDefaultQueryActivityColumns(order: readonly string[], hidden: readonly string[]): boolean {
  return isDefaultQueryActivityColumnOrder(order)
    && hidden.length === DEFAULT_HIDDEN_QUERY_ACTIVITY_COLUMNS.length
    && DEFAULT_HIDDEN_QUERY_ACTIVITY_COLUMNS.every(id => hidden.includes(id));
}
