import type { TableColumn } from '../../utils/tableColumns';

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
] as const satisfies readonly TableColumn[];

export type QueryActivityColumn = typeof QUERY_ACTIVITY_COLUMNS[number];
export type QueryActivityColumnId = QueryActivityColumn['id'];

/** Hidden until turned on. A column added later is shown unless listed here. */
export const DEFAULT_HIDDEN_QUERY_ACTIVITY_COLUMNS: QueryActivityColumnId[] = [
  'rows_read', 'bytes_read', 'result', 'pruning',
];
