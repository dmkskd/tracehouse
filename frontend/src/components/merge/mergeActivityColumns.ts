import type { MergeHistorySortField } from '../../stores/mergeStore';
import type { TableColumn } from '../../utils/tableColumns';

export interface MergeActivityColumn extends TableColumn<MergeActivityColumnId> {
  sortField?: MergeHistorySortField;
  align?: 'right';
}

export type MergeActivityColumnId =
  | 'status' | 'table' | 'hostname' | 'part' | 'category' | 'started'
  | 'duration' | 'rows' | 'size' | 'memory' | 'throughput' | 'progress';

export const MERGE_ACTIVITY_COLUMNS: readonly MergeActivityColumn[] = [
  { id: 'status', label: 'Status', width: 90, sortField: 'status' },
  { id: 'table', label: 'Table', width: 145, required: true, sortField: 'table' },
  { id: 'hostname', label: 'Host', width: 100, sortField: 'hostname' },
  { id: 'part', label: 'Part', width: 120 },
  { id: 'category', label: 'Category', width: 105, sortField: 'category' },
  { id: 'started', label: 'Started', width: 115, sortField: 'event_time' },
  { id: 'duration', label: 'Duration', width: 85, sortField: 'duration_ms', align: 'right' },
  { id: 'rows', label: 'Rows R/W', width: 92, sortField: 'rows', align: 'right' },
  { id: 'size', label: 'Size', width: 75, sortField: 'size_in_bytes', align: 'right' },
  { id: 'memory', label: 'Memory', width: 80, sortField: 'memory', align: 'right' },
  { id: 'throughput', label: 'Throughput', width: 88, sortField: 'throughput', align: 'right' },
  { id: 'progress', label: 'Progress', width: 113, align: 'right' },
];
