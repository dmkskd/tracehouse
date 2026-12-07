import { css } from '@emotion/css';

/**
 * MergeActivityTable - one lifecycle table for live and completed merges.
 */

import React, { useCallback, useMemo } from 'react';
import { getMergeCategoryInfo } from '@tracehouse/core';
import type {
  MergeHistoryRecord,
  MergeHistorySort,
  MergeHistorySortField,
  MergeInfo,
  SortDirection,
} from '../../stores/mergeStore';
import { useUserPreferenceStore } from '../../stores/userPreferenceStore';
import type { MergeHistoryFilter } from '../../stores/mergeStore';
import { resolveColumnOrder, tableMinWidth, visibleColumns } from '../../utils/tableColumns';
import { ColumnsMenu } from '../common/ColumnsMenu';
import { MergeActivityCell, MergeActivityHeaderCell, mergeActivityCopyValues, tdStyle, thStyle } from './MergeActivityCells';
import { MERGE_ACTIVITY_COLUMNS, type MergeActivityColumnId } from './mergeActivityColumns';
import type { ColumnFilterSpec } from '../../utils/columnFilterSpecs';
import { mergeActivityColumnFilters } from './mergeActivityColumnFilters';
import { CopyTableButton } from '../common/CopyTableButton';
import {
  isMergeActivityRecordSelected,
  limitMergeActivityRecords,
  sortMergeActivityRecords,
  type MergeActivityRecord,
} from './merge-activity-model';

const mergeActivityRowClass = css`
  &:hover {
    background: var(--bg-hover) !important;
  }
  &.selected,
  &.selected:hover {
    background: rgba(240, 136, 62, 0.2) !important;
  }
`;

interface MergeActivityTableProps {
  activity: MergeActivityRecord[];
  sort: MergeHistorySort;
  onSortChange: (sort: MergeHistorySort) => void;
  isLoading: boolean;
  limit?: number;
  filter: MergeHistoryFilter;
  onFilterChange: (patch: Partial<MergeHistoryFilter>) => void;
  availableHosts: string[];
  historyMemoryAvailable: boolean;
  selectedLiveMerge?: MergeInfo | null;
  selectedHistoryRecord?: MergeHistoryRecord | null;
  onSelectLive: (merge: MergeInfo) => void;
  onPreviewLive?: (merge: MergeInfo) => void;
  onSelectHistory: (record: MergeHistoryRecord) => void;
  onPreviewHistory?: (record: MergeHistoryRecord) => void;
}

export function MergeActivityColumnsMenu() {
  const hidden = useUserPreferenceStore(state => state.mergeActivityHiddenColumns);
  const order = useUserPreferenceStore(state => state.mergeActivityColumnOrder);
  const setHidden = useUserPreferenceStore(state => state.setMergeActivityHiddenColumns);
  const setOrder = useUserPreferenceStore(state => state.setMergeActivityColumnOrder);
  return (
    <ColumnsMenu
      columns={MERGE_ACTIVITY_COLUMNS}
      label="Merge activity columns"
      order={resolveColumnOrder(MERGE_ACTIVITY_COLUMNS, order)}
      hidden={hidden}
      onOrderChange={setOrder}
      onHiddenChange={setHidden}
      onReset={() => { setOrder([]); setHidden([]); }}
    />
  );
}

export const MergeActivityTable: React.FC<MergeActivityTableProps> = ({
  activity,
  sort,
  onSortChange,
  isLoading,
  limit,
  filter,
  onFilterChange,
  availableHosts,
  historyMemoryAvailable,
  selectedLiveMerge,
  selectedHistoryRecord,
  onSelectLive,
  onPreviewLive,
  onSelectHistory,
  onPreviewHistory,
}) => {
  const hidden = useUserPreferenceStore(state => state.mergeActivityHiddenColumns);
  const savedOrder = useUserPreferenceStore(state => state.mergeActivityColumnOrder);
  const order = resolveColumnOrder(MERGE_ACTIVITY_COLUMNS, savedOrder);
  const columns = visibleColumns(MERGE_ACTIVITY_COLUMNS, order, hidden);
  const specs: Partial<Record<MergeActivityColumnId, ColumnFilterSpec<MergeHistoryFilter>>> =
    useMemo(() => mergeActivityColumnFilters(availableHosts), [availableHosts]);
  const sortedActivity = useMemo(
    () => limitMergeActivityRecords(sortMergeActivityRecords(activity, sort), limit),
    [activity, sort, limit],
  );
  const handleSort = useCallback((field: MergeHistorySortField) => {
    const direction: SortDirection =
      sort.field === field && sort.direction === 'desc' ? 'asc' : 'desc';
    onSortChange({ field, direction });
  }, [onSortChange, sort]);

  return (
    <div style={{ overflow: 'auto' }}>
      <table style={{ width: '100%', minWidth: tableMinWidth(columns, 18), borderCollapse: 'collapse', fontSize: 11 }}>
        <thead>
          <tr style={{ borderBottom: '1px solid var(--border-primary)' }}>
            <th style={{ ...thStyle, width: 18, paddingLeft: 12 }}>
              {sortedActivity.length > 0 && <CopyTableButton
                headers={columns.flatMap(column => column.id === 'rows' ? ['Rows Read', 'Rows Written'] : [column.label])}
                rows={sortedActivity.map(record => columns.flatMap(column =>
                  mergeActivityCopyValues(column.id, record, historyMemoryAvailable)))}
                size={12}
              />}
            </th>
            {columns.map(column => (
              <MergeActivityHeaderCell
                key={column.id}
                column={column}
                sort={sort}
                onSort={handleSort}
                spec={specs[column.id]}
                filter={filter}
                onFilterChange={onFilterChange}
                historyMemoryAvailable={historyMemoryAvailable}
              />
            ))}
          </tr>
        </thead>
        <tbody>
          {sortedActivity.length === 0 && (
            <tr>
              <td colSpan={columns.length + 1} style={{ ...tdStyle, padding: '40px 0', textAlign: 'center' }}>
                {isLoading ? 'Loading merge activity...' : 'No merges found matching the current filters'}
              </td>
            </tr>
          )}
          {sortedActivity.map(record => {
            const category = getMergeCategoryInfo(record.category);
            const selected = isMergeActivityRecordSelected(
              record,
              selectedLiveMerge,
              selectedHistoryRecord,
            );
            const handleClick = () => {
              if (record.liveMerge) onSelectLive(record.liveMerge);
              else if (record.historyRecord) onSelectHistory(record.historyRecord);
            };
            const handlePreview = () => {
              if (record.liveMerge) onPreviewLive?.(record.liveMerge);
              else if (record.historyRecord) onPreviewHistory?.(record.historyRecord);
            };

            return (
              <tr
                key={record.activityKey}
                className={`${mergeActivityRowClass}${selected ? ' selected' : ''}`}
                onClick={handleClick}
                onMouseEnter={handlePreview}
                style={{
                  borderBottom: '1px solid var(--border-primary)',
                  background: 'transparent',
                  cursor: 'pointer',
                  transition: 'background 0.15s ease',
                }}
              >
                <td style={{ ...tdStyle, width: 18, paddingLeft: 12, paddingRight: 4 }}>
                  <span
                    title={record.isStuck ? 'Potentially stuck — low progress relative to elapsed time' : undefined}
                    style={{
                      display: 'block',
                      width: 8,
                      height: 8,
                      borderRadius: 2,
                      background: record.isStuck ? '#f85149' : category.color,
                    }}
                  />
                </td>
                {columns.map(column => (
                  <MergeActivityCell
                    key={column.id}
                    id={column.id}
                    record={record}
                    historyMemoryAvailable={historyMemoryAvailable}
                  />
                ))}
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
};

export default MergeActivityTable;
