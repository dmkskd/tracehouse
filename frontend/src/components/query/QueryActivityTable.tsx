/**
 * QueryActivityTable - one chronological surface for live and completed queries.
 * Supports multi-select comparison of completed queries.
 */

import React, { useCallback, useMemo, useState } from 'react';
import type { 
  QueryHistoryItem, 
  QueryHistoryFilter, 
  QueryHistorySort, 
  SortField,
  SortDirection,
} from '../../stores/queryStore';
import { QueryComparisonPanel } from './QueryComparisonPanel';
import type { ComparableQuery } from './QueryComparisonPanel';
import { QueryFilterBar } from './QueryFilterBar';
import { QueryHoverPreview } from './QueryHoverPreview';
import type { QueryAnalyzer } from '@tracehouse/core';
import { useQueryHoverTopology } from './hooks/useQueryHoverTopology';
import { useQueryLatencyTrends } from './hooks/useQueryLatencyTrends';
import { sortQueryActivityRecords, type QueryActivityRecord } from './query-activity-model';
import { useUserPreferenceStore } from '../../stores/userPreferenceStore';
import { PreviewToggleButton } from '../common/PreviewToggleButton';
import { QueryColumnsMenu } from './QueryColumnsMenu';
import { queryActivityColumnFilters } from './queryActivityColumnFilters';
import {
  DEFAULT_HIDDEN_QUERY_ACTIVITY_COLUMNS,
  queryActivityTableMinWidth,
  resolveQueryActivityColumnOrder,
  visibleQueryActivityColumns,
} from './queryActivityColumns';
import { QueryActivityCell, QueryActivityHeaderCell } from './QueryActivityCells';
import { thStyle, tdStyle } from './queryActivityTableStyles';
import {
  loadPreviewPreference,
  QUERY_ACTIVITY_PREVIEW_STORAGE_KEY,
  savePreviewPreference,
} from '../../utils/previewPreference';
import { resolveTrackerTimeRange } from '../../utils/trackerTimeRange';

interface QueryActivityTableProps {
  activity: QueryActivityRecord[];
  selectedQueryId: string | null;
  onSelectHistoryQuery: (query: QueryHistoryItem) => void;
  onSelectRunningQuery: (query: QueryActivityRecord['liveQuery']) => void;
  onKillQuery: (queryId: string) => void;
  isKillingQuery: boolean;
  filter: QueryHistoryFilter;
  sort: QueryHistorySort;
  onFilterChange: (filter: Partial<QueryHistoryFilter>) => void;
  onSortChange: (sort: QueryHistorySort) => void;
  isLoading: boolean;
  queryAnalyzer?: QueryAnalyzer;
  coordinatorIds?: Set<string>;
  showFilterBar?: boolean;
}

/** Convert QueryHistoryItem to ComparableQuery for the comparison panel */
const toComparable = (q: QueryHistoryItem): ComparableQuery => ({
  query_id: q.query_id,
  query_start_time: q.query_start_time,
  query_duration_ms: q.query_duration_ms,
  read_rows: q.read_rows,
  read_bytes: q.read_bytes,
  result_rows: q.result_rows,
  memory_usage: q.memory_usage,
  cpu_time_us: q.cpu_time_us,
  exception_code: q.exception_code ?? (q.type === 'error' ? 1 : 0),
  exception: q.exception,
  query: q.query,
  query_kind: q.query_kind,
  Settings: q.Settings,
  hostname: q.hostname,
});

export const QueryActivityTable: React.FC<QueryActivityTableProps> = ({
  activity, selectedQueryId, onSelectHistoryQuery, onSelectRunningQuery, onKillQuery, isKillingQuery,
  filter, sort, onFilterChange, onSortChange, isLoading, queryAnalyzer, coordinatorIds,
  showFilterBar = true,
}) => {
  const killQueriesEnabled = useUserPreferenceStore(state => state.killQueriesEnabled);
  const hiddenColumns = useUserPreferenceStore(state => state.queryActivityHiddenColumns);
  const setHiddenColumns = useUserPreferenceStore(state => state.setQueryActivityHiddenColumns);
  const savedColumnOrder = useUserPreferenceStore(state => state.queryActivityColumnOrder);
  const setColumnOrder = useUserPreferenceStore(state => state.setQueryActivityColumnOrder);
  const columnOrder = resolveQueryActivityColumnOrder(savedColumnOrder);
  const visibleColumns = visibleQueryActivityColumns(savedColumnOrder, hiddenColumns);
  const columnFilters = useMemo(() => queryActivityColumnFilters(queryAnalyzer), [queryAnalyzer]);
  const [compareMode, setCompareMode] = useState(false);
  const tableMinWidth = queryActivityTableMinWidth(visibleColumns, (compareMode ? 32 : 0) + (killQueriesEnabled ? 70 : 0));
  // Snapshot of each selected query, so auto-refresh pushing it out of the list doesn't drop it from the comparison
  const [selectedForCompare, setSelectedForCompare] = useState<Map<string, ComparableQuery>>(new Map());
  const [comparisonOpen, setComparisonOpen] = useState(false);
  const [hoveredQueryId, setHoveredQueryId] = useState<string | null>(null);
  const [showHoverPreview, setShowHoverPreview] = useState(
    () => loadPreviewPreference(QUERY_ACTIVITY_PREVIEW_STORAGE_KEY),
  );

  const handleSort = useCallback((field: SortField) => {
    const dir: SortDirection = sort.field === field && sort.direction === 'desc' ? 'asc' : 'desc';
    onSortChange({ field, direction: dir });
  }, [sort, onSortChange]);

  // Trends are read for the page's rows whatever their order, so the
  // Calls sort can use them.
  const historyRows = useMemo(
    () => activity.filter(query => query.activitySource === 'history'),
    [activity],
  );
  const runningHashes = activity
    .filter(query => query.activitySource !== 'history' && query.normalized_query_hash)
    .map(query => query.normalized_query_hash!);
  const latency = useQueryLatencyTrends({
    queryAnalyzer,
    history: historyRows,
    runningHashes,
    timeRange: filter.timeRange,
    startTime: filter.startTime,
    endTime: filter.endTime,
  });
  const latencyTrends = latency.trends;
  const sortedActivity = useMemo(
    () => sortQueryActivityRecords(activity, sort, hash => (hash ? latencyTrends?.trends[hash]?.calls : undefined)),
    [activity, sort, latencyTrends],
  );
  const resolvedHistoryRange = useMemo(
    () => resolveTrackerTimeRange(filter.timeRange, filter.startTime, filter.endTime),
    [filter.endTime, filter.startTime, filter.timeRange],
  );

  const toggleCompareSelection = useCallback((query: QueryHistoryItem) => {
    setComparisonOpen(false);
    setSelectedForCompare(prev => {
      const next = new Map(prev);
      if (next.has(query.query_id)) next.delete(query.query_id); else next.set(query.query_id, toComparable(query));
      return next;
    });
  }, []);

  const cancelCompare = useCallback(() => {
    setCompareMode(false);
    setComparisonOpen(false);
    setSelectedForCompare(new Map());
  }, []);

  const comparedQueries: ComparableQuery[] = compareMode && selectedForCompare.size >= 2
    ? [...selectedForCompare.values()]
    : [];
  const previewQuery = sortedActivity.find(q => q.query_id === hoveredQueryId)
    ?? sortedActivity.find(q => q.query_id === selectedQueryId)
    ?? null;
  const hoverTopology = useQueryHoverTopology({
    enabled: showHoverPreview,
    queryAnalyzer,
    history: sortedActivity.filter(query => query.activitySource === 'history'),
    coordinatorIds,
    startTime: resolvedHistoryRange.startTime,
  });
  const previewChildQueries = hoverTopology.getChildQueriesForQuery(previewQuery);

  return (
    <div>
      {showFilterBar && (
        <QueryFilterBar filter={filter} onFilterChange={onFilterChange} queryAnalyzer={queryAnalyzer} />
      )}

      {/* Compare mode bar */}
      <div style={{ 
        display: 'flex', 
        alignItems: 'center', 
        gap: 12, 
        padding: '8px 0', 
        marginBottom: 8,
      }}>
        <button
          onClick={() => {
            if (compareMode) cancelCompare();
            else setCompareMode(true);
          }}
          style={{
            padding: '5px 14px',
            fontSize: 11,
            borderRadius: 5,
            border: compareMode ? '1px solid #58a6ff' : '1px solid var(--border-primary)',
            background: compareMode ? 'rgba(88, 166, 255, 0.15)' : 'transparent',
            color: compareMode ? '#58a6ff' : 'var(--text-muted)',
            cursor: 'pointer',
            fontWeight: compareMode ? 600 : 400,
            transition: 'all 0.15s',
          }}
        >
          {compareMode ? 'Cancel Compare' : '⇄ Compare Queries'}
        </button>
        {compareMode && (
          <button
            type="button"
            disabled={selectedForCompare.size < 2}
            onClick={() => setComparisonOpen(true)}
            style={{
              padding: '5px 14px',
              fontSize: 11,
              borderRadius: 5,
              border: selectedForCompare.size >= 2
                ? '1px solid rgba(88, 166, 255, 0.65)'
                : '1px solid var(--border-primary)',
              background: selectedForCompare.size >= 2
                ? 'rgba(88, 166, 255, 0.18)'
                : 'transparent',
              color: selectedForCompare.size >= 2 ? '#58a6ff' : 'var(--text-muted)',
              cursor: selectedForCompare.size >= 2 ? 'pointer' : 'not-allowed',
              fontWeight: 600,
              opacity: selectedForCompare.size >= 2 ? 1 : 0.55,
              transition: 'all 0.15s',
            }}
          >
            Compare {selectedForCompare.size >= 2 ? `${selectedForCompare.size} queries` : 'selected'}
          </button>
        )}
        {compareMode && (
          <span style={{ fontSize: 11, color: 'var(--text-muted)' }}>
            {selectedForCompare.size === 0 
              ? 'Select 2 or more queries to compare' 
              : `${selectedForCompare.size} selected`}
          </span>
        )}
        <div style={{ marginLeft: 'auto', display: 'flex', alignItems: 'center', gap: 8 }}>
          <QueryColumnsMenu
            order={columnOrder}
            hidden={hiddenColumns}
            onOrderChange={setColumnOrder}
            onHiddenChange={setHiddenColumns}
            onReset={() => {
              setColumnOrder([]);
              setHiddenColumns(DEFAULT_HIDDEN_QUERY_ACTIVITY_COLUMNS);
            }}
          />
          <PreviewToggleButton
            label="Query Preview"
            visible={showHoverPreview}
            onToggle={() => setShowHoverPreview(v => {
              const next = !v;
              savePreviewPreference(QUERY_ACTIVITY_PREVIEW_STORAGE_KEY, next);
              return next;
            })}
          />
        </div>
      </div>

      {comparisonOpen && comparedQueries.length >= 2 ? (
        <QueryComparisonPanel
          queries={comparedQueries}
          onClose={() => setComparisonOpen(false)}
        />
      ) : sortedActivity.length === 0 ? (
        <div style={{ textAlign: 'center', padding: '40px 0', color: 'var(--text-muted)', fontSize: 13 }}>
          {isLoading ? 'Loading query activity...' : 'No queries found matching the current filters'}
        </div>
      ) : (
        <div style={{
          display: 'grid',
          gridTemplateColumns: showHoverPreview ? 'minmax(0, 1fr) 340px' : '1fr',
          gap: showHoverPreview ? 16 : 0,
          alignItems: 'start',
        }}
        onMouseLeave={() => setHoveredQueryId(null)}
        >
          <div style={{ minWidth: 0, overflowX: 'auto' }}>
            <table style={{ width: '100%', minWidth: tableMinWidth, borderCollapse: 'collapse', tableLayout: 'fixed' }}>
              <thead>
                <tr>
                  {compareMode && <th style={{ ...thStyle, width: 32, textAlign: 'center' }}></th>}
                  {visibleColumns.map(column => (
                    <QueryActivityHeaderCell
                      key={column.id}
                      column={column}
                      sort={sort}
                      onSort={handleSort}
                      filterSpec={columnFilters[column.id]}
                      filter={filter}
                      onFilterChange={onFilterChange}
                    />
                  ))}
                  {killQueriesEnabled && <th style={{ ...thStyle, width: 70 }} aria-label="Actions"></th>}
                </tr>
              </thead>
              <tbody>
                {sortedActivity.map((q) => {
                  const isLive = q.activitySource !== 'history';
                  const sel = selectedQueryId === q.query_id;
                  const isChecked = selectedForCompare.has(q.query_id);
                  const isHovered = hoveredQueryId === q.query_id;
                  return (
                    <tr key={q.activityKey}
                      style={{ 
                        background: isChecked ? 'rgba(88, 166, 255, 0.08)' : sel ? 'rgba(88,166,255,0.1)' : isHovered ? 'var(--bg-tertiary)' : 'transparent', 
                        cursor: 'pointer', 
                        transition: 'background 0.1s',
                      }}
                      onMouseEnter={() => setHoveredQueryId(q.query_id)}
                      onClick={() => {
                        if (compareMode) {
                          if (!isLive) toggleCompareSelection(q);
                        } else if (q.liveQuery) {
                          onSelectRunningQuery(q.liveQuery);
                        } else {
                          onSelectHistoryQuery(q);
                        }
                      }}>
                      {compareMode && (
                        <td style={{ ...tdStyle, textAlign: 'center', width: 32 }}>
                          <span style={{ 
                            display: 'inline-flex', 
                            alignItems: 'center', 
                            justifyContent: 'center',
                            width: 16, 
                            height: 16, 
                            borderRadius: 3, 
                            border: isChecked ? '2px solid #58a6ff' : '1px solid var(--border-primary)',
                            background: isChecked ? '#58a6ff' : 'transparent', 
                            fontSize: 10, 
                            color: '#fff',
                            cursor: isLive ? 'not-allowed' : 'pointer',
                            opacity: isLive ? 0.3 : 1,
                            flexShrink: 0,
                          }}>
                            {isChecked ? '✓' : ''}
                          </span>
                        </td>
                      )}
                      {visibleColumns.map(column => (
                        <QueryActivityCell key={column.id} columnId={column.id} query={q} coordinatorIds={coordinatorIds} latency={latency} />
                      ))}
                      {killQueriesEnabled && (
                      <td style={{ ...tdStyle, textAlign: 'center', whiteSpace: 'nowrap' }}>
                        {isLive && (
                          <button
                            onClick={(event) => {
                              event.stopPropagation();
                              onKillQuery(q.query_id);
                            }}
                            disabled={isKillingQuery}
                            style={{
                              padding: '3px 9px',
                              fontSize: 10,
                              borderRadius: 4,
                              border: '1px solid rgba(248,81,73,0.3)',
                              background: 'rgba(248,81,73,0.1)',
                              color: '#f85149',
                              cursor: isKillingQuery ? 'not-allowed' : 'pointer',
                            }}
                          >
                            Kill
                          </button>
                        )}
                      </td>
                      )}
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
          {showHoverPreview && (
            <div
              style={{
                position: 'sticky',
                top: 12,
                zIndex: 2,
                background: 'var(--bg-primary)',
                cursor: previewQuery ? 'pointer' : 'default',
              }}
              onClick={() => {
                if (previewQuery?.liveQuery) onSelectRunningQuery(previewQuery.liveQuery);
                else if (previewQuery) onSelectHistoryQuery(previewQuery);
              }}
            >
              <QueryHoverPreview
                query={previewQuery}
                coordinatorIds={coordinatorIds}
                childQueries={previewChildQueries}
                isLoadingChildQueries={hoverTopology.isLoading}
                childQueryError={hoverTopology.error}
                latency={{
                  isRunning: Boolean(previewQuery && previewQuery.activitySource !== 'history'),
                  trends: latency.trends,
                  isLoading: latency.isLoading,
                  error: latency.error,
                }}
              />
            </div>
          )}
        </div>
      )}

    </div>
  );
};

export default QueryActivityTable;
