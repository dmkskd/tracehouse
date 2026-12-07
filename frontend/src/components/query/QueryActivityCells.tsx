/**
 * Header and body cells of the query list, one per column id, so the table
 * can render columns in the order chosen in the Columns menu.
 */

import React from 'react';
import { queryRowRoleNoun, queryRowRoleShort, type QueryLatencyTrends } from '@tracehouse/core';
import type { QueryHistoryFilter, QueryHistorySort, SortField } from '../../stores/queryStore';
import { ColumnFilterButton } from '../common/ColumnFilterButton';
import type { ColumnFilterSpec } from '../../utils/columnFilterSpecs';
import { formatBytes, formatNumber } from '../../stores/queryStore';
import { formatDurationMs, formatMicroseconds } from '../../utils/formatters';
import { resourcePressureTooltip } from '../../utils/queryHoverMetrics';
import { executionMarker, rowLatency } from '../../utils/latencySparkline';
import { QueryFingerprintGlyph } from './QueryHoverPreview';
import { LatencySparkline } from './LatencyTrend';
import type { QueryActivityRecord } from './query-activity-model';
import type { QueryActivityColumn, QueryActivityColumnId } from './queryActivityColumns';
import { tdStyle, thStyle } from './queryActivityTableStyles';

interface SortThProps {
  field: SortField;
  label: string;
  sort: QueryHistorySort;
  onSort: (field: SortField) => void;
  align?: 'left' | 'right';
  width?: number;
  title?: string;
  /** Rendered after the sort arrow, e.g. the column's filter button. */
  extra?: React.ReactNode;
}

const SortTh: React.FC<SortThProps> = ({
  field,
  label,
  sort,
  onSort,
  align = 'left',
  width,
  title,
  extra,
}) => {
  const active = sort.field === field;
  return (
    <th style={{ ...thStyle, width, textAlign: align, cursor: 'pointer' }} title={title} onClick={() => onSort(field)}>
      {label}{' '}
      <span style={{ color: active ? '#58a6ff' : 'var(--text-muted)', fontSize: 9 }}>
        {active ? (sort.direction === 'asc' ? '▲' : '▼') : '⇅'}
      </span>
      {extra}
    </th>
  );
};

const fmtDuration = formatDurationMs;

const fmtTime = (ts: string): string => {
  const d = new Date(ts);
  return d.toLocaleString(undefined, { 
    month: 'short', day: 'numeric', 
    hour: '2-digit', minute: '2-digit', second: '2-digit' 
  });
};

const StatusBadge: React.FC<{ type: string; exception?: string }> = ({ type, exception }) => {
  const isRunning = type === 'running';
  const isError = type === 'ExceptionWhileProcessing' || !!exception;
  const displayText = isRunning ? 'Running' : isError ? 'Error' : 'Success';
  const color = isRunning ? '#58a6ff' : isError ? '#f85149' : '#3fb950';
  return (
    <span 
      style={{
        display: 'inline-block',
        boxSizing: 'border-box',
        padding: '2px 8px',
        fontSize: 10,
        fontWeight: 500,
        borderRadius: 10,
        background: isRunning ? 'rgba(88,166,255,0.15)' : isError ? 'rgba(248,81,73,0.15)' : 'rgba(63,185,80,0.15)',
        color,
        maxWidth: '100%',
        overflow: 'hidden',
        textOverflow: 'ellipsis',
        whiteSpace: 'nowrap',
      }}
      title={exception || displayText}
    >
      {isRunning && (
        <span
          aria-hidden="true"
          style={{
            display: 'inline-block',
            width: 6,
            height: 6,
            marginRight: 5,
            borderRadius: '50%',
            background: 'currentColor',
            animation: 'activity-running-pulse 2.4s ease-in-out infinite',
          }}
        />
      )}
      {displayText}
    </span>
  );
};

const EfficiencyBadge: React.FC<{ score?: number | null }> = ({ score }) => {
  if (score === undefined || score === null) return <span style={{ color: 'var(--text-muted)' }}>—</span>;
  // Higher pruning % = better (more marks skipped via index)
  const color = score >= 90 ? '#3fb950' : score >= 50 ? '#d29922' : '#f85149';
  return (
    <span style={{
      display: 'inline-block',
      padding: '2px 8px',
      fontSize: 10,
      fontWeight: 500,
      borderRadius: 10,
      background: `${color}22`,
      color,
    }}>
      {score.toFixed(1)}%
    </span>
  );
}

const QueryKindBadge: React.FC<{ kind: string }> = ({ kind }) => {
  const getColor = (k: string): string => {
    switch (k.toUpperCase()) {
      case 'SELECT': return '#3b82f6';  // blue
      case 'INSERT': return '#f59e0b';  // amber
      case 'ALTER': return '#ef4444';   // red
      case 'CREATE': return '#22c55e';  // green
      case 'DROP': return '#f43f5e';    // rose
      case 'SYSTEM': return '#8b5cf6';  // purple
      default: return '#94a3b8';        // slate
    }
  };
  const color = getColor(kind);
  return (
    <span style={{
      display: 'inline-block',
      padding: '2px 6px',
      fontSize: 10,
      fontWeight: 500,
      borderRadius: 4,
      background: `${color}20`,
      color,
    }}>
      {kind || 'Unknown'}
    </span>
  );
};

const monoNumberCell: React.CSSProperties = { ...tdStyle, textAlign: 'right', fontFamily: 'monospace', whiteSpace: 'nowrap' };

const roleChip = (background: string, color: string): React.CSSProperties => ({
  display: 'inline-block',
  marginLeft: 4,
  padding: '2px 4px',
  fontSize: 9,
  fontWeight: 500,
  lineHeight: 1.2,
  borderRadius: 4,
  verticalAlign: 'middle',
  background,
  color,
});

const truncatedText: React.CSSProperties = {
  display: 'block',
  width: '100%',
  fontSize: 11,
  fontFamily: 'monospace',
  color: 'var(--text-muted)',
  overflow: 'hidden',
  textOverflow: 'ellipsis',
  whiteSpace: 'nowrap',
};

const SORT_FIELDS: Partial<Record<QueryActivityColumnId, { field: SortField; align?: 'left' | 'right' }>> = {
  type: { field: 'query_kind' },
  status: { field: 'status' },
  started: { field: 'query_start_time' },
  user: { field: 'user' },
  server: { field: 'hostname' },
  duration: { field: 'query_duration_ms', align: 'right' },
  cpu: { field: 'cpu_time_us', align: 'right' },
  calls: { field: 'calls', align: 'right' },
  rows_read: { field: 'read_rows', align: 'right' },
  bytes_read: { field: 'read_bytes', align: 'right' },
  result: { field: 'result_rows', align: 'right' },
  memory: { field: 'memory_usage', align: 'right' },
  pruning: { field: 'efficiency_score', align: 'right' },
};

const HEADER_TITLES: Partial<Record<QueryActivityColumnId, string>> = {
  shape: 'Resource pressure glyph: time, memory, CPU, I/O, and scan',
  cpu: 'CPU time of the query threads (OSCPUVirtualTimeMicroseconds, or user + system time when 0); can exceed the duration when threads run in parallel',
  calls: 'Successful executions of this normalized query in the time range',
  latency: 'p50 (blue) and p95 (amber) duration of this normalized query over the time range; dot = this execution',
};

export const QueryActivityHeaderCell: React.FC<{
  column: QueryActivityColumn;
  sort: QueryHistorySort;
  onSort: (field: SortField) => void;
  /** This column's filter, if it has one. */
  filterSpec?: ColumnFilterSpec<QueryHistoryFilter>;
  filter: QueryHistoryFilter;
  onFilterChange: (patch: Partial<QueryHistoryFilter>) => void;
}> = ({ column, sort, onSort, filterSpec, filter, onFilterChange }) => {
  const sortable = SORT_FIELDS[column.id];
  const filterButton = filterSpec && (
    <ColumnFilterButton label={column.label} spec={filterSpec} filter={filter} onFilterChange={onFilterChange} />
  );
  if (sortable) {
    return (
      <SortTh
        field={sortable.field}
        label={column.label}
        align={sortable.align}
        width={column.width}
        sort={sort}
        onSort={onSort}
        title={HEADER_TITLES[column.id]}
        extra={filterButton}
      />
    );
  }
  return (
    <th
      style={{ ...thStyle, width: column.width, textAlign: column.id === 'calls' || column.id === 'cpu' ? 'right' : 'left' }}
      title={HEADER_TITLES[column.id]}
    >
      {column.label}
      {filterButton}
    </th>
  );
};

export interface QueryActivityLatency {
  trends: QueryLatencyTrends | null;
  isLoading: boolean;
  error: Error | null;
}

export const QueryActivityCell: React.FC<{
  columnId: QueryActivityColumnId;
  query: QueryActivityRecord;
  coordinatorIds?: Set<string>;
  latency: QueryActivityLatency;
}> = ({ columnId, query: q, coordinatorIds, latency }) => {
  const isLive = q.activitySource !== 'history';
  switch (columnId) {
    case 'shape':
      return (
        <td style={{ ...tdStyle, width: 48 }} title={resourcePressureTooltip(q)}>
          <QueryFingerprintGlyph query={q} coordinatorIds={coordinatorIds} size={30} />
        </td>
      );
    case 'id':
      return (
        <td style={{ ...tdStyle, whiteSpace: 'nowrap', fontFamily: 'monospace', fontSize: 10, color: '#58a6ff' }} title={q.query_id}>
          {q.query_id.slice(0, 8)}
        </td>
      );
    case 'type':
      return (
        <td style={{ ...tdStyle, whiteSpace: 'nowrap', overflow: 'hidden' }}>
          <QueryKindBadge kind={q.query_kind} />
          {q.is_initial_query === 0 && (
            <span
              title={`${queryRowRoleNoun(false)} (parent: ${q.initial_query_id || 'unknown'})`}
              style={roleChip('rgba(210,169,34,0.15)', '#d29922')}
            >
              {queryRowRoleShort(false)}
            </span>
          )}
          {coordinatorIds?.has(q.query_id) && (
            <span
              title={`${queryRowRoleNoun(true)}: dispatched child queries to remote nodes`}
              style={roleChip('rgba(139,92,246,0.15)', '#a78bfa')}
            >
              {queryRowRoleShort(true)}
            </span>
          )}
        </td>
      );
    case 'status':
      return (
        <td style={{ ...tdStyle, whiteSpace: 'nowrap', overflow: 'hidden' }}>
          <StatusBadge type={q.type} exception={q.exception ?? undefined} />
        </td>
      );
    case 'started':
      return <td style={{ ...tdStyle, whiteSpace: 'nowrap', fontSize: 11 }}>{fmtTime(q.query_start_time)}</td>;
    case 'user':
      return <td style={{ ...tdStyle, whiteSpace: 'nowrap' }}>{q.user}</td>;
    case 'server':
      return (
        <td style={{ ...tdStyle, overflow: 'hidden' }} title={q.hostname || ''}>
          <span style={truncatedText}>{q.hostname || '—'}</span>
        </td>
      );
    case 'query':
      return (
        <td style={{ ...tdStyle, overflow: 'hidden' }} title={q.query}>
          <span style={truncatedText}>{q.query.length > 60 ? q.query.slice(0, 60) + '...' : q.query}</span>
        </td>
      );
    case 'duration':
      return (
        <td style={{ ...monoNumberCell, fontWeight: 500, color: 'var(--text-primary)' }}>
          {fmtDuration(q.query_duration_ms)}
        </td>
      );
    case 'cpu':
      return isLive
        ? <td style={{ ...tdStyle, textAlign: 'right', color: 'var(--text-muted)' }} title="Not shown for running queries">—</td>
        : <td style={monoNumberCell}>{formatMicroseconds(q.cpu_time_us ?? 0)}</td>;
    case 'calls': {
      const { trend, emptyTitle, placeholder } = rowLatency(q.normalized_query_hash, latency);
      const calls = q.calls ?? trend?.calls;
      return calls != null
        ? <td style={monoNumberCell}>{formatNumber(calls)}</td>
        : <td style={{ ...tdStyle, textAlign: 'right', color: 'var(--text-muted)' }} title={emptyTitle}>{placeholder}</td>;
    }
    case 'latency': {
      const { trend, emptyTitle, placeholder } = rowLatency(q.normalized_query_hash, latency);
      if (!trend || !latency.trends) {
        return <td style={{ ...tdStyle, color: 'var(--text-muted)' }} title={emptyTitle}>{placeholder}</td>;
      }
      return (
        <td
          style={{ ...tdStyle, whiteSpace: 'nowrap' }}
          title={`p50 ${fmtDuration(trend.p50_ms)} · p95 ${fmtDuration(trend.p95_ms)} · p99 ${fmtDuration(trend.p99_ms)}`}
        >
          <LatencySparkline
            trend={trend}
            range={latency.trends}
            width={68}
            height={24}
            marker={isLive ? undefined : executionMarker(q)}
            label={`p50 and p95 duration of this normalized query, ${trend.calls} executions`}
          />
        </td>
      );
    }
    case 'rows_read':
      return <td style={monoNumberCell}>{formatNumber(q.read_rows)}</td>;
    case 'bytes_read':
      return <td style={monoNumberCell}>{formatBytes(q.read_bytes)}</td>;
    case 'result':
      return <td style={monoNumberCell}>{formatNumber(q.result_rows)}</td>;
    case 'memory':
      return <td style={monoNumberCell}>{formatBytes(q.memory_usage)}</td>;
    case 'pruning':
      return (
        <td style={{ ...tdStyle, textAlign: 'right', whiteSpace: 'nowrap' }}>
          <EfficiencyBadge score={isLive ? null : q.efficiency_score} />
        </td>
      );
  }
};
