import React from 'react';
import { getMergeCategoryInfo } from '@tracehouse/core';
import type { MergeHistoryFilter, MergeHistorySort, MergeHistorySortField } from '../../stores/mergeStore';
import { formatBytes, formatBytesPerSec, formatDurationMs, formatNumber } from '../../stores/mergeStore';
import type { ColumnFilterSpec } from '../../utils/columnFilterSpecs';
import { ColumnFilterButton } from '../common/ColumnFilterButton';
import { mergeAlgorithmMarker, type MergeActivityRecord } from './merge-activity-model';
import type { MergeActivityColumn, MergeActivityColumnId } from './mergeActivityColumns';

export const thStyle: React.CSSProperties = {
  padding: '7px 8px',
  textAlign: 'left',
  color: 'var(--text-muted)',
  fontWeight: 500,
  fontSize: 10,
  whiteSpace: 'nowrap',
};

export const tdStyle: React.CSSProperties = {
  padding: '6px 8px',
  color: 'var(--text-muted)',
  whiteSpace: 'nowrap',
};

const formatStarted = (value: string): string =>
  new Date(value).toLocaleString(undefined, {
    day: 'numeric',
    month: 'short',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  });

const StatusBadge: React.FC<{ record: MergeActivityRecord }> = ({ record }) => {
  const running = record.status === 'running';
  const finalizing = record.status === 'finalizing';
  const error = record.status === 'error';
  const label = running ? 'Running' : finalizing ? 'Finalizing…' : error ? 'Error' : 'OK';
  const color = running ? '#58a6ff' : finalizing ? '#d29922' : error ? '#f85149' : '#3fb950';
  const background = running
    ? 'rgba(88,166,255,0.15)'
    : finalizing
      ? 'rgba(210,169,34,0.15)'
      : error
        ? 'rgba(248,81,73,0.15)'
        : 'rgba(63,185,80,0.12)';

  return (
    <span
      title={record.exception || (record.error ? `Error code ${record.error}` : label)}
      style={{
        display: 'inline-flex',
        alignItems: 'center',
        gap: 5,
        padding: '2px 8px',
        fontSize: 10,
        fontWeight: 500,
        borderRadius: 10,
        background,
        color,
      }}
    >
      {(running || finalizing) && (
        <span
          aria-hidden="true"
          style={{
            width: 6,
            height: 6,
            borderRadius: '50%',
            background: 'currentColor',
            animation: 'activity-running-pulse 2.4s ease-in-out infinite',
          }}
        />
      )}
      {label}
    </span>
  );
};

const Progress: React.FC<{ value: number | null; stuck: boolean }> = ({ value, stuck }) => {
  if (value == null) return <span style={{ color: 'var(--text-muted)' }}>—</span>;
  const percentage = Math.min(100, Math.max(0, value * 100));
  return (
    <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'flex-end', gap: 6 }}>
      <div style={{ width: 54, height: 4, borderRadius: 2, background: 'var(--bg-tertiary)' }}>
        <div
          style={{
            width: `${percentage}%`,
            height: 4,
            borderRadius: 2,
            background: stuck ? '#f85149' : percentage < 50 ? '#58a6ff' : '#3fb950',
            transition: 'width 0.3s ease',
          }}
        />
      </div>
      <span style={{ minWidth: 36, fontFamily: 'monospace', color: 'var(--text-primary)' }}>
        {percentage.toFixed(1)}%
      </span>
    </div>
  );
};

export function MergeActivityHeaderCell({
  column, sort, onSort, spec, filter, onFilterChange, historyMemoryAvailable,
}: {
  column: MergeActivityColumn;
  sort: MergeHistorySort;
  onSort: (field: MergeHistorySortField) => void;
  spec?: ColumnFilterSpec<MergeHistoryFilter>;
  filter: MergeHistoryFilter;
  onFilterChange: (patch: Partial<MergeHistoryFilter>) => void;
  historyMemoryAvailable: boolean;
}) {
  const memoryUnavailable = column.id === 'memory' && !historyMemoryAvailable;
  const field = memoryUnavailable ? undefined : column.sortField;
  const active = field === sort.field;
  return (
    <th
      style={{ ...thStyle, width: column.width, textAlign: column.align }}
      aria-sort={active ? (sort.direction === 'asc' ? 'ascending' : 'descending') : undefined}
      title={memoryUnavailable ? 'Peak memory is unavailable for completed merges on this connection' : undefined}
    >
      {field ? (
        <button
          type="button"
          onClick={() => onSort(field)}
          style={{ padding: 0, background: 'none', border: 0, color: 'inherit', font: 'inherit', cursor: 'pointer' }}
        >
          {column.label}{' '}
          <span aria-hidden="true" style={{ color: active ? '#f0883e' : 'var(--text-muted)', fontSize: 9 }}>
            {active ? (sort.direction === 'desc' ? '▼' : '▲') : '⇅'}
          </span>
        </button>
      ) : column.label}
      {spec && !memoryUnavailable && (
        <ColumnFilterButton label={column.label} spec={spec} filter={filter} onFilterChange={onFilterChange} />
      )}
    </th>
  );
}

export function MergeActivityCell({ id, record, historyMemoryAvailable }: {
  id: MergeActivityColumnId;
  record: MergeActivityRecord;
  historyMemoryAvailable: boolean;
}) {
  switch (id) {
    case 'status':
      return (
        <td style={tdStyle}><StatusBadge record={record} /></td>
      );
    case 'table':
      return (
        <td style={{ ...tdStyle, fontFamily: 'monospace', color: 'var(--text-secondary)' }}>
          {record.database}.{record.table}
        </td>
      );
    case 'hostname':
      return (
        <td
          title={record.hostname || 'local'}
          style={{ ...tdStyle, fontFamily: 'monospace', fontSize: 10 }}
        >
          {record.hostname || '—'}
        </td>
      );
    case 'part':
      return (
        <td
          title={record.partLabel}
          style={{
            ...tdStyle,
            maxWidth: 170,
            overflow: 'hidden',
            textOverflow: 'ellipsis',
            fontFamily: 'monospace',
          }}
        >
          {record.partLabel}
        </td>
      );
    case 'category': {
      const category = getMergeCategoryInfo(record.category);
      const algorithmMarker = mergeAlgorithmMarker(record.algorithm);
      return (
        <td style={tdStyle}>
          <span
            title={category.description}
            style={{
              padding: '1px 6px',
              fontSize: 9,
              borderRadius: 3,
              background: `${category.color}20`,
              color: category.color,
              border: `1px solid ${category.color}33`,
            }}
          >
            {category.label}
          </span>
          {algorithmMarker && (
            <span
              title={algorithmMarker.label}
              style={{
                marginLeft: 4,
                fontSize: 9,
                fontFamily: 'monospace',
                fontWeight: 600,
                color: 'var(--text-muted)',
              }}
            >
              {algorithmMarker.letter}
            </span>
          )}
          {/* Replica Fetch already says the part came from another replica */}
          {record.isReplicaMerge && record.category !== 'ReplicaFetch' && (
            <span
              title="Same merge running on another replica"
              style={{
                padding: '1px 6px',
                marginLeft: 4,
                fontSize: 9,
                borderRadius: 3,
                background: 'rgba(136,136,136,0.15)',
                color: '#888',
                border: '1px solid rgba(136,136,136,0.25)',
              }}
            >
              Replica
            </span>
          )}
        </td>
      );
    }
    case 'started':
      return (
        <td style={{ ...tdStyle, fontFamily: 'monospace', fontSize: 10 }}>
          {formatStarted(record.startedAt)}
        </td>
      );
    case 'duration':
      return (
        <td
          title={record.isStuck ? 'Potentially stuck — low progress relative to elapsed time' : undefined}
          style={{
            ...tdStyle,
            textAlign: 'right',
            fontFamily: 'monospace',
            color: record.isStuck ? '#f85149' : 'var(--text-primary)',
            fontWeight: record.isStuck ? 600 : 500,
          }}
        >
          {formatDurationMs(record.durationMs)}
        </td>
      );
    case 'rows':
      return (
        <td style={{ ...tdStyle, textAlign: 'right', fontFamily: 'monospace' }}>
          {formatNumber(record.rowsRead)}/{formatNumber(record.rowsWritten)}
        </td>
      );
    case 'size':
      return (
        <td style={{ ...tdStyle, textAlign: 'right', fontFamily: 'monospace' }}>
          {formatBytes(record.sizeBytes)}
        </td>
      );
    case 'memory':
      return (
        <td style={{ ...tdStyle, textAlign: 'right', fontFamily: 'monospace' }}>
          {historyMemoryAvailable || record.activitySource !== 'history' ? formatBytes(record.memoryBytes) : '—'}
        </td>
      );
    case 'throughput':
      return (
        <td style={{ ...tdStyle, textAlign: 'right', fontFamily: 'monospace' }}>
          {formatBytesPerSec(record.throughputBytesPerSec)}
        </td>
      );
    case 'progress':
      return (
        <td style={{ ...tdStyle, textAlign: 'right', paddingRight: 12 }}>
          <Progress value={record.progress} stuck={record.isStuck} />
        </td>
      );
  }
}

export function mergeActivityCopyValues(
  id: MergeActivityColumnId, record: MergeActivityRecord, historyMemoryAvailable: boolean,
): string[] {
  switch (id) {
    case 'status':
      return [record.status === 'ok' ? 'OK' : record.status[0].toUpperCase() + record.status.slice(1)];
    case 'table': return [`${record.database}.${record.table}`];
    case 'hostname': return [record.hostname ?? ''];
    case 'part': return [record.partLabel];
    case 'category': return [getMergeCategoryInfo(record.category).label];
    case 'started': return [formatStarted(record.startedAt)];
    case 'duration': return [formatDurationMs(record.durationMs)];
    case 'rows': return [formatNumber(record.rowsRead), formatNumber(record.rowsWritten)];
    case 'size': return [formatBytes(record.sizeBytes)];
    case 'memory':
      return [historyMemoryAvailable || record.activitySource !== 'history' ? formatBytes(record.memoryBytes) : ''];
    case 'throughput': return [formatBytesPerSec(record.throughputBytesPerSec)];
    case 'progress': return [record.progress == null ? '' : `${(record.progress * 100).toFixed(1)}%`];
  }
}
