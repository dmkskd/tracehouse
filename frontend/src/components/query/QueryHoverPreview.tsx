import React from 'react';
import { css } from '@emotion/css';
import type { QueryLatencyTrends, SubQueryInfo } from '@tracehouse/core';
import { LatencyTrendSection } from './LatencyTrend';
import { PreviewDragHandleContext, PreviewSection } from './PreviewSectionTitle';
import { useUserPreferenceStore } from '../../stores/userPreferenceStore';
import { dropPosition, moveColumn, resolveColumnOrder, type TableColumn } from '../../utils/tableColumns';
import type { QueryHistoryItem } from '../../stores/queryStore';
import { formatBytes, formatNumber } from '../../stores/queryStore';
import { formatDurationMs } from '../../utils/formatters';
import {
  buildResourcePressureMetrics,
  buildScanEfficiencyMetrics,
  type ResourcePressureLevel,
} from '../../utils/queryHoverMetrics';

export type QueryPreviewSectionId =
  'summary' | 'resources' | 'latency' | 'pressure' | 'scan' | 'columns' | 'parallel' | 'insert';

/** Preview cards in default order; the user reorders them by dragging. */
export const QUERY_PREVIEW_SECTIONS: readonly TableColumn<QueryPreviewSectionId>[] = [
  { id: 'summary', label: 'Query summary', width: 0 },
  { id: 'resources', label: 'Resources', width: 0 },
  { id: 'latency', label: 'Latency', width: 0 },
  { id: 'pressure', label: 'Resource pressure', width: 0 },
  { id: 'scan', label: 'Scan efficiency', width: 0 },
  { id: 'columns', label: 'Columns', width: 0 },
  { id: 'parallel', label: 'Parallel execution', width: 0 },
  { id: 'insert', label: 'Insert pipeline', width: 0 },
];

const cardSlot = css`min-width: 0; &:empty { display: none; }`;

const mono = 'ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace';

const colors = {
  blue: '#58a6ff',
  green: '#3fb950',
  amber: '#d29922',
  red: '#f85149',
  violet: '#a78bfa',
  gray: '#94a3b8',
  muted: 'var(--text-muted)',
};

const cardStyle: React.CSSProperties = {
  border: '1px solid var(--border-primary)',
  borderRadius: 7,
  background: 'var(--bg-card)',
  overflow: 'hidden',
};

const cardBodyStyle: React.CSSProperties = {
  padding: 12,
};

const cardTitleStyle: React.CSSProperties = {
  display: 'flex',
  alignItems: 'center',
  justifyContent: 'space-between',
  gap: 8,
  marginBottom: 9,
  color: 'var(--text-muted)',
  fontSize: 10,
  fontWeight: 700,
  letterSpacing: '0.08em',
  textTransform: 'uppercase',
};

const chipStyle = (color: string, bgAlpha = '22'): React.CSSProperties => {
  const isCssVar = color.startsWith('var(');
  return {
    display: 'inline-flex',
    alignItems: 'center',
    minWidth: 0,
    maxWidth: '100%',
    padding: '3px 7px',
    borderRadius: 5,
    border: isCssVar ? '1px solid var(--border-primary)' : `1px solid ${color}55`,
    background: isCssVar ? 'var(--bg-tertiary)' : `${color}${bgAlpha}`,
    color,
    fontFamily: mono,
    fontSize: 10,
    fontWeight: 700,
    lineHeight: 1.2,
  };
};

const normalizeKind = (kind: string): string => kind ? kind.toUpperCase() : 'QUERY';

const kindColor = (kind: string): string => {
  switch (normalizeKind(kind)) {
    case 'SELECT': return colors.blue;
    case 'INSERT': return colors.amber;
    case 'ALTER': return colors.red;
    case 'CREATE': return colors.green;
    case 'SYSTEM': return colors.violet;
    default: return colors.muted;
  }
};

const isSuccess = (q: QueryHistoryItem): boolean => !q.exception && q.type !== 'ExceptionWhileProcessing' && q.type !== 'error';

const isDistributed = (q: QueryHistoryItem, coordinatorIds?: Set<string>): boolean =>
  q.is_initial_query === 0 || Boolean(coordinatorIds?.has(q.query_id));

const isInternalTraceHouse = (q: QueryHistoryItem): boolean => {
  const databases = q.databases ?? [];
  const tables = q.tables ?? [];
  return databases.some(db => db.toLowerCase() === 'tracehouse')
    || tables.some(table => table.toLowerCase().startsWith('tracehouse.'));
};

const pressureColor = (level: ResourcePressureLevel): string => {
  switch (level) {
    case 'high': return colors.red;
    case 'moderate': return colors.amber;
    default: return colors.green;
  }
};

const pruningColor = (level: ResourcePressureLevel | 'none'): string => {
  switch (level) {
    case 'low': return colors.green;
    case 'moderate': return colors.amber;
    case 'high': return colors.red;
    default: return colors.gray;
  }
};

export const QueryFingerprintGlyph: React.FC<{
  query: QueryHistoryItem;
  coordinatorIds?: Set<string>;
  size?: number;
}> = ({ query, size = 34 }) => {
  const metrics = buildResourcePressureMetrics(query);
  const scores = [metrics.scores.time, metrics.scores.memory, metrics.scores.cpu, metrics.scores.io, metrics.scores.scan];
  const center = 21;
  const radius = 17;
  const points = scores.map((score, i) => {
    const angle = (-90 + i * 72) * Math.PI / 180;
    const r = 6 + score * radius;
    return `${center + Math.cos(angle) * r},${center + Math.sin(angle) * r}`;
  }).join(' ');
  const color = pressureColor(metrics.level);

  return (
    <svg width={size} height={size} viewBox="0 0 42 42" aria-label="Query shape glyph" role="img">
      <circle cx="21" cy="21" r="18" fill="var(--bg-secondary)" stroke="var(--border-primary)" />
      {[0, 1, 2, 3, 4].map((i) => {
        const angle = (-90 + i * 72) * Math.PI / 180;
        return (
          <line
            key={i}
            x1="21"
            y1="21"
            x2={21 + Math.cos(angle) * 17}
            y2={21 + Math.sin(angle) * 17}
            stroke="var(--border-primary)"
            strokeWidth="1"
          />
        );
      })}
      <polygon points={points} fill={`${color}30`} stroke={color} strokeWidth="2" />
    </svg>
  );
};

export interface QueryPreviewLatency {
  isRunning: boolean;
  trends: QueryLatencyTrends | null;
  isLoading: boolean;
  error: Error | null;
}

const QuerySummaryCard: React.FC<{
  query: QueryHistoryItem;
  coordinatorIds?: Set<string>;
}> = ({ query, coordinatorIds }) => {
  const kColor = kindColor(query.query_kind);
  return (
    <section style={cardStyle}>
      <div style={cardBodyStyle}>
        <PreviewSection
          id="summary"
          title="Query Summary"
          aside={<span style={{ color: kColor }}>{normalizeKind(query.query_kind)}</span>}
          titleStyle={cardTitleStyle}
        >
        <div style={{ display: 'flex', alignItems: 'center', gap: 9, minWidth: 0 }}>
          <QueryFingerprintGlyph query={query} coordinatorIds={coordinatorIds} />
          <div style={{ minWidth: 0 }}>
            <div style={{ display: 'flex', alignItems: 'center', gap: 6, flexWrap: 'wrap', marginBottom: 5 }}>
              <span style={{ color: colors.blue, fontFamily: mono, fontSize: 13, fontWeight: 700 }}>{query.query_id.slice(0, 8)}</span>
              {isDistributed(query, coordinatorIds) && <span style={chipStyle(colors.violet)}>parallel</span>}
              {isInternalTraceHouse(query) && <span style={chipStyle(colors.amber)}>internal</span>}
              <span style={chipStyle(isSuccess(query) ? colors.green : colors.red)}>{isSuccess(query) ? 'success' : 'error'}</span>
            </div>
            <div style={{ color: 'var(--text-secondary)', fontSize: 12, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
              {query.user || 'unknown user'} on {query.hostname || 'unknown host'}
            </div>
          </div>
        </div>
        </PreviewSection>
      </div>
    </section>
  );
};

const ResourcesCard: React.FC<{ query: QueryHistoryItem }> = ({ query }) => {
  const tables = query.tables ?? [];
  const databases = query.databases ?? [];
  if (tables.length === 0 && databases.length === 0) return null;
  return (
    <section style={cardStyle}>
      <div style={cardBodyStyle}>
        <PreviewSection id="resources" title="Resources" aside={<span>{tables.length || databases.length}</span>} titleStyle={cardTitleStyle}>
        <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
          {tables.slice(0, 6).map((table) => (
            <span key={table} title={table} style={chipStyle(colors.green)}>{table}</span>
          ))}
          {tables.length === 0 && databases.slice(0, 4).map((database) => (
            <span key={database} title={database} style={chipStyle(colors.blue)}>{database}.*</span>
          ))}
          {tables.length > 6 && <span style={chipStyle(colors.muted)}>+{tables.length - 6}</span>}
        </div>
        </PreviewSection>
      </div>
    </section>
  );
};

const LatencyCard: React.FC<{ query: QueryHistoryItem; latency: QueryPreviewLatency }> = ({ query, latency }) => (
  <section style={cardStyle}>
    <div style={cardBodyStyle}>
      <LatencyTrendSection query={query} {...latency} />
    </div>
  </section>
);

const ShapeLegendCard: React.FC<{ query: QueryHistoryItem; coordinatorIds?: Set<string> }> = ({ query, coordinatorIds }) => {
  const metrics = buildResourcePressureMetrics(query);
  const tone = pressureColor(metrics.level);
  const toneLabel = metrics.level;

  return (
    <section style={cardStyle}>
      <div style={cardBodyStyle}>
        <PreviewSection id="pressure" title="Resource Pressure" aside={<span style={{ color: tone }}>{toneLabel}</span>} titleStyle={cardTitleStyle}>
        <div style={{ position: 'relative', display: 'grid', placeItems: 'center', minHeight: 118, marginTop: 2 }}>
          <QueryFingerprintGlyph query={query} coordinatorIds={coordinatorIds} size={76} />
          <AxisLabel label="time" style={{ top: 0, left: '50%', transform: 'translateX(-50%)' }} />
          <AxisLabel label="memory" style={{ top: 31, right: 4 }} />
          <AxisLabel label="CPU" style={{ bottom: 5, right: 35 }} />
          <AxisLabel label="I/O" style={{ bottom: 5, left: 35 }} />
          <AxisLabel label="scan" style={{ top: 31, left: 0 }} />
        </div>
        <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 6, marginTop: 10 }}>
          <DimensionMeter label="Time" value={metrics.scores.time} displayValue={formatDurationMs(query.query_duration_ms)} color={colors.blue} />
          <DimensionMeter label="Memory" value={metrics.scores.memory} displayValue={formatBytes(query.memory_usage)} color={colors.violet} />
          <DimensionMeter label="CPU" value={metrics.scores.cpu} displayValue={formatDurationMs(metrics.cpuMs)} color={colors.amber} />
          <DimensionMeter label="I/O" value={metrics.scores.io} displayValue={formatBytes(metrics.ioBytes)} color={colors.green} />
          <DimensionMeter
            label="Scan"
            value={metrics.scores.scan}
            displayValue={metrics.scanDisplay}
            color={query.efficiency_score == null ? colors.gray : colors.red}
          />
        </div>
        </PreviewSection>
      </div>
    </section>
  );
};

const AxisLabel: React.FC<{ label: string; style: React.CSSProperties }> = ({ label, style }) => (
  <div style={{
    position: 'absolute',
    color: 'var(--text-muted)',
    fontSize: 9,
    fontWeight: 700,
    letterSpacing: '0.06em',
    textTransform: 'uppercase',
    ...style,
  }}>
    {label}
  </div>
);

const DimensionMeter: React.FC<{ label: string; value: number; displayValue: string; color: string }> = ({ label, value, displayValue, color }) => (
  <div>
    <div style={{ display: 'flex', justifyContent: 'space-between', gap: 6, marginBottom: 3, color: 'var(--text-muted)', fontSize: 10, fontWeight: 700 }}>
      <span>{label}</span>
      <span style={{ fontFamily: mono }}>{displayValue}</span>
    </div>
    <div style={{ height: 5, borderRadius: 999, background: 'var(--bg-tertiary)', overflow: 'hidden' }}>
      <div style={{ width: `${Math.max(4, value * 100)}%`, height: '100%', borderRadius: 999, background: color, opacity: 0.78 }} />
    </div>
  </div>
);
const ScanEfficiencyCard: React.FC<{ query: QueryHistoryItem }> = ({ query }) => {
  if (normalizeKind(query.query_kind) === 'INSERT') return null;
  const metrics = buildScanEfficiencyMetrics(query);
  const tone = pruningColor(metrics.pruningLevel);
  const hasPruning = metrics.pruningLevel !== 'none';

  return (
    <section style={cardStyle}>
      <div style={cardBodyStyle}>
        <PreviewSection id="scan" title="Scan Efficiency" aside={hasPruning && <span style={{ color: tone }}>{metrics.pruningDisplay}</span>} titleStyle={cardTitleStyle}>
        <div style={{ display: 'grid', gap: 8 }}>
          <FunnelBar label="read" value={`${formatNumber(query.read_rows)} rows / ${formatBytes(query.read_bytes)}`} width={metrics.readWidth} color={colors.green} />
          <FunnelBar label="result" value={`${formatNumber(query.result_rows)} / ${formatBytes(query.result_bytes)}`} width={metrics.resultWidth} color={colors.violet} />
          {(metrics.partsPct != null || metrics.marksPct != null) && (
            <div style={{ display: 'grid', gap: 8, paddingTop: 8, marginTop: 2, borderTop: '1px solid var(--border-primary)' }}>
              {metrics.partsPct != null && (
                <FunnelBar
                  label="parts"
                  value={`${query.selected_parts}/${query.selected_parts_total}`}
                  width={metrics.partsPct}
                  color={colors.green}
                />
              )}
              {metrics.marksPct != null && (
                <FunnelBar
                  label="marks"
                  value={`${query.selected_marks}/${query.selected_marks_total}`}
                  width={metrics.marksPct}
                  color={colors.blue}
                />
              )}
            </div>
          )}
        </div>
        </PreviewSection>
      </div>
    </section>
  );
};

const FunnelBar: React.FC<{ label: string; value: string; width: number; color: string }> = ({ label, value, width, color }) => (
  <div style={{ display: 'grid', gridTemplateColumns: '54px 1fr', alignItems: 'center', gap: 8 }}>
    <span style={{ color: 'var(--text-muted)', fontSize: 11, fontWeight: 700 }}>{label}</span>
    <div style={{ position: 'relative', height: 25, borderRadius: 5, background: 'var(--bg-tertiary)', overflow: 'hidden' }}>
      <div style={{ position: 'absolute', inset: `0 auto 0 0`, width: `${width}%`, minWidth: 8, borderRadius: 5, background: color, opacity: 0.78 }} />
      <span style={{ position: 'relative', zIndex: 1, display: 'flex', alignItems: 'center', height: '100%', paddingLeft: 9, color: 'var(--text-primary)', fontFamily: mono, fontSize: 11, fontWeight: 700 }}>
        {value}
      </span>
    </div>
  </div>
);

const ColumnsCard: React.FC<{ query: QueryHistoryItem }> = ({ query }) => {
  const columns = query.columns ?? [];
  if (columns.length === 0) return null;
  return (
    <section style={cardStyle}>
      <div style={cardBodyStyle}>
        <PreviewSection id="columns" title="Columns" aside={<span>{columns.length}</span>} titleStyle={cardTitleStyle}>
        <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
          {columns.slice(0, 12).map((column) => (
            <span key={column} title={column} style={chipStyle(colors.amber)}>{column}</span>
          ))}
          {columns.length > 12 && <span style={chipStyle(colors.muted)}>+{columns.length - 12}</span>}
        </div>
        </PreviewSection>
      </div>
    </section>
  );
};

const DistributedCard: React.FC<{
  query: QueryHistoryItem;
  coordinatorIds?: Set<string>;
  childQueries?: SubQueryInfo[];
  isLoading?: boolean;
  error?: Error | null;
}> = ({ query, coordinatorIds, childQueries, isLoading = false, error = null }) => {
  const nodeQueries = childQueries ?? [];
  const distinctNodeCount = new Set(nodeQueries.map(q => q.hostname || q.query_id)).size;
  const hasParallelShape = nodeQueries.length > 0 || ((isLoading || error) && isDistributed(query, coordinatorIds));
  if (!hasParallelShape) return null;

  const maxDuration = Math.max(
    1,
    ...nodeQueries.map(nodeQuery => nodeQuery.query_duration_ms),
  );

  return (
    <section style={cardStyle}>
      <div style={cardBodyStyle}>
        <PreviewSection
          id="parallel"
          title="Parallel Execution"
          aside={(
            <span style={{ color: colors.violet }}>
              {isLoading
                ? 'loading'
                : nodeQueries.length > 0
                ? `${nodeQueries.length} child ${nodeQueries.length === 1 ? 'query' : 'queries'} · ${distinctNodeCount} node${distinctNodeCount === 1 ? '' : 's'}`
                : 'parallel'}
            </span>
          )}
          titleStyle={cardTitleStyle}
        >
        <div style={{ display: 'grid', gap: 8 }}>
          {isLoading ? (
            <div style={{ color: 'var(--text-muted)', fontSize: 11, fontFamily: mono }}>
              Loading child query timings…
            </div>
          ) : error ? (
            <div
              title={error.message}
              style={{
                color: colors.red,
                fontSize: 11,
                fontFamily: mono,
                lineHeight: 1.45,
              }}
            >
              Child query data unavailable
            </div>
          ) : nodeQueries.slice(0, 4).map(nodeQuery => (
            <TopologyRow
              key={`${nodeQuery.query_id}:${nodeQuery.hostname}:${nodeQuery.query_start_time_microseconds}`}
              label={nodeQuery.hostname || nodeQuery.query_id.slice(0, 8)}
              active={nodeQuery.query_id === query.query_id}
              width={Math.max(18, (nodeQuery.query_duration_ms / maxDuration) * 100)}
              color={colors.amber}
              value={formatDurationMs(nodeQuery.query_duration_ms)}
              title={[
                `query_id: ${nodeQuery.query_id}`,
                `host: ${nodeQuery.hostname || 'unknown host'}`,
                `duration: ${formatDurationMs(nodeQuery.query_duration_ms)}`,
                `memory: ${formatBytes(nodeQuery.memory_usage)}`,
                `rows: ${formatNumber(nodeQuery.read_rows)}`,
              ].join('\n')}
            />
          ))}
          {nodeQueries.length > 4 && (
            <div style={{ color: 'var(--text-muted)', fontSize: 11, fontFamily: mono }}>
              +{nodeQueries.length - 4} more child queries
            </div>
          )}
        </div>
        {query.is_initial_query === 0 && query.initial_query_id && (
          <div style={{ marginTop: 9, color: 'var(--text-muted)', fontSize: 11, fontFamily: mono, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
            parent {query.initial_query_id}
          </div>
        )}
        </PreviewSection>
      </div>
    </section>
  );
};

const TopologyRow: React.FC<{ label: string; active: boolean; width: number; color: string; value: string; title?: string }> = ({ label, active, width, color, value, title }) => (
  <div title={title} style={{ display: 'grid', gridTemplateColumns: '96px 1fr 58px', alignItems: 'center', gap: 8, color: active ? 'var(--text-primary)' : 'var(--text-muted)', fontSize: 11, fontFamily: mono, fontWeight: 700 }}>
    <span style={{ overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{label}</span>
    <div style={{ height: 20, borderRadius: 5, background: 'var(--bg-tertiary)', overflow: 'hidden' }}>
      <div style={{ height: '100%', width: `${width}%`, background: color, opacity: active ? 0.85 : 0.25 }} />
    </div>
    <span>{value}</span>
  </div>
);

const InsertPipelineCard: React.FC<{ query: QueryHistoryItem }> = ({ query }) => {
  if (normalizeKind(query.query_kind) !== 'INSERT') return null;
  const internal = isInternalTraceHouse(query);
  const writtenRows = query.written_rows;
  const maxRows = Math.max(1, query.read_rows, writtenRows ?? 0);
  return (
    <section style={cardStyle}>
      <div style={cardBodyStyle}>
        <PreviewSection id="insert" title="Insert Pipeline" aside={<span style={{ color: internal ? colors.amber : colors.green }}>{internal ? 'internal' : 'write'}</span>} titleStyle={cardTitleStyle}>
        <div style={{ display: 'grid', gap: 8 }}>
          {query.read_rows > 0 && (
            <FunnelBar
              label="read"
              value={`${formatNumber(query.read_rows)} rows / ${formatBytes(query.read_bytes)}`}
              width={(query.read_rows / maxRows) * 100}
              color={colors.blue}
            />
          )}
          {writtenRows != null ? (
            <FunnelBar
              label="written"
              value={`${formatNumber(writtenRows)} rows / ${formatBytes(query.written_bytes ?? 0)}`}
              width={(writtenRows / maxRows) * 100}
              color={colors.green}
            />
          ) : (
            <div style={{ color: 'var(--text-muted)', fontSize: 11, fontFamily: mono }}>Written rows not reported</div>
          )}
        </div>
        </PreviewSection>
      </div>
    </section>
  );
};

export const QueryHoverPreview: React.FC<{
  query: QueryHistoryItem | null;
  coordinatorIds?: Set<string>;
  childQueries?: SubQueryInfo[];
  isLoadingChildQueries?: boolean;
  childQueryError?: Error | null;
  latency?: QueryPreviewLatency;
}> = ({ query, coordinatorIds, childQueries, isLoadingChildQueries, childQueryError, latency }) => {
  const previewRef = React.useRef<HTMLElement | null>(null);
  const savedSectionOrder = useUserPreferenceStore(state => state.queryPreviewSectionOrder);
  const setSectionOrder = useUserPreferenceStore(state => state.setQueryPreviewSectionOrder);
  const sectionOrder = React.useMemo(() => resolveColumnOrder(QUERY_PREVIEW_SECTIONS, savedSectionOrder), [savedSectionOrder]);
  const [dragging, setDragging] = React.useState<QueryPreviewSectionId | null>(null);
  // Index in sectionOrder the dragged card would be inserted at.
  const [dropIndex, setDropIndex] = React.useState<number | null>(null);
  const cardRefs = React.useRef(new Map<string, HTMLDivElement>());
  const endDrag = () => { setDragging(null); setDropIndex(null); };

  const dragHandle = React.useCallback((id: string): React.ReactNode => {
    const sectionId = sectionOrder.find(other => other === id);
    if (!sectionId) return null;
    const index = sectionOrder.indexOf(sectionId);
    return (
      <span
        role="button"
        tabIndex={0}
        draggable
        aria-label={`Move ${QUERY_PREVIEW_SECTIONS.find(section => section.id === sectionId)?.label}, use arrow up or down`}
        title="Drag to reorder, or focus and press ↑ / ↓"
        onClick={event => event.stopPropagation()}
        onDragStart={event => {
          event.stopPropagation();
          setDragging(sectionId);
          event.dataTransfer.effectAllowed = 'move';
          event.dataTransfer.setData('text/plain', sectionId);
          const card = cardRefs.current.get(sectionId);
          if (card) event.dataTransfer.setDragImage(card, 16, 16);
        }}
        onDragEnd={endDrag}
        onKeyDown={event => {
          if (event.key !== 'ArrowUp' && event.key !== 'ArrowDown') return;
          event.preventDefault();
          event.stopPropagation();
          setSectionOrder(moveColumn(sectionOrder, sectionId, index + (event.key === 'ArrowUp' ? -1 : 1)));
        }}
        style={{
          marginRight: -2, padding: '0 2px', cursor: 'grab', color: 'var(--text-muted)',
          fontSize: 12, lineHeight: 1, letterSpacing: -2, userSelect: 'none', flexShrink: 0,
        }}
      >
        ⋮⋮⋮
      </span>
    );
  }, [sectionOrder, setSectionOrder]);

  React.useEffect(() => {
    const element = previewRef.current;
    if (!element) return;

    const onWheel = (event: WheelEvent) => {
      const rect = element.getBoundingClientRect();
      const insidePreview =
        event.clientX >= rect.left &&
        event.clientX <= rect.right &&
        event.clientY >= rect.top &&
        event.clientY <= rect.bottom;
      if (!insidePreview) return;

      event.preventDefault();
      event.stopPropagation();
      event.stopImmediatePropagation();

      const delta = event.deltaMode === WheelEvent.DOM_DELTA_LINE
        ? event.deltaY * 16
        : event.deltaMode === WheelEvent.DOM_DELTA_PAGE
          ? event.deltaY * element.clientHeight
          : event.deltaY;

      if (element.scrollHeight > element.clientHeight) {
        element.scrollTop += delta;
      }
    };

    document.addEventListener('wheel', onWheel, { passive: false, capture: true });
    return () => document.removeEventListener('wheel', onWheel, { capture: true });
  }, [query?.query_id]);

  // The preview is sticky inside the table's scroll container, below the page header,
  // so its height is capped by the visible space under its top edge.
  React.useEffect(() => {
    const element = previewRef.current;
    if (!element) return;
    let scroller: HTMLElement | null = element.parentElement;
    while (scroller && !/(auto|scroll)/.test(getComputedStyle(scroller).overflowY)) {
      scroller = scroller.parentElement;
    }
    const fit = () => {
      const visibleBottom = Math.min(window.innerHeight, scroller ? scroller.getBoundingClientRect().bottom : window.innerHeight);
      const available = visibleBottom - element.getBoundingClientRect().top - 12;
      element.style.maxHeight = `${Math.max(160, Math.floor(available))}px`;
    };
    fit();
    scroller?.addEventListener('scroll', fit, { passive: true });
    window.addEventListener('resize', fit);
    return () => {
      scroller?.removeEventListener('scroll', fit);
      window.removeEventListener('resize', fit);
    };
  }, [query?.query_id]);

  // Cards that do not apply to this query render nothing; their wrapper is then
  // empty and hidden by `cardSlot`.
  const renderCard = (q: QueryHistoryItem, id: QueryPreviewSectionId): React.ReactNode => {
    switch (id) {
      case 'summary': return <QuerySummaryCard query={q} coordinatorIds={coordinatorIds} />;
      case 'resources': return <ResourcesCard query={q} />;
      case 'latency': return latency ? <LatencyCard query={q} latency={latency} /> : null;
      case 'pressure': return <ShapeLegendCard query={q} coordinatorIds={coordinatorIds} />;
      case 'scan': return <ScanEfficiencyCard query={q} />;
      case 'columns': return <ColumnsCard query={q} />;
      case 'parallel': return <DistributedCard query={q} coordinatorIds={coordinatorIds} childQueries={childQueries} isLoading={isLoadingChildQueries} error={childQueryError} />;
      case 'insert': return <InsertPipelineCard query={q} />;
    }
  };
  const isShown = (id: string): boolean => (cardRefs.current.get(id)?.childElementCount ?? 0) > 0;

  if (!query) {
    return (
      <aside style={{ ...cardStyle, padding: 14, color: 'var(--text-muted)', fontSize: 12 }}>
        <div style={cardTitleStyle}>Query Preview</div>
        Hover a query row to inspect its shape.
      </aside>
    );
  }

  return (
    <aside ref={previewRef} style={{
      border: '1px solid var(--border-primary)',
      borderRadius: 9,
      background: 'var(--bg-secondary)',
      boxShadow: '0 18px 50px rgba(0,0,0,0.12)',
      overflowY: 'auto',
      overflowX: 'hidden',
      overscrollBehavior: 'contain',
    }}
      data-query-hover-preview="true"
    >
      <div style={{
        display: 'flex',
        justifyContent: 'space-between',
        alignItems: 'center',
        gap: 10,
        padding: '12px 14px',
        borderBottom: '1px solid var(--border-primary)',
      }}>
        <div style={{ color: 'var(--text-muted)', fontSize: 10, fontWeight: 700, letterSpacing: '0.1em', textTransform: 'uppercase' }}>
          Query Preview
        </div>
        <div style={{ color: 'var(--text-muted)', fontFamily: mono, fontSize: 10 }}>
          {query.query_id.slice(0, 8)}
        </div>
      </div>
      <div style={{ display: 'grid', gridTemplateColumns: 'minmax(0, 1fr)', gap: 9, padding: 10 }}>
        <PreviewDragHandleContext.Provider value={dragHandle}>
        {sectionOrder.map((id, index) => {
          const active = dragging !== null && dragging !== id;
          const isLastShown = !sectionOrder.slice(index + 1).some(isShown);
          const lineBefore = active && dropIndex === index;
          const lineAfter = active && dropIndex === sectionOrder.length && isLastShown;
          return (
            <div
              key={id}
              className={cardSlot}
              ref={element => { if (element) cardRefs.current.set(id, element); else cardRefs.current.delete(id); }}
              onDragOver={event => {
                if (!dragging) return;
                event.preventDefault();
                const rect = event.currentTarget.getBoundingClientRect();
                if (event.clientY < rect.top + rect.height / 2) {
                  setDropIndex(index);
                } else {
                  const next = sectionOrder.findIndex((other, i) => i > index && isShown(other));
                  setDropIndex(next === -1 ? sectionOrder.length : next);
                }
              }}
              onDrop={event => {
                event.preventDefault();
                event.stopPropagation();
                if (dragging && dropIndex !== null) {
                  setSectionOrder(moveColumn(sectionOrder, dragging, dropPosition(sectionOrder, dragging, dropIndex)));
                }
                endDrag();
              }}
              style={{
                opacity: dragging === id ? 0.4 : 1,
                borderRadius: 7,
                boxShadow: lineBefore ? '0 -3px 0 var(--border-accent)' : lineAfter ? '0 3px 0 var(--border-accent)' : undefined,
              }}
            >
              {renderCard(query, id)}
            </div>
          );
        })}
        </PreviewDragHandleContext.Provider>
      </div>
    </aside>
  );
};

export default QueryHoverPreview;
