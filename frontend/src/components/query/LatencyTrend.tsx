import React from 'react';
import {
  latencyConsistency,
  type LatencyConsistency,
  type LatencyPercentiles,
  type QueryLatencyTrend,
  type QueryLatencyTrends,
} from '@tracehouse/core';
import { formatDurationMs } from '../../utils/formatters';
import { PERCENTILE_COLORS } from '../../styles/percentileColors';
import { PreviewSection } from './PreviewSectionTitle';
import { executionMarker, latencySparklineGeometry, type LatencySparklineMarker } from '../../utils/latencySparkline';

const P50_COLOR = PERCENTILE_COLORS.p50;
const P95_COLOR = PERCENTILE_COLORS.p95;
const P99_COLOR = PERCENTILE_COLORS.p99;
const MARKER_COLOR = 'var(--text-primary)';

const CONSISTENCY_COLORS: Record<LatencyConsistency, string> = {
  consistent: '#3fb950',
  variable: '#d29922',
  erratic: '#f85149',
};

/** "p50 / p95 / p99" durations, shared by the History tab and the query preview. */
export const LatencyPercentilesText: React.FC<{ percentiles: LatencyPercentiles }> = ({ percentiles }) => (
  <>
    {formatDurationMs(percentiles.p50_ms)}
    <span style={{ color: 'var(--text-muted)' }}> / </span>
    <span style={{ color: P95_COLOR }}>{formatDurationMs(percentiles.p95_ms)}</span>
    <span style={{ color: 'var(--text-muted)' }}> / </span>
    <span style={{ color: P99_COLOR }}>{formatDurationMs(percentiles.p99_ms)}</span>
  </>
);

type TrendRange = Pick<QueryLatencyTrends, 'start_time' | 'end_time' | 'bucket_seconds'>;

export const LatencySparkline: React.FC<{
  trend: QueryLatencyTrend;
  range: TrendRange;
  width: number;
  height: number;
  marker?: LatencySparklineMarker;
  label: string;
}> = ({ trend, range, width, height, marker, label }) => {
  const geometry = latencySparklineGeometry(trend.buckets, range, width, height, marker);
  const strokeWidth = height > 40 ? 1.6 : 1.3;
  const gradientId = `latency-${React.useId().replace(/[^a-zA-Z0-9]/g, '')}`;
  return (
    <svg width={width} height={height} viewBox={`0 0 ${width} ${height}`} role="img" aria-label={label} style={{ display: 'block', overflow: 'visible' }}>
      <defs>
        <linearGradient id={`${gradientId}-p95`} x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stopColor={P95_COLOR} stopOpacity={0.45} />
          <stop offset="100%" stopColor={P95_COLOR} stopOpacity={0.05} />
        </linearGradient>
        <linearGradient id={`${gradientId}-p50`} x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stopColor={P50_COLOR} stopOpacity={0.55} />
          <stop offset="100%" stopColor={P50_COLOR} stopOpacity={0.1} />
        </linearGradient>
      </defs>
      {geometry.p95Area && <path d={geometry.p95Area} fill={`url(#${gradientId}-p95)`} stroke="none" />}
      {geometry.p50Area && <path d={geometry.p50Area} fill={`url(#${gradientId}-p50)`} stroke="none" />}
      <path d={geometry.p95Path} fill="none" stroke={P95_COLOR} strokeWidth={strokeWidth} strokeLinejoin="round" strokeLinecap="round" />
      <path d={geometry.p50Path} fill="none" stroke={P50_COLOR} strokeWidth={strokeWidth} strokeLinejoin="round" strokeLinecap="round" />
      {geometry.marker && (
        <>
          {height > 40 && (
            <line x1={geometry.marker.x} y1={0} x2={geometry.marker.x} y2={height} stroke={MARKER_COLOR} strokeOpacity={0.35} strokeDasharray="2 3" />
          )}
          <circle cx={geometry.marker.x} cy={geometry.marker.y} r={height > 40 ? 3.5 : 2.4} fill={MARKER_COLOR} stroke="var(--bg-card)" strokeWidth={1} />
        </>
      )}
    </svg>
  );
};

const fmtClock = (iso: string): string =>
  new Date(iso).toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' });

const LegendSwatch: React.FC<{ color: string; label: string; dot?: boolean }> = ({ color, label, dot }) => (
  <span style={{ display: 'inline-flex', alignItems: 'center', gap: 4 }}>
    <span style={dot
      ? { width: 6, height: 6, borderRadius: '50%', background: color }
      : { width: 10, height: 2, background: color }} />
    {label}
  </span>
);

/** Latency of all executions of this normalized query over the list's time range, shown in the query preview. */
export const LatencyTrendSection: React.FC<{
  query: { query_start_time: string; query_duration_ms: number; normalized_query_hash?: string };
  isRunning: boolean;
  trends: QueryLatencyTrends | null;
  isLoading: boolean;
  error: Error | null;
}> = ({ query, isRunning, trends, isLoading, error }) => {
  const trend = query.normalized_query_hash ? trends?.trends[query.normalized_query_hash] : undefined;
  const consistency = trend ? latencyConsistency(trend.spread) : null;

  let body: React.ReactNode;
  if (error) {
    body = <Muted title={error.message}>Latency data unavailable.</Muted>;
  } else if (!query.normalized_query_hash) {
    body = <Muted>No normalized query hash for this query.</Muted>;
  } else if (!trend || !trends) {
    body = <Muted>{isLoading ? 'Loading…' : 'No successful executions of this normalized query in the range.'}</Muted>;
  } else {
    // A running query has no final duration yet, so it gets no dot.
    const marker = isRunning ? undefined : executionMarker(query);
    body = (
      <div style={{ display: 'grid', gap: 7 }}>
        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'baseline', gap: 8, fontSize: 11 }}>
          <span style={{ fontFamily: 'monospace', color: 'var(--text-primary)' }}>
            <LatencyPercentilesText percentiles={trend} />
          </span>
          {trend.spread != null && consistency && (
            <span title="p95 / p50" style={{ color: CONSISTENCY_COLORS[consistency], fontWeight: 700, whiteSpace: 'nowrap' }}>
              {consistency} · p95 {trend.spread.toFixed(1)}× p50
            </span>
          )}
        </div>
        <LatencySparkline
          trend={trend}
          range={trends}
          width={292}
          height={64}
          marker={marker}
          label={`p50 and p95 duration of this normalized query, ${trend.calls} executions`}
        />
        <div style={{ display: 'flex', justifyContent: 'space-between', color: 'var(--text-muted)', fontSize: 9 }}>
          <span>{fmtClock(trends.start_time)}</span>
          <span>max {formatDurationMs(latencySparklineGeometry(trend.buckets, trends, 1, 1, marker).maxMs)}</span>
          <span>{fmtClock(trends.end_time)}</span>
        </div>
        <div style={{ display: 'flex', gap: 10, color: 'var(--text-muted)', fontSize: 10 }}>
          <LegendSwatch color={P50_COLOR} label="p50" />
          <LegendSwatch color={P95_COLOR} label="p95" />
          {marker && <LegendSwatch color={MARKER_COLOR} label="this execution" dot />}
        </div>
      </div>
    );
  }

  return (
    <div>
      <PreviewSection
        id="latency"
        title={<span title="Same query with different literal values (normalized_query_hash)">Latency · normalized query</span>}
        aside={trend && <span>{trend.calls.toLocaleString()} {trend.calls === 1 ? 'call' : 'calls'}</span>}
        titleStyle={{
          display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8, marginBottom: 7,
          color: 'var(--text-muted)', fontSize: 10, fontWeight: 700, letterSpacing: '0.08em', textTransform: 'uppercase',
        }}
      >
        {body}
      </PreviewSection>
    </div>
  );
};

const Muted: React.FC<{ children: React.ReactNode; title?: string }> = ({ children, title }) => (
  <div title={title} style={{ color: 'var(--text-muted)', fontSize: 11 }}>{children}</div>
);
