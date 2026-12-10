import {
  parseAbsoluteTimestamp,
  parseVerticalMergeProgress,
  mergeXRayAxisOriginMs,
  mergeCpuSeriesOnAxis,
  verticalMergeBandsOnAxis,
  mergeQueryIdFromLogs,
  type MergeColumnBand,
} from '@tracehouse/core';
/**
 * MergeXRay — 2D timeline visualization of merge progress from tracehouse.merges_history.
 *
 * Shows progress, I/O throughput (read/write rows and MB/s), and memory usage
 * over the lifetime of a merge operation, sampled from system.merges.
 *
 * Experimental feature — gated by experimentalEnabled + tracehouse_merges_history capability.
 */

import React, { useEffect, useState, useCallback, useRef, useMemo } from 'react';
import { LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer, Area, AreaChart, ReferenceLine, ReferenceArea, ReferenceDot } from 'recharts';
import { useMergeSamples } from './useMergeSamples';
import { useMergeCpuTimeline } from './useMergeCpuTimeline';
import { useMissingMergeSamplesExplanation } from './useMissingMergeSamplesExplanation';
import { InfoPopover } from '../common/InfoPopover';
import { useClickHouseServices } from '../../providers/ClickHouseProvider';
import { formatElapsed, formatNumberCompact, formatBytes } from '../../utils/formatters';
import type { MergeTextLog, MergeSample } from '@tracehouse/core';

interface MergeXRayProps {
  database: string;
  table: string;
  resultPartName: string;
  /** event_time from part_log — used to correlate text_log timestamps */
  eventTime?: string;
  eventTimeMicroseconds?: string;
  /** duration_ms from part_log */
  durationMs?: number;
  /** query_id from part_log (often empty for background merges) */
  queryId?: string;
  /** Hostname of the node that ran this merge — filters samples & logs to one replica */
  hostname?: string;
  /** part_log ProfileEvents['OSCPUVirtualTimeMicroseconds'] — scales the CPU chart */
  cpuUs?: number;
  /** system.trace_log capability — source of the CPU chart */
  traceLogAvailable?: boolean;
}

const CHART_HEIGHT = 120;
const SCRUBBER_LINE_COLOR = '#FECB52';

const ACCENT = '#f0883e';
const COLORS = {
  progress: '#3fb950',
  rowsRead: '#58a6ff',
  rowsWritten: '#f0883e',
  readMb: '#58a6ff',
  writtenMb: '#f0883e',
  memory: '#d2a8ff',
  cpu: '#e5534b',
  column: '#58a6ff',
};
const COLUMN_STRIP_HEIGHT = 34;
const MERGE_XRAY_CPU_DOCS_URL = 'https://dmkskd.github.io/tracehouse/docs/features/merge-tracker#merge-x-ray-cpu';

const fmtTime = (v: number) => formatElapsed(v);
const fmtRows = (v: number) => formatNumberCompact(v);
const fmtMb = (v: number) => `${v.toFixed(1)} MB/s`;
const fmtMemMb = (v: number) => formatBytes(v * 1024 * 1024);
const fmtMemAxis = (v: number) => formatNumberCompact(v);
const fmtPct = (v: number) => `${(v * 100).toFixed(0)}%`;
const fmtCores = (v: number) => `${v.toFixed(2)} cores`;

const ChartPlaceholder: React.FC<{ text: string; isError?: boolean }> = ({ text, isError }) => (
  <div style={{ height: 40, display: 'flex', alignItems: 'center', justifyContent: 'center', fontSize: 10, color: isError ? '#e5534b' : 'var(--text-muted)' }}>
    {text}
  </div>
);
interface TimedLogEntry {
  t: number;
  level: string;
  message: string;
  source: string;
  thread_name: string;
}

const ChartCard: React.FC<{
  title: string;
  /** Optional ⓘ help next to the title */
  info?: React.ReactNode;
  children: React.ReactNode;
}> = ({ title, info, children }) => (
  <div style={{ marginBottom: 6 }}>
    <div style={{ display: 'flex', alignItems: 'center', gap: 2, marginBottom: 2, minHeight: info ? 26 : undefined }}>
      {/* Title styles stay on the label so the ⓘ panel keeps normal text */}
      <span style={{ fontSize: 9, fontWeight: 600, color: 'var(--text-muted)', textTransform: 'uppercase', letterSpacing: '0.5px' }}>
        {title}
      </span>
      {info}
    </div>
    <div style={{ background: 'var(--bg-tertiary)', borderRadius: 6, padding: '4px 4px 2px 4px' }}>
      {children}
    </div>
  </div>
);

const CustomTooltip: React.FC<{
  active?: boolean;
  payload?: Array<{ name: string; value: number; color: string }>;
  label?: number;
  formatter?: (name: string, value: number) => string;
}> = ({ active, payload, label, formatter }) => {
  if (!active || !payload?.length) return null;
  return (
    <div style={{
      background: 'var(--bg-primary)', border: '1px solid var(--border-primary)',
      borderRadius: 4, padding: '6px 8px', fontSize: 10, lineHeight: 1.6,
    }}>
      <div style={{ color: 'var(--text-muted)', marginBottom: 2 }}>t = {fmtTime(label ?? 0)}</div>
      {payload.map((p, i) => (
        <div key={i} style={{ color: p.color }}>
          {p.name}: {formatter ? formatter(p.name, p.value) : p.value}
        </div>
      ))}
    </div>
  );
};

export const MergeXRay: React.FC<MergeXRayProps> = ({ database, table, resultPartName, eventTime, eventTimeMicroseconds, durationMs, queryId, hostname, cpuUs, traceLogAvailable }) => {
  const services = useClickHouseServices();
  // Samples recorded under this server's earlier hostname (chosen from the no-samples explanation)
  const [recordedHost, setRecordedHost] = useState<string | undefined>(undefined);
  const { samples, isLoading, loaded, error, fetch } = useMergeSamples({
    database,
    table,
    resultPartName,
    hostname: recordedHost ?? hostname,
    attemptEnd: eventTimeMicroseconds || eventTime,
    attemptDurationMs: durationMs,
  });
  const missing = useMissingMergeSamplesExplanation({
    enabled: loaded && !isLoading && !error && samples.length === 0 && !recordedHost,
    database,
    table,
    partName: resultPartName,
    hostname,
    eventTime,
    eventTimeMicroseconds,
    durationMs,
  });

  // Text log entries correlated to this merge
  const [textLogs, setTextLogs] = useState<MergeTextLog[]>([]);
  const [isLoadingLogs, setIsLoadingLogs] = useState(false);
  const [logsDone, setLogsDone] = useState(false);

  useEffect(() => {
    fetch();
  }, [fetch]);

  // Fetch text logs when samples are loaded
  const fetchLogs = useCallback(async () => {
    if (!services || !eventTime) return;
    setIsLoadingLogs(true);
    try {
      const logs = await services.mergeTracker.getMergeEventTextLogs({
        query_id: queryId,
        event_time: eventTime,
        event_time_microseconds: eventTimeMicroseconds,
        duration_ms: durationMs ?? 0,
        database,
        table,
        part_name: resultPartName,
        hostname,
      });
      setTextLogs(logs);
    } catch {
      // Non-critical — text_log may not be available
    } finally {
      setIsLoadingLogs(false);
      setLogsDone(true);
    }
  }, [services, eventTime, eventTimeMicroseconds, durationMs, queryId, database, table, resultPartName, hostname]);

  useEffect(() => {
    if (samples.length > 0) fetchLogs();
  }, [samples.length > 0, fetchLogs]); // eslint-disable-line react-hooks/exhaustive-deps

  // Scrubber state
  const [scrubberMode, setScrubberMode] = useState<ScrubberMode>('time');
  const [scrubberIdx, setScrubberIdx] = useState(0);

  // X-Ray axis origin (t = 0 at the first sample), shared by logs, columns and CPU.
  // Must be before early returns to preserve hook order.
  const firstSampleElapsed = samples.length > 0 ? samples[0].elapsed : 0;
  const attemptEnd = eventTimeMicroseconds || eventTime;
  const axisOriginMs = attemptEnd && durationMs && samples.length > 0
    ? mergeXRayAxisOriginMs(attemptEnd, durationMs, firstSampleElapsed)
    : Number.NaN;
  const timedLogs = useMemo(() => {
    if (!Number.isFinite(axisOriginMs) || textLogs.length === 0) return [] as TimedLogEntry[];
    return textLogs
      .map(log => {
        const logMs = parseAbsoluteTimestamp(log.event_time_microseconds || log.event_time);
        return {
          t: Math.max(0, (logMs - axisOriginMs) / 1000),
          level: log.level,
          message: log.message,
          source: log.source,
          thread_name: log.thread_name,
        };
      });
  }, [textLogs, axisOriginMs]);

  // CPU (trace_log) and vertical-merge columns (text_log), placed on the samples' t axis
  const mergeQueryId = useMemo(() => mergeQueryIdFromLogs(textLogs, resultPartName), [textLogs, resultPartName]);
  const cpu = useMergeCpuTimeline({
    enabled: !!traceLogAvailable && samples.length > 0 && logsDone,
    database,
    table,
    partName: resultPartName,
    eventTime,
    eventTimeMicroseconds,
    durationMs,
    hostname,
    cpuUs,
    mergeQueryId,
  });
  const cpuSeries = useMemo(() => mergeCpuSeriesOnAxis(cpu.buckets, firstSampleElapsed), [cpu.buckets, firstSampleElapsed]);
  const columnBands = useMemo(() => {
    if (!Number.isFinite(axisOriginMs)) return [] as MergeColumnBand[];
    const progress = parseVerticalMergeProgress(textLogs);
    return progress ? verticalMergeBandsOnAxis(progress, axisOriginMs) : [];
  }, [textLogs, axisOriginMs]);
  const [hoveredBand, setHoveredBand] = useState<number | null>(null);

  if (isLoading) {
    return (
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'center', height: 200, color: 'var(--text-muted)' }}>
        <div style={{ textAlign: 'center' }}>
          <div style={{ fontSize: 12, marginBottom: 4 }}>Loading merge samples...</div>
          <div style={{ fontSize: 10 }}>{database}.{table} / {resultPartName}</div>
        </div>
      </div>
    );
  }

  if (error) {
    return (
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'center', height: 200, color: '#e5534b' }}>
        <div style={{ textAlign: 'center' }}>
          <div style={{ fontSize: 12, marginBottom: 4 }}>Failed to load merge samples</div>
          <div style={{ fontSize: 10 }}>{error}</div>
        </div>
      </div>
    );
  }

  if (samples.length === 0) {
    return (
      <div style={{ display: 'flex', flexDirection: 'column', alignItems: 'center', justifyContent: 'center', height: 200, color: 'var(--text-muted)' }}>
        <div style={{ textAlign: 'center' }}>
          <div style={{ fontSize: 12, marginBottom: 8 }}>
            {missing.explanation ? missing.explanation.title : 'No samples found for this merge'}
          </div>
          <div style={{ fontSize: 10, color: 'var(--text-muted)', lineHeight: 1.6, maxWidth: 520 }}>
            {missing.isLoading ? 'Checking tracehouse.merges_history…'
              : missing.explanation ? missing.explanation.detail
              : missing.error ? `Could not check why: ${missing.error}`
              : 'Merge samples come from tracehouse.merges_history (infra/scripts/setup_sampling.sh) and are only captured while a merge runs.'}
          </div>
          {missing.explanation?.recordedHost && (
            <button
              onClick={() => setRecordedHost(missing.explanation?.recordedHost)}
              style={{
                marginTop: 12, marginRight: 8, padding: '6px 16px', background: 'var(--bg-tertiary)',
                border: `1px solid ${ACCENT}`, borderRadius: 4, color: ACCENT,
                cursor: 'pointer', fontSize: 11,
              }}
            >
              Show samples recorded as {missing.explanation.recordedHost}
            </button>
          )}
          <button
            onClick={fetch}
            style={{
              marginTop: 12, padding: '6px 16px', background: 'var(--bg-tertiary)',
              border: '1px solid var(--border-primary)', borderRadius: 4, color: 'var(--text-secondary)',
              cursor: 'pointer', fontSize: 11,
            }}
          >
            Retry
          </button>
        </div>
      </div>
    );
  }

  // Summary stats
  const lastSample = samples[samples.length - 1];
  const maxProgress = Math.max(...samples.map(s => s.progress));
  const maxMemory = Math.max(...samples.map(s => s.memory_usage));
  const totalElapsed = lastSample.elapsed;

  const chartData = samples.map(s => ({
    t: s.t,
    progress: s.progress,
    rows_read: s.rows_read,
    rows_written: s.rows_written,
    d_rows_read: s.d_rows_read,
    d_rows_written: s.d_rows_written,
    d_read_mb: s.d_read_mb,
    d_written_mb: s.d_written_mb,
    memory_mb: s.memory_usage / (1024 * 1024),
  }));

  const hasReadActivity = samples.some(s => s.d_rows_read > 0 || s.d_read_mb > 0);
  const hasWriteActivity = samples.some(s => s.d_rows_written > 0 || s.d_written_mb > 0);
  const hasMemory = samples.some(s => s.memory_usage > 0);

  const summaryCards = [
    { label: 'Samples', value: `${samples.length}` },
    { label: 'Duration', value: `${totalElapsed.toFixed(1)}s` },
    { label: 'Max Progress', value: fmtPct(maxProgress) },
    { label: 'Peak Memory', value: maxMemory > 0 ? `${(maxMemory / (1024 * 1024)).toFixed(1)} MB` : '-' },
    ...(cpuSeries ? [{ label: 'Avg CPU', value: fmtCores(cpuSeries.avg_cores) }] : []),
  ];

  // Shared x domain: matches the sample charts' [dataMin - 1, dataMax + 1] with dataMin = 0
  const axisMax = lastSample.t + 1;
  const minBandWidth = axisMax * 0.004;

  // Scrubber highlight time
  const scrubberTimes = scrubberMode === 'logs' ? timedLogs.map(l => l.t)
    : scrubberMode === 'columns' ? columnBands.map(b => b.t_start)
    : samples.map(s => s.t);
  const clampedIdx = Math.max(0, Math.min(scrubberTimes.length - 1, scrubberIdx));
  const highlightTime = scrubberTimes.length > 0 ? scrubberTimes[clampedIdx] ?? null : null;
  // Hover on the strip wins; otherwise the scrubber's current column in Columns mode
  const activeBand = hoveredBand ?? (scrubberMode === 'columns' && columnBands.length > 0 ? clampedIdx : null);
  const hovered = activeBand != null ? columnBands[activeBand] : undefined;
  const bandHighlight = hovered
    ? <ReferenceArea x1={hovered.t_start} x2={Math.max(hovered.t_end, hovered.t_start + minBandWidth)} fill={COLORS.column} fillOpacity={0.12} ifOverflow="hidden" />
    : null;

  return (
    <div style={{ padding: 0 }}>
      {recordedHost && (
        <div style={{ fontSize: 10, color: 'var(--text-muted)', marginBottom: 6 }}>
          Samples recorded as <code>{recordedHost}</code>, this server's earlier hostname.{' '}
          <button onClick={() => setRecordedHost(undefined)} style={{ padding: 0, border: 'none', background: 'none', color: ACCENT, fontSize: 10, cursor: 'pointer' }}>
            Back to {hostname}
          </button>
        </div>
      )}

      {/* Summary cards */}
      <div style={{ display: 'grid', gridTemplateColumns: `repeat(${summaryCards.length}, 1fr)`, gap: 6, marginBottom: 8 }}>
        {summaryCards.map(s => (
          <div key={s.label} style={{ borderRadius: 6, padding: '4px 8px', background: 'var(--bg-tertiary)' }}>
            <div style={{ fontSize: 9, color: 'var(--text-muted)' }}>{s.label}</div>
            <div style={{ fontWeight: 600, color: 'var(--text-primary)', fontFamily: 'monospace', fontSize: 11 }}>{s.value}</div>
          </div>
        ))}
      </div>

      {/* Vertical merge: one band per stage (PK merge, then each column), from text_log */}
      {columnBands.length > 0 && (
        <ChartCard title="Columns (vertical merge)">
          <ResponsiveContainer width="100%" height={COLUMN_STRIP_HEIGHT}>
            <LineChart data={[{ t: 0, v: 0 }, { t: axisMax, v: 1 }]} margin={{ top: 2, right: 5, bottom: 2, left: 5 }}>
              <XAxis dataKey="t" type="number" domain={[0, axisMax]} hide />
              <YAxis type="number" domain={[0, 1]} tick={false} axisLine={false} tickLine={false} />
              {/* Invisible series: recharts builds the y scale (needed by ReferenceArea) only from a series */}
              <Line dataKey="v" stroke="none" dot={false} activeDot={false} isAnimationActive={false} />
              {columnBands.map((b, i) => (
                <ReferenceArea
                  key={`${b.name}-${i}`}
                  x1={b.t_start}
                  x2={Math.max(b.t_end, b.t_start + minBandWidth)}
                  y1={0}
                  y2={1}
                  fill={b.kind === 'horizontal' ? ACCENT : COLORS.column}
                  fillOpacity={activeBand === i ? 0.9 : i % 2 === 0 ? 0.35 : 0.55}
                  stroke="var(--bg-tertiary)"
                  ifOverflow="hidden"
                  style={{ cursor: 'pointer' }}
                  onMouseEnter={() => setHoveredBand(i)}
                  onMouseLeave={() => setHoveredBand(null)}
                  onClick={() => { setScrubberMode('columns'); setScrubberIdx(i); }}
                  label={b.t_end - b.t_start > axisMax * 0.08 ? { value: b.name, fontSize: 9, fill: 'var(--text-primary)' } : undefined}
                />
              ))}
            </LineChart>
          </ResponsiveContainer>
          <div style={{ fontSize: 9, color: 'var(--text-muted)', padding: '0 0 2px 60px', fontFamily: 'monospace', minHeight: 13 }}>
            {hovered
              ? `${hovered.name} · ${fmtTime(hovered.duration_sec)} · ${fmtRows(hovered.rows)} rows${hovered.bytes > 0 ? ` · ${formatBytes(hovered.bytes)}` : ''}`
              : `${columnBands.length} stages`}
          </div>
        </ChartCard>
      )}

      {/* Progress chart */}
      <ChartCard title="Progress">
        <ResponsiveContainer width="100%" height={CHART_HEIGHT}>
          <AreaChart data={chartData}>
            <CartesianGrid strokeDasharray="3 3" stroke="var(--border-primary)" />
            <XAxis dataKey="t" type="number" domain={[(d: number) => Math.max(0, d - 1), (d: number) => d + 1]} tickFormatter={fmtTime} tick={{ fontSize: 9, fill: 'var(--text-muted)' }} />
            <YAxis tickFormatter={fmtPct} tick={{ fontSize: 9, fill: 'var(--text-muted)' }} domain={[0, 1]} />
            <Tooltip content={<CustomTooltip formatter={(_, v) => fmtPct(v)} />} />
            <Area type="monotone" dataKey="progress" stroke={COLORS.progress} fill={COLORS.progress} fillOpacity={0.15} strokeWidth={1.5} dot={false} name="Progress" />
            {bandHighlight}
            {highlightTime != null && <ReferenceLine x={highlightTime} stroke={SCRUBBER_LINE_COLOR} strokeWidth={1.5} strokeDasharray="4 3" />}
          </AreaChart>
        </ResponsiveContainer>
      </ChartCard>

      {/* CPU chart: trace_log CPU profiler samples scaled to the part_log total */}
      {traceLogAvailable && !!cpuUs && !!eventTime && !!durationMs && (
        <ChartCard
          title="CPU (cores)"
          info={(
            <InfoPopover id="merge-xray-cpu-help" label="How merge CPU is calculated" title="How merge CPU is calculated" align="left">
              {/* Long identifiers (ProfileEvents[...]) wrap instead of overflowing the panel */}
              <div style={{ overflowWrap: 'anywhere' }}>
              <strong>How this is calculated</strong>
              <ul>
                <li>The query profiler runs a per-thread CPU-time timer with period <code>query_profiler_cpu_time_period_ns</code> (1 s by default). Each expiry on a merge thread writes one row with <code>trace_type = &apos;CPU&apos;</code> and the merge&apos;s query_id to <code>system.trace_log</code>. The chart counts these rows per time slot.</li>
                <li>Cores per slot = (slot rows ÷ all rows) × merge CPU time ÷ slot duration. Merge CPU time is <code>ProfileEvents[&apos;OSCPUVirtualTimeMicroseconds&apos;]</code> from <code>system.part_log</code>. The slots sum to that value.</li>
                <li>Dotted line: average over the whole merge. A merge uses at most one core at a time; less means it waited for CPU.</li>
              </ul>
              <a href={MERGE_XRAY_CPU_DOCS_URL} target="_blank" rel="noopener noreferrer" style={{ display: 'inline-block', marginTop: 8 }}>Full explanation in the Merge Tracker docs</a>
              </div>
            </InfoPopover>
          )}
        >
          {cpu.isLoading || (!logsDone && !cpu.error) ? (
            <ChartPlaceholder text="Loading CPU samples..." />
          ) : cpu.error ? (
            <ChartPlaceholder text={cpu.error} isError />
          ) : cpuSeries && cpuSeries.points.length > 0 ? (
            <ResponsiveContainer width="100%" height={CHART_HEIGHT}>
              <AreaChart data={cpuSeries.points}>
                <CartesianGrid strokeDasharray="3 3" stroke="var(--border-primary)" />
                <XAxis dataKey="t" type="number" domain={[0, axisMax]} allowDataOverflow tickFormatter={fmtTime} tick={{ fontSize: 9, fill: 'var(--text-muted)' }} />
                <YAxis tickFormatter={v => Number(v).toFixed(2)} tick={{ fontSize: 9, fill: 'var(--text-muted)' }} />
                <Tooltip content={<CustomTooltip formatter={(_, v) => fmtCores(v)} />} />
                <Area type="stepAfter" dataKey="cores" stroke={COLORS.cpu} fill={COLORS.cpu} fillOpacity={0.15} strokeWidth={1.5} dot={false} name="CPU" isAnimationActive={false} />
                <ReferenceLine y={cpuSeries.avg_cores} stroke={COLORS.cpu} strokeOpacity={0.6} strokeDasharray="2 3" />
                {bandHighlight}
                {highlightTime != null && <ReferenceLine x={highlightTime} stroke={SCRUBBER_LINE_COLOR} strokeWidth={1.5} strokeDasharray="4 3" />}
              </AreaChart>
            </ResponsiveContainer>
          ) : (
            <ChartPlaceholder text="No CPU profiler samples in system.trace_log for this merge" />
          )}
        </ChartCard>
      )}

      {/* Memory chart */}
      {hasMemory && (
        <ChartCard title="Memory Usage">
          <ResponsiveContainer width="100%" height={CHART_HEIGHT}>
            <AreaChart data={chartData}>
              <CartesianGrid strokeDasharray="3 3" stroke="var(--border-primary)" />
              <XAxis dataKey="t" type="number" domain={[(d: number) => Math.max(0, d - 1), (d: number) => d + 1]} tickFormatter={fmtTime} tick={{ fontSize: 9, fill: 'var(--text-muted)' }} />
              <YAxis tickFormatter={fmtMemAxis} tick={{ fontSize: 9, fill: 'var(--text-muted)' }} />
              <Tooltip content={<CustomTooltip formatter={(_, v) => fmtMemMb(v)} />} />
              <Area type="monotone" dataKey="memory_mb" stroke={COLORS.memory} fill={COLORS.memory} fillOpacity={0.15} strokeWidth={1.5} dot={false} name="Memory" />
              {bandHighlight}
              {highlightTime != null && <ReferenceLine x={highlightTime} stroke={SCRUBBER_LINE_COLOR} strokeWidth={1.5} strokeDasharray="4 3" />}
            </AreaChart>
          </ResponsiveContainer>
        </ChartCard>
      )}

      {/* Row throughput chart */}
      {(hasReadActivity || hasWriteActivity) && (
        <ChartCard title="Row Throughput (rows/s)">
          <ResponsiveContainer width="100%" height={CHART_HEIGHT}>
            <LineChart data={chartData}>
              <CartesianGrid strokeDasharray="3 3" stroke="var(--border-primary)" />
              <XAxis dataKey="t" type="number" domain={[(d: number) => Math.max(0, d - 1), (d: number) => d + 1]} tickFormatter={fmtTime} tick={{ fontSize: 9, fill: 'var(--text-muted)' }} />
              <YAxis tickFormatter={fmtRows} tick={{ fontSize: 9, fill: 'var(--text-muted)' }} />
              <Tooltip content={<CustomTooltip formatter={(_, v) => `${fmtRows(v)} rows/s`} />} />
              {hasReadActivity && <Line type="monotone" dataKey="d_rows_read" stroke={COLORS.rowsRead} strokeWidth={1.5} dot={false} name="Read" />}
              {hasWriteActivity && <Line type="monotone" dataKey="d_rows_written" stroke={COLORS.rowsWritten} strokeWidth={1.5} dot={false} name="Written" />}
              {bandHighlight}
              {highlightTime != null && <ReferenceLine x={highlightTime} stroke={SCRUBBER_LINE_COLOR} strokeWidth={1.5} strokeDasharray="4 3" />}
            </LineChart>
          </ResponsiveContainer>
        </ChartCard>
      )}

      {/* MB/s throughput chart */}
      {(hasReadActivity || hasWriteActivity) && (
        <ChartCard title="Throughput (MB/s)">
          <ResponsiveContainer width="100%" height={CHART_HEIGHT}>
            <LineChart data={chartData}>
              <CartesianGrid strokeDasharray="3 3" stroke="var(--border-primary)" />
              <XAxis dataKey="t" type="number" domain={[(d: number) => Math.max(0, d - 1), (d: number) => d + 1]} tickFormatter={fmtTime} tick={{ fontSize: 9, fill: 'var(--text-muted)' }} />
              <YAxis tickFormatter={v => fmtMb(v).replace(' MB/s', '')} tick={{ fontSize: 9, fill: 'var(--text-muted)' }} />
              <Tooltip content={<CustomTooltip formatter={(_, v) => fmtMb(v)} />} />
              {hasReadActivity && <Line type="monotone" dataKey="d_read_mb" stroke={COLORS.readMb} strokeWidth={1.5} dot={false} name="Read MB/s" />}
              {hasWriteActivity && <Line type="monotone" dataKey="d_written_mb" stroke={COLORS.writtenMb} strokeWidth={1.5} dot={false} name="Written MB/s" strokeDasharray="4 2" />}
              {bandHighlight}
              {highlightTime != null && <ReferenceLine x={highlightTime} stroke={SCRUBBER_LINE_COLOR} strokeWidth={1.5} strokeDasharray="4 3" />}
            </LineChart>
          </ResponsiveContainer>
        </ChartCard>
      )}

      {/* Merge info footer */}
      <div style={{ marginTop: 8, fontSize: 9, color: 'var(--text-muted)', display: 'flex', gap: 12, flexWrap: 'wrap' }}>
        {lastSample.merge_type && <span>Type: {lastSample.merge_type}</span>}
        {lastSample.merge_algorithm && <span>Algorithm: {lastSample.merge_algorithm}</span>}
        <span>Parts: {lastSample.num_parts}</span>
        {lastSample.is_mutation && <span style={{ color: ACCENT }}>Mutation</span>}
        <span>Partition: {lastSample.partition_id}</span>
      </div>

      {/* Scrubber */}
      <MergeScrubber
        mode={scrubberMode}
        onModeChange={m => { setScrubberMode(m); setScrubberIdx(0); }}
        samples={samples}
        logEvents={timedLogs}
        columnBands={columnBands}
        axisMax={axisMax}
        activeIdx={scrubberIdx}
        onChange={setScrubberIdx}
        isLoadingLogs={isLoadingLogs}
      />
    </div>
  );
};

/* ------------------------------------------------------------------ */
/*  ScrubberTrack — time track aligned with the charts' x axis         */
/* ------------------------------------------------------------------ */

const ScrubberTrack: React.FC<{
  times: number[];
  activeIdx: number;
  axisMax: number;
  color: string;
  onChange: (idx: number) => void;
}> = ({ times, activeIdx, axisMax, color, onChange }) => {
  const dragging = useRef(false);
  const data = useMemo(() => times.map(t => ({ t, v: 0.5 })), [times]);
  const pick = (state: { activeTooltipIndex?: unknown }) => {
    const idx = Number(state.activeTooltipIndex);
    if (Number.isInteger(idx) && idx >= 0 && idx < times.length) onChange(idx);
  };
  // Items before t = 0 (e.g. the PK merge ahead of the first sample) sit at the left edge
  const rawT = times[activeIdx];
  const activeT = rawT == null ? undefined : Math.min(axisMax, Math.max(0, rawT));
  return (
    // Negative side margins cancel the box padding + border so the plot lines up with the charts
    <div style={{ margin: '2px -11px 4px', cursor: 'pointer', userSelect: 'none' }}>
      <ResponsiveContainer width="100%" height={26}>
        <LineChart
          data={data}
          onMouseDown={(st) => { dragging.current = true; pick(st); }}
          onMouseMove={(st) => { if (dragging.current) pick(st); }}
          onMouseUp={() => { dragging.current = false; }}
          onMouseLeave={() => { dragging.current = false; }}
        >
          <XAxis dataKey="t" type="number" domain={[0, axisMax]} allowDataOverflow hide />
          <YAxis type="number" domain={[0, 1]} tick={false} axisLine={false} tickLine={false} />
          <Tooltip content={() => null} cursor={false} isAnimationActive={false} />
          <ReferenceLine y={0.5} stroke="var(--border-primary)" strokeWidth={4} strokeLinecap="round" />
          {activeT != null && <ReferenceArea x1={0} x2={Math.max(0, activeT)} y1={0.38} y2={0.62} fill={color} fillOpacity={0.35} ifOverflow="hidden" />}
          <Line
            dataKey="v"
            stroke="none"
            isAnimationActive={false}
            activeDot={false}
            dot={(p: { cx?: number; cy?: number; index?: number }) => (
              <line key={p.index} x1={p.cx} x2={p.cx} y1={(p.cy ?? 0) - 6} y2={(p.cy ?? 0) + 6} stroke={color} strokeOpacity={0.45} strokeWidth={1} />
            )}
          />
          {activeT != null && <ReferenceDot x={activeT} y={0.5} r={6} fill={color} stroke="rgba(0,0,0,0.4)" strokeWidth={2} ifOverflow="visible" />}
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
};

/* ------------------------------------------------------------------ */
/*  Scrubber — slider + detail row, matching Query X-Ray pattern       */
/* ------------------------------------------------------------------ */

const LOG_LEVEL_COLORS: Record<string, string> = {
  Trace: '#4b5563', Debug: '#6b7280', Information: '#58a6ff',
  Warning: '#d29922', Error: '#e5534b', Fatal: '#e5534b',
};

type ScrubberMode = 'time' | 'logs' | 'columns';

const MODE_META: Record<ScrubberMode, { label: string; color: string }> = {
  time: { label: 'Samples', color: '#636EFA' },
  logs: { label: 'Logs', color: '#FECB52' },
  columns: { label: 'Columns', color: COLORS.column },
};


const pillStyle = (active: boolean, color: string): React.CSSProperties => ({
  display: 'inline-flex', alignItems: 'center', gap: 3,
  padding: '2px 8px', fontSize: 10, fontWeight: 600, borderRadius: 10,
  cursor: 'pointer', userSelect: 'none', transition: 'all 0.15s ease',
  background: active ? `${color}22` : 'transparent',
  color: active ? color : 'var(--text-muted)',
  border: `1px solid ${active ? `${color}44` : 'transparent'}`,
});

const navBtnStyle: React.CSSProperties = {
  padding: '2px 8px', fontSize: 12, fontWeight: 700, borderRadius: 4,
  background: 'rgba(255,255,255,0.05)', color: 'var(--text-muted)',
  border: '1px solid rgba(255,255,255,0.08)', cursor: 'pointer',
};

const MergeScrubber: React.FC<{
  mode: ScrubberMode;
  onModeChange: (m: ScrubberMode) => void;
  samples: MergeSample[];
  logEvents: TimedLogEntry[];
  columnBands: MergeColumnBand[];
  /** Right end of the charts' shared x domain */
  axisMax: number;
  activeIdx: number;
  onChange: (idx: number) => void;
  isLoadingLogs: boolean;
}> = ({ mode, onModeChange, samples, logEvents, columnBands, axisMax, activeIdx, onChange, isLoadingLogs }) => {
  const items = mode === 'logs' ? logEvents : mode === 'columns' ? columnBands : samples;
  // Columns pill only for vertical merges
  const modes = (Object.keys(MODE_META) as ScrubberMode[]).filter(m => m !== 'columns' || columnBands.length > 0);
  const modeCount = (m: ScrubberMode) => m === 'logs' ? logEvents.length : m === 'columns' ? columnBands.length : samples.length;
  const count = items.length;

  // Keyboard navigation
  useEffect(() => {
    const maxIdx = items.length - 1;
    const handler = (e: KeyboardEvent) => {
      if (e.key === 'ArrowLeft') { onChange(Math.max(0, activeIdx - 1)); e.preventDefault(); }
      else if (e.key === 'ArrowRight') { onChange(Math.min(maxIdx, activeIdx + 1)); e.preventDefault(); }
    };
    window.addEventListener('keydown', handler);
    return () => window.removeEventListener('keydown', handler);
  }, [items.length, activeIdx, onChange]);

  if (count === 0 && !isLoadingLogs) {
    // Show logs mode pill even when empty so user knows logs exist
    if (mode === 'logs') {
      return (
        <div style={{ marginTop: 12, padding: '8px 14px 10px', background: 'var(--bg-tertiary)', borderRadius: 6, border: '1px solid var(--border-primary)' }}>
          <div style={{ display: 'flex', gap: 5, marginBottom: 6 }}>
            {modes.map(m => (
              <span key={m} style={pillStyle(mode === m, MODE_META[m].color)} onClick={() => onModeChange(m)}>
                {MODE_META[m].label}
                <span style={{ opacity: 0.5, marginLeft: 3, fontSize: 9 }}>
                  {modeCount(m)}
                </span>
              </span>
            ))}
          </div>
          <div style={{ fontSize: 10, color: 'var(--text-muted)', textAlign: 'center', padding: 8 }}>
            No text_log entries found for this merge. Merge messages are logged at Debug/Trace level, so they are missing when the server's text_log level is Information or higher.
          </div>
        </div>
      );
    }
    return null;
  }

  if (count === 0 && isLoadingLogs) {
    return (
      <div style={{ marginTop: 12, padding: '8px 14px', background: 'var(--bg-tertiary)', borderRadius: 6, border: '1px solid var(--border-primary)', fontSize: 10, color: 'var(--text-muted)', textAlign: 'center' }}>
        Loading text logs...
      </div>
    );
  }

  const clampedIdx = Math.max(0, Math.min(count - 1, activeIdx));
  const currentT = mode === 'logs'
    ? (logEvents[clampedIdx]?.t ?? 0)
    : mode === 'columns'
      ? (columnBands[clampedIdx]?.t_start ?? 0)
      : (samples[clampedIdx]?.t ?? 0);

  const accentColor = MODE_META[mode].color;
  const itemTimes = mode === 'logs' ? logEvents.map(l => l.t)
    : mode === 'columns' ? columnBands.map(b => b.t_start)
    : samples.map(s => s.t);

  // Detail content
  const detailContent = (() => {
    if (mode === 'logs') {
      const evt = logEvents[clampedIdx];
      if (!evt) return null;
      return (
        <div style={{ display: 'flex', gap: 8, alignItems: 'baseline', minWidth: 0, overflow: 'hidden' }}>
          <span style={{ color: accentColor, flexShrink: 0 }}>{evt.t.toFixed(1)}s</span>
          <span style={{ color: LOG_LEVEL_COLORS[evt.level] || '#888', flexShrink: 0, fontSize: 10, textTransform: 'uppercase' }}>
            {evt.level}
          </span>
          <span style={{ color: 'var(--text-muted)', flexShrink: 0 }}>
            {evt.source.split('(')[0].trim()}
          </span>
          <span style={{ color: 'var(--text-secondary)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
            {evt.message}
          </span>
        </div>
      );
    }
    if (mode === 'columns') {
      const b = columnBands[clampedIdx];
      if (!b) return null;
      return (
        <div style={{ display: 'flex', gap: 12, alignItems: 'baseline', minWidth: 0, overflow: 'hidden' }}>
          <span style={{ color: accentColor, flexShrink: 0 }}>{b.t_start.toFixed(1)}s</span>
          <span style={{ color: b.kind === 'horizontal' ? ACCENT : 'var(--text-primary)', fontWeight: 600 }}>{b.name}</span>
          <span style={{ color: 'var(--text-secondary)' }}>{fmtTime(b.duration_sec)}</span>
          <span style={{ color: COLORS.rowsRead }}>{fmtRows(b.rows)} rows</span>
          {b.bytes > 0 && <span style={{ color: COLORS.readMb }}>{formatBytes(b.bytes)}</span>}
        </div>
      );
    }
    const s = samples[clampedIdx];
    if (!s) return null;
    return (
      <div style={{ display: 'flex', gap: 12, alignItems: 'baseline', minWidth: 0, overflow: 'hidden' }}>
        <span style={{ color: accentColor, flexShrink: 0 }}>{s.t.toFixed(0)}s</span>
        <span style={{ color: COLORS.progress }}>Progress {fmtPct(s.progress)}</span>
        <span style={{ color: COLORS.memory }}>Mem {fmtMemMb(s.memory_usage / (1024 * 1024))}</span>
        <span style={{ color: COLORS.rowsRead }}>Read {fmtRows(s.rows_read)}</span>
        <span style={{ color: COLORS.rowsWritten }}>Written {fmtRows(s.rows_written)}</span>
        {s.d_rows_read > 0 && <span style={{ color: COLORS.readMb }}>r/s {fmtRows(s.d_rows_read)}</span>}
      </div>
    );
  })();

  return (
    <div style={{
      marginTop: 12, padding: '8px 14px 10px',
      background: 'var(--bg-tertiary)', borderRadius: 6,
      border: '1px solid var(--border-primary)',
      fontFamily: 'monospace', fontSize: 11,
    }}>
      {/* Top row: mode pills + time + nav */}
      <div style={{ display: 'flex', alignItems: 'center', gap: 8, marginBottom: 6 }}>
        <div style={{ display: 'flex', gap: 5, flexShrink: 0 }}>
          {modes.map(m => (
            <span key={m} style={pillStyle(mode === m, MODE_META[m].color)} onClick={() => onModeChange(m)}>
              {MODE_META[m].label}
              <span style={{ opacity: 0.5, marginLeft: 3, fontSize: 9 }}>
                {m === 'logs' && isLoadingLogs ? '...' : modeCount(m)}
              </span>
            </span>
          ))}
        </div>
        <span style={{ color: accentColor, fontSize: 13, fontWeight: 700, flexShrink: 0, minWidth: 48, textAlign: 'right' }}>
          {currentT.toFixed(mode === 'time' ? 0 : 1)}s
        </span>
        <span style={{ flex: 1 }} />
        <div style={{ display: 'flex', gap: 4, flexShrink: 0 }}>
          <button onClick={() => onChange(Math.max(0, activeIdx - 1))} style={navBtnStyle}>‹</button>
          <button onClick={() => onChange(Math.min(count - 1, activeIdx + 1))} style={navBtnStyle}>›</button>
        </div>
      </div>

      {/* Time track: same x axis as the charts; each tick is a sample / log / column */}
      <ScrubberTrack times={itemTimes} activeIdx={clampedIdx} axisMax={axisMax} color={accentColor} onChange={onChange} />

      {/* Detail row */}
      <div style={{ lineHeight: 1.5, minHeight: 18 }}>
        {detailContent}
      </div>
    </div>
  );
};
