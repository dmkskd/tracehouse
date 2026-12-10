/**
 * Place merge X-Ray overlays (CPU buckets, vertical-merge column segments)
 * on the X-Ray time axis.
 *
 * The X-Ray axis is `t` from tracehouse.merges_history: seconds since the
 * first sample of the merge. The first sample was taken `elapsed` seconds
 * after the merge started, so axis t = 0 is at
 * `attempt_end - duration_ms + first_sample_elapsed`.
 */

import { parseUtcDateTimeInput } from './absolute-timestamp.js';
import type { MergeCpuBucket, MergeTextLog } from '../types/merge.js';
import type { VerticalMergeProgress } from './vertical-merge-progress.js';

/** Epoch ms of X-Ray axis t = 0. NaN when the end time cannot be parsed. */
export function mergeXRayAxisOriginMs(attemptEnd: string, durationMs: number, firstSampleElapsedS: number): number {
  return parseUtcDateTimeInput(attemptEnd) - durationMs + firstSampleElapsedS * 1000;
}

export interface MergeCpuPoint {
  /** X-Ray axis seconds */
  t: number;
  cores: number;
}

export interface MergeCpuSeries {
  /** Step points: one per bucket start, plus one closing the last bucket */
  points: MergeCpuPoint[];
  avg_cores: number;
  total_samples: number;
}

/**
 * Convert CPU buckets (seconds since attempt start) to X-Ray axis points.
 * Returns null when there are no buckets. `points` is empty when trace_log
 * had no samples for the attempt; `avg_cores` (from part_log) is still set.
 */
export function mergeCpuSeriesOnAxis(buckets: MergeCpuBucket[], firstSampleElapsedS: number): MergeCpuSeries | null {
  if (buckets.length === 0) return null;
  const last = buckets[buckets.length - 1];
  if (last.total_samples === 0) return { points: [], avg_cores: last.avg_cores, total_samples: 0 };
  const points = buckets.map(b => ({ t: b.t_start - firstSampleElapsedS, cores: b.cores }));
  points.push({ t: last.t_start + last.width_s - firstSampleElapsedS, cores: last.cores });
  return { points, avg_cores: last.avg_cores, total_samples: last.total_samples };
}

export interface MergeColumnBand {
  name: string;
  kind: 'horizontal' | 'gathered';
  /** X-Ray axis seconds */
  t_start: number;
  t_end: number;
  duration_sec: number;
  rows: number;
  bytes: number;
}

/** Vertical-merge segments (relative to progress.t0_ms) on the X-Ray axis. */
export function verticalMergeBandsOnAxis(progress: VerticalMergeProgress, axisOriginMs: number): MergeColumnBand[] {
  const offsetS = (progress.t0_ms - axisOriginMs) / 1000;
  return progress.segments.map(s => ({
    name: s.name,
    kind: s.kind,
    t_start: s.start_ms / 1000 + offsetS,
    t_end: s.end_ms / 1000 + offsetS,
    duration_sec: s.duration_sec,
    rows: s.rows,
    bytes: s.bytes,
  }));
}

/**
 * The merge's own query_id (`{uuid}::{part_name}`) as seen in its text_log rows.
 * Undefined when no row carries it.
 */
export function mergeQueryIdFromLogs(logs: MergeTextLog[], partName: string): string | undefined {
  const suffix = `::${partName}`;
  return logs.find(l => l.query_id.endsWith(suffix))?.query_id;
}
