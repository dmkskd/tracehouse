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

// ── Column strip: layout, magnifier, hints, per-stage resources ──

/** A band narrower than this on screen is hard to read and gets magnified. */
export const STRIP_MIN_READABLE_PX = 60;
/** Bands within this distance of the pointer count as "under" it. */
export const STRIP_POINTER_REACH_PX = 16;
/** Width of the magnifier lens. */
export const STRIP_LENS_WIDTH_PX = 420;

export interface BandLayout {
  index: number;
  /** Percent of the window width */
  leftPct: number;
  widthPct: number;
}

/** Bands overlapping [from, to] (axis seconds), positioned in percent of that window. */
export function layoutBandsInWindow(bands: MergeColumnBand[], from: number, to: number): BandLayout[] {
  const span = to - from;
  if (!(span > 0)) return [];
  const pct = (t: number) => Math.max(0, Math.min(100, (t - from) / span * 100));
  const out: BandLayout[] = [];
  bands.forEach((b, index) => {
    if (b.t_end <= from || b.t_start >= to) return;
    const leftPct = pct(b.t_start);
    out.push({ index, leftPct, widthPct: pct(b.t_end) - leftPct });
  });
  return out;
}

/** On-screen width of a band in the full strip (the part inside [0, axisMax]). */
function visiblePx(b: MergeColumnBand, axisMax: number, pxPerSec: number): number {
  return Math.max(0, Math.min(b.t_end, axisMax) - Math.max(b.t_start, 0)) * pxPerSec;
}

export interface StripMagnifier {
  /** Band under the pointer, if any */
  hoveredIndex: number | null;
  /** True when a band near the pointer is too narrow to read */
  magnify: boolean;
  /** Lens time window (axis seconds); only meaningful when magnify */
  from: number;
  to: number;
}

/**
 * What the strip shows for a pointer at axis time t. The lens opens only when a
 * band within STRIP_POINTER_REACH_PX is narrower than STRIP_MIN_READABLE_PX; its
 * zoom makes the narrowest nearby band about that wide (4x to 40x).
 */
export function stripMagnifierAt(bands: MergeColumnBand[], t: number, axisMax: number, stripWidthPx: number): StripMagnifier {
  const hoveredIndex = bands.findIndex(b => t >= b.t_start && t < b.t_end);
  const none = { hoveredIndex: hoveredIndex >= 0 ? hoveredIndex : null, magnify: false, from: t, to: t };
  if (!(axisMax > 0) || !(stripWidthPx > 0)) return none;
  const pxPerSec = stripWidthPx / axisMax;
  const reach = STRIP_POINTER_REACH_PX / pxPerSec;
  const near = bands.filter(b => b.t_end > t - reach && b.t_start < t + reach);
  const narrowest = Math.min(...near.map(b => visiblePx(b, axisMax, pxPerSec)));
  if (!(narrowest < STRIP_MIN_READABLE_PX)) return none;
  const zoom = Math.max(4, Math.min(40, STRIP_MIN_READABLE_PX / Math.max(narrowest, 0.5)));
  const half = STRIP_LENS_WIDTH_PX / 2 / (pxPerSec * zoom);
  return { ...none, magnify: true, from: t - half, to: t + half };
}

export interface StripLensPlacement {
  /** Left edge of the lens content, in strip px */
  left: number;
  /** Time window shown across the lens content (axis seconds) */
  from: number;
  to: number;
  /** Pointer position inside the lens content, percent */
  cursorPct: number;
}

/**
 * Places a STRIP_LENS_WIDTH_PX lens showing `span` seconds over the pointer, kept
 * within [minLeft, maxRight] (strip px). When the lens is pushed off-centre, its time
 * window shifts with it so the pointer's time stays under the pointer.
 */
export function placeStripLens(span: number, t: number, pointerX: number, minLeft: number, maxRight: number): StripLensPlacement {
  const w = STRIP_LENS_WIDTH_PX;
  const left = Math.max(minLeft, Math.min(maxRight - w, pointerX - w / 2));
  const cursorPx = pointerX - left;
  const secPerPx = span / w;
  const from = t - cursorPx * secPerPx;
  return { left, from, to: from + w * secPerPx, cursorPct: (cursorPx / w) * 100 };
}

export interface NarrowBandGroup {
  t_start: number;
  t_end: number;
  count: number;
}

/** Runs of neighbouring bands narrower than STRIP_MIN_READABLE_PX (the "hover to magnify" hint). */
export function narrowBandGroups(bands: MergeColumnBand[], axisMax: number, stripWidthPx: number): NarrowBandGroup[] {
  if (!(axisMax > 0) || !(stripWidthPx > 0)) return [];
  const pxPerSec = stripWidthPx / axisMax;
  const groups: NarrowBandGroup[] = [];
  let open: NarrowBandGroup | null = null;
  for (const b of bands) {
    if (visiblePx(b, axisMax, pxPerSec) < STRIP_MIN_READABLE_PX) {
      if (open) { open.t_end = Math.max(open.t_end, b.t_end); open.count += 1; }
      else { open = { t_start: Math.max(0, b.t_start), t_end: b.t_end, count: 1 }; groups.push(open); }
    } else {
      open = null;
    }
  }
  return groups;
}

export interface StageResources {
  /** Time-weighted average cores over the stage; null when the stage is shorter than a CPU bucket */
  avgCores: number | null;
  /** Peak memory_usage of samples inside the stage; null when no sample falls inside */
  peakMemoryBytes: number | null;
}

/** Average CPU and peak memory measured inside one stage's time slot. */
export function stageResources(
  band: Pick<MergeColumnBand, 't_start' | 't_end'>,
  cpu: MergeCpuSeries | null,
  samples: ReadonlyArray<{ t: number; memory_usage: number }>,
): StageResources {
  let avgCores: number | null = null;
  const points = cpu?.points ?? [];
  if (points.length >= 2) {
    const widths = points.slice(1).map((p, i) => p.t - points[i].t);
    const duration = band.t_end - band.t_start;
    if (duration >= Math.min(...widths)) {
      let area = 0;
      let covered = 0;
      for (let i = 0; i < points.length - 1; i++) {
        const overlap = Math.min(points[i + 1].t, band.t_end) - Math.max(points[i].t, band.t_start);
        if (overlap > 0) { area += points[i].cores * overlap; covered += overlap; }
      }
      if (covered > 0) avgCores = area / covered;
    }
  }
  const inside = samples.filter(s => s.t >= band.t_start && s.t <= band.t_end);
  const peakMemoryBytes = inside.length > 0 ? Math.max(...inside.map(s => s.memory_usage)) : null;
  return { avgCores, peakMemoryBytes };
}
