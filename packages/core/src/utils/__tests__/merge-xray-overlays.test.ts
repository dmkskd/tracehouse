import { describe, expect, it } from 'vitest';
import {
  mergeXRayAxisOriginMs,
  mergeCpuSeriesOnAxis,
  verticalMergeBandsOnAxis,
  mergeQueryIdFromLogs,
  layoutBandsInWindow,
  stripMagnifierAt,
  placeStripLens,
  narrowBandGroups,
  stageResources,
  type MergeColumnBand,
} from '../merge-xray-overlays.js';
import { parseVerticalMergeProgress } from '../vertical-merge-progress.js';
import type { MergeCpuBucket, MergeTextLog } from '../../types/merge.js';

const log = (ts: string, message: string, query_id = 'u::p_1_2_1'): MergeTextLog => ({
  event_time: ts.slice(0, 19), event_time_microseconds: ts, query_id,
  level: 'Debug', message, source: 'MergeTask', thread_id: 1, thread_name: 'MergeMutate',
});

describe('merge X-Ray overlays', () => {
  it('places CPU buckets on the samples axis and closes the last step', () => {
    const buckets: MergeCpuBucket[] = [
      { t_start: 0, width_s: 5, samples: 10, total_samples: 30, cores: 0.2, avg_cores: 0.3 },
      { t_start: 5, width_s: 6, samples: 20, total_samples: 30, cores: 0.33, avg_cores: 0.3 },
    ];
    const series = mergeCpuSeriesOnAxis(buckets, 2);
    expect(series?.points).toEqual([{ t: -2, cores: 0.2 }, { t: 3, cores: 0.33 }, { t: 9, cores: 0.33 }]);
    expect(series?.avg_cores).toBe(0.3);
  });

  it('keeps the part_log average when trace_log had no samples', () => {
    const series = mergeCpuSeriesOnAxis([{ t_start: 0, width_s: 10, samples: 0, total_samples: 0, cores: 0, avg_cores: 0.5 }], 1);
    expect(series).toEqual({ points: [], avg_cores: 0.5, total_samples: 0 });
    expect(mergeCpuSeriesOnAxis([], 1)).toBeNull();
  });

  it('places vertical merge columns on the samples axis', () => {
    // Merge ran 10:00:00.000 → 10:00:10.000; first sample at elapsed 1.5 s → axis t=0 at 10:00:01.500
    const origin = mergeXRayAxisOriginMs('2026-12-10 10:00:10.000000', 10_000, 1.5);
    expect(origin).toBe(Date.parse('2026-12-10T10:00:01.500Z'));
    const progress = parseVerticalMergeProgress([
      log('2026-12-10 10:00:00.200000', 'Selected 2 parts'),
      log('2026-12-10 10:00:01.200000', 'Merged sorted, 10 blocks, 1000 rows, 8000 bytes in 1.000 sec., 1000.00 rows/sec.'),
      log('2026-12-10 10:00:04.200000', 'Gathered column payload, 10 blocks, 1000 rows, 50000 bytes in 0.100 sec., 10000.00 rows/sec.'),
    ]);
    expect(progress).not.toBeNull();
    const bands = verticalMergeBandsOnAxis(progress!, origin);
    expect(bands.map(b => [b.name, Number(b.t_start.toFixed(3)), Number(b.t_end.toFixed(3))])).toEqual([
      ['PK merge', -1.3, -0.3],
      ['payload', -0.3, 2.7],
    ]);
  });

  it('takes the merge query_id from text_log rows ending in ::part', () => {
    const logs = [log('2026-12-10 10:00:00.000000', 'x', 'user-query'), log('2026-12-10 10:00:01.000000', 'y', 'abc::p_1_2_1')];
    expect(mergeQueryIdFromLogs(logs, 'p_1_2_1')).toBe('abc::p_1_2_1');
    expect(mergeQueryIdFromLogs(logs, 'other')).toBeUndefined();
  });

  describe('column strip', () => {
    const band = (name: string, t_start: number, t_end: number): MergeColumnBand => ({
      name, kind: 'gathered', t_start, t_end, duration_sec: t_end - t_start, rows: 0, bytes: 0,
    });
    // 50 s merge on a 1000 px strip = 20 px/s: five 0.2 s columns (4 px each), then two wide ones
    const bands = [
      band('PK merge', -0.3, 0.4), band('a', 0.4, 0.6), band('b', 0.6, 0.8), band('c', 0.8, 1.0),
      band('d', 1.0, 1.2), band('payload_8', 1.2, 20), band('payload_128', 20, 49),
    ];

    it('lays bands out in percent of a window, clipping at its edges', () => {
      expect(layoutBandsInWindow(bands, 0, 50).slice(0, 2)).toEqual([
        { index: 0, leftPct: 0, widthPct: 0.8 },
        { index: 1, leftPct: 0.8, widthPct: expect.closeTo(0.4, 6) },
      ]);
      expect(layoutBandsInWindow(bands, 30, 40)).toEqual([{ index: 6, leftPct: 0, widthPct: 100 }]);
    });

    it('magnifies near narrow bands and not over wide ones', () => {
      const small = stripMagnifierAt(bands, 0.7, 50, 1000);
      expect(small).toMatchObject({ hoveredIndex: 2, magnify: true });
      // Narrowest nearby band is 4 px: zoom capped at 15x -> lens covers 420 / (20 * 15) = 1.4 s
      expect(small.to - small.from).toBeCloseTo(1.4, 6);
      expect(stripMagnifierAt(bands, 35, 50, 1000)).toMatchObject({ hoveredIndex: 6, magnify: false });
    });

    it('keeps the pointer time under the pointer when the lens is pushed off-centre', () => {
      // Pointer at 0.7 s = 14 px; lens content clamped to start at -60 px
      const view = stripMagnifierAt(bands, 0.7, 50, 1000);
      const lens = placeStripLens(view.to - view.from, 0.7, 14, -60, 1000);
      expect(lens.left).toBe(-60);
      expect(lens.cursorPct).toBeCloseTo((74 / 420) * 100, 6);
      expect(lens.from + (lens.cursorPct / 100) * (lens.to - lens.from)).toBeCloseTo(0.7, 6);
      expect(lens.to - lens.from).toBeCloseTo(view.to - view.from, 6);
      // Unclamped: centred on the pointer
      expect(placeStripLens(view.to - view.from, 0.7, 500, -60, 1000)).toMatchObject({
        left: 290, cursorPct: 50, from: expect.closeTo(view.from, 9), to: expect.closeTo(view.to, 9),
      });
    });

    it('groups neighbouring narrow bands for the hint', () => {
      expect(narrowBandGroups(bands, 50, 1000)).toEqual([{ t_start: 0, t_end: 1.2, count: 5 }]);
    });

    it('averages CPU only over stages at least one bucket long, and takes peak memory inside the stage', () => {
      const cpu = { points: [{ t: 0, cores: 0.5 }, { t: 2, cores: 1 }, { t: 4, cores: 1 }], avg_cores: 0.75, total_samples: 40 };
      const samples = [{ t: 0.5, memory_usage: 100 }, { t: 1.5, memory_usage: 300 }, { t: 3.5, memory_usage: 200 }];
      expect(stageResources({ t_start: 1, t_end: 4 }, cpu, samples)).toEqual({ avgCores: expect.closeTo((0.5 * 1 + 1 * 2) / 3, 6), peakMemoryBytes: 300 });
      expect(stageResources({ t_start: 0.6, t_end: 0.8 }, cpu, samples)).toEqual({ avgCores: null, peakMemoryBytes: null });
    });
  });
});
