import { describe, expect, it } from 'vitest';
import {
  mergeXRayAxisOriginMs,
  mergeCpuSeriesOnAxis,
  verticalMergeBandsOnAxis,
  mergeQueryIdFromLogs,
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
});
