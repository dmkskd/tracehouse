import { ALL_MERGE_CATEGORIES, getMergeCategoryInfo } from '@tracehouse/core';
import type { MergeHistoryFilter } from '../../stores/mergeStore';
import { choiceColumnFilter, numericColumnFilter, textColumnFilter } from '../../utils/columnFilterSpecs';
import { mergeActivityStatuses } from './merge-activity-model';

const categoryLabels = new Map<string, string>(
  ALL_MERGE_CATEGORIES.map(category => [category, getMergeCategoryInfo(category).label]),
);

export const mergeCategoryLabel = (category: string): string => categoryLabels.get(category) ?? category;

export const MERGE_DURATION_FILTER = numericColumnFilter<MergeHistoryFilter>({
  kind: 'duration_ms', minKey: 'minDurationMs', maxKey: 'maxDurationMs', placeholder: 'e.g. >5s <1m',
});
export const MERGE_SIZE_FILTER = numericColumnFilter<MergeHistoryFilter>({
  kind: 'bytes', minKey: 'minSizeBytes', maxKey: 'maxSizeBytes', placeholder: 'e.g. >1GB',
});

export function mergeActivityColumnFilters(hosts: string[]) {
  return {
    table: textColumnFilter<MergeHistoryFilter>({
      key: 'tableContains', words: false, placeholder: 'Part of database.table',
    }),
    part: textColumnFilter<MergeHistoryFilter>({
      key: 'partName', words: false, placeholder: 'Part of a part name',
      hint: 'matches result or source part names, ignores case',
    }),
    hostname: choiceColumnFilter<MergeHistoryFilter>({ key: 'hostname', options: hosts }),
    category: choiceColumnFilter<MergeHistoryFilter>({
      key: 'category', options: ALL_MERGE_CATEGORIES, labelForValue: mergeCategoryLabel,
      group: {
        label: 'Algorithm',
        filter: choiceColumnFilter<MergeHistoryFilter>({ key: 'algorithm', options: ['Vertical', 'Horizontal'] }),
      },
    }),
    status: choiceColumnFilter<MergeHistoryFilter>({ key: 'status', options: mergeActivityStatuses() }),
    duration: MERGE_DURATION_FILTER,
    size: MERGE_SIZE_FILTER,
    rows: numericColumnFilter<MergeHistoryFilter>({
      kind: 'count', minKey: 'minRows', maxKey: 'maxRows', placeholder: 'e.g. >1M', note: 'Applies to rows written.',
    }),
    throughput: numericColumnFilter<MergeHistoryFilter>({
      kind: 'bytes_per_second', minKey: 'minThroughputBytesPerSec', maxKey: 'maxThroughputBytesPerSec',
      placeholder: '>100MB/s', hint: 'e.g. >100MB/s <2GB/s',
    }),
    memory: numericColumnFilter<MergeHistoryFilter>({
      kind: 'bytes', minKey: 'minMemoryBytes', maxKey: 'maxMemoryBytes', placeholder: 'e.g. >500MB',
    }),
  };
}
