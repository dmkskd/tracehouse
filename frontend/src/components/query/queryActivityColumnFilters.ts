/**
 * Which filter each query-list column edits, as generic column filter specs
 * (utils/columnFilterSpecs). The filter bar reuses the numeric ones, so a
 * column filter and its chip always read and write the same state.
 */
import type { QueryAnalyzer } from '@tracehouse/core';
import type { QueryHistoryFilter } from '../../stores/queryStore';
import {
  choiceColumnFilter,
  numericColumnFilter,
  textColumnFilter,
  type ColumnFilterSpec,
} from '../../utils/columnFilterSpecs';
import type { QueryActivityColumnId } from './queryActivityColumns';

type Patch = Partial<QueryHistoryFilter>;

/**
 * Quick filters (Running, Failed, Slow) are defined by status and duration;
 * changing either by hand leaves the preset, as the filter bar does.
 */
const leavePreset = (patch: Patch): Patch => ({ ...patch, quickFilter: undefined });

export const QUERY_DURATION_FILTER = numericColumnFilter<QueryHistoryFilter>({
  kind: 'duration_ms', minKey: 'minDurationMs', maxKey: 'maxDurationMs', placeholder: '>1s', finalize: leavePreset,
});
export const QUERY_CPU_FILTER = numericColumnFilter<QueryHistoryFilter>({
  kind: 'duration_us', minKey: 'minCpuUs', maxKey: 'maxCpuUs', placeholder: '>100ms',
  note: 'Running queries have no CPU time yet, so a CPU filter hides them.',
});
export const QUERY_MEMORY_FILTER = numericColumnFilter<QueryHistoryFilter>({
  kind: 'bytes', minKey: 'minMemoryBytes', maxKey: 'maxMemoryBytes', placeholder: '>100MB',
});

export const QUERY_CALLS_FILTER = numericColumnFilter<QueryHistoryFilter>({
  kind: 'count', minKey: 'minCalls', maxKey: 'maxCalls', placeholder: '>100',
  hint: 'e.g. >=10, >100 <1k',
  note: 'Counts successful executions of the same query shape over the selected time range.',
});

/** Column filters for the query list; Type values come from the server. */
export function queryActivityColumnFilters(
  queryAnalyzer?: QueryAnalyzer,
): Partial<Record<QueryActivityColumnId, ColumnFilterSpec<QueryHistoryFilter>>> {
  return {
    id: textColumnFilter<QueryHistoryFilter>({
      key: 'queryId', words: true, placeholder: 'id',
      hint: 'one ID: contains · several IDs: exact match',
    }),
    query: textColumnFilter<QueryHistoryFilter>({ key: 'queryText', words: false, placeholder: 'contains…' }),
    // Contains-match field of its own: filter-bar chips and ?user= links stay exact.
    user: textColumnFilter<QueryHistoryFilter>({ key: 'userContains', words: true, placeholder: 'user' }),
    server: textColumnFilter<QueryHistoryFilter>({ key: 'hostname', words: true, placeholder: 'host' }),
    type: choiceColumnFilter<QueryHistoryFilter>({
      key: 'queryKind',
      loadOptions: queryAnalyzer ? () => queryAnalyzer.getDistinctFilterValues('query_kind') : undefined,
    }),
    status: choiceColumnFilter<QueryHistoryFilter>({
      key: 'status', options: ['running', 'success', 'error'], finalize: leavePreset,
    }),
    duration: QUERY_DURATION_FILTER,
    cpu: QUERY_CPU_FILTER,
    calls: QUERY_CALLS_FILTER,
    memory: QUERY_MEMORY_FILTER,
  };
}
