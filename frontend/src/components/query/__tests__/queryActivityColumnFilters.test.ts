import { describe, it, expect } from 'vitest';
import type { TypedColumnFilter, ChoiceColumnFilter } from '../../../utils/columnFilterSpecs';
import type { QueryHistoryFilter } from '../../../stores/queryStore';
import { queryActivityColumnFilters } from '../queryActivityColumnFilters';

const specs = queryActivityColumnFilters();
const typed = (id: 'duration' | 'cpu' | 'calls' | 'memory' | 'user' | 'query') => specs[id] as TypedColumnFilter<QueryHistoryFilter>;

describe('query list column filters', () => {
  it('maps a duration range and leaves any quick filter', () => {
    const update = typed('duration').parse('>1s <5s');
    expect(update).toEqual({ ok: true, patch: { minDurationMs: 1001, maxDurationMs: 4999, quickFilter: undefined } });
    if (update.ok) expect(typed('duration').text(update.patch)).toBe('>1s <5s');
  });

  it('keeps CPU in microseconds and memory in bytes', () => {
    expect(typed('cpu').parse('>100ms')).toEqual({ ok: true, patch: { minCpuUs: 100_001, maxCpuUs: undefined } });
    expect(typed('memory').parse('<1GB')).toEqual({ ok: true, patch: { minMemoryBytes: undefined, maxMemoryBytes: 1024 ** 3 - 1 } });
  });

  it('maps Calls to an inclusive execution count range', () => {
    expect(typed('calls').parse('>=10 <1k')).toEqual({
      ok: true, patch: { minCalls: 10, maxCalls: 999 },
    });
  });

  it('writes the User column to the contains field, not the exact user filter', () => {
    expect(typed('user').parse('ali, bob')).toEqual({ ok: true, patch: { userContains: ['ali', 'bob'] } });
    expect(typed('query').parse(' FROM s3 ')).toEqual({ ok: true, patch: { queryText: 'FROM s3' } });
  });

  it('ticks several statuses and leaves any quick filter', () => {
    const status = specs.status as ChoiceColumnFilter<QueryHistoryFilter>;
    expect(status.select(['running', 'error'])).toEqual({ status: ['running', 'error'], quickFilter: undefined });
  });
});
