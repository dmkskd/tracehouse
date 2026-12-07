import { expect, it } from 'vitest';
import { mergeActivityColumnFilters } from '../mergeActivityColumnFilters';

const specs = mergeActivityColumnFilters(['node-a', 'node-b']);

it('uses distinct substring fields without overwriting the exact table filter', () => {
  expect(specs.table.parse(' ANALYTICS.alpha ')).toEqual({ ok: true, patch: { tableContains: 'ANALYTICS.alpha' } });
  expect(specs.part.parse('part_2')).toEqual({ ok: true, patch: { partName: 'part_2' } });
});

it('maps the three choice columns to their own fields', () => {
  expect(specs.hostname.options).toEqual(['node-a', 'node-b']);
  expect(specs.hostname.select(['node-a'])).toEqual({ hostname: ['node-a'] });
  expect(specs.category.select(['TTLDelete'])).toEqual({ category: ['TTLDelete'] });
  expect(specs.status.select([])).toEqual({ status: undefined });
});

it('parses merge-specific units and clears both bounds together', () => {
  expect(specs.duration.parse('>5s <1m')).toEqual({ ok: true, patch: { minDurationMs: 5001, maxDurationMs: 59999 } });
  expect(specs.size.parse('<=1GB')).toEqual({ ok: true, patch: { minSizeBytes: undefined, maxSizeBytes: 1024 ** 3 } });
  expect(specs.rows.parse('>1M')).toEqual({ ok: true, patch: { minRows: 1_000_001, maxRows: undefined } });
  expect(specs.memory.parse('>=500MB')).toEqual({ ok: true, patch: { minMemoryBytes: 500 * 1024 ** 2, maxMemoryBytes: undefined } });
  expect(specs.duration.parse('')).toEqual({ ok: true, patch: { minDurationMs: undefined, maxDurationMs: undefined } });
});
