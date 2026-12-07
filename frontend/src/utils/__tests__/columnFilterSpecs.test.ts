import { describe, it, expect } from 'vitest';
import { choiceColumnFilter, columnFilterSummary, numericColumnFilter, textColumnFilter } from '../columnFilterSpecs';

// A made-up table filter: the specs work for any filter state shape.
interface PartsFilter { minRows?: number; maxRows?: number; table?: string[]; label?: string; state?: string[]; preset?: string }

describe('column filter specs', () => {
  it('writes and reads a number range on the table-specific keys', () => {
    const rows = numericColumnFilter<PartsFilter>({ kind: 'count', minKey: 'minRows', maxKey: 'maxRows', placeholder: '>1M' });
    const update = rows.parse('>1M <5M');
    expect(update).toEqual({ ok: true, patch: { minRows: 1_000_001, maxRows: 4_999_999 } });
    if (update.ok) expect(rows.text(update.patch)).toBe('>1M <5M');
    expect(rows.parse('>lots').ok).toBe(false);
  });

  it('splits words into alternatives or keeps one value', () => {
    const tables = textColumnFilter<PartsFilter>({ key: 'table', words: true, placeholder: 'table' });
    const label = textColumnFilter<PartsFilter>({ key: 'label', words: false, placeholder: 'label' });
    expect(tables.parse('hits, visits')).toEqual({ ok: true, patch: { table: ['hits', 'visits'] } });
    expect(label.parse(' a b ')).toEqual({ ok: true, patch: { label: 'a b' } });
    expect(tables.parse('  ')).toEqual({ ok: true, patch: { table: undefined } });
  });

  it('ticks several values and runs finalize on every patch', () => {
    const state = choiceColumnFilter<PartsFilter>({
      key: 'state', options: ['active', 'outdated'], finalize: patch => ({ ...patch, preset: undefined }),
    });
    expect(state.select(['active', 'outdated'])).toEqual({ state: ['active', 'outdated'], preset: undefined });
    expect(state.select([])).toEqual({ state: undefined, preset: undefined });
    expect(columnFilterSummary(state, { state: ['active'] })).toBe('active');
  });
});
