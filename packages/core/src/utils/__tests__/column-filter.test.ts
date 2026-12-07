import { describe, it, expect } from 'vitest';
import { formatNumericFilter, parseNumericFilter, parseTextFilter } from '../column-filter.js';

const range = (text: string, kind: Parameters<typeof parseNumericFilter>[1]) => {
  const result = parseNumericFilter(text, kind);
  if (!result.ok) throw new Error(result.error);
  return result.range;
};

describe('parseNumericFilter', () => {
  it('reads a bare number as > in the default unit', () => {
    expect(range('2s', 'duration_ms')).toEqual({ min: 2001 });
    expect(range('500', 'duration_ms')).toEqual({ min: 501 });
    expect(range('100', 'bytes')).toEqual({ min: 100 * 1024 ** 2 + 1 });
  });

  it('supports < <= >= and two conditions together', () => {
    expect(range('>1s <5s', 'duration_ms')).toEqual({ min: 1001, max: 4999 });
    expect(range('>= 1.5s <=2m', 'duration_ms')).toEqual({ min: 1500, max: 120_000 });
    expect(range('<200ms', 'duration_us')).toEqual({ max: 199_999 });
    expect(range('>2M', 'count')).toEqual({ min: 2_000_001 });
    expect(range('>100MB/s <=2GB/s', 'bytes_per_second')).toEqual({ min: 100 * 1024 ** 2 + 1, max: 2 * 1024 ** 3 });
  });

  it('rejects unknown units and impossible ranges', () => {
    expect(parseNumericFilter('>1GB', 'duration_ms').ok).toBe(false);
    expect(parseNumericFilter('>abc', 'bytes').ok).toBe(false);
    expect(parseNumericFilter('>5s <1s', 'duration_ms').ok).toBe(false);
    expect(range('  ', 'bytes')).toEqual({});
  });
});

describe('formatNumericFilter', () => {
  it('round-trips typed text', () => {
    for (const [text, kind] of [['>1s', 'duration_ms'], ['>1s <5s', 'duration_ms'], ['>=100MB', 'bytes'], ['<200ms', 'duration_us']] as const) {
      expect(formatNumericFilter(range(text, kind), kind)).toBe(text);
    }
    expect(formatNumericFilter(range('2s', 'duration_ms'), 'duration_ms')).toBe('>2s');
    expect(formatNumericFilter(range('>=0', 'count'), 'count')).toBe('>=0');
    expect(formatNumericFilter(range('>100MB/s', 'bytes_per_second'), 'bytes_per_second')).toBe('>100MB/s');
  });
});

describe('parseTextFilter', () => {
  it('trims and drops empty input', () => {
    expect(parseTextFilter('  ali ')).toBe('ali');
    expect(parseTextFilter('   ')).toBeUndefined();
  });
});
