/**
 * Typed column filters, independent of any table: "contains" text, and number
 * comparisons with units ("2s", ">1s <5s", "<=100MB"). A table maps each
 * column to a kind; the service turns the parsed bounds into SQL parameters,
 * so the comparison itself runs in ClickHouse.
 */

/** Unit family of a numeric column; sets the accepted units and the base unit of the result. */
export type NumericFilterKind =
  /** milliseconds, e.g. query_duration_ms */
  | 'duration_ms'
  /** microseconds, e.g. ProfileEvents CPU counters */
  | 'duration_us'
  | 'bytes'
  | 'bytes_per_second'
  | 'count';

/** Inclusive integer bounds in the kind's base unit. */
export interface NumericRange {
  min?: number;
  max?: number;
}

export type NumericFilterResult =
  | { ok: true; range: NumericRange }
  | { ok: false; error: string };

interface KindSpec {
  /** unit suffix (lower case) → multiplier to the base unit */
  units: Record<string, number>;
  /** unit for a bare number */
  defaultUnit: string;
  /** units used when formatting, largest first */
  display: [string, number][];
  example: string;
}

const MS = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000 };
const BYTES = { b: 1, kb: 1024, mb: 1024 ** 2, gb: 1024 ** 3, tb: 1024 ** 4 };
const BYTE_DISPLAY: [string, number][] = [['TB', BYTES.tb], ['GB', BYTES.gb], ['MB', BYTES.mb], ['KB', BYTES.kb], ['B', 1]];
const KIND_SPECS: Record<NumericFilterKind, KindSpec> = {
  duration_ms: {
    units: MS,
    defaultUnit: 'ms',
    display: [['h', MS.h], ['m', MS.m], ['s', MS.s], ['ms', 1]],
    example: '>1s, <500ms',
  },
  duration_us: {
    units: { us: 1, µs: 1, ms: 1_000, s: 1_000_000, m: 60_000_000, h: 3_600_000_000 },
    defaultUnit: 'ms',
    display: [['h', 3_600_000_000], ['m', 60_000_000], ['s', 1_000_000], ['ms', 1_000], ['us', 1]],
    example: '>1s, <200ms',
  },
  bytes: {
    units: BYTES,
    defaultUnit: 'mb',
    display: BYTE_DISPLAY,
    example: '>100MB, <2GB',
  },
  bytes_per_second: {
    units: Object.fromEntries(Object.entries(BYTES).map(([unit, value]) => [`${unit}/s`, value])),
    defaultUnit: 'mb/s',
    display: BYTE_DISPLAY.map(([unit, value]) => [`${unit}/s`, value]),
    example: '>100MB/s <2GB/s',
  },
  count: {
    units: { '': 1, k: 1_000, m: 1_000_000, b: 1_000_000_000 },
    defaultUnit: '',
    display: [['B', 1_000_000_000], ['M', 1_000_000], ['k', 1_000], ['', 1]],
    example: '>1000, <2M',
  },
};

const TERM = /^(>=|<=|>|<)?\s*(\d+(?:\.\d+)?)\s*([a-zµ]*(?:\/s)?)$/i;

/**
 * Parse typed text into inclusive integer bounds. A bare number means ">".
 * Several conditions separated by spaces all apply (">1s <5s").
 * Strict comparisons become inclusive integer bounds (">1000" → min 1001),
 * since every base unit here is an integer counter.
 */
export function parseNumericFilter(text: string, kind: NumericFilterKind): NumericFilterResult {
  const spec = KIND_SPECS[kind];
  const input = text.trim();
  if (!input) return { ok: true, range: {} };
  // Allow "> 1s" by joining an operator to the number after it.
  const terms = input.replace(/(>=|<=|>|<)\s+/g, '$1').split(/\s+/);
  const range: NumericRange = {};
  for (const term of terms) {
    const match = TERM.exec(term);
    const unit = match ? (match[3] || spec.defaultUnit).toLowerCase() : '';
    if (!match || !(unit in spec.units)) {
      return { ok: false, error: `Expected e.g. ${spec.example}` };
    }
    const value = Number(match[2]) * spec.units[unit]!;
    const op = match[1] ?? '>';
    if (op === '>' || op === '>=') {
      const min = op === '>' ? Math.floor(value) + 1 : Math.ceil(value);
      range.min = range.min == null ? min : Math.max(range.min, min);
    } else {
      const max = op === '<' ? Math.ceil(value) - 1 : Math.floor(value);
      range.max = range.max == null ? max : Math.min(range.max, max);
    }
  }
  if (range.min != null && range.max != null && range.min > range.max) {
    return { ok: false, error: 'No value matches both conditions' };
  }
  return { ok: true, range };
}

function formatValue(value: number, kind: NumericFilterKind): string {
  for (const [unit, size] of KIND_SPECS[kind].display) {
    if (value >= size && value % size === 0) return `${value / size}${unit}`;
  }
  const [unit, size] = KIND_SPECS[kind].display[KIND_SPECS[kind].display.length - 1]!;
  return `${value / size}${unit}`;
}

const shorter = (strict: string, inclusive: string): string =>
  strict.length <= inclusive.length ? strict : inclusive;

/**
 * Text for a range, the inverse of parseNumericFilter ("" when unbounded).
 * Picks > or >= (< or <=) by whichever reads shorter, so ">1s" round-trips
 * as ">1s" and not ">=1001ms".
 */
export function formatNumericFilter(range: NumericRange, kind: NumericFilterKind): string {
  const parts: string[] = [];
  if (range.min != null) {
    const inclusive = `>=${formatValue(range.min, kind)}`;
    parts.push(range.min > 0 ? shorter(`>${formatValue(range.min - 1, kind)}`, inclusive) : inclusive);
  }
  if (range.max != null) {
    parts.push(shorter(`<${formatValue(range.max + 1, kind)}`, `<=${formatValue(range.max, kind)}`));
  }
  return parts.join(' ');
}

/** "Contains" text filter: trimmed, undefined when empty. */
export function parseTextFilter(text: string): string | undefined {
  const value = text.trim();
  return value ? value : undefined;
}
