/**
 * Column filter specs for any table: what a column's filter shows and which
 * fields of the table's filter state it writes. Parsing comes from
 * @tracehouse/core (column-filter); the UI is components/common/ColumnFilterButton.
 *
 * A table builds one spec per filterable column with the factories below,
 * naming its own filter-state keys; nothing here knows about a specific table.
 */
import {
  formatNumericFilter,
  parseNumericFilter,
  parseTextFilter,
  type NumericFilterKind,
} from '@tracehouse/core';

export type FilterUpdate<F> = { ok: true; patch: Partial<F> } | { ok: false; error: string };

interface SpecBase<F> {
  /** One line under the input, e.g. "contains, ignores case". */
  hint: string;
  /** Extra caveat shown in the panel, e.g. which rows the filter cannot match. */
  note?: string;
  /** Last step for every patch, e.g. clearing a preset the change no longer matches. */
  finalize?: (patch: Partial<F>) => Partial<F>;
}

/** Free-text input: numbers with units, or "contains" text. */
export interface TypedColumnFilter<F> extends SpecBase<F> {
  type: 'typed';
  placeholder: string;
  /** Current filter as text, '' when none. */
  text: (state: F) => string;
  /** Patch for typed text; an error leaves the filter as it is. */
  parse: (text: string) => FilterUpdate<F>;
}

/** Tick-box list; ticked values are ORed. */
export interface ChoiceColumnFilter<F> extends SpecBase<F> {
  type: 'choice';
  selected: (state: F) => string[];
  select: (values: string[]) => Partial<F>;
  /** Fixed values, or loadOptions for values the server lists. */
  options?: string[];
  loadOptions?: () => Promise<string[]>;
  labelForValue?: (value: string) => string;
  /** Optional second tick-list in the same dropdown (e.g. Category + Algorithm). Groups combine with AND. */
  group?: { label: string; filter: ChoiceColumnFilter<F> };
}

export type ColumnFilterSpec<F> = TypedColumnFilter<F> | ChoiceColumnFilter<F>;

type Keys<F> = Extract<keyof F, string>;
const patchOf = <F>(entries: Record<string, unknown>): Partial<F> => entries as Partial<F>;
const done = <F>(spec: SpecBase<F>, patch: Partial<F>): Partial<F> => spec.finalize ? spec.finalize(patch) : patch;

/** Number range with units ("2s", ">1s <5s", "<=100MB"); writes inclusive min/max fields. */
export function numericColumnFilter<F>(options: {
  kind: NumericFilterKind;
  minKey: Keys<F>;
  maxKey: Keys<F>;
  placeholder: string;
  hint?: string;
  note?: string;
  finalize?: (patch: Partial<F>) => Partial<F>;
}): TypedColumnFilter<F> {
  const spec: TypedColumnFilter<F> = {
    type: 'typed',
    placeholder: options.placeholder,
    hint: options.hint ?? 'e.g. 2s (means >2s), >1s <5s, <=100MB',
    note: options.note,
    finalize: options.finalize,
    text: state => {
      const record = state as Record<string, unknown>;
      const min = record[options.minKey];
      const max = record[options.maxKey];
      return formatNumericFilter({
        min: typeof min === 'number' ? min : undefined,
        max: typeof max === 'number' ? max : undefined,
      }, options.kind);
    },
    parse: text => {
      const parsed = parseNumericFilter(text, options.kind);
      if (!parsed.ok) return parsed;
      return { ok: true, patch: done(spec, patchOf<F>({ [options.minKey]: parsed.range.min, [options.maxKey]: parsed.range.max })) };
    },
  };
  return spec;
}

/**
 * Text filter. `words` writes a list (several words match any of them);
 * otherwise the whole text is one value.
 */
export function textColumnFilter<F>(options: {
  key: Keys<F>;
  words: boolean;
  placeholder: string;
  hint?: string;
  finalize?: (patch: Partial<F>) => Partial<F>;
}): TypedColumnFilter<F> {
  const spec: TypedColumnFilter<F> = {
    type: 'typed',
    placeholder: options.placeholder,
    hint: options.hint ?? (options.words ? 'contains, ignores case; several words match any' : 'contains, ignores case'),
    finalize: options.finalize,
    text: state => {
      const value = (state as Record<string, unknown>)[options.key];
      return Array.isArray(value) ? value.join(' ') : typeof value === 'string' ? value : '';
    },
    parse: text => {
      const value = parseTextFilter(text);
      if (!options.words) return { ok: true, patch: done(spec, patchOf<F>({ [options.key]: value })) };
      const words = value?.split(/[\s,]+/).filter(Boolean);
      return { ok: true, patch: done(spec, patchOf<F>({ [options.key]: words?.length ? words : undefined })) };
    },
  };
  return spec;
}

/** Tick-box filter over a string-list field; no values ticked means no filter. */
export function choiceColumnFilter<F>(options: {
  key: Keys<F>;
  options?: string[];
  loadOptions?: () => Promise<string[]>;
  labelForValue?: (value: string) => string;
  note?: string;
  finalize?: (patch: Partial<F>) => Partial<F>;
  group?: { label: string; filter: ChoiceColumnFilter<F> };
}): ChoiceColumnFilter<F> {
  const spec: ChoiceColumnFilter<F> = {
    type: 'choice',
    hint: options.group ? 'any ticked value in each group' : 'any of the ticked values',
    group: options.group,
    note: options.note,
    options: options.options,
    loadOptions: options.loadOptions,
    labelForValue: options.labelForValue,
    finalize: options.finalize,
    selected: state => {
      const value = (state as Record<string, unknown>)[options.key];
      return Array.isArray(value) ? value.map(String) : [];
    },
    select: values => done(spec, patchOf<F>({ [options.key]: values.length ? values : undefined })),
  };
  return spec;
}

/** Current filter as text for tooltips and the active state ('' when none). */
export function columnFilterSummary<F>(spec: ColumnFilterSpec<F>, state: F): string {
  if (spec.type === 'typed') return spec.text(state);
  const own = spec.selected(state).map(value => spec.labelForValue?.(value) ?? value);
  const grouped = spec.group ? spec.group.filter.selected(state).map(value => spec.group!.filter.labelForValue?.(value) ?? value) : [];
  return [...own, ...grouped].join(', ');
}
