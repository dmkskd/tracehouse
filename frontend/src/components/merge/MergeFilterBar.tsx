/**
 * MergeFilterBar - Tag-based filter bar for merge/mutation tabs.
 *
 * Layout:  [chip search input] | Limit | count | Refresh
 *
 * Mirrors the QueryFilterBar pattern: typing shows autocomplete for field
 * names; after selecting a field, shows dropdown suggestions from props.
 * Confirmed entries become removable chips. Values within a field are ORed; fields are ANDed.
 */

import React, { useState, useRef, useCallback, useMemo } from 'react';
import { MERGE_DURATION_FILTER, MERGE_SIZE_FILTER, mergeActivityColumnFilters, mergeCategoryLabel } from './mergeActivityColumnFilters';
import type { TypedColumnFilter } from '../../utils/columnFilterSpecs';
import type { MergeHistoryFilter } from '../../stores/mergeStore';
import { TimeRangePicker } from '../common/TimeRangePicker';
import {
  TrackerFilterBarShell,
  TrackerLimitInput,
  TrackerRefreshButton,
} from '../common/TrackerFilterBarShell';
import {
  trackerFilterLabelStyle,
  trackerScopeOptionStyle,
} from '../common/trackerFilterStyles';
import { TRACKER_TIME_PRESETS } from '../../utils/trackerTimeRange';
import {
  ErrorCodeDropdownRow,
  ErrorCodeRefineButton,
} from '../common/ErrorCodeFilter';
import {
  ERROR_CODE_GROUP_LABEL,
  useErrorCodeChoices,
  type ErrorCodeSuggestion,
} from '../common/errorCodeFilterModel';

export type MergeTab = 'merges' | 'mutations' | 'health' | 'partflow';
export type MergeQuickFilter = 'running' | 'recent' | 'failed' | 'slow';

/* ------------------------------------------------------------------ */
/*  Public types                                                       */
/* ------------------------------------------------------------------ */

interface MergeFilterBarProps {
  tab: MergeTab;
  filter: MergeHistoryFilter;
  onFilterChange: (patch: Partial<MergeHistoryFilter>) => void;
  availableDatabases: string[];
  availableTables: string[];
  /** Toggle to exclude system/information_schema databases */
  excludeSystemDatabases?: boolean;
  onExcludeSystemChange?: (v: boolean) => void;
  /** Toggle to hide replica merges (same merge on multiple replicas) */
  hideReplicaMerges?: boolean;
  onHideReplicaMergesChange?: (v: boolean) => void;
  /** For Merge History: distinct merge_reason values */
  mergeReasons?: string[];
  selectedMergeReason?: string[];
  onMergeReasonChange?: (v: string[] | undefined) => void;
  /** Host filter */
  availableHosts?: string[];
  selectedHost?: string[];
  onHostChange?: (v: string[] | undefined) => void;
  /** Lifecycle status filter: Running, OK, or Error. */
  availableStatuses?: string[];
  selectedStatus?: string[];
  onStatusChange?: (v: string[] | undefined) => void;
  /** Error codes found in the currently loaded failed merges. */
  errorCodeSuggestions?: ErrorCodeSuggestion[];
  /** Part name filter (substring match) */
  selectedPartName?: string;
  onPartNameChange?: (v: string | undefined) => void;
  /** Prepared merge filter, visually distinct from user-authored field filters. */
  quickFilter?: MergeQuickFilter;
  onQuickFilterChange?: (
    v: MergeQuickFilter | undefined,
    constraints: { status?: string[]; minDurationMs?: number },
  ) => void;
  historyMemoryAvailable?: boolean;
  onRefresh?: () => void;
  isLoading?: boolean;
}

/* ------------------------------------------------------------------ */
/*  Filter field definitions                                           */
/* ------------------------------------------------------------------ */

interface FilterFieldDef {
  key: string;
  label: string;
  placeholder: string;
  /** Which tabs this field is visible on (undefined = all) */
  tabs?: MergeTab[];
  /** Get suggestions from props */
  getSuggestions: (props: MergeFilterBarProps) => string[];
  /** Extract current display value */
  fromProps: (props: MergeFilterBarProps) => string | string[] | undefined;
  /** Apply a value */
  apply: (value: string | string[], props: MergeFilterBarProps) => void;
  /** Clear this field */
  clear: (props: MergeFilterBarProps) => void;
  multi?: boolean;
  labelForValue?: (value: string) => string;
}

const valuesOf = (value: string | string[] | undefined): string[] =>
  Array.isArray(value) ? value : value ? [value] : [];

const singleValue = (value: string | string[]): string =>
  Array.isArray(value) ? value[0] ?? '' : value;

const multiValue = (value: string | string[]): string[] =>
  Array.isArray(value) ? value : [value];

function specField(key: string, label: string, spec: TypedColumnFilter<MergeHistoryFilter>): FilterFieldDef {
  const apply = (value: string, props: MergeFilterBarProps) => {
    const parsed = spec.parse(value);
    if (parsed.ok) props.onFilterChange(parsed.patch);
  };
  return {
    key, label, placeholder: spec.placeholder, tabs: ['merges'],
    getSuggestions: () => [],
    fromProps: props => spec.text(props.filter) || undefined,
    apply: (value, props) => apply(singleValue(value), props),
    clear: props => apply('', props),
  };
}

const columnSpecs = mergeActivityColumnFilters([]);
const FILTER_FIELDS: FilterFieldDef[] = [
  {
    key: 'database', label: 'Database', placeholder: 'e.g. default',
    getSuggestions: p => p.availableDatabases,
    fromProps: p => p.filter.database,
    apply: (v, p) => p.onFilterChange({ database: multiValue(v) }),
    clear: p => p.onFilterChange({ database: undefined, table: undefined }),
    multi: true,
  },
  {
    key: 'table', label: 'Table', placeholder: 'e.g. my_table',
    getSuggestions: p => p.availableTables,
    fromProps: p => p.filter.table,
    apply: (v, p) => p.onFilterChange({ table: multiValue(v) }),
    clear: p => p.onFilterChange({ table: undefined }),
    multi: true,
  },
  {
    key: 'merge_reason', label: 'Category', placeholder: 'e.g. Background, TTL Delete, Mutation',
    labelForValue: mergeCategoryLabel,
    tabs: ['merges'],
    getSuggestions: p => p.mergeReasons || [],
    fromProps: p => p.selectedMergeReason,
    apply: (v, p) => p.onMergeReasonChange?.(multiValue(v)),
    clear: p => p.onMergeReasonChange?.(undefined),
    multi: true,
  },
  {
    key: 'status', label: 'Status', placeholder: 'OK or Error',
    tabs: ['merges'],
    getSuggestions: p => p.availableStatuses || [],
    fromProps: p => p.selectedStatus,
    apply: (v, p) => p.onStatusChange?.(multiValue(v)),
    clear: p => p.onStatusChange?.(undefined),
    multi: true,
  },
  {
    key: 'error_code', label: 'Error code', placeholder: 'e.g. 395',
    tabs: ['merges'],
    getSuggestions: p => p.errorCodeSuggestions?.map(suggestion => String(suggestion.code)) || [],
    fromProps: p => p.filter.errorCode?.map(String),
    apply: (v, p) => p.onFilterChange({
      errorCode: multiValue(v)
        .map(value => Number(value))
        .filter(value => Number.isInteger(value) && value > 0),
    }),
    clear: p => p.onFilterChange({ errorCode: undefined }),
    multi: true,
  },
  {
    key: 'host', label: 'Host', placeholder: 'e.g. chi-clickhouse-0-0',
    tabs: ['merges'],
    getSuggestions: p => p.availableHosts || [],
    fromProps: p => p.selectedHost,
    apply: (v, p) => p.onHostChange?.(multiValue(v)),
    clear: p => p.onHostChange?.(undefined),
    multi: true,
  },
  {
    key: 'part', label: 'Part', placeholder: 'e.g. all_1_3_1',
    tabs: ['merges'],
    getSuggestions: () => [],
    fromProps: p => p.selectedPartName,
    apply: (v, p) => p.onPartNameChange?.(singleValue(v) || undefined),
    clear: p => p.onPartNameChange?.(undefined),
  },
  specField('table_contains', 'Table contains', columnSpecs.table),
  specField('duration', 'Duration', MERGE_DURATION_FILTER),
  specField('size', 'Size', MERGE_SIZE_FILTER),
  specField('rows', 'Rows written', columnSpecs.rows),
  specField('memory', 'Memory', columnSpecs.memory),
  specField('throughput', 'Throughput', columnSpecs.throughput),
];

interface QuickFilterDef {
  key: MergeQuickFilter;
  label: string;
  description: string;
  status?: string[];
  minDurationMs?: number;
  matches: (props: MergeFilterBarProps) => boolean;
}

const hasOnlyStatus = (props: MergeFilterBarProps, status: string): boolean =>
  props.selectedStatus?.length === 1
  && props.selectedStatus[0]?.toLowerCase() === status
  && props.filter.minDurationMs == null && props.filter.maxDurationMs == null;

const hasOnlyStatuses = (props: MergeFilterBarProps, statuses: string[]): boolean => {
  const selected = new Set(props.selectedStatus?.map(status => status.toLowerCase()) ?? []);
  return selected.size === statuses.length
    && statuses.every(status => selected.has(status))
    && props.filter.minDurationMs == null && props.filter.maxDurationMs == null;
};

const QUICK_FILTERS: QuickFilterDef[] = [
  {
    key: 'running',
    label: 'Running now',
    description: 'Currently executing',
    status: ['Running'],
    matches: props => hasOnlyStatus(props, 'running'),
  },
  {
    key: 'recent',
    label: 'Recent',
    description: 'Completed in the selected time range',
    status: ['OK', 'Error'],
    matches: props => hasOnlyStatuses(props, ['ok', 'error']),
  },
  {
    key: 'failed',
    label: 'Failed merges',
    description: 'Errors in the selected time range',
    status: ['Error'],
    matches: props => hasOnlyStatus(props, 'error'),
  },
  {
    key: 'slow',
    label: 'Slow merges',
    description: 'Duration ≥ 10 seconds',
    minDurationMs: 10_000,
    matches: props => !props.selectedStatus?.length && props.filter.minDurationMs === 10_000 && props.filter.maxDurationMs == null,
  },
];

const isPresetConstraintField = (field: FilterFieldDef): boolean =>
  field.key === 'status' || field.key === 'duration';

/* ------------------------------------------------------------------ */
/*  Styles                                                             */
/* ------------------------------------------------------------------ */

const chipStyle: React.CSSProperties = {
  display: 'inline-flex', alignItems: 'center', gap: 4,
  padding: '3px 8px', fontSize: 11, borderRadius: 12,
  background: 'rgba(240,136,62,0.12)', color: '#f0883e',
  border: '1px solid rgba(240,136,62,0.25)', whiteSpace: 'nowrap',
};

const chipRemoveStyle: React.CSSProperties = {
  cursor: 'pointer', fontSize: 13, lineHeight: 1, marginLeft: 2,
  color: '#f0883e', opacity: 0.7,
};

const quickChipStyle: React.CSSProperties = {
  ...chipStyle,
  background: 'rgba(163,113,247,0.12)',
  color: '#a371f7',
  border: '1px solid rgba(163,113,247,0.3)',
};

const dropdownContainerStyle: React.CSSProperties = {
  position: 'absolute', top: '100%', left: 0, right: 0, zIndex: 20,
  maxHeight: 200, overflowY: 'auto',
  background: 'var(--bg-tertiary)', border: '1px solid var(--border-primary)',
  borderRadius: 6, marginTop: 2, boxShadow: '0 4px 12px rgba(0,0,0,0.3)',
};

const dropdownItemStyle: React.CSSProperties = {
  padding: '6px 10px', fontSize: 12, cursor: 'pointer',
  color: 'var(--text-secondary)',
};

/* ------------------------------------------------------------------ */
/*  Component                                                          */
/* ------------------------------------------------------------------ */

type Phase = 'idle' | 'picking_field' | 'entering_value';

type DropdownItem =
  | { id: string; label: string; group: 'quick'; quickFilter: QuickFilterDef }
  | { id: string; label: string; group: 'field'; field: FilterFieldDef }
  | { id: string; label: string; value: string; group: 'value'; field: FilterFieldDef }
  | {
      id: string;
      label: string;
      value: string;
      group: 'error_code';
      field: FilterFieldDef;
      selected?: boolean;
    };

export const MergeFilterBar: React.FC<MergeFilterBarProps> = (props) => {
  const {
    tab, filter, onFilterChange, onRefresh, isLoading,
  } = props;

  const showLimit = tab === 'merges' || tab === 'mutations';

  /* --- fields visible for current tab --- */
  const visibleFields = useMemo(
    () => FILTER_FIELDS.filter(field =>
      (!field.tabs || field.tabs.includes(tab))
      && (field.key !== 'memory' || props.historyMemoryAvailable)),
    [tab, props.historyMemoryAvailable],
  );

  /* --- local state for chip search input --- */
  const [phase, setPhase] = useState<Phase>('idle');
  const [activeField, setActiveField] = useState<FilterFieldDef | null>(null);
  const [inputValue, setInputValue] = useState('');
  const [highlightIdx, setHighlightIdx] = useState(-1);
  const [showDropdown, setShowDropdown] = useState(false);
  const inputRef = useRef<HTMLInputElement>(null);
  const { choices: errorCodeChoices, rememberCurrentChoices } = useErrorCodeChoices(
    props.errorCodeSuggestions ?? [],
    filter.errorCode,
    inputValue,
  );

  const activeQuickFilter = useMemo(
    () => tab === 'merges'
      ? QUICK_FILTERS.find(preset =>
        preset.key === props.quickFilter && preset.matches(props)
      ) ?? null
      : null,
    [props, tab],
  );

  /* --- active chips derived from props --- */
  const activeChips = useMemo(() => {
    const chips: { field: FilterFieldDef; values: string[] }[] = [];
    for (const f of visibleFields) {
      if (activeQuickFilter && isPresetConstraintField(f)) continue;
      const values = valuesOf(f.fromProps(props));
      if (values.length > 0) chips.push({ field: f, values });
    }
    return chips;
  }, [activeQuickFilter, visibleFields, props]);

  /* --- available fields (not yet used) --- */
  const availableFields = useMemo(() => {
    const usedKeys = new Set(activeChips.map(c => c.field.key));
    const errorSelected = props.selectedStatus?.some(
      status => status.toLowerCase() === 'error',
    ) ?? false;
    return visibleFields
      .filter(field => field.key !== 'error_code' || errorSelected)
      .filter(field => field.multi || !usedKeys.has(field.key));
  }, [activeChips, visibleFields, props.selectedStatus]);

  /* --- dropdown items based on phase --- */
  const dropdownItems = useMemo(() => {
    const errorCodeField = FILTER_FIELDS.find(field => field.key === 'error_code')!;
    const q = inputValue.toLowerCase();
    const errorCodeItems: DropdownItem[] = errorCodeChoices
      .map(suggestion => ({
        id: `error_code:${suggestion.code}`,
        label: suggestion.label,
        value: String(suggestion.code),
        group: 'error_code',
        field: errorCodeField,
        selected: suggestion.selected,
      }));

    if (phase === 'idle' || phase === 'picking_field') {
      const quickItems: DropdownItem[] = tab === 'merges'
        ? QUICK_FILTERS
          .filter(preset => preset.key !== activeQuickFilter?.key)
          .filter(preset =>
            !q
            || preset.label.toLowerCase().includes(q)
            || preset.description.toLowerCase().includes(q)
          )
          .map(preset => ({
            id: `quick:${preset.key}`,
            label: preset.label,
            group: 'quick',
            quickFilter: preset,
          }))
        : [];
      const fieldItems: DropdownItem[] = availableFields
        .filter(f => !q || f.label.toLowerCase().includes(q) || f.key.toLowerCase().includes(q))
        .map(f => ({ id: `field:${f.key}`, label: f.label, group: 'field', field: f }));
      return [...quickItems, ...fieldItems];
    }
    if (phase === 'entering_value' && activeField) {
      if (activeField.key === 'error_code') return errorCodeItems;
      const vals = activeField.getSuggestions(props);
      const selected = new Set(valuesOf(activeField.fromProps(props)).map(v => v.toLowerCase()));
      const valueItems: DropdownItem[] = vals
        .filter(v => !selected.has(v.toLowerCase()))
        .map(value => ({ value, label: activeField.labelForValue?.(value) ?? value }))
        .filter(({ value, label }) => !q || label.toLowerCase().includes(q) || value.toLowerCase().includes(q))
        .map(({ value, label }): DropdownItem => ({
          id: value,
          label,
          value,
          group: 'value',
          field: activeField,
        }));
      const errorSelected = props.selectedStatus?.some(
        status => status.toLowerCase() === 'error',
      ) ?? false;
      return activeField.key === 'status' && errorSelected
        ? [...valueItems, ...errorCodeItems]
        : valueItems;
    }
    return [];
  }, [phase, inputValue, availableFields, activeField, props, tab, activeQuickFilter, errorCodeChoices]);

  /* --- handlers --- */
  const finishValueEntry = useCallback(() => {
    setActiveField(null);
    setInputValue('');
    setPhase('idle');
    setShowDropdown(false);
    setHighlightIdx(-1);
  }, []);

  const commitValue = useCallback((
    value: string,
    continueMultiEntry = true,
    fieldOverride?: FilterFieldDef,
  ) => {
    const field = fieldOverride ?? activeField;
    const input = value.trim();
    if (!field || !input) return;
    if (field.key === 'error_code' && !props.filter.errorCode?.length) {
      rememberCurrentChoices();
    }
    if (field.multi) {
      const current = valuesOf(field.fromProps(props));
      const seen = new Set(current.map(item => item.toLowerCase()));
      const next = [...current];
      const normalized = input.toLowerCase();
      const selected = field.labelForValue ? field.getSuggestions(props).find(option =>
        option.toLowerCase() === normalized || field.labelForValue?.(option).toLowerCase() === normalized,
      ) : undefined;
      const stored = selected ?? input;
      if (!seen.has(stored.toLowerCase())) next.push(stored);
      field.apply(next, props);
      if (continueMultiEntry) {
        setActiveField(field);
        setInputValue('');
        setShowDropdown(
          field.getSuggestions(props).length > 0 || field.key === 'error_code',
        );
        setHighlightIdx(-1);
        return;
      }
    } else {
      field.apply(input, props);
    }
    finishValueEntry();
  }, [activeField, props, finishValueEntry, rememberCurrentChoices]);

  const selectField = useCallback((field: FilterFieldDef) => {
    setActiveField(field);
    setInputValue('');
    setPhase('entering_value');
    setHighlightIdx(-1);
    const hasSuggestions = field.getSuggestions(props).length > 0 || field.key === 'error_code';
    setShowDropdown(hasSuggestions);
    setTimeout(() => inputRef.current?.focus(), 0);
  }, [props]);

  const removeValue = useCallback((field: FilterFieldDef, value: string) => {
    if (!field.multi) {
      field.clear(props);
      return;
    }
    const remaining = valuesOf(field.fromProps(props))
      .filter(item => item.toLowerCase() !== value.toLowerCase());
    if (remaining.length > 0) field.apply(remaining, props);
    else field.clear(props);
  }, [props]);

  const applyQuickFilter = useCallback((preset: QuickFilterDef) => {
    props.onQuickFilterChange?.(preset.key, {
      status: preset.status,
      minDurationMs: preset.minDurationMs,
    });
    setActiveField(null);
    setInputValue('');
    setPhase('idle');
    setShowDropdown(false);
    setHighlightIdx(-1);
  }, [props]);

  const removeQuickFilter = useCallback(() => {
    props.onQuickFilterChange?.(undefined, {
      status: undefined,
      minDurationMs: undefined,
    });
  }, [props]);

  const editChip = useCallback((field: FilterFieldDef) => {
    setActiveField(field);
    setInputValue('');
    setPhase('entering_value');
    setHighlightIdx(-1);
    setShowDropdown(field.getSuggestions(props).length > 0 || field.key === 'error_code');
    setTimeout(() => {
      inputRef.current?.focus();
    }, 0);
  }, [props]);

  const toggleErrorCode = useCallback((
    item: Extract<DropdownItem, { group: 'error_code' }>,
    keepOpen: boolean,
  ) => {
    if (item.selected) {
      removeValue(item.field, item.value);
      if (keepOpen) {
        setActiveField(item.field);
        setInputValue('');
        setPhase('entering_value');
        setShowDropdown(true);
        setHighlightIdx(-1);
      } else {
        finishValueEntry();
      }
    } else {
      commitValue(item.value, keepOpen, item.field);
    }
  }, [commitValue, finishValueEntry, removeValue]);

  const handleInputFocus = useCallback(() => {
    if (phase === 'idle') setPhase('picking_field');
    setShowDropdown(true);
  }, [phase]);

  const handleInputBlur = useCallback(() => {
    setTimeout(() => {
      setShowDropdown(false);
      if (phase === 'entering_value' && activeField && inputValue.trim()) {
        commitValue(inputValue, false);
      } else if (phase === 'picking_field') {
        setPhase('idle');
        setInputValue('');
      } else if (phase === 'entering_value' && activeField && !inputValue.trim()) {
        finishValueEntry();
      }
    }, 200);
  }, [phase, activeField, inputValue, commitValue, finishValueEntry]);

  const handleKeyDown = useCallback((e: React.KeyboardEvent) => {
    if (e.key === 'Escape') {
      setPhase('idle'); setActiveField(null); setInputValue('');
      setShowDropdown(false); setHighlightIdx(-1);
      inputRef.current?.blur();
      return;
    }
    if (e.key === 'ArrowDown') {
      e.preventDefault();
      setHighlightIdx(i => Math.min(i + 1, dropdownItems.length - 1));
      return;
    }
    if (e.key === 'ArrowUp') {
      e.preventDefault();
      setHighlightIdx(i => Math.max(i - 1, 0));
      return;
    }
    if (e.key === 'Enter') {
      e.preventDefault();
      if (highlightIdx >= 0 && highlightIdx < dropdownItems.length) {
        const item = dropdownItems[highlightIdx];
        if (item.group === 'quick') applyQuickFilter(item.quickFilter);
        else if (item.group === 'field') selectField(item.field);
        else if (item.group === 'error_code') {
          toggleErrorCode(item, e.metaKey || e.ctrlKey || e.shiftKey);
        } else commitValue(item.value, true, item.field);
      } else if (phase === 'entering_value' && inputValue.trim()) {
        commitValue(inputValue);
      } else if (phase === 'entering_value') {
        finishValueEntry();
      }
      return;
    }
    if (e.key === 'Backspace' && !inputValue && phase === 'entering_value') {
      setActiveField(null); setPhase('picking_field'); setShowDropdown(true);
      return;
    }
    if (e.key === 'Backspace' && !inputValue && phase === 'picking_field' && activeChips.length > 0) {
      const last = activeChips[activeChips.length - 1];
      const lastValue = last.values[last.values.length - 1];
      if (lastValue) removeValue(last.field, lastValue);
      return;
    }
    if (e.key === 'Backspace' && !inputValue && phase === 'picking_field' && activeQuickFilter) {
      removeQuickFilter();
    }
  }, [dropdownItems, highlightIdx, phase, inputValue, activeChips, activeQuickFilter, selectField, toggleErrorCode, commitValue, finishValueEntry, removeValue, applyQuickFilter, removeQuickFilter]);

  const handleInputChange = useCallback((e: React.ChangeEvent<HTMLInputElement>) => {
    setInputValue(e.target.value);
    setHighlightIdx(-1);
    if (phase === 'idle') setPhase('picking_field');
    setShowDropdown(true);
  }, [phase]);

  const handleDropdownClick = useCallback((
    item: DropdownItem,
    modifiers: { metaKey: boolean; ctrlKey: boolean; shiftKey: boolean },
  ) => {
    if (item.group === 'quick') applyQuickFilter(item.quickFilter);
    else if (item.group === 'field') selectField(item.field);
    else if (item.group === 'error_code') {
      toggleErrorCode(
        item,
        modifiers.metaKey || modifiers.ctrlKey || modifiers.shiftKey,
      );
    } else commitValue(item.value, true, item.field);
  }, [applyQuickFilter, selectField, toggleErrorCode, commitValue]);

  /* --- reset chips when tab changes (clear tab-specific filters) --- */
  const prevTabRef = useRef(tab);
  React.useEffect(() => {
    if (prevTabRef.current !== tab) {
      prevTabRef.current = tab;
      // Reset phase when switching tabs
      setPhase('idle');
      setActiveField(null);
      setInputValue('');
      setShowDropdown(false);
      setHighlightIdx(-1);
    }
  }, [tab]);

  /* --- render --- */
  return (
    <TrackerFilterBarShell>
        {/* Time range */}
        <div>
          <label style={trackerFilterLabelStyle}>Time Range</label>
          <TimeRangePicker
            value={filter.timeRange ?? '1 HOUR'}
            onChange={v => onFilterChange({ timeRange: v })}
            presets={[...TRACKER_TIME_PRESETS]}
            popoverAlign="left"
          />
        </div>

        {/* Chip search input */}
        <div style={{ flex: 1, minWidth: 260, position: 'relative' }}>
          <label style={trackerFilterLabelStyle}>Filters</label>
          <div
            style={{
              display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 4,
              padding: '4px 8px', minHeight: 32,
              background: 'var(--bg-tertiary)', border: '1px solid var(--border-primary)',
              borderRadius: 6, cursor: 'text',
            }}
            onClick={() => inputRef.current?.focus()}
          >
            {activeQuickFilter && (
              <span style={quickChipStyle}>
                <span aria-hidden="true" style={{ fontSize: 10 }}>⚡</span>
                <span style={{ fontWeight: 600 }}>{activeQuickFilter.label}</span>
                <span
                  role="button"
                  aria-label={`Remove quick filter ${activeQuickFilter.label}`}
                  style={{ ...chipRemoveStyle, color: '#a371f7' }}
                  onClick={e => { e.stopPropagation(); removeQuickFilter(); }}
                >
                  ×
                </span>
              </span>
            )}
            {activeQuickFilter?.key === 'failed'
              && !filter.errorCode?.length
              && activeField?.key !== 'error_code' && (
              <ErrorCodeRefineButton
                onOpen={() => selectField(
                  FILTER_FIELDS.find(field => field.key === 'error_code')!,
                )}
              />
            )}
            {/* Existing chips */}
            {activeChips.map(c => (
              <span key={c.field.key} style={{ ...chipStyle, cursor: 'pointer' }}
                onClick={e => { e.stopPropagation(); editChip(c.field); }}>
                <span style={{ fontWeight: 600, fontSize: 10 }}>{c.field.label}:</span>
                {c.values.map(value => (
                  <span
                    key={value}
                    style={{
                      display: 'inline-flex',
                      alignItems: 'center',
                      gap: 3,
                      padding: '0 4px',
                      borderRadius: 999,
                      background: 'rgba(240,136,62,0.08)',
                    }}
                  >
                    {c.field.labelForValue?.(value) ?? value}
                    <span
                      role="button"
                      aria-label={`Remove ${c.field.label} ${c.field.labelForValue?.(value) ?? value}`}
                      style={chipRemoveStyle}
                      onClick={e => { e.stopPropagation(); removeValue(c.field, value); }}
                    >
                      ×
                    </span>
                  </span>
                ))}
              </span>
            ))}
            {/* Active field label (while entering value) */}
            {phase === 'entering_value' && activeField && valuesOf(activeField.fromProps(props)).length === 0 && (
              <span style={{ ...chipStyle, background: 'rgba(240,136,62,0.06)', borderStyle: 'dashed' }}>
                <span style={{ fontWeight: 600, fontSize: 10 }}>{activeField.label}:</span>
              </span>
            )}
            {/* The actual input */}
            <input
              ref={inputRef}
              value={inputValue}
              onChange={handleInputChange}
              onFocus={handleInputFocus}
              onBlur={handleInputBlur}
              onKeyDown={handleKeyDown}
              placeholder={
                phase === 'entering_value' && activeField
                  ? activeField.multi && valuesOf(activeField.fromProps(props)).length > 0
                    ? `Add another ${activeField.label.toLowerCase()}…`
                    : activeField.placeholder
                  : activeQuickFilter || activeChips.length > 0
                    ? 'Add filter…'
                    : 'Type to filter (database, table…)'
              }
              style={{
                flex: 1, minWidth: 120, border: 'none', outline: 'none',
                background: 'transparent', color: 'var(--text-primary)',
                fontSize: 12, fontFamily: 'inherit', padding: '2px 0',
              }}
            />
          </div>
          {/* Dropdown */}
          {showDropdown && dropdownItems.length > 0 && (
            <div style={dropdownContainerStyle}>
              {dropdownItems.map((item, idx) => {
                const showGroupLabel = item.group !== 'value'
                  && dropdownItems[idx - 1]?.group !== item.group;
                return (
                  <React.Fragment key={item.id}>
                    {showGroupLabel && (
                      <div style={{
                        padding: '8px 10px 4px',
                        color: 'var(--text-muted)',
                        fontSize: 9,
                        fontWeight: 700,
                        letterSpacing: '0.8px',
                        textTransform: 'uppercase',
                      }}>
                        {item.group === 'quick'
                          ? 'Quick filters'
                          : item.group === 'error_code'
                            ? ERROR_CODE_GROUP_LABEL
                            : 'Add a filter'}
                      </div>
                    )}
                    {item.group === 'error_code' ? (
                      <ErrorCodeDropdownRow
                        choice={{
                          code: Number(item.value),
                          label: item.label,
                          selected: item.selected ?? false,
                        }}
                        accentColor="#f0883e"
                        highlighted={idx === highlightIdx}
                        onMouseDown={event => {
                          event.preventDefault();
                          handleDropdownClick(item, event);
                        }}
                        onMouseEnter={() => setHighlightIdx(idx)}
                      />
                    ) : (
                      <div
                        onMouseDown={event => {
                          event.preventDefault();
                          handleDropdownClick(item, event);
                        }}
                        onMouseEnter={() => setHighlightIdx(idx)}
                        style={{
                          ...dropdownItemStyle,
                          background: idx === highlightIdx ? 'var(--bg-secondary)' : 'transparent',
                          fontWeight: item.group === 'value' ? 400 : 500,
                          display: 'flex',
                          alignItems: 'center',
                          gap: 7,
                        }}
                      >
                        <span style={{
                          color: item.group === 'quick' ? '#a371f7' : 'var(--text-muted)',
                          fontSize: 10,
                          width: 11,
                          flex: '0 0 11px',
                        }}>
                          {item.group === 'quick' ? '⚡' : item.group === 'field' ? '⊕' : ''}
                        </span>
                        <span style={{ minWidth: 0 }}>
                          <span>{item.label}</span>
                          {item.group === 'quick' && (
                            <span style={{ marginLeft: 8, color: 'var(--text-muted)', fontWeight: 400, fontSize: 10 }}>
                              {item.quickFilter.description}
                            </span>
                          )}
                        </span>
                      </div>
                    )}
                  </React.Fragment>
                );
              })}
            </div>
          )}
        </div>

        {/* Limit */}
        {showLimit && (
          <TrackerLimitInput
            value={filter.limit}
            onChange={limit => onFilterChange({ limit })}
          />
        )}

        {/* Exclude system databases toggle */}
        {props.onExcludeSystemChange && (
          <label style={trackerScopeOptionStyle}>
            <input
              type="checkbox"
              checked={props.excludeSystemDatabases ?? false}
              onChange={e => props.onExcludeSystemChange!(e.target.checked)}
              style={{ margin: 0 }}
            />
            Hide system
          </label>
        )}

        {/* Hide replica merges toggle */}
        {props.onHideReplicaMergesChange && (
          <label style={trackerScopeOptionStyle}>
            <input
              type="checkbox"
              checked={props.hideReplicaMerges ?? false}
              onChange={e => props.onHideReplicaMergesChange!(e.target.checked)}
              style={{ margin: 0 }}
            />
            Hide replicas
          </label>
        )}

        {/* Refresh */}
        <div style={{ marginLeft: 'auto' }}>
          {onRefresh && (
            <TrackerRefreshButton onRefresh={onRefresh} isLoading={isLoading} />
          )}
        </div>
    </TrackerFilterBarShell>
  );
};

export default MergeFilterBar;
