import React, { useEffect, useRef, useState } from 'react';
import {
  columnFilterSummary,
  type ChoiceColumnFilter,
  type ColumnFilterSpec,
  type TypedColumnFilter,
} from '../../utils/columnFilterSpecs';

const COMMIT_DELAY_MS = 300;
const ACTIVE_COLOR = '#58a6ff';

const fieldStyle = (invalid: boolean): React.CSSProperties => ({
  boxSizing: 'border-box',
  width: '100%',
  height: 26,
  padding: '2px 7px',
  fontSize: 12,
  fontFamily: 'monospace',
  color: 'var(--text-primary)',
  background: 'var(--bg-primary)',
  border: `1px solid ${invalid ? '#f85149' : 'var(--border-primary)'}`,
  borderRadius: 4,
});

const smallText: React.CSSProperties = { fontSize: 10, color: 'var(--text-muted)', lineHeight: 1.4 };

/**
 * Filter icon for a table column header. Opens a panel with the column's
 * filter (typed text or tick boxes, from a ColumnFilterSpec); blue while the
 * column has a filter. Works with any table's filter state type F.
 */
export function ColumnFilterButton<F>({ label, spec, filter, onFilterChange }: {
  label: string;
  spec: ColumnFilterSpec<F>;
  filter: F;
  onFilterChange: (patch: Partial<F>) => void;
}) {
  const [anchor, setAnchor] = useState<DOMRect | null>(null);
  const buttonRef = useRef<HTMLButtonElement>(null);
  const panelRef = useRef<HTMLDivElement>(null);
  const summary = columnFilterSummary(spec, filter);
  const active = summary !== '';

  useEffect(() => {
    if (!anchor) return;
    const close = (event: MouseEvent) => {
      const target = event.target as Node;
      if (!panelRef.current?.contains(target) && !buttonRef.current?.contains(target)) setAnchor(null);
    };
    const escape = (event: KeyboardEvent) => { if (event.key === 'Escape') setAnchor(null); };
    // The panel is placed once from the button; close it when the page moves.
    const reposition = (event: Event) => {
      if (!panelRef.current?.contains(event.target as Node)) setAnchor(null);
    };
    document.addEventListener('mousedown', close);
    document.addEventListener('keydown', escape);
    window.addEventListener('resize', reposition);
    window.addEventListener('scroll', reposition, true);
    return () => {
      document.removeEventListener('mousedown', close);
      document.removeEventListener('keydown', escape);
      window.removeEventListener('resize', reposition);
      window.removeEventListener('scroll', reposition, true);
    };
  }, [anchor]);

  const clear = () => {
    onFilterChange(spec.type === 'typed'
      ? clearedTyped(spec)
      : { ...spec.select([]), ...spec.group?.filter.select([]) });
    setAnchor(null);
  };

  return (
    <>
      <button
        ref={buttonRef}
        type="button"
        aria-label={active ? `Filter ${label}: ${summary}` : `Filter ${label}`}
        aria-expanded={anchor != null}
        title={active ? `Filter: ${summary}` : `Filter ${label}`}
        onClick={event => {
          event.stopPropagation();
          setAnchor(anchor ? null : event.currentTarget.getBoundingClientRect());
        }}
        style={{
          display: 'inline-flex', alignItems: 'center', justifyContent: 'center',
          width: 14, height: 14, marginLeft: 2, padding: 0, verticalAlign: 'middle',
          border: 'none', borderRadius: 3, cursor: 'pointer',
          background: active ? 'rgba(88,166,255,0.18)' : 'transparent',
          color: active ? ACTIVE_COLOR : 'var(--text-muted)',
        }}
      >
        <svg width="9" height="9" viewBox="0 0 9 9" aria-hidden="true">
          <path d="M0.5 2 H8.5 M2 4.5 H7 M3.5 7 H5.5" fill="none" stroke="currentColor" strokeWidth={active ? 1.4 : 1.1} strokeLinecap="round" />
        </svg>
      </button>
      {anchor && (
        <div
          ref={panelRef}
          role="dialog"
          aria-label={`Filter ${label}`}
          onClick={event => event.stopPropagation()}
          style={{
            position: 'fixed',
            top: anchor.bottom + 6,
            left: Math.max(8, Math.min(anchor.left - 8, window.innerWidth - 248)),
            zIndex: 50,
            width: 240,
            boxSizing: 'border-box',
            padding: 10,
            display: 'flex',
            flexDirection: 'column',
            gap: 6,
            background: 'var(--bg-secondary)',
            border: '1px solid var(--border-primary)',
            borderRadius: 6,
            boxShadow: '0 10px 30px rgba(0,0,0,0.25)',
            textAlign: 'left',
            fontWeight: 400,
            textTransform: 'none',
            letterSpacing: 'normal',
            whiteSpace: 'normal',
            cursor: 'default',
          }}
        >
          {spec.type === 'choice' ? (
            <>
              <ChoiceField label={label} spec={spec} filter={filter} onFilterChange={onFilterChange} />
              {spec.group && (
                <>
                  <span style={{ ...smallText, borderTop: '1px solid var(--border-primary)', paddingTop: 6, textTransform: 'uppercase', letterSpacing: '0.5px' }}>
                    {spec.group.label}
                  </span>
                  <ChoiceField label={spec.group.label} spec={spec.group.filter} filter={filter} onFilterChange={onFilterChange} />
                </>
              )}
            </>
          ) : (
            <TypedField label={label} spec={spec} filter={filter} onFilterChange={onFilterChange} onDone={() => setAnchor(null)} />
          )}
          {spec.note && <span style={smallText}>{spec.note}</span>}
          <div style={{ display: 'flex', justifyContent: 'space-between', gap: 8, ...smallText }}>
            <span>{spec.hint}</span>
            {active && (
              <button
                type="button"
                onClick={clear}
                style={{ padding: 0, border: 'none', background: 'none', color: ACTIVE_COLOR, fontSize: 10, cursor: 'pointer', flexShrink: 0 }}
              >
                Clear
              </button>
            )}
          </div>
        </div>
      )}
    </>
  );
}

function clearedTyped<F>(spec: TypedColumnFilter<F>): Partial<F> {
  const cleared = spec.parse('');
  return cleared.ok ? cleared.patch : {};
}

function TypedField<F>({ label, spec, filter, onFilterChange, onDone }: {
  label: string;
  spec: TypedColumnFilter<F>;
  filter: F;
  onFilterChange: (patch: Partial<F>) => void;
  onDone: () => void;
}) {
  const current = spec.text(filter);
  const [text, setText] = useState(current);
  // The stored value this field last saw or applied. A different `current`
  // means the filter changed elsewhere (filter bar, URL): show that instead.
  const [known, setKnown] = useState(current);
  if (current !== known) {
    setKnown(current);
    setText(current);
  }
  const update = spec.parse(text);

  // Latest values for the timer and the unmount handler.
  const latest = useRef({ update, current, filter, onFilterChange });
  useEffect(() => { latest.current = { update, current, filter, onFilterChange }; });

  /** Apply the typed text if valid and different; returns the stored form, or null. */
  const apply = (): string | null => {
    const { update: pending, current: stored, filter: state, onFilterChange: change } = latest.current;
    if (!pending.ok) return null;
    const next = spec.text({ ...state, ...pending.patch });
    if (next !== stored) change(pending.patch);
    return next;
  };

  // Apply while typing, after a short pause.
  useEffect(() => {
    const timer = setTimeout(() => {
      const next = apply();
      if (next != null) setKnown(next);
    }, COMMIT_DELAY_MS);
    return () => clearTimeout(timer);
  // apply reads the latest values through the ref; only new text restarts the pause.
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [text]);

  // Closing the panel (click outside, scroll, Esc) applies what was typed.
  // eslint-disable-next-line react-hooks/exhaustive-deps
  useEffect(() => () => { apply(); }, []);

  return (
    <>
      <input
        type="text"
        autoFocus
        aria-label={`Filter ${label}`}
        aria-invalid={!update.ok}
        placeholder={spec.placeholder}
        value={text}
        onChange={event => setText(event.target.value)}
        onKeyDown={event => {
          if (event.key !== 'Enter') return;
          if (apply() != null) onDone();
        }}
        style={fieldStyle(!update.ok)}
      />
      {!update.ok && <span style={{ fontSize: 10, color: '#f85149' }}>{update.error}</span>}
    </>
  );
}

function ChoiceField<F>({ label, spec, filter, onFilterChange }: {
  label: string;
  spec: ChoiceColumnFilter<F>;
  filter: F;
  onFilterChange: (patch: Partial<F>) => void;
}) {
  const [loaded, setLoaded] = useState<{ values: string[]; error?: string } | null>(null);
  useEffect(() => {
    if (spec.options || !spec.loadOptions) return;
    let cancelled = false;
    spec.loadOptions()
      .then(values => { if (!cancelled) setLoaded({ values }); })
      .catch((error: unknown) => {
        if (cancelled) return;
        console.error('[ColumnFilterButton] Failed to load filter values', error);
        setLoaded({ values: [], error: error instanceof Error ? error.message : String(error) });
      });
    return () => { cancelled = true; };
  }, [spec]);

  const selected = spec.selected(filter);
  const options = spec.options ?? loaded?.values ?? [];
  // Keep values set elsewhere (URL, filter bar) visible even if the list no longer has them.
  const values = [...selected.filter(value => !options.includes(value)), ...options];
  const toggle = (value: string, checked: boolean) => onFilterChange(spec.select(
    checked ? [...selected, value] : selected.filter(other => other !== value),
  ));

  let status: string | null = null;
  if (values.length === 0) {
    if (!spec.options && spec.loadOptions && loaded == null) status = 'Loading…';
    else if (loaded?.error) status = `Could not load values: ${loaded.error}`;
    else status = 'No values to choose from';
  }

  return (
    <div role="group" aria-label={`Filter ${label}`} style={{ display: 'flex', flexDirection: 'column', maxHeight: 220, overflowY: 'auto' }}>
      {status && <span style={{ ...smallText, fontSize: 11, color: loaded?.error ? '#f85149' : 'var(--text-muted)' }}>{status}</span>}
      {values.map(value => (
        <label key={value} style={{ display: 'flex', alignItems: 'center', gap: 7, minHeight: 24, fontSize: 12, color: 'var(--text-primary)', cursor: 'pointer' }}>
          <input type="checkbox" checked={selected.includes(value)} onChange={event => toggle(value, event.target.checked)} style={{ margin: 0 }} />
          {spec.labelForValue?.(value) ?? value}
        </label>
      ))}
    </div>
  );
}
