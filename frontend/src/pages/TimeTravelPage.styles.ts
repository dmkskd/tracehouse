import { css } from '@emotion/css';

export const headerStyle = css`
& { container-type: inline-size; }
/* Header selects show no focus outline. */
& .tracehouse-compact-native-select:focus-visible { outline: none; }
& .tt-title-row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px 12px;
  margin-bottom: 10px;
}
& .tt-summary {
  display: flex;
  align-items: center;
  min-width: 0;
  max-width: 100%;
}
& .tt-toolbar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 8px 12px;
}
& .tt-toolbar > .tt-server-controls { min-height: 42px; }
/* Range controls: one card styled like the server controls (TimeTravelControls.styles.ts) */
& .tt-range-controls {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 4px;
  min-height: 42px;
  margin-left: auto;
  padding: 3px;
  border: 1px solid var(--border-primary);
  border-radius: 8px;
  background: var(--bg-card);
  box-sizing: border-box;
}
& .tt-range-divider {
  width: 1px;
  height: 20px;
  margin: 0 4px;
  flex-shrink: 0;
  background: var(--border-primary);
}
& .tt-range-controls .tt-range-item {
  display: flex;
  align-items: center;
  gap: 2px;
}
& .tt-range-controls .tracehouse-compact-select-label,
& .tt-range-controls .filters-button .filters-label {
  padding: 0 6px 0 8px;
  border: none;
  color: var(--text-muted);
  font-size: 13px;
}
/* Values render as raised chips, like the active server segment */
& .tt-range-controls .tracehouse-compact-native-select,
& .tt-range-controls .filters-button .filters-value {
  height: 26px;
  min-height: 26px;
  border-radius: 5px;
  background-color: var(--bg-primary);
  box-shadow: 0 1px 3px rgba(0, 0, 0, 0.1);
  color: var(--text-primary);
  font-size: 13px;
}
& .tt-range-controls .filters-button {
  height: 26px;
  gap: 2px;
  padding: 0;
  border: none;
  background: transparent;
  font-size: 13px;
  overflow: visible;
}
& .tt-range-controls .filters-button .filters-value {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 0 9px;
}
& .tt-range-controls .filters-button .filters-caret { display: none; }
& .tt-range-controls .filters-button .filters-value::after {
  content: '▾';
  color: var(--text-muted);
  font-size: 10px;
}
& .tt-range-controls .tt-range-edit {
  height: 26px;
  padding: 0 6px;
  border: none;
  background: transparent;
  color: var(--text-muted);
  font-size: 13px;
  cursor: pointer;
}
& .tt-live-dot {
  display: inline-block;
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: #3fb950;
}
& .tt-go-live {
  display: flex;
  align-items: center;
  gap: 6px;
  height: 26px;
  padding: 0 10px;
  border: none;
  border-radius: 5px;
  background: rgba(63, 185, 80, 0.15);
  color: #3fb950;
  font-family: inherit;
  font-size: 13px;
  font-weight: 500;
  cursor: pointer;
}
& .tt-refresh { display: flex; align-items: center; gap: 2px; }
& .tt-refresh button {
  display: flex;
  align-items: center;
  gap: 6px;
  height: 26px;
  padding: 0 10px;
  border: none;
  border-radius: 5px;
  background: transparent;
  color: var(--text-primary);
  font-family: inherit;
  font-size: 13px;
  font-weight: 500;
  cursor: pointer;
}
& .tt-refresh button:disabled { opacity: 0.5; cursor: default; }
& .tt-refresh .tt-auto { color: var(--text-muted); }
& .tt-refresh .tt-auto[aria-pressed="true"] {
  background: var(--bg-primary);
  box-shadow: 0 1px 3px rgba(0, 0, 0, 0.1);
  color: #3fb950;
}
@container (max-width: 1050px) {
  & .tt-summary { width: 100%; }
  & .tt-summary > [role="group"] { flex: 1; }
}
`;
