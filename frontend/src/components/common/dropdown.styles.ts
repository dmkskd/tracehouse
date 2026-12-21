import { css } from '@emotion/css';

/** Dropdown with a trigger and a searchable panel (server, partition pickers); `dd-*` class names. */
export const dropdownStyle = css`
& *, & { box-sizing: border-box; }
& button, & input { font-family: inherit; }
& {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  min-width: 0;
  max-width: 100%;
}

& .dd-dropdown { position: relative; min-width: 0; max-width: 100%; }
& .dd-trigger {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  width: auto;
  max-width: 100%;
  height: 26px;
  padding: 0 9px;
  border: none;
  border-radius: 5px;
  background: var(--bg-primary);
  box-shadow: 0 1px 3px rgba(0, 0, 0, 0.1);
  color: var(--text-primary);
  font-size: 13px;
  cursor: pointer;
}
& .dd-summary { max-width: 170px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
& .dd-panel {
  position: absolute;
  top: calc(100% + 6px);
  left: 0;
  z-index: 60;
  width: min(360px, calc(100vw - 48px));
  max-width: calc(100vw - 48px);
  padding: 8px;
  border: 1px solid var(--border-primary);
  border-radius: 8px;
  background: var(--bg-secondary);
  color: var(--text-primary);
  box-shadow: 0 6px 20px rgba(0, 0, 0, 0.2);
}
& .dd-search {
  width: 100%;
  padding: 8px;
  border: 1px solid var(--border-primary);
  border-radius: 5px;
  background: var(--bg-primary);
  color: var(--text-primary);
  font-size: 12px;
}
& .dd-all { width: 100%; text-align: left; padding: 10px 6px; font-size: 12px; cursor: pointer; }
& .dd-all[aria-pressed="true"] { color: var(--accent-blue); }
& .dd-options { max-height: 260px; overflow-y: auto; scrollbar-gutter: stable; padding-right: 8px; border-top: 1px solid var(--border-primary); }
& .dd-option { display: flex; align-items: center; gap: 8px; padding: 6px; font-size: 12px; }
& .dd-option:hover { background: var(--bg-tertiary); }
& .dd-option label { display: flex; align-items: center; gap: 8px; flex: 1; min-width: 0; cursor: pointer; }
& .dd-option label span { overflow-wrap: anywhere; }
& .dd-option input { flex-shrink: 0; }
& .dd-only { flex: 0 0 auto; min-width: 40px; padding: 4px 8px; white-space: nowrap; color: var(--accent-blue); font-size: 11px; cursor: pointer; }
& .dd-empty { padding: 12px 6px; color: var(--text-muted); font-size: 12px; }
`;

/** Compact trigger for one-row toolbars, the height of compact segments. */
export const compactDropdownStyle = css`
& .dd-trigger { height: 22px; gap: 8px; font-size: 11.5px; }
`;
