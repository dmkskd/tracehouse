import { useEffect, useRef, useState, type ReactNode } from 'react';
import { css } from '@emotion/css';

const styles = css`
  position: relative;
  /* A class, so a host page's general button padding cannot squeeze the icon out. */
  .info-button { display: inline-flex; align-items: center; justify-content: center; box-sizing: border-box; width: 26px; height: 26px; padding: 4px; border: 0; border-radius: 5px; background: transparent; color: var(--text-secondary); cursor: pointer; }
  .info-button:hover, .info-button[aria-expanded="true"] { background: var(--bg-tertiary); color: var(--text-primary); }
  .info-panel { position: absolute; top: calc(100% + 6px); right: 0; z-index: 80; width: min(360px, calc(100vw - 64px)); padding: 12px; border: 1px solid var(--border-primary); border-radius: 6px; background: var(--bg-tertiary); color: var(--text-primary); box-shadow: 0 6px 20px rgba(0,0,0,.18); font-size: 12px; line-height: 1.5; white-space: normal; }
  /* Covers the gap above the panel, so the pointer moving from the button to the panel keeps it open. */
  .info-panel::before { content: ''; position: absolute; left: 0; right: 0; top: -7px; height: 7px; }
  &[data-align=left] .info-panel { right: auto; left: 0; }
  strong { font-weight: 600; }
  ul { margin: 6px 0 0; padding-left: 18px; }
  li + li { margin-top: 5px; }
`;

/** The (?) mark of help: a circled question mark in the text colour. */
export function HelpGlyph({ size = 14 }: { size?: number }) {
  return <svg width={size} height={size} viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.75" strokeLinecap="round" aria-hidden="true" style={{ flexShrink: 0, verticalAlign: 'middle' }}>
    <circle cx="12" cy="12" r="9" /><path d="M9.5 9.5a2.5 2.5 0 1 1 3.5 2.3c-.6.3-1 .9-1 1.6v.6" /><circle cx="12" cy="17" r=".9" fill="currentColor" stroke="none" />
  </svg>;
}

/** Help behind a (?) button. Opens on pointer hover and keyboard focus; a click keeps it open until a click outside or Escape.
 * Nonmodal: pointer dismissal and Escape never dismiss the enclosing modal. The panel opens toward the page: `align="left"` when the button sits at the left. */
export function InfoPopover({ id, label, align = 'right', children }: {
  id: string; label: string; align?: 'left' | 'right'; children: ReactNode;
}) {
  const [open, setOpen] = useState(false);
  const [hover, setHover] = useState(false);
  const shown = open || hover;
  const root = useRef<HTMLDivElement>(null);
  const button = useRef<HTMLButtonElement>(null);
  useEffect(() => {
    if (!shown) return;
    const closeOutside = (event: PointerEvent) => {
      if (!root.current?.contains(event.target as Node)) { setOpen(false); setHover(false); }
    };
    const escape = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return;
      event.preventDefault(); event.stopPropagation();
      // Focus first: the focus handler opens the panel, and the later updates close it.
      button.current?.focus(); setOpen(false); setHover(false);
    };
    document.addEventListener('pointerdown', closeOutside);
    document.addEventListener('keydown', escape, true);
    return () => {
      document.removeEventListener('pointerdown', closeOutside);
      document.removeEventListener('keydown', escape, true);
    };
  }, [shown]);
  return <div className={styles} ref={root} data-align={align}
    onPointerEnter={event => { if (event.pointerType === 'mouse') setHover(true); }}
    onPointerLeave={event => { if (event.pointerType === 'mouse') setHover(false); }}
    onFocus={() => setHover(true)}
    onBlur={event => { if (!root.current?.contains(event.relatedTarget as Node | null)) setHover(false); }}>
    <button ref={button} type="button" className="info-button" aria-label={label} aria-expanded={shown} aria-controls={id} onClick={() => setOpen(value => !value)}>
      <HelpGlyph size={16} />
    </button>
    <div id={id} className="info-panel" hidden={!shown}>{children}</div>
  </div>;
}
