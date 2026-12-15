import { useEffect, useState } from 'react';
import { ModalWrapper } from '../../components/shared/ModalWrapper';
import { LoadingSpinner } from '../../components/shared/LoadingSpinner';
import type { LoadStep } from './model';

const noop = () => {};
/** Loads faster than this never show the modal. */
const SHOW_AFTER_MS = 800;
const MARKER = { done: ['✓', 'var(--color-success)'], error: ['✕', '#c64c59'], pending: ['·', 'var(--text-muted)'], running: ['', 'var(--color-info)'] } as const;

/** Same look as the startup and Time Travel modals: one row per read, ticked as each returns. */
export function FlowLoading({ title, steps }: { title: string; steps: LoadStep[] }) {
  const [visible, setVisible] = useState(false);
  useEffect(() => { const timer = setTimeout(() => setVisible(true), SHOW_AFTER_MS); return () => clearTimeout(timer); }, []);
  // Running reads show their elapsed seconds, ticking.
  const [now, setNow] = useState(() => performance.now());
  useEffect(() => { const timer = setInterval(() => setNow(performance.now()), 100); return () => clearInterval(timer); }, []);
  if (!visible) return null;
  return <ModalWrapper isOpen onClose={noop} maxWidth={480} height="auto" backdropBackground="rgba(0, 0, 0, 0.45)" backdropBlur={2} ariaLabel={title}>
    <div style={{ padding: '20px 24px' }}>
      <div style={{ fontSize: 14, fontWeight: 600, color: 'var(--text-primary)', marginBottom: 12 }}>{title}</div>
      <ol style={{ listStyle: 'none', margin: 0, padding: 0 }}>
        {steps.map(step => <li key={step.label} style={{ display: 'flex', alignItems: 'baseline', gap: 10, padding: '6px 0', borderTop: '1px solid var(--border-secondary)', opacity: step.state === 'pending' ? 0.55 : 1 }}>
          <span style={{ width: 12, color: MARKER[step.state][1], fontFamily: 'monospace' }}>{step.state === 'running' ? <LoadingSpinner /> : MARKER[step.state][0]}</span>
          <span style={{ flex: 1, minWidth: 0 }}>
            <span style={{ fontSize: 12, color: 'var(--text-primary)' }}>{step.label}</span>
            <span style={{ fontSize: 11, color: 'var(--text-tertiary)', marginLeft: 8 }}>{step.detail}</span>
          </span>
          <span style={{ fontSize: 11, color: 'var(--text-tertiary)', fontFamily: 'monospace' }}>{step.ms !== null ? `${(step.ms / 1000).toFixed(1)}s` : step.state === 'running' && step.startedAt !== undefined ? `${(Math.max(0, now - step.startedAt) / 1000).toFixed(1)}s` : ''}</span>
        </li>)}
      </ol>
    </div>
  </ModalWrapper>;
}
