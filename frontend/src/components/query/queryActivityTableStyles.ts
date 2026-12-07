import type React from 'react';

/** Cell styles shared by the query list table and its column cells. */
export const thStyle: React.CSSProperties = {
  boxSizing: 'border-box',
  padding: '8px 8px',
  textAlign: 'left',
  fontSize: 10,
  fontWeight: 500,
  color: 'var(--text-muted)',
  borderBottom: '1px solid var(--border-primary)',
  textTransform: 'uppercase',
  letterSpacing: '0.5px',
  whiteSpace: 'nowrap',
};

export const tdStyle: React.CSSProperties = {
  boxSizing: 'border-box',
  padding: '8px 8px',
  fontSize: 12,
  color: 'var(--text-secondary)',
  borderBottom: '1px solid var(--border-primary)',
};
