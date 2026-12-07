import { fireEvent, render, screen } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import type { QueryHistoryItem } from '../../../stores/queryStore';
import { useUserPreferenceStore } from '../../../stores/userPreferenceStore';
import { QueryHoverPreview } from '../QueryHoverPreview';

afterEach(() => {
  useUserPreferenceStore.setState({ queryPreviewSectionOrder: [] });
  vi.unstubAllGlobals();
});

const query: QueryHistoryItem = {
  query_id: 'abcdef0123456789',
  query_type: 'QueryFinish',
  query_kind: 'Select',
  query_start_time: '2026-12-07T00:00:00.000Z',
  query_duration_ms: 2500,
  read_rows: 100,
  read_bytes: 800,
  result_rows: 1,
  result_bytes: 8,
  memory_usage: 10,
  query: 'SELECT count() FROM t',
  exception: null,
  user: 'default',
  client_hostname: '',
  type: 'success',
  efficiency_score: null,
  hostname: 'node-1',
  tables: ['default.t'],
};

const cardTitles = () => screen.getAllByRole('button', { expanded: true }).map(button => button.textContent);

it('moves a card with the keyboard on its drag handle and saves the order', () => {
  const storage = new Map<string, string>();
  vi.stubGlobal('localStorage', {
    getItem: (key: string) => storage.get(key) ?? null,
    setItem: (key: string, value: string) => storage.set(key, value),
  });
  render(<QueryHoverPreview query={query} />);
  expect(cardTitles().slice(0, 2)).toEqual(['Query Summary', 'Resources']);

  fireEvent.keyDown(screen.getByRole('button', { name: /Move Query summary/ }), { key: 'ArrowDown' });

  expect(cardTitles().slice(0, 2)).toEqual(['Resources', 'Query Summary']);
  expect(useUserPreferenceStore.getState().queryPreviewSectionOrder.slice(0, 2)).toEqual(['resources', 'summary']);
});
