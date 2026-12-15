import { act, renderHook, waitFor } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import type { IClickHouseAdapter } from '@tracehouse/core';
import { usePartLifecycle } from './usePartLifecycle';

const scope = { host: 'ch-01', database: 'app', table: 'events', uuid: '00000000-0000-0000-0000-000000000001', engine: 'MergeTree' };
describe('part lifecycle independent data sources', () => {
  it('does not request current parts, running work or current mutations for a historical interval', async () => {
    const query = vi.fn().mockResolvedValue([]);
    const adapter = { executeQuery: query } as IClickHouseAdapter;
    const { result } = renderHook(() => usePartLifecycle(adapter, scope, '', 60, Date.parse('2026-12-12T10:00:00Z'), 0));
    await waitFor(() => expect(result.current.data).not.toBeNull());
    expect(query.mock.calls.some(([sql]) => sql.includes(':currentParts') || sql.includes(':running') || sql.includes(':mutations'))).toBe(false);
    expect(result.current.data?.current).toBeNull();
    expect(result.current.data?.operations).toEqual([]);
  });
  it('keeps unavailable logs distinct from observed zero and retains current parts', async () => {
    const query = vi.fn().mockImplementation(async (sql: string) => {
      if (sql.includes(':operations')) throw new Error('part_log access denied');
      if (sql.includes(':currentParts')) return [{ bucket: 0, parts: 4, bytes: 10, rows: 8 }];
      return [];
    });
    const adapter = { executeQuery: query } as IClickHouseAdapter;
    const { result } = renderHook(() => usePartLifecycle(adapter, scope, '', 60, null, 0));
    await waitFor(() => expect(result.current.data).not.toBeNull());
    expect(result.current.data?.current?.[0].parts).toBe(4);
    expect(result.current.data?.operations).toBeNull();
    expect(result.current.data?.errors['Part log']).toContain('access denied');
  });
  it('ignores an old response after the scope changes', async () => {
    let finish: ((value: never[]) => void) | undefined;
    const old = new Promise<never[]>(resolve => { finish = resolve; });
    const query = vi.fn().mockImplementation((sql: string) => sql.includes("table = 'events'") ? old : Promise.resolve([]));
    const adapter = { executeQuery: query } as IClickHouseAdapter;
    const other = { ...scope, table: 'other' };
    const { result, rerender } = renderHook(({ selected }) => usePartLifecycle(adapter, selected, '', 60, null, 0), { initialProps: { selected: scope } });
    rerender({ selected: other });
    await waitFor(() => expect(result.current.data).not.toBeNull());
    const latest = result.current.data;
    await act(async () => { finish?.([]); });
    expect(result.current.data).toBe(latest);
  });
});
