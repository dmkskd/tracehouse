import React, { useState } from 'react';
import { fireEvent, render, screen, within } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import type { MergeHistoryRecord, MergeHistorySort } from '../../../stores/mergeStore';
import { MergeActivityColumnsMenu, MergeActivityTable } from '../MergeActivityTable';
import { buildMergeActivityRecords } from '../merge-activity-model';

afterEach(() => vi.unstubAllGlobals());

const failed = (duration: number): MergeHistoryRecord => ({
  event_time: '2026-11-06T18:04:59.000Z',
  event_type: 'MergeParts',
  database: 'default',
  table: 'events',
  hostname: 'node-1',
  part_name: 'all_1_2_1',
  partition_id: 'all',
  rows: 0,
  size_in_bytes: 0,
  duration_ms: duration,
  merge_reason: 'Regular',
  source_part_names: ['p1', 'p2'],
  bytes_uncompressed: 0,
  read_bytes: 0,
  read_rows: 0,
  peak_memory_usage: 0,
  size_diff: 0,
  size_diff_pct: 0,
  rows_diff: 0,
  error: 241,
});

it('keeps repeated failures sorted through successive duration and time sort changes', () => {
  // Retries of the same part can finish within the same timestamp second.
  const history = [81, 5, 134, 8250, 951, 14, 5].map((duration, index) => ({
    ...failed(duration),
    part_name: `all_${index % 3}_2_1`,
  }));
  const activity = buildMergeActivityRecords([], history);
  expect(new Set(activity.map(record => record.activityKey)).size).toBe(history.length);
  function Table() {
    const [sort, setSort] = useState<MergeHistorySort>({ field: 'event_time', direction: 'desc' });
    return <MergeActivityTable activity={activity} sort={sort} onSortChange={setSort}
      isLoading={false} filter={{ limit: 100 }} onFilterChange={() => {}}
      availableHosts={[]} historyMemoryAvailable onSelectLive={() => {}} onSelectHistory={() => {}} />;
  }
  render(<Table />);
  const durations = () => screen.getAllByRole('row').slice(1)
    .map(row => within(row).getAllByRole('cell')[7].textContent);

  for (let repeat = 0; repeat < 3; repeat++) {
    fireEvent.click(screen.getByRole('button', { name: 'Duration' }));
    expect(durations()).toEqual(['8.25s', '951ms', '134ms', '81ms', '14ms', '5ms', '5ms']);
    fireEvent.click(screen.getByRole('button', { name: 'Duration' }));
    expect(durations()).toEqual(['5ms', '5ms', '14ms', '81ms', '134ms', '951ms', '8.25s']);
    fireEvent.click(screen.getByRole('button', { name: 'Started' }));
    expect(durations()).toEqual(['5ms', '5ms', '14ms', '81ms', '134ms', '951ms', '8.25s']);
    fireEvent.click(screen.getByRole('button', { name: 'Started' }));
    expect(durations()).toEqual(['8.25s', '951ms', '134ms', '81ms', '14ms', '5ms', '5ms']);
  }
});

it('keeps filter controls available when the result is empty and applies column preferences', () => {
  const storage = new Map<string, string>();
  vi.stubGlobal('localStorage', {
    getItem: (key: string) => storage.get(key) ?? null,
    setItem: (key: string, value: string) => storage.set(key, value),
  });
  const onFilterChange = vi.fn();
  const onSortChange = vi.fn();
  render(
    <>
      <MergeActivityColumnsMenu />
      <MergeActivityTable
        activity={[]}
        sort={{ field: 'event_time', direction: 'desc' }}
        onSortChange={onSortChange}
        isLoading={false}
        filter={{ limit: 100 }}
        onFilterChange={onFilterChange}
        availableHosts={['node-a', 'node-b']}
        historyMemoryAvailable
        onSelectLive={() => {}}
        onSelectHistory={() => {}}
      />
    </>,
  );

  fireEvent.click(screen.getByRole('button', { name: 'Filter Host' }));
  const hostFilter = screen.getByRole('dialog', { name: 'Filter Host' });
  fireEvent.click(within(hostFilter).getByRole('checkbox', { name: 'node-b' }));
  expect(onFilterChange).toHaveBeenCalledWith({ hostname: ['node-b'] });
  expect(onSortChange).not.toHaveBeenCalled();

  fireEvent.click(screen.getByRole('button', { name: /Columns/ }));
  const columns = screen.getByRole('dialog', { name: 'Merge activity columns' });
  fireEvent.click(within(columns).getByRole('checkbox', { name: 'Progress' }));
  expect(screen.queryByRole('columnheader', { name: 'Progress' })).not.toBeInTheDocument();
  expect([...storage.values()].some(value => value.includes('"mergeActivityHiddenColumns":["progress"]'))).toBe(true);

  fireEvent.keyDown(within(columns).getByRole('button', { name: /Move Host/ }), { key: 'ArrowUp' });
  const headers = screen.getAllByRole('columnheader').map(header => header.textContent?.trim());
  expect(headers.findIndex(label => label?.startsWith('Host'))).toBeLessThan(
    headers.findIndex(label => label?.startsWith('Table')),
  );
  fireEvent.click(within(columns).getByRole('button', { name: 'Reset' }));
  expect(screen.getByRole('columnheader', { name: 'Progress' })).toBeInTheDocument();
});
