import React from 'react';
import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { createMemoryRouter, RouterProvider } from 'react-router-dom';
import { expect, it, vi } from 'vitest';
import { MergeTrackerView } from '../MergeTracker';

const services = vi.hoisted(() => ({
  mergeTracker: {
    getActiveMerges: vi.fn().mockResolvedValue([]),
    getMergeHistory: vi.fn().mockResolvedValue([]),
    getMergeHosts: vi.fn().mockResolvedValue(['replica-a', 'replica-b']),
    getMutations: vi.fn().mockResolvedValue([]),
    getMutationHistory: vi.fn().mockResolvedValue([]),
    getBackgroundPoolMetrics: vi.fn().mockResolvedValue(null),
  },
  databaseExplorer: { listDatabases: vi.fn().mockResolvedValue([]) },
}));

vi.mock('../../../providers/ClickHouseProvider', () => ({
  useClickHouseServices: () => services,
}));
vi.mock('../../../stores/connectionStore', () => ({
  useConnectionStore: () => ({
    activeProfileId: 'test',
    profiles: [{ id: 'test', is_connected: true }],
  }),
}));
vi.mock('../../shared/RequiresCapability', () => ({
  useCapabilityCheck: () => ({ available: true, probing: false }),
}));

it('keeps history filters and URL in sync and isolates sort fetches', async () => {
  const router = createMemoryRouter(
    [{ path: '/merges', element: <MergeTrackerView /> }],
    { initialEntries: ['/merges?host=replica-a&part=first'] },
  );
  render(<RouterProvider router={router} />);
  const tracker = services.mergeTracker;
  await waitFor(() => expect(tracker.getMergeHistory).toHaveBeenLastCalledWith(
    expect.objectContaining({ hostname: ['replica-a'], partName: 'first' }),
  ));

  for (const method of Object.values(tracker)) method.mockClear();
  await act(() => router.navigate('/merges?host=replica-b&part=second'));
  expect(tracker.getMergeHistory).toHaveBeenLastCalledWith(
    expect.objectContaining({ hostname: ['replica-b'], partName: 'second' }),
  );

  await act(() => router.navigate(-1));
  expect(tracker.getMergeHistory).toHaveBeenLastCalledWith(
    expect.objectContaining({ hostname: ['replica-a'], partName: 'first' }),
  );

  tracker.getMergeHistory.mockClear();
  fireEvent.click(screen.getByRole('button', { name: 'Duration' }));
  await waitFor(() => expect(tracker.getMergeHistory).toHaveBeenCalledTimes(1));
  expect(tracker.getMergeHistory).toHaveBeenLastCalledWith(
    expect.objectContaining({ sort: { field: 'duration_ms', direction: 'desc' } }),
  );
  expect(tracker.getActiveMerges).not.toHaveBeenCalled();
  expect(tracker.getMutations).not.toHaveBeenCalled();
  expect(tracker.getMutationHistory).not.toHaveBeenCalled();
  expect(tracker.getBackgroundPoolMetrics).not.toHaveBeenCalled();

  fireEvent.click(screen.getByRole('button', { name: 'Filter Category' }));
  const categoryDialog = screen.getByRole('dialog', { name: 'Filter Category' });
  await act(async () => {
    fireEvent.click(within(categoryDialog).getByRole('checkbox', { name: 'Background' }));
  });
  await waitFor(() => expect(tracker.getMergeHistory).toHaveBeenLastCalledWith(
    expect.objectContaining({ category: ['Regular'] }),
  ));
  expect(router.state.location.search).toContain('category=Regular');
  expect(screen.getByRole('button', { name: 'Filter Category: Background' })).toBeInTheDocument();
  await act(async () => {
    fireEvent.click(screen.getByRole('button', { name: 'Remove Category Background' }));
  });
  expect(router.state.location.search).not.toContain('category=');

});
