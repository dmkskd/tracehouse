import { StrictMode, type PropsWithChildren } from 'react';
import { act, renderHook, waitFor } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import { instanceKey, selectInstances, selectLimitInstances, selectPeers, type FlowScope, type FlowSnapshot, type PartFlowService, type StorageGroup } from '@tracehouse/core';
import { usePartFlow } from '../usePartFlow';

const instance = (host: string) => ({ host, database: 'db', table: 't', uuid: host, engine: 'MergeTree' });
const groups: StorageGroup[] = [{ key: 's1', label: 's1', evidence: '', instances: [instance('a'), instance('b')] }, { key: 's2', label: 's2', evidence: '', instances: [instance('c')] }];
const start = new Date('2026-01-01T00:00:00Z');
const snapshot: FlowSnapshot = { start, end: new Date(+start + 3600000), events: [], parts: [], queries: [], metadata: { tables: [], settings: [], metrics: [], merges: [] }, errors: {} };
const wrapper = ({ children }: PropsWithChildren) => <StrictMode>{children}</StrictMode>;

describe('Part flow snapshot loading', () => {
  it('loads all replicas once under StrictMode, projects new scopes locally, and reloads only on refresh/window changes', async () => {
    const loadSnapshot = vi.fn(async () => snapshot);
    const service = { loadSnapshot } as unknown as PartFlowService;
    const hook = renderHook(({ scope, revision, minutes }: { scope: FlowScope; revision: number; minutes: number }) => {
      const instances = selectInstances(groups, scope), peers = selectPeers(groups, instances);
      return usePartFlow(service, groups, instances, peers, selectLimitInstances(scope, instances, peers), minutes, revision);
    }, { initialProps: { scope: { group: 'all', replica: null }, revision: 0, minutes: 60 }, wrapper });
    await waitFor(() => expect(hook.result.current.loading).toBe(false));
    expect(loadSnapshot).toHaveBeenCalledTimes(1);
    expect(loadSnapshot.mock.calls[0][0]).toEqual(groups.flatMap(g => g.instances));
    for (const scope of [{ group: 's1', replica: null }, { group: 's1', replica: null, partition: 'p' }, { group: 's1', replica: instanceKey(groups[0].instances[1]) }, { group: 's2', replica: null }]) {
      await act(async () => hook.rerender({ scope, revision: 0, minutes: 60 }));
      expect(hook.result.current.flow).not.toBeNull();
      expect(loadSnapshot).toHaveBeenCalledTimes(1);
    }
    hook.rerender({ scope: { group: 'all', replica: null }, revision: 1, minutes: 60 });
    await waitFor(() => expect(loadSnapshot).toHaveBeenCalledTimes(2));
    hook.rerender({ scope: { group: 'all', replica: null }, revision: 1, minutes: 15 });
    await waitFor(() => expect(loadSnapshot).toHaveBeenCalledTimes(3));
  });
});
