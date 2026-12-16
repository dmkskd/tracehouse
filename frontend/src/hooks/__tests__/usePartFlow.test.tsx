import { act, renderHook, waitFor } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import { emptyFlow, selectInstances, selectLimitInstances, selectPeers, type FlowRequest, type FlowScope, type PartFlowService, type StorageGroup } from '@tracehouse/core';
import { usePartFlow } from '../usePartFlow';

const instance = (host: string) => ({ host, database: 'db', table: 't', uuid: host, engine: 'MergeTree' });
const groups: StorageGroup[] = [{ key: 's1', label: 's1', evidence: '', instances: [instance('a'), instance('b')] }, { key: 's2', label: 's2', evidence: '', instances: [instance('c')] }];

describe('Part flow loading', () => {
  it('loads the scope on screen and never shows the result of an earlier scope', async () => {
    const pending = new Map<string, (hosts: string) => void>();
    const loadFlow = vi.fn((request: FlowRequest) => new Promise<{ start: Date; end: Date; data: ReturnType<typeof emptyFlow> }>(resolve => {
      const hosts = request.instances.map(i => i.host).join(',');
      pending.set(hosts, () => resolve({ start: new Date(0), end: new Date(0), data: emptyFlow({ hosts }) }));
    }));
    const service = { loadFlow } as unknown as PartFlowService;
    const hook = renderHook(({ scope, revision }: { scope: FlowScope; revision: number }) => {
      const instances = selectInstances(groups, scope), peers = selectPeers(groups, instances);
      return usePartFlow(service, instances, peers, selectLimitInstances(scope, instances, peers), 60, revision, false);
    }, { initialProps: { scope: { group: 'all', replica: null }, revision: 0 } });
    expect(loadFlow.mock.calls[0][0].instances.map(i => i.host)).toEqual(['a', 'c']);

    hook.rerender({ scope: { group: 's2', replica: null }, revision: 0 });
    expect(loadFlow.mock.calls.at(-1)![0].instances.map(i => i.host)).toEqual(['c']);
    // The all-shards response arrives after the scope changed: it is dropped.
    await act(async () => pending.get('a,c')!(''));
    expect(hook.result.current.flow).toBeNull();
    await act(async () => pending.get('c')!(''));
    await waitFor(() => expect(hook.result.current.flow?.data.errors).toEqual({ hosts: 'c' }));

    const calls = loadFlow.mock.calls.length;
    hook.rerender({ scope: { group: 's2', replica: null }, revision: 1 });
    expect(loadFlow).toHaveBeenCalledTimes(calls + 1);
    expect(hook.result.current.loading).toBe(true);
  });
});
