import { describe, expect, it } from 'vitest';
import { filterByArenaHosts, summarizeArenaHostResources } from '../arena-host-filter.js';

const rows = [
  { hostname: 'a', cpuPct: 10, rss: 2, ram: 10 },
  { hostname: 'b', cpuPct: 30, rss: 6, ram: 10 },
  { hostname: 'c', cpuPct: 50, rss: 1, ram: 20 },
];

describe('arena host filter', () => {
  it('keeps operations on selected hosts and host-less ones', () => {
    const ops = [{ id: 1, hostname: 'a' }, { id: 2, hostname: 'b' }, { id: 3 }];
    expect(filterByArenaHosts(ops, []).map(o => o.id)).toEqual([1, 2, 3]);
    expect(filterByArenaHosts(ops, ['b']).map(o => o.id)).toEqual([2, 3]);
  });

  it('rolls up CPU as the host mean and memory as summed RSS over summed RAM', () => {
    expect(summarizeArenaHostResources(rows, ['a', 'b'])).toEqual({ cpuPct: 20, memoryPct: 40 });
    expect(summarizeArenaHostResources(rows, [])).toEqual({ cpuPct: 30, memoryPct: 22.5 });
    expect(summarizeArenaHostResources(rows, ['gone'])).toBeNull();
    expect(summarizeArenaHostResources(rows, ['a', 'gone'])).toBeNull();
    expect(summarizeArenaHostResources([], ['a'])).toBeNull();
  });
});
