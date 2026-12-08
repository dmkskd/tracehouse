/**
 * Server picker for the Overview resource arena.
 *
 * An empty selection means all servers. Operations without a hostname
 * (single-node servers) are kept, since they cannot belong to another host.
 */

import type { HostResourceUsage, RecentActivity } from '../types/overview.js';

function inSelection(hostname: string | undefined, selected: ReadonlySet<string>): boolean {
  return selected.size === 0 || !hostname || selected.has(hostname);
}

export function filterByArenaHosts<T extends { hostname?: string }>(
  items: readonly T[], selectedHosts: readonly string[],
): T[] {
  const selected = new Set(selectedHosts);
  return selected.size === 0 ? [...items] : items.filter(item => inSelection(item.hostname, selected));
}

export function filterActivityByArenaHosts(
  activity: RecentActivity | null | undefined, selectedHosts: readonly string[],
): RecentActivity | null | undefined {
  if (!activity || selectedHosts.length === 0) return activity;
  return {
    queries: filterByArenaHosts(activity.queries, selectedHosts),
    merges: filterByArenaHosts(activity.merges, selectedHosts),
  };
}

/**
 * CPU and memory of the selected servers, rolled up the same way as the
 * cluster total: CPU is the mean of per-host percentages, memory is summed
 * RSS over summed RAM. Returns null when any selected host has no row, so a
 * partial roll-up is not shown as the selection's value.
 */
export function summarizeArenaHostResources(
  rows: readonly HostResourceUsage[], selectedHosts: readonly string[],
): { cpuPct: number; memoryPct: number } | null {
  const selected = new Set(selectedHosts);
  const picked = rows.filter(row => selected.size === 0 || selected.has(row.hostname));
  if (picked.length === 0) return null;
  if (selected.size > 0 && new Set(picked.map(row => row.hostname)).size < selected.size) return null;
  const cpuPct = picked.reduce((sum, row) => sum + row.cpuPct, 0) / picked.length;
  const rss = picked.reduce((sum, row) => sum + row.rss, 0);
  const ram = picked.reduce((sum, row) => sum + row.ram, 0);
  return { cpuPct, memoryPct: ram > 0 ? (rss / ram) * 100 : 0 };
}
