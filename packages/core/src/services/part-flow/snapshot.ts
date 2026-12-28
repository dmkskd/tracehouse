import type { FlowData, FlowInstance, HostLoad, Limits, PartFlowRow as Row, PartFlowScope, PartitionOption, PoolMinute, StorageGroup, Transition } from '../../types/part-flow.js';
import { GROUPS, num } from './model.js';

export interface FlowSnapshot {
  start: Date;
  end: Date;
  events: Row[] | null;
  parts: Row[] | null;
  queries: Row[] | null;
  metadata: Record<'tables' | 'settings' | 'metrics' | 'merges', Row[]> | null;
  /** Earliest part_log row per host (host, first_ms); null when not read. */
  partLogStart?: Row[] | null;
  /** metric_log per host and minute (host, minute_ms, tasks, size); null when not read. */
  pool?: Row[] | null;
  /** Merge pool tasks per host, table, partition_id and minute (part_log, system.merges); null when not read. */
  poolTasks?: Row[] | null;
  errors: Record<string, string>;
}
const zeros = () => GROUPS.map(() => 0);
const id = (...values: unknown[]) => JSON.stringify(values);
const instanceId = (r: { host?: unknown; database?: unknown; table?: unknown }) => id(r.host, r.database, r.table);
const partId = (r: Row) => id(r.host, r.database, r.table, r.name);
const level = (name: unknown, partition: unknown) => num(String(name).slice(String(partition).length + 1).split('_')[2]);
const group = (l: number, bytes: number) => l === 0 ? 0 : bytes < 10 * 1024 ** 2 ? 1 : bytes < 100 * 1024 ** 2 ? 2 : bytes < 1024 ** 3 ? 3 : bytes < 10 * 1024 ** 3 ? 4 : 5;
const created = new Set(['NewPart', 'MergeParts', 'MutatePart', 'DownloadPart']);
const replaces = (r: Row) => r.kind === 'MergeParts' || r.kind === 'MutatePart';
const sources = (r: Row) => (r.merged_from ?? []) as string[];
/** Rows of the parts query: one part, or (name '') a count of parts. */
const weight = (p: Row) => p.parts === undefined ? 1 : num(p.parts);
const unpartitioned = (instances: FlowInstance[]) => instances.map(i => ({ ...i, partition: undefined }));
const inScope = (instances: FlowInstance[]) => {
  const keys = new Set(instances.map(instanceId)), partition = instances[0]?.partition;
  return (r: Row) => keys.has(instanceId(r)) && (partition === undefined || r.partition_id === partition);
};

/** One part's lifetime, or `n` parts active through the whole interval. */
interface Life { grp: number; born?: number; died?: number; alive: boolean; n?: number; row?: Row }
/** Reconstruct each second jointly before taking minute extrema; per-partition extrema cannot be added. Ties keep the earliest state. */
export function snapshotHistory(lives: Iterable<Life>, minutes: number[]) {
  const changes = new Map<number, number[]>(), before = minutes[0] / 1000 - 1;
  const change = (ts: number, grp: number, delta: number) => {
    const t = Math.max(before, ts), values = changes.get(t) ?? zeros();
    values[grp] += delta; changes.set(t, values);
  };
  for (const p of lives) if (p.grp >= 0 && (p.died !== undefined || p.alive)) {
    change(p.born ?? 0, p.grp, p.n ?? 1);
    if (p.died !== undefined) change(p.died, p.grp, -(p.n ?? 1));
  }
  const sorted = [...changes].sort(([a], [b]) => a - b);
  const out: NonNullable<FlowData['history']> = { avg: [], max: [], min: [] };
  let cursor = 0, running = zeros();
  const total = (v: number[]) => v.reduce((a, b) => a + b, 0);
  for (const ms of minutes) {
    const start = ms / 1000, end = start + 60;
    while (cursor < sorted.length && sorted[cursor][0] < start) {
      const [, delta] = sorted[cursor++]; running = running.map((v, g) => v + delta[g]);
    }
    let high = [...running], low = [...running], weighted = zeros(), time = start;
    while (cursor < sorted.length && sorted[cursor][0] < end) {
      const [ts, delta] = sorted[cursor++];
      weighted = weighted.map((v, g) => v + running[g] * (ts - time));
      running = running.map((v, g) => v + delta[g]); time = ts;
      if (total(running) > total(high)) high = [...running];
      if (total(running) < total(low)) low = [...running];
    }
    out.avg.push(weighted.map((v, g) => Math.round((v + running[g] * (end - time)) / 60 * 100) / 100));
    out.max.push(high); out.min.push(low);
  }
  return out;
}

/** Exact nearest-rank p95 over the retained histogram; never average per-host percentiles. */
function querySummary(rows: Row[]) {
  const queries = rows.reduce((n, r) => n + num(r.executions), 0);
  const percentile = (column: string, sample: Row[]) => {
    const n = sample.reduce((s, r) => s + num(r.executions), 0);
    let left = Math.ceil(n * .95);
    for (const r of [...sample].sort((a, b) => num(a[column]) - num(b[column]))) {
      left -= num(r.executions); if (left <= 0) return num(r[column]);
    }
    return 0;
  };
  return { queries, p95Ms: percentile('duration', rows), p95Parts: percentile('selected_parts', rows.filter(r => num(r.has_selected_parts))) };
}

/** A table's parts_to_delay_insert / parts_to_throw_insert on a host: its own setting, else the server default. */
function limitOf(meta: FlowSnapshot['metadata'], r: { host?: unknown; database?: unknown; table?: unknown }, name: string) {
  const definition = String(meta?.tables.find(t => instanceId(t) === instanceId(r))?.engine_full ?? '');
  return num(definition.match(new RegExp(`[^_a-z]${name} = ([0-9]+)`))?.[1]) || num(meta?.settings.find(row => row.host === r.host && row.name === name)?.value);
}

/** Per host and per storage group: active parts, and max active parts per partition (the replica holding it, for a group) against its limits. */
export function snapshotLoad(snapshot: FlowSnapshot, groups: StorageGroup[]): { hosts: Map<string, HostLoad>; shards: Map<string, HostLoad> } {
  const perPartition = new Map<string, { row: Row; parts: number }>(), hosts = new Map<string, HostLoad>();
  for (const p of snapshot.parts ?? []) if (num(p.active)) {
    const key = id(p.host, p.database, p.table, p.partition_id), item = perPartition.get(key) ?? { row: p, parts: 0 };
    item.parts += weight(p); perPartition.set(key, item);
  }
  for (const { row, parts } of perPartition.values()) {
    const host = String(row.host), load = hosts.get(host) ?? { host, parts: 0, maxParts: 0, partition: '', delay: limitOf(snapshot.metadata, row, 'parts_to_delay_insert'), throw: limitOf(snapshot.metadata, row, 'parts_to_throw_insert') };
    load.parts += parts;
    if (parts > load.maxParts || (parts === load.maxParts && String(row.partition_id) < load.partition)) { load.maxParts = parts; load.partition = String(row.partition_id); }
    hosts.set(host, load);
  }
  const shards = new Map<string, HostLoad>();
  for (const group of groups) {
    const loads = group.instances.map(i => hosts.get(i.host)).filter((l): l is HostLoad => !!l);
    if (loads.length) shards.set(group.key, loads.reduce((best, l) => l.maxParts > best.maxParts ? l : best));
  }
  return { hosts, shards };
}

/** Pure projection: no adapter access. A snapshot covers all table replicas and partitions. */
export function projectSnapshot(snapshot: FlowSnapshot, groups: StorageGroup[], instances: FlowInstance[], peers: FlowInstance[][], limitsOn: FlowInstance[]): FlowData {
  const start = snapshot.start.getTime(), end = snapshot.end.getTime();
  const minutes = Array.from({ length: Math.round((end - start) / 60000) }, (_, i) => Math.floor(start / 60000) * 60000 + (i + 1) * 60000);
  const match = inScope(instances), peerMatch = inScope(peers.flat()), limitMatch = inScope(limitsOn);
  // Lifetimes and partition stats cover every partition of the counted replicas; the partition, if any, filters them after.
  const tableMatch = inScope(unpartitioned(instances)), partition = instances[0]?.partition;
  const inPartition = (r: { partition_id?: unknown }) => partition === undefined || r.partition_id === partition;
  // Table level, like the INSERT queries it is divided by (query_log has no partition_id).
  const peerTableMatch = inScope(peers.flat().map(i => ({ ...i, partition: undefined })));
  const shardByInstance = new Map(groups.flatMap((g, s) => g.instances.map(i => [instanceId(i), s] as const)));
  const shardKey = (r: Row, name = r.name) => id(shardByInstance.get(instanceId(r)), r.database, r.table, name);
  const events = snapshot.events ?? [], parts = snapshot.parts ?? [];
  const sizes = new Map<string, number>(), present = new Set<string>(), consumed = new Set<string>(), ran = new Map<string, Row>();
  for (const e of events) if (num(e.error) === 0) {
    if (created.has(String(e.kind))) {
      if (!sizes.has(shardKey(e))) sizes.set(shardKey(e), num(e.bytes));
      if (num(e.rows) > 0) present.add(partId(e));
    }
    if (replaces(e)) {
      if (num(e.time_ms) > start - 3600000 && !ran.has(shardKey(e))) ran.set(shardKey(e), e);
      if (num(e.time_ms) > start - 86400000) for (const src of sources(e)) consumed.add(shardKey(e, src));
    }
  }
  for (const p of parts) if (p.name) { if (!sizes.has(shardKey(p))) sizes.set(shardKey(p), num(p.bytes)); present.add(partId(p)); }
  const sourceGroup = (r: Row, src: string) => {
    const l = level(src, r.partition_id), bytes = sizes.get(shardKey(r, src)) ?? 0;
    return l === 0 ? 0 : bytes > 0 ? group(l, bytes) : -1;
  };
  const rates = minutes.map(() => ({ newParts: 0, downloaded: 0, removed: 0, failed: 0, failedGroups: zeros(), insertedParts: 0, dropped: 0, merges: 0, mergedParts: 0 }));
  const at = (ms: number) => rates[Math.floor(ms / 60000) - minutes[0] / 60000];
  const lives = new Map<string, Life>();
  const life = (r: Row, name: unknown, grp: number, mode: 'born' | 'died' | 'alive') => {
    const key = id(r.host, r.database, r.table, name), p = lives.get(key) ?? { grp: -1, alive: false, row: r };
    if (p.grp < 0 && grp >= 0) p.grp = grp;
    if (mode === 'alive') p.alive = true;
    else p[mode] = Math.min(p[mode] ?? Infinity, num(r.time_ms) / 1000);
    lives.set(key, p);
  };
  const stats = new Map<string, PartitionOption>();
  const stat = (r: Row) => {
    const key = id(r.host, r.partition_id);
    let item = stats.get(key);
    if (!item) {
      item = { host: String(r.host), partition: String(r.partition_id), parts: 0, delta: 0, newParts: 0, lastNewPartMs: null, failed: 0, delay: limitOf(snapshot.metadata, r, 'parts_to_delay_insert') };
      stats.set(key, item);
    }
    return item;
  };
  /** Size group of a merge's largest source part (bytes); -1 when any source size is unknown. */
  const largestSourceGroup = (e: Row) => {
    let from = 0, maxBytes = -1;
    for (const src of sources(e)) {
      const g = sourceGroup(e, src), bytes = sizes.get(shardKey(e, src)) ?? 0;
      if (g < 0) return -1;
      if (bytes > maxBytes) { maxBytes = bytes; from = g; }
    }
    return from;
  };
  const transitions = new Map<string, Transition>(), seenMerges = new Set<string>(), seenFailures = new Set<string>();
  const transition = (e: Row, failed: boolean) => {
    if (!sources(e).length) return;
    // Same grouping as the SQL: shard, second, result part, error (duplicates on replicas collapse).
    const key = id(shardKey(e), e.time_ms, e.error), seen = failed ? seenFailures : seenMerges;
    if (seen.has(key)) return; seen.add(key);
    const from = largestSourceGroup(e);
    const to = failed ? -1 : group(level(e.name, e.partition_id), num(e.bytes));
    const tkey = id(from, to), t = transitions.get(tkey) ?? { from, to, merges: 0, failed: 0, errorName: 'OK', exception: '', firstFailedMs: null, lastMergeMs: null };
    if (failed) {
      t.failed++; if (t.errorName === 'OK') t.errorName = String(e.error_name ?? ''); t.exception ||= String(e.exception ?? '').replace(/[ ,]+$/, '');
      t.firstFailedMs = Math.min(t.firstFailedMs ?? Infinity, num(e.time_ms));
      const r = at(num(e.time_ms)); if (r) { r.failed++; if (from >= 0) r.failedGroups[from]++; }
    } else { t.merges++; t.lastMergeMs = Math.max(t.lastMergeMs ?? 0, num(e.time_ms)); }
    transitions.set(tkey, t);
  };
  for (const e of events) {
    if (num(e.time_ms) <= start || num(e.time_ms) > end) continue;
    const slot = at(num(e.time_ms)), success = num(e.error) === 0, failedMerge = e.kind === 'MergeParts' && !success && num(e.error) !== 236;
    if (success && e.kind === 'NewPart' && num(e.rows) > 0 && slot && peerTableMatch(e)) slot.insertedParts++;
    if (peerMatch(e) && failedMerge) transition(e, true);
    if (!tableMatch(e)) continue;
    if (failedMerge) stat(e).failed++;
    const here = inPartition(e), r = here ? slot : undefined;
    if (success && created.has(String(e.kind))) {
      if (num(e.rows) > 0) life(e, e.name, group(level(e.name, e.partition_id), num(e.bytes)), 'born');
      if (e.kind === 'NewPart' && num(e.rows) > 0) { const item = stat(e); item.newParts++; item.lastNewPartMs = Math.max(item.lastNewPartMs ?? 0, num(e.time_ms)); if (r) r.newParts++; }
      const fetched = e.kind === 'DownloadPart', replacement = fetched ? ran.get(shardKey(e)) : replaces(e) ? e : undefined;
      if (fetched && !replacement && num(e.rows) > 0 && r) r.downloaded++;
      if (replacement) {
        const held = sources(replacement).filter(src => !fetched || present.has(id(e.host, e.database, e.table, src)));
        for (const src of held) life(e, src, sourceGroup(e, src), 'died');
        if (r && sources(replacement).length) {
          if (!held.length && num(e.rows) > 0) r.downloaded++;
          r.removed += held.length - (held.length && num(e.rows) > 0 ? 1 : 0);
          if (replacement.kind === 'MergeParts') { if (held.length) r.merges++; r.mergedParts += held.length; }
        }
        if (here && replacement.kind === 'MergeParts') transition({ ...e, merged_from: replacement.merged_from }, false);
      }
    }
    if (e.kind === 'RemovePart' && num(e.rows) > 0 && !consumed.has(shardKey(e))) {
      life(e, e.name, group(level(e.name, e.partition_id), num(e.bytes)), 'died'); if (r) r.dropped++;
    }
  }
  const current = GROUPS.map(() => ({ parts: 0, bytes: 0 })), levels = GROUPS.map(() => new Map<number, number>()), partitions = new Map<string, Limits>();
  const meta = snapshot.metadata;
  for (const p of parts) {
    const grp = num(p.size_group), n = weight(p), active = num(p.active) > 0;
    if (tableMatch(p)) {
      if (num(p.rows) > 0 && num(p.modified_ms) <= end && (active || num(p.removed_ms) > end)) {
        // A count row: n parts active through the whole interval.
        if (p.name) life(p, p.name, grp, 'alive');
        else lives.set(id('count', p.host, p.database, p.table, p.partition_id, p.level, grp), { grp, alive: true, n, row: p });
      }
      if (active) stat(p).parts += n;
    }
    if (match(p) && active) { current[grp].parts += n; current[grp].bytes += num(p.bytes); levels[grp].set(num(p.level), (levels[grp].get(num(p.level)) ?? 0) + n); }
    if (active && limitMatch(p)) {
      const key = id(p.host, p.database, p.table, p.partition_id), item = partitions.get(key) ?? { host: String(p.host), partition: String(p.partition_id), total: 0, groups: zeros(), delay: limitOf(meta, p, 'parts_to_delay_insert'), throw: limitOf(meta, p, 'parts_to_throw_insert') };
      item.total += n; item.groups[grp] += n; partitions.set(key, item);
    }
  }
  // Δ active parts over the interval: parts created in it minus parts removed in it, per counted replica and partition.
  for (const l of lives.values()) if (l.row && l.grp >= 0 && (l.died !== undefined || l.alive)) {
    if (l.born !== undefined) stat(l.row).delta += l.n ?? 1;
    if (l.died !== undefined) stat(l.row).delta -= l.n ?? 1;
  }
  // Each partition on the counted replica holding the most active parts of it.
  const byPartition = new Map<string, PartitionOption>();
  for (const item of stats.values()) {
    const best = byPartition.get(item.partition);
    if (!best || item.parts > best.parts || (item.parts === best.parts && item.host < best.host)) byPartition.set(item.partition, item);
  }
  const partitionOptions = [...byPartition.values()].sort((a, b) => b.parts - a.parts || a.partition.localeCompare(b.partition));
  const limits = [...partitions.values()].sort((a, b) => b.total - a.total || a.partition.localeCompare(b.partition)).slice(0, 5);
  // Change over the window toward the insert limits: the largest partition, when on a counted replica, and the counted replica
  // with the most active parts, against max_parts_in_total (per table on each replica).
  const largest = limits[0], largestStat = largest ? stats.get(id(largest.host, largest.partition)) : undefined;
  const perHost = new Map<string, { host: string; parts: number; delta: number }>();
  for (const item of stats.values()) {
    const host = perHost.get(item.host) ?? { host: item.host, parts: 0, delta: 0 };
    host.parts += item.parts; host.delta += item.delta; perHost.set(item.host, host);
  }
  const replica = [...perHost.values()].sort((a, b) => b.parts - a.parts || a.host.localeCompare(b.host))[0];
  const replicaInstance = replica ? instances.find(i => i.host === replica.host) : undefined;
  const peerHosts = new Set(peers.flat().map(i => i.host));
  const queries = (snapshot.queries ?? []).filter(r => peerHosts.has(String(r.host)));
  const selects = queries.filter(r => r.kind === 'Select'), inserts = queries.filter(r => r.kind === 'Insert');
  const now = selects.filter(r => num(r.current)), previous = selects.filter(r => !num(r.current));
  const byMinute = (rows: Row[]) => {
    const out = new Map<number, Row[]>();
    for (const r of rows) { const m = num(r.minute_ms), list = out.get(m); if (list) list.push(r); else out.set(m, [r]); }
    return out;
  };
  const insertsByMinute = byMinute(inserts), readsByMinute = byMinute(now);
  const metrics = (host: string, name: string) => num(meta?.metrics.find(r => r.host === host && r.metric === name)?.value);
  const pool = [...peerHosts].sort((a, b) => metrics(b, 'BackgroundMergesAndMutationsPoolTask') - metrics(a, 'BackgroundMergesAndMutationsPoolTask') || a.localeCompare(b))[0] ?? '';
  const partLogAvailable = snapshot.events !== null && snapshot.parts !== null;
  // The latest first part_log row of the counted hosts; a host without rows has none in the interval (after its last minute).
  const firstLogged = snapshot.partLogStart && instances.length
    ? Math.max(...[...new Set(instances.map(i => i.host))].map(host => num(snapshot.partLogStart!.find(r => r.host === host)?.first_ms ?? (minutes[minutes.length - 1] ?? end) + 60000)))
    : null;
  // Merge pool: summed over the counted hosts per minute; the scope's tasks on them; hosts above their lowering threshold.
  const poolHosts = [...new Set(instances.map(i => i.host))].sort();
  const freeToLower = new Map(poolHosts.map(h => [h, limitOf(meta, instances.find(i => i.host === h)!, 'number_of_free_entries_in_pool_to_lower_max_size_of_merge')]));
  const poolByMinute = new Map<number, PoolMinute>();
  for (const r of snapshot.pool ?? []) {
    const host = String(r.host);
    if (!freeToLower.has(host)) continue;
    const m = num(r.minute_ms), size = num(r.size), tasks = num(r.tasks), free = freeToLower.get(host)!;
    const minute = poolByMinute.get(m) ?? { size: 0, tasks: 0, scope: snapshot.poolTasks ? 0 : null, lowered: [] };
    minute.size += size; minute.tasks += tasks;
    if (free > 0 && tasks > size - free) minute.lowered.push({ host, tasks, size });
    poolByMinute.set(m, minute);
  }
  for (const r of snapshot.poolTasks ?? []) {
    const minute = poolByMinute.get(num(r.minute_ms));
    if (minute && freeToLower.has(String(r.host)) && match(r)) minute.scope = (minute.scope ?? 0) + num(r.tasks);
  }
  for (const minute of poolByMinute.values()) minute.lowered.sort((a, b) => b.tasks - a.tasks || a.host.localeCompare(b.host));
  const mergePool: FlowData['pool'] = snapshot.pool && poolHosts.length ? {
    hosts: poolHosts, freeToLower: poolHosts.length === 1 ? freeToLower.get(poolHosts[0])! : null,
    minutes: minutes.map(m => poolByMinute.get(m) ?? null),
  } : null;
  // Failure attribution uses physical source identities on the counted replicas, not peer-replica attempt totals.
  // Anonymous system.parts count rows cannot be failed sources: snapshotPartsQuery retains those by name.
  const mergeActivity: FlowData['mergeActivity'] = partLogAvailable ? {
    parts: [...lives].filter(([, p]) => p.grp >= 0 && (p.alive || p.died !== undefined) && (!p.row || inPartition(p.row))).map(([key, p]) => ({
      key, group: p.grp, bornMs: (p.born ?? 0) * 1000, diedMs: p.died === undefined ? null : p.died * 1000, count: p.n ?? 1,
    })),
    failures: [], successes: [],
  } : null;
  if (mergeActivity) for (const e of events) {
    const timeMs = num(e.time_ms);
    if (!match(e) || e.kind !== 'MergeParts' || !sources(e).length || timeMs > end) continue;
    const sourceGroups = [...new Set(sources(e).map(src => sourceGroup(e, src)).filter(g => g >= 0))];
    const largest = largestSourceGroup(e);
    if (num(e.error) === 0 && timeMs > start - 86400000) mergeActivity.successes.push({ timeMs, groups: sourceGroups, largest });
    else if (num(e.error) !== 0 && num(e.error) !== 236 && timeMs > start) mergeActivity.failures.push({
      timeMs, sources: sources(e).map(src => id(e.host, e.database, e.table, src)), groups: sourceGroups, largest,
    });
  }
  return {
    mergeActivity,
    minutes, current: snapshot.parts ? current : null, history: partLogAvailable ? snapshotHistory([...lives.values()].filter(l => !l.row || inPartition(l.row)), minutes) : null,
    rates: partLogAvailable ? rates : null, transitions: partLogAvailable ? [...transitions.values()].sort((a, b) => a.from - b.from || a.to - b.to) : null,
    levels: snapshot.parts ? levels.map(v => [...v].sort(([a], [b]) => a - b).map(([level, parts]) => ({ level, parts }))) : null,
    limits: snapshot.parts && meta ? limits[0] ?? null : null, partitions: snapshot.parts && meta ? limits : null,
    partitionOptions: snapshot.parts ? partitionOptions : null,
    direction: partLogAvailable && meta ? {
      partition: largest && largestStat ? { parts: largest.total, delta: largestStat.delta, delay: largest.delay } : null,
      replica: replica && replicaInstance ? { ...replica, maxTotal: limitOf(meta, replicaInstance, 'max_parts_in_total') } : null,
    } : null,
    inserts: snapshot.queries ? minutes.map(minute => (insertsByMinute.get(minute) ?? []).reduce<{ inserts: number; delayed: number; rejected: number }>((s, r) => ({ inserts: s.inserts + (r.status === 'QueryFinish' ? num(r.executions) : 0), delayed: s.delayed + num(r.delayed) * num(r.executions), rejected: s.rejected + num(r.rejected) * num(r.executions) }), { inserts: 0, delayed: 0, rejected: 0 })) : null,
    reads: snapshot.queries ? minutes.map(minute => querySummary(readsByMinute.get(minute) ?? [])) : null,
    readsNow: snapshot.queries && now.length ? querySummary(now) : null, readsPrevious: snapshot.queries && previous.length ? querySummary(previous) : null,
    partLogStartMs: firstLogged !== null && firstLogged > start ? firstLogged : null,
    pool: mergePool,
    merging: meta ? { running: meta.merges.filter(peerMatch).length, poolHost: pool, poolTask: metrics(pool, 'BackgroundMergesAndMutationsPoolTask'), poolSize: metrics(pool, 'BackgroundMergesAndMutationsPoolSize') } : null,
    errors: snapshot.errors,
  };
}
