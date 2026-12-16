import type { FlowData, FlowInstance, Limits, PartFlowRow as Row, PartFlowScope, StorageGroup, Transition } from '../../types/part-flow.js';
import { GROUPS, num } from './model.js';

export interface FlowSnapshot {
  start: Date;
  end: Date;
  events: Row[] | null;
  parts: Row[] | null;
  queries: Row[] | null;
  metadata: Record<'tables' | 'settings' | 'metrics' | 'merges', Row[]> | null;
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
const inScope = (instances: FlowInstance[]) => {
  const keys = new Set(instances.map(instanceId)), partition = instances[0]?.partition;
  return (r: Row) => keys.has(instanceId(r)) && (partition === undefined || r.partition_id === partition);
};

interface Life { grp: number; born?: number; died?: number; alive: boolean }
/** Reconstruct each second jointly before taking minute extrema; per-partition extrema cannot be added. Ties keep the earliest state. */
export function snapshotHistory(lives: Iterable<Life>, minutes: number[]) {
  const changes = new Map<number, number[]>(), before = minutes[0] / 1000 - 1;
  const change = (ts: number, grp: number, delta: number) => {
    const t = Math.max(before, ts), values = changes.get(t) ?? zeros();
    values[grp] += delta; changes.set(t, values);
  };
  for (const p of lives) if (p.grp >= 0 && (p.died !== undefined || p.alive)) {
    change(p.born ?? 0, p.grp, 1);
    if (p.died !== undefined) change(p.died, p.grp, -1);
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

export function snapshotHostParts(snapshot: FlowSnapshot): Map<string, number> {
  const out = new Map<string, number>();
  for (const p of snapshot.parts ?? []) if (num(p.active)) out.set(String(p.host), (out.get(String(p.host)) ?? 0) + 1);
  return out;
}
export function snapshotPartitions(snapshot: FlowSnapshot, instances: FlowInstance[]) {
  const counts = new Map<string, { partition: string; host: string; parts: number }>();
  const match = inScope(instances.map(i => ({ ...i, partition: undefined })));
  for (const p of snapshot.parts ?? []) if (num(p.active) && match(p)) {
    const key = id(p.host, p.database, p.table, p.partition_id), item = counts.get(key) ?? { partition: String(p.partition_id), host: String(p.host), parts: 0 };
    item.parts++; counts.set(key, item);
  }
  const best = new Map<string, { partition: string; host: string; parts: number }>();
  for (const row of counts.values()) if (row.parts > (best.get(row.partition)?.parts ?? -1)) best.set(row.partition, row);
  return [...best.values()].sort((a, b) => b.parts - a.parts || a.partition.localeCompare(b.partition));
}
export function snapshotGroupParts(snapshot: FlowSnapshot, instances: FlowInstance[], grp: number): Row[] {
  const match = inScope(instances);
  return (snapshot.parts ?? []).filter(p => num(p.active) && match(p) && group(num(p.level), num(p.bytes)) === grp)
    .sort((a, b) => num(b.bytes) - num(a.bytes)).slice(0, 10);
}

/** Pure projection: no adapter access. A snapshot covers all table replicas and partitions. */
export function projectSnapshot(snapshot: FlowSnapshot, groups: StorageGroup[], instances: FlowInstance[], peers: FlowInstance[][], limitsOn: FlowInstance[]): FlowData {
  const start = snapshot.start.getTime(), end = snapshot.end.getTime();
  const minutes = Array.from({ length: Math.round((end - start) / 60000) }, (_, i) => Math.floor(start / 60000) * 60000 + (i + 1) * 60000);
  const match = inScope(instances), peerMatch = inScope(peers.flat()), limitMatch = inScope(limitsOn);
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
  for (const p of parts) { if (!sizes.has(shardKey(p))) sizes.set(shardKey(p), num(p.bytes)); present.add(partId(p)); }
  const sourceGroup = (r: Row, src: string) => {
    const l = level(src, r.partition_id), bytes = sizes.get(shardKey(r, src)) ?? 0;
    return l === 0 ? 0 : bytes > 0 ? group(l, bytes) : -1;
  };
  const rates = minutes.map(() => ({ newParts: 0, downloaded: 0, removed: 0, failed: 0, failedGroups: zeros(), insertedParts: 0, dropped: 0, merges: 0, mergedParts: 0 }));
  const at = (ms: number) => rates[Math.floor(ms / 60000) - minutes[0] / 60000];
  const lives = new Map<string, Life>();
  const life = (r: Row, name: unknown, grp: number, mode: 'born' | 'died' | 'alive') => {
    const key = id(r.host, r.database, r.table, name), p = lives.get(key) ?? { grp: -1, alive: false };
    if (p.grp < 0 && grp >= 0) p.grp = grp;
    if (mode === 'alive') p.alive = true;
    else p[mode] = Math.min(p[mode] ?? Infinity, num(r.time_ms) / 1000);
    lives.set(key, p);
  };
  const transitions = new Map<string, Transition>(), seenMerges = new Set<string>(), seenFailures = new Set<string>();
  const transition = (e: Row, failed: boolean) => {
    if (!sources(e).length) return;
    // Same grouping as the SQL: shard, second, result part, error (duplicates on replicas collapse).
    const key = id(shardKey(e), e.time_ms, e.error), seen = failed ? seenFailures : seenMerges;
    if (seen.has(key)) return; seen.add(key);
    let from = 0, maxBytes = -1;
    for (const src of sources(e)) {
      const g = sourceGroup(e, src), bytes = sizes.get(shardKey(e, src)) ?? 0;
      if (g < 0) { from = -1; break; }
      if (bytes > maxBytes) { maxBytes = bytes; from = g; }
    }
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
    const r = at(num(e.time_ms)), success = num(e.error) === 0;
    if (success && e.kind === 'NewPart' && num(e.rows) > 0 && r && peerTableMatch(e)) r.insertedParts++;
    if (peerMatch(e)) {
      if (e.kind === 'MergeParts' && !success && num(e.error) !== 236) transition(e, true);
    }
    if (!match(e)) continue;
    if (success && created.has(String(e.kind))) {
      if (num(e.rows) > 0) life(e, e.name, group(level(e.name, e.partition_id), num(e.bytes)), 'born');
      if (e.kind === 'NewPart' && num(e.rows) > 0 && r) r.newParts++;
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
        if (replacement.kind === 'MergeParts') transition({ ...e, merged_from: replacement.merged_from }, false);
      }
    }
    if (e.kind === 'RemovePart' && num(e.rows) > 0 && !consumed.has(shardKey(e))) {
      life(e, e.name, group(level(e.name, e.partition_id), num(e.bytes)), 'died'); if (r) r.dropped++;
    }
  }
  const current = GROUPS.map(() => ({ parts: 0, bytes: 0 })), levels = GROUPS.map(() => new Map<number, number>()), partitions = new Map<string, Limits>();
  const meta = snapshot.metadata;
  const defaults = (host: unknown, name: string) => num(meta?.settings.find(r => r.host === host && r.name === name)?.value);
  const limit = (p: Row, name: string) => {
    const definition = String(meta?.tables.find(t => instanceId(t) === instanceId(p))?.engine_full ?? '');
    return num(definition.match(new RegExp(`[^_a-z]${name} = ([0-9]+)`))?.[1]) || defaults(p.host, name);
  };
  for (const p of parts) {
    const grp = group(num(p.level), num(p.bytes));
    if (match(p)) {
      if (num(p.rows) > 0 && num(p.modified_ms) <= end && (num(p.active) || num(p.removed_ms) > end)) life(p, p.name, grp, 'alive');
      if (num(p.active)) { current[grp].parts++; current[grp].bytes += num(p.bytes); levels[grp].set(num(p.level), (levels[grp].get(num(p.level)) ?? 0) + 1); }
    }
    if (num(p.active) && limitMatch(p)) {
      const key = id(p.host, p.database, p.table, p.partition_id), item = partitions.get(key) ?? { host: String(p.host), partition: String(p.partition_id), total: 0, groups: zeros(), delay: limit(p, 'parts_to_delay_insert'), throw: limit(p, 'parts_to_throw_insert') };
      item.total++; item.groups[grp]++; partitions.set(key, item);
    }
  }
  const limits = [...partitions.values()].sort((a, b) => b.total - a.total || a.partition.localeCompare(b.partition)).slice(0, 5);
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
  return {
    minutes, current: snapshot.parts ? current : null, history: partLogAvailable ? snapshotHistory(lives.values(), minutes) : null,
    rates: partLogAvailable ? rates : null, transitions: partLogAvailable ? [...transitions.values()].sort((a, b) => a.from - b.from || a.to - b.to) : null,
    levels: snapshot.parts ? levels.map(v => [...v].sort(([a], [b]) => a - b).map(([level, parts]) => ({ level, parts }))) : null,
    limits: snapshot.parts && meta ? limits[0] ?? null : null, partitions: snapshot.parts && meta ? limits : null,
    inserts: snapshot.queries ? minutes.map(minute => (insertsByMinute.get(minute) ?? []).reduce<{ inserts: number; delayed: number; rejected: number }>((s, r) => ({ inserts: s.inserts + (r.status === 'QueryFinish' ? num(r.executions) : 0), delayed: s.delayed + num(r.delayed) * num(r.executions), rejected: s.rejected + num(r.rejected) * num(r.executions) }), { inserts: 0, delayed: 0, rejected: 0 })) : null,
    reads: snapshot.queries ? minutes.map(minute => querySummary(readsByMinute.get(minute) ?? [])) : null,
    readsNow: snapshot.queries && now.length ? querySummary(now) : null, readsPrevious: snapshot.queries && previous.length ? querySummary(previous) : null,
    merging: meta ? { running: meta.merges.filter(peerMatch).length, poolHost: pool, poolTask: metrics(pool, 'BackgroundMergesAndMutationsPoolTask'), poolSize: metrics(pool, 'BackgroundMergesAndMutationsPoolSize') } : null,
    errors: snapshot.errors,
  };
}
