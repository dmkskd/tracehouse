/** Feature-local data contract. Counts describe one physical table replica. */
export type Row = Record<string, unknown>;
export interface Scope { host: string; database: string; table: string; uuid: string; engine: string; cluster?: string; shard?: number; replica?: string; replicaDelay?: number; expectedReplicas?: number }
export const GROUPS = ['L0', '<10 MiB', '10–100 MiB', '100 MiB–1 GiB', '1–10 GiB', '≥10 GiB'] as const;
export const MiB = 1024 ** 2;
export function groupFor(level: number | null, bytes: number): number | null {
  if (level === null || !Number.isFinite(bytes) || bytes < 0) return null;
  if (level === 0) return 0;
  return bytes < 10 * MiB ? 1 : bytes < 100 * MiB ? 2 : bytes < 1024 * MiB ? 3 : bytes < 10240 * MiB ? 4 : 5;
}
/** A mutation suffix follows the merge level; malformed names remain unknown. */
export function levelFromName(name: string, partition: string): number | null {
  if (!name.startsWith(`${partition}_`)) return null;
  const fields = name.slice(partition.length + 1).split('_');
  return (fields.length === 3 || fields.length === 4) && fields.every(field => /^\d+$/.test(field)) ? Number(fields[2]) : null;
}
export const num = (value: unknown): number => Number(value ?? 0);
export function bytesLabel(value: number): string {
  if (!value) return '0 B';
  const power = Math.min(4, Math.max(0, Math.floor(Math.log(value) / Math.log(1024))));
  return `${(value / 1024 ** power).toLocaleString(undefined, { maximumFractionDigits: 1 })} ${['B', 'KiB', 'MiB', 'GiB', 'TiB'][power]}`;
}
export const countLabel = (value: number) => value.toLocaleString(undefined, { maximumFractionDigits: 0 });
export const durationLabel = (ms: number | null) => ms === null ? 'Unavailable' : ms < 60000 ? `${(ms / 1000).toFixed(1)} s` : `${(ms / 60000).toFixed(1)} min`;
export interface Operation {
  name: string; kind: 'merge' | 'mutation' | 'download'; outcome: 'success' | 'failed' | 'cancelled';
  partition: string; time: number; duration: number; bytes: number; rows: number;
  sources: string[]; error: string; code: number;
  sourceGroups: number[]; workGroup: number | null; resultGroup: number | null;
  sourceAges: number[];
}
/** Retained log metadata wins; on-disk rows add size for unmatched names and carry no creation time. */
export function withDiskSources(metadata: Row[], disk: Row[]): Row[] {
  const known = new Set(metadata.map(row => `${row.partition_id}\0${row.name}`));
  return [...metadata, ...disk.filter(row => !known.has(`${row.partition_id}\0${row.name}`)).map(row => ({ name: row.name, partition_id: row.partition_id, bytes: row.bytes, created_ms: null }))];
}
/** Only downloads of merged (level > 0) parts count as replica merge results; L0 downloads are replicated inserts. */
export function resultCounts(operations: Operation[], group: number) {
  const results = operations.filter(op => op.outcome === 'success' && op.resultGroup === group);
  return { local: results.filter(op => op.kind === 'merge').length, downloaded: group === 0 ? 0 : results.filter(op => op.kind === 'download').length };
}
export function mapOperations(rows: Row[], metadata: Row[]): Operation[] {
  const parts = new Map(metadata.map(row => [`${row.partition_id}\0${row.name}`, row]));
  return rows.map(row => {
    const sources = Array.isArray(row.sources) ? row.sources.map(String) : [];
    const partition = String(row.partition_id);
    const sourceParts = sources.map(name => parts.get(`${partition}\0${name}`));
    // Complete source membership is required to identify the largest source.
    const complete = sources.length > 0 && sourceParts.every(Boolean);
    const largest = complete ? sourceParts.reduce((a, b) => num(a?.bytes) >= num(b?.bytes) ? a : b) : undefined;
    const time = num(row.time_ms);
    const code = num(row.error);
    return {
      name: String(row.name), partition, time, duration: num(row.duration_ms), bytes: num(row.bytes), rows: num(row.rows),
      kind: row.kind === 'MergeParts' ? 'merge' : row.kind === 'MutatePart' ? 'mutation' : 'download',
      outcome: code === 0 ? 'success' : code === 236 ? 'cancelled' : 'failed', code, error: String(row.exception ?? ''), sources,
      sourceGroups: [...new Set(sourceParts.flatMap(part => {
        if (!part) return [];
        const group = groupFor(levelFromName(String(part.name), partition), num(part.bytes));
        return group === null ? [] : [group];
      }))],
      workGroup: largest ? groupFor(levelFromName(String(largest.name), partition), num(largest.bytes)) : null,
      resultGroup: code === 0 ? groupFor(levelFromName(String(row.name), partition), num(row.bytes)) : null,
      sourceAges: sourceParts.flatMap(part => part && num(part.created_ms) > 0 && num(part.created_ms) <= time ? [time - num(part.created_ms)] : []),
    };
  });
}
export function summarize(operations: Operation[]) {
  const merges = operations.filter(op => op.kind === 'merge');
  const completed = merges.filter(op => op.outcome === 'success');
  const ages = completed.flatMap(op => op.sourceAges);
  const retries = new Map<string, number>();
  for (const op of merges.filter(op => op.sources.length)) {
    const key = JSON.stringify([op.partition, [...op.sources].sort()]);
    retries.set(key, (retries.get(key) ?? 0) + 1);
  }
  return {
    successful: completed.length,
    failed: merges.filter(op => op.outcome === 'failed').length,
    cancelled: merges.filter(op => op.outcome === 'cancelled').length,
    mutations: operations.filter(op => op.kind === 'mutation').length,
    mutationFailures: operations.filter(op => op.kind === 'mutation' && op.outcome === 'failed').length,
    downloads: operations.filter(op => op.kind === 'download' && op.outcome === 'success').length,
    retries: [...retries.values()].reduce((sum, count) => sum + Math.max(0, count - 1), 0),
    meanDuration: completed.length ? completed.reduce((sum, op) => sum + op.duration, 0) / completed.length : null,
    meanSourceAge: ages.length ? ages.reduce((sum, age) => sum + age, 0) / ages.length : null,
    matchedSources: ages.length,
    totalSources: completed.reduce((sum, op) => sum + op.sources.length, 0),
  };
}
export function transitions(operations: Operation[]) {
  const edges = new Map<string, { from: number; to: number; count: number; kind: Operation['kind'] }>();
  for (const op of operations) {
    if (op.outcome !== 'success' || op.resultGroup === null || op.workGroup === null || op.kind === 'download') continue;
    // One operation counted once, at its largest source group. Full sources in details.
    const key = `${op.kind}:${op.workGroup}:${op.resultGroup}`;
    const previous = edges.get(key);
    edges.set(key, { from: op.workGroup, to: op.resultGroup, kind: op.kind, count: (previous?.count ?? 0) + 1 });
  }
  return [...edges.values()];
}

/** Completed local merge outputs are work in an interval, never historical active parts. */
export function mergeResultsByGroup(operations: Operation[]) {
  return GROUPS.map((_, group) => operations.reduce((result, operation) => {
    if (operation.kind === 'merge' && operation.outcome === 'success' && operation.resultGroup === group) {
      result.parts++; result.bytes += operation.bytes; result.rows += operation.rows;
    }
    return result;
  }, { parts: 0, bytes: 0, rows: 0 }));
}
