import { useEffect, useMemo, useRef, useState } from 'react';
import {
  FLOW_READS, flowKey, pendingSteps, projectSnapshot,
  type FlowInstance, type FlowSnapshot, type GroupPartSort, type MinuteMerge, type FlowWindow, type LoadStep, type LoadedFlow, type LogicalTable, type PartFlowCatalog, type PartFlowRow,
  type PartFlowService, type PartFlowTopology, type StorageGroup, type TableRow,
} from '@tracehouse/core';

export interface Loaded<T> { key: string; value: T | null; error: string | null }
const message = (error: unknown) => error instanceof Error ? error.message : String(error);

/** Loads once per key; a null key loads nothing. The result is returned only for the current key. */
function useLoaded<T>(key: string | null, load: () => Promise<T>): Loaded<T> | null {
  const [state, setState] = useState<Loaded<T> | null>(null);
  const loadRef = useRef(load);
  useEffect(() => { loadRef.current = load; });
  useEffect(() => {
    if (key === null) return;
    let cancelled = false;
    loadRef.current().then(
      value => { if (!cancelled) setState({ key, value, error: null }); },
      error => { if (!cancelled) setState({ key, value: null, error: message(error) }); });
    return () => { cancelled = true; };
  }, [key]);
  return key !== null && state?.key === key ? state : null;
}

/** MergeTree and Distributed tables with replication identity and shard placement. */
export function usePartFlowCatalog(service: PartFlowService | undefined, cluster: string | undefined) {
  return useLoaded<PartFlowCatalog>(service ? JSON.stringify(['catalog', cluster ?? '']) : null, () => service!.loadCatalog(cluster));
}

/** Shards and replicas of one logical table. */
export function usePartFlowTopology(service: PartFlowService | undefined, logical: LogicalTable | null, catalog: PartFlowCatalog | null, cluster: string | undefined) {
  return useLoaded<PartFlowTopology>(service && logical && catalog ? JSON.stringify([logical.key, cluster ?? '']) : null,
    () => service!.resolveTopology(logical!, catalog!, cluster));
}

/** Every MergeTree table on the cluster over the window. */
export function usePartFlowTables(service: PartFlowService | undefined, cluster: string | undefined, window: FlowWindow, revision: number) {
  return useLoaded<{ rows: TableRow[]; start: Date; end: Date }>(service ? JSON.stringify([cluster ?? '', window, revision]) : null,
    () => service!.loadTables(cluster, window));
}

/** One page of the parts of one size group active in a time window; a null window loads nothing. */
export function useGroupPartsAt(service: PartFlowService | undefined, instances: FlowInstance[], group: number | null, window: { startMs: number; endMs: number } | null, page: number, pageSize: number, sort?: { by: GroupPartSort; descending: boolean }) {
  return useLoaded<PartFlowRow[]>(service && instances.length && group !== null && window ? JSON.stringify([instances.map(flowKey), group, window.startMs, window.endMs, page, pageSize, sort ?? null]) : null,
    () => service!.groupPartsAt(instances, group!, new Date(window!.startMs), new Date(window!.endMs), page, pageSize, sort));
}

/** Merges and mutations with one of `sources` as a source part, ending after the window's start; `loadedAt` (the snapshot's end) reloads them with the snapshot. A null window loads nothing. */
export function useMergesAt(service: PartFlowService | undefined, instances: FlowInstance[], window: { startMs: number; endMs: number } | null, sources: string[], loadedAt: number | null) {
  return useLoaded<MinuteMerge[]>(service && instances.length && window && loadedAt !== null ? JSON.stringify([instances.map(flowKey), window.startMs, window.endMs, sources, loadedAt]) : null,
    () => service!.mergesAt(instances, new Date(window!.startMs), new Date(window!.endMs), sources));
}

/** The largest active parts of one size group; `loadedAt` (the snapshot's end) reloads them with the snapshot. */
export function useLargestParts(service: PartFlowService | undefined, instances: FlowInstance[], group: number | null, loadedAt: number | null) {
  return useLoaded<PartFlowRow[]>(service && instances.length && group !== null && loadedAt !== null ? JSON.stringify([instances.map(flowKey), group, loadedAt]) : null,
    () => service!.largestParts(instances, group!));
}

/** One table snapshot per window and refresh; selecting a scope only projects retained data. Without metric_log the merge pool is not read. */
export function usePartFlow(service: PartFlowService | undefined, groups: StorageGroup[], instances: FlowInstance[], peers: FlowInstance[][], limitsOn: FlowInstance[], window: FlowWindow, revision: number, metricLog = true) {
  const all = useMemo(() => groups.flatMap(group => group.instances), [groups]);
  const loadKey = JSON.stringify([all.map(instance => [instance.cluster ?? '', flowKey(instance)]), window, revision, metricLog]);
  const key = JSON.stringify([loadKey, instances.map(flowKey), limitsOn.map(flowKey)]);
  const [loaded, setLoaded] = useState<{ service: PartFlowService; key: string; snapshot: FlowSnapshot } | null>(null);
  const [progress, setProgress] = useState<{ key: string; steps: Record<string, LoadStep> } | null>(null);
  // Reuse the in-flight load across effect cleanup/setup (including React StrictMode).
  const pending = useRef<{ service: PartFlowService; key: string; promise: Promise<FlowSnapshot> } | null>(null);
  const observer = useRef<((name: string, state: LoadStep['state'], ms?: number) => void) | null>(null);
  useEffect(() => {
    if (!service || !all.length) return;
    let cancelled = false;
    observer.current = (name, state, ms) => {
      const startedAt = state === 'running' ? performance.now() : undefined;
      if (!cancelled) setProgress(current => {
        const steps = current?.key === loadKey ? current.steps : pendingSteps();
        return { key: loadKey, steps: { ...steps, [name]: { ...steps[name], state, ms: ms ?? null, startedAt } } };
      });
    };
    if (pending.current?.key !== loadKey || pending.current.service !== service) {
      const report = (name: string, state: LoadStep['state'], ms?: number) => {
        if (pending.current?.key === loadKey && pending.current.service === service) observer.current?.(name, state, ms);
      };
      // Defer until the pending reference is installed, so synchronous progress belongs to this request.
      const promise = Promise.resolve().then(() => service.loadSnapshot(all, window, report, { metricLog }));
      pending.current = { service, key: loadKey, promise };
    }
    pending.current.promise.then(snapshot => { if (!cancelled) setLoaded({ service, key: loadKey, snapshot }); }, error => {
      if (!cancelled) setLoaded({ service, key: loadKey, snapshot: { start: new Date(), end: new Date(), events: null, parts: null, queries: null, metadata: null, errors: { 'Part flow': message(error) } } });
    });
    return () => { cancelled = true; observer.current = null; };
  }, [service, all, window, loadKey, metricLog]);
  const snapshot = loaded?.key === loadKey && loaded.service === service ? loaded.snapshot : null;
  const flow = useMemo<LoadedFlow | null>(() => snapshot ? { key, start: snapshot.start, end: snapshot.end, data: projectSnapshot(snapshot, groups, instances, peers, limitsOn) } : null,
    [snapshot, key, groups, instances, peers, limitsOn]);
  const steps = progress?.key === loadKey ? progress.steps : pendingSteps();
  return { flow, snapshot, loading: !!service && all.length > 0 && !snapshot, steps: FLOW_READS.map(([label]) => steps[label]) };
}
