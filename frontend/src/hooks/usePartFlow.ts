import { useEffect, useRef, useState } from 'react';
import {
  FLOW_READS, emptyFlow, flowKey, pendingSteps,
  type FlowInstance, type LoadStep, type LoadedFlow, type LogicalTable, type PartFlowCatalog, type PartFlowRow,
  type PartFlowScope, type PartFlowService, type PartFlowTopology, type PartitionOption, type TableRow,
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

/** Every MergeTree table on the cluster, over the interval ending at server time minus the part_log lag. */
export function usePartFlowTables(service: PartFlowService | undefined, cluster: string | undefined, minutes: number, revision: number) {
  return useLoaded<{ rows: TableRow[]; start: Date; end: Date }>(service ? JSON.stringify([cluster ?? '', minutes, revision]) : null,
    () => service!.loadTables(cluster, minutes));
}

/** Active parts per host, over every instance of the table. */
export function useHostParts(service: PartFlowService | undefined, instances: PartFlowScope[], revision: number) {
  return useLoaded<Map<string, number>>(service && instances.length ? JSON.stringify([instances.map(flowKey), revision]) : null,
    () => service!.hostParts(instances));
}

/** Partitions to choose from in the current shard / replica scope, by max active parts. */
export function usePartitions(service: PartFlowService | undefined, instances: PartFlowScope[], revision: number) {
  return useLoaded<PartitionOption[]>(service && instances.length ? JSON.stringify([instances.map(flowKey), revision]) : null,
    () => service!.partitions(instances));
}

/** Largest active parts of one size group. */
export function useGroupParts(service: PartFlowService | undefined, instances: FlowInstance[], group: number | null, revision: string) {
  return useLoaded<PartFlowRow[]>(service && instances.length && group !== null ? JSON.stringify([instances.map(flowKey), group, revision]) : null,
    () => service!.groupParts(instances, group!));
}

/** Parts of one size group active in a time window; a null window loads nothing. */
export function useGroupPartsAt(service: PartFlowService | undefined, instances: FlowInstance[], group: number | null, window: { startMs: number; endMs: number } | null) {
  return useLoaded<PartFlowRow[]>(service && instances.length && group !== null && window ? JSON.stringify([instances.map(flowKey), group, window.startMs, window.endMs]) : null,
    () => service!.groupPartsAt(instances, group!, new Date(window!.startMs), new Date(window!.endMs)));
}

/**
 * One table's flow, with progress per read for the loading modal.
 * `limitsOn`: instances whose partitions are listed against the limits. `materialize`: capability materialized_cte.
 */
export function usePartFlow(service: PartFlowService | undefined, instances: FlowInstance[], peers: FlowInstance[][], limitsOn: FlowInstance[], minutes: number, revision: number, materialize: boolean) {
  const key = JSON.stringify([instances.map(flowKey), limitsOn.map(flowKey), minutes, revision, materialize]);
  const [loaded, setLoaded] = useState<LoadedFlow | null>(null);
  const [progress, setProgress] = useState<{ key: string; steps: Record<string, LoadStep> } | null>(null);
  useEffect(() => {
    if (!service || !instances.length) return;
    let cancelled = false;
    const onStep = (name: string, state: LoadStep['state'], ms: number | null = null) => {
      const startedAt = state === 'running' ? performance.now() : undefined;
      if (!cancelled) setProgress(current => {
        const steps = current?.key === key ? current.steps : pendingSteps();
        return { key, steps: { ...steps, [name]: { ...steps[name], state, ms, startedAt } } };
      });
    };
    service.loadFlow({ instances, peers, limitsOn, minutes, materialize }, onStep)
      .then(result => { if (!cancelled) setLoaded({ key, ...result }); },
        error => { if (!cancelled) setLoaded({ key, start: new Date(), end: new Date(), data: emptyFlow({ 'Part flow': message(error) }) }); });
    return () => { cancelled = true; };
  }, [service, instances, peers, limitsOn, minutes, materialize, key]);
  const steps = progress?.key === key ? progress.steps : pendingSteps();
  return { flow: loaded?.key === key ? loaded : null, loading: !!service && instances.length > 0 && loaded?.key !== key, steps: FLOW_READS.map(([label]) => steps[label]) };
}
