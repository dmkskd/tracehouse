/**
 * useMergeCpuTimeline — CPU buckets for one merge attempt from system.trace_log,
 * scaled to the part_log CPU total (see GET_MERGE_CPU_TIMELINE).
 */

import { useEffect, useState } from 'react';
import { useClickHouseServices } from '../../providers/ClickHouseProvider';
import type { MergeCpuBucket } from '@tracehouse/core';

export interface MergeCpuTimelineResult {
  buckets: MergeCpuBucket[];
  isLoading: boolean;
  error: string | null;
}

interface Settled {
  key: string;
  buckets: MergeCpuBucket[];
  error: string | null;
}

export function useMergeCpuTimeline(opts: {
  /** False until the inputs are final (e.g. text logs still loading) */
  enabled: boolean;
  database: string;
  table: string;
  partName: string;
  eventTime?: string;
  eventTimeMicroseconds?: string;
  durationMs?: number;
  hostname?: string;
  cpuUs?: number;
  mergeQueryId?: string;
}): MergeCpuTimelineResult {
  const services = useClickHouseServices();
  const { enabled, database, table, partName, eventTime, eventTimeMicroseconds, durationMs, hostname, cpuUs, mergeQueryId } = opts;
  const ready = !!services && enabled && !!eventTime && !!durationMs && !!cpuUs;
  const key = JSON.stringify([database, table, partName, eventTime, eventTimeMicroseconds, durationMs, hostname, cpuUs, mergeQueryId]);
  const [settled, setSettled] = useState<Settled | null>(null);

  useEffect(() => {
    if (!ready || !services || !eventTime || !durationMs || !cpuUs) return;
    let cancelled = false;
    services.mergeTracker.getMergeCpuTimeline({
      event_time: eventTime,
      event_time_microseconds: eventTimeMicroseconds,
      duration_ms: durationMs,
      database,
      table,
      part_name: partName,
      hostname,
      cpu_us: cpuUs,
      merge_query_id: mergeQueryId,
    })
      .then(buckets => { if (!cancelled) setSettled({ key, buckets, error: null }); })
      .catch((e: unknown) => {
        if (!cancelled) setSettled({ key, buckets: [], error: e instanceof Error ? e.message : 'Failed to fetch merge CPU timeline' });
      });
    return () => { cancelled = true; };
  }, [ready, key, services, database, table, partName, eventTime, eventTimeMicroseconds, durationMs, hostname, cpuUs, mergeQueryId]);

  const current = settled?.key === key ? settled : null;
  return {
    buckets: current?.buckets ?? EMPTY,
    isLoading: ready && !current,
    error: current?.error ?? null,
  };
}

const EMPTY: MergeCpuBucket[] = [];
