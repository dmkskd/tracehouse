/**
 * useMissingMergeSamplesExplanation — when a merge has no merges_history samples,
 * ask ClickHouse why (GET_MERGE_SAMPLES_DIAGNOSIS) and explain it in core.
 */

import { useEffect, useState } from 'react';
import { useClickHouseServices } from '../../providers/ClickHouseProvider';
import { explainMissingMergeSamples, type MissingMergeSamplesExplanation } from '@tracehouse/core';

interface Settled {
  key: string;
  explanation: MissingMergeSamplesExplanation | null;
  error: string | null;
}

export function useMissingMergeSamplesExplanation(opts: {
  enabled: boolean;
  database: string;
  table: string;
  partName: string;
  hostname?: string;
  eventTime?: string;
  eventTimeMicroseconds?: string;
  durationMs?: number;
}): { explanation: MissingMergeSamplesExplanation | null; isLoading: boolean; error: string | null } {
  const services = useClickHouseServices();
  const { enabled, database, table, partName, hostname, eventTime, eventTimeMicroseconds, durationMs } = opts;
  const ready = !!services && enabled && !!hostname && !!eventTime && durationMs != null;
  const key = JSON.stringify([database, table, partName, hostname, eventTime, eventTimeMicroseconds, durationMs]);
  const [settled, setSettled] = useState<Settled | null>(null);

  useEffect(() => {
    if (!ready || !services || !hostname || !eventTime || durationMs == null) return;
    let cancelled = false;
    services.mergeTracker.getMergeSamplesDiagnosis({
      database, table, part_name: partName, hostname,
      event_time: eventTime, event_time_microseconds: eventTimeMicroseconds, duration_ms: durationMs,
    })
      .then(diag => {
        if (cancelled) return;
        const explanation = explainMissingMergeSamples(diag, {
          hostname, attemptEnd: eventTimeMicroseconds || eventTime, durationMs,
        });
        setSettled({ key, explanation, error: null });
      })
      .catch((e: unknown) => {
        if (!cancelled) setSettled({ key, explanation: null, error: e instanceof Error ? e.message : 'Failed to diagnose missing samples' });
      });
    return () => { cancelled = true; };
  }, [ready, key, services, database, table, partName, hostname, eventTime, eventTimeMicroseconds, durationMs]);

  const current = settled?.key === key ? settled : null;
  return { explanation: current?.explanation ?? null, isLoading: ready && !current, error: current?.error ?? null };
}
