/**
 * Explain why a merge attempt has no tracehouse.merges_history samples on its
 * host, from the facts returned by GET_MERGE_SAMPLES_DIAGNOSIS.
 */

import { parseUtcDateTimeInput } from './absolute-timestamp.js';
import type { MergeSamplesDiagnosis } from '../types/merge.js';

export type MissingMergeSamplesKind =
  | 'host-renamed'
  | 'host-never-sampled'
  | 'not-retained'
  | 'between-samples'
  | 'not-sampled';

export interface MissingMergeSamplesExplanation {
  kind: MissingMergeSamplesKind;
  title: string;
  detail: string;
  /** host-renamed: the hostname the samples were recorded under */
  recordedHost?: string;
}

const secs = (s: number) => `${s < 10 ? s.toFixed(1) : Math.round(s)}s`;

export function explainMissingMergeSamples(
  diag: MergeSamplesDiagnosis,
  merge: { hostname: string; attemptEnd: string; durationMs: number },
): MissingMergeSamplesExplanation {
  const host = merge.hostname;
  const durationS = merge.durationMs / 1000;

  if (diag.renamed_hosts.length > 0) {
    const recordedHost = diag.renamed_hosts[0];
    return {
      kind: 'host-renamed',
      title: 'Samples recorded under another hostname',
      detail: `Sampled as ${recordedHost}; this server now reports ${host}. The hostname changed after the merge (e.g. container recreated).`,
      recordedHost,
    };
  }
  if (diag.host_samples_total === 0) {
    return {
      kind: 'host-never-sampled',
      title: `No merge samples from ${host}`,
      detail: 'tracehouse.merges_history has no rows for this host. Sampler setup: infra/scripts/setup_sampling.sh.',
    };
  }
  const oldestMs = parseUtcDateTimeInput(diag.host_oldest_sample);
  const endMs = parseUtcDateTimeInput(merge.attemptEnd);
  if (Number.isFinite(oldestMs) && Number.isFinite(endMs) && endMs < oldestMs) {
    return {
      kind: 'not-retained',
      title: 'Older than the samples kept',
      detail: `Oldest sample from ${host}: ${diag.host_oldest_sample} UTC.`,
    };
  }
  if (diag.sample_interval_s > 0 && durationS < diag.sample_interval_s) {
    return {
      kind: 'between-samples',
      title: 'Finished between samples',
      detail: `Merge took ${secs(durationS)}; the sampler records every ${secs(diag.sample_interval_s)}.`,
    };
  }
  const interval = diag.sample_interval_s > 0 ? `; sampler interval ${secs(diag.sample_interval_s)}` : '';
  return {
    kind: 'not-sampled',
    title: `No samples from ${host} during this merge`,
    detail: `Merge ran ${secs(durationS)}${interval}. ${diag.host_samples_during > 0
      ? 'Other merges on this host were sampled at the time.'
      : 'No merge on this host was sampled at the time (sampler not running).'}`,
  };
}
