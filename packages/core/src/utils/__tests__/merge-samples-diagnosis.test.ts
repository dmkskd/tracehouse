import { describe, expect, it } from 'vitest';
import { explainMissingMergeSamples } from '../merge-samples-diagnosis.js';
import type { MergeSamplesDiagnosis } from '../../types/merge.js';

const base: MergeSamplesDiagnosis = {
  renamed_hosts: [], host_samples_during: 0, sample_interval_s: 1,
  host_oldest_sample: '2026-12-10 09:00:00.000', host_samples_total: 500,
};
const merge = { hostname: 'ade96e7da9c2', attemptEnd: '2026-12-10 11:16:44.820205', durationMs: 12_033 };

describe('explainMissingMergeSamples', () => {
  it('names the old hostname when samples were recorded under it', () => {
    const r = explainMissingMergeSamples({ ...base, renamed_hosts: ['6e4494a785be'] }, merge);
    expect(r).toMatchObject({ kind: 'host-renamed', recordedHost: '6e4494a785be' });
    expect(r.detail).toContain('6e4494a785be');
    expect(r.detail).toContain('ade96e7da9c2');
  });

  it('reports a host the sampler never recorded', () => {
    expect(explainMissingMergeSamples({ ...base, host_samples_total: 0, host_oldest_sample: '' }, merge).kind).toBe('host-never-sampled');
  });

  it('reports merges older than the oldest kept sample', () => {
    expect(explainMissingMergeSamples({ ...base, host_oldest_sample: '2026-12-10 12:00:00.000' }, merge).kind).toBe('not-retained');
  });

  it('reports merges shorter than the sampling interval', () => {
    const r = explainMissingMergeSamples(base, { ...merge, durationMs: 400 });
    expect(r.kind).toBe('between-samples');
    expect(r.detail).toBe('Merge took 0.4s; the sampler records every 1.0s.');
  });

  it('reports a sampler gap for a long merge with no samples', () => {
    const r = explainMissingMergeSamples(base, merge);
    expect(r.kind).toBe('not-sampled');
    expect(r.detail).toContain('No merge on this host was sampled');
  });
});
