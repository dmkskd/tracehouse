import { describe, expect, it } from 'vitest';
import { classifyDistributedFailures, describeDistributedFailure } from '../distributed-failure.js';

// Shapes taken from a parallel-replicas SELECT on a 2x2 cluster (26.9) where
// the shard 1 reader on ch-s1r2 was stopped by the memory limit.
const OOM = "(total) memory limit exceeded: would use 4.63 GiB (attempt to allocate chunk of 145.79 MiB), current RSS: 6.30 GiB, maximum: 7.38 GiB. OvercommitTracker decision: Query was selected to stop by OvercommitTracker";
const READER_EXCEPTION = `Code: 241. DB::Exception: ${OOM}. (MEMORY_LIMIT_EXCEEDED) (version 26.9.7.9 (official build))`;
const SHARD_LEADER_EXCEPTION = `Code: 241. DB::Exception: Received from ch-s1r2:9000. DB::Exception: ${OOM}.\nStack trace:\n\n0. DB::Exception::Exception`;
const INITIATOR_EXCEPTION = `Code: 241. DB::Exception: Received from ch-s1r1:9000. DB::Exception: Received from ch-s1r2:9000. DB::Exception: ${OOM}. Stack trace:\n\n0. DB::Exception::Exception`;
const ABORTED = 'Code: 236. DB::NetException: Client has dropped the connection, cancel the query. (ABORTED) (version 26.9.7.9 (official build))';

const executions = [
  // The coordinator row carries only the message, so its code comes from the text.
  { queryId: 'root', hostname: 'ch-s1r2.svc.local', exception: INITIATOR_EXCEPTION },
  { queryId: 's1-leader', hostname: 'ch-s1r1', exceptionCode: 241, exception: SHARD_LEADER_EXCEPTION },
  { queryId: 's1-reader-a', hostname: 'ch-s1r1', exceptionCode: 236, exception: ABORTED },
  { queryId: 's1-reader-b', hostname: 'ch-s1r2', exceptionCode: 241, exception: READER_EXCEPTION },
  { queryId: 's2-leader', hostname: 'ch-s2r1', exceptionCode: 236, exception: ABORTED },
  { queryId: 's2-scalar', hostname: 'ch-s2r2', exceptionCode: 0, exception: '' },
];

describe('classifyDistributedFailures', () => {
  it('separates the execution that raised the error from those that received it or were cancelled', () => {
    const report = classifyDistributedFailures(executions);

    expect(report.statusOf('s1-reader-b', 'ch-s1r2')).toBe('failed');
    expect(report.statusOf('s1-leader', 'ch-s1r1')).toBe('downstream_failure');
    // Same host, matched by short name.
    expect(report.statusOf('root', 'ch-s1r2')).toBe('downstream_failure');
    expect(report.statusOf('s1-reader-a', 'ch-s1r1')).toBe('cancelled');
    expect(report.statusOf('s2-leader', 'ch-s2r1')).toBe('cancelled');
    expect(report.statusOf('s2-scalar', 'ch-s2r2')).toBe('completed');
    expect(report.counts).toEqual({ failed: 1, downstream_failure: 2, cancelled: 2, completed: 1 });
    expect(report.origin).toEqual({
      queryId: 's1-reader-b',
      hostname: 'ch-s1r2',
      code: 241,
      message: OOM,
    });
    expect(describeDistributedFailure(report, 'Shard 1 replica on ch-s1r2')).toBe(
      'Failed: Shard 1 replica on ch-s1r2 · code 241 · 2 downstream failures · 2 cancelled',
    );
  });

  it('takes the origin from the last hop when the failing execution has no row', () => {
    const report = classifyDistributedFailures(executions.filter(execution => execution.queryId !== 's1-reader-b'));

    expect(report.counts.failed).toBe(0);
    expect(report.origin).toEqual({ hostname: 'ch-s1r2', code: 241, message: OOM });
  });

  it('reports no origin when every execution completed', () => {
    const report = classifyDistributedFailures([{ queryId: 'root', hostname: 'a', exceptionCode: 0, exception: '' }]);

    expect(report.origin).toBeUndefined();
    expect(describeDistributedFailure(report, 'x')).toBeUndefined();
  });
});
