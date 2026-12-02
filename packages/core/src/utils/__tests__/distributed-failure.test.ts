import { describe, expect, it } from 'vitest';
import { classifyDistributedFailures, describeFailureStatus } from '../distributed-failure.js';

// Shapes taken from a parallel-replicas SELECT on a 2x2 cluster (26.9) where
// the shard 1 reader on ch-s1r2 was stopped by the memory limit.
const OOM = "(total) memory limit exceeded: would use 4.63 GiB (attempt to allocate chunk of 145.79 MiB), current RSS: 6.30 GiB, maximum: 7.38 GiB. OvercommitTracker decision: Query was selected to stop by OvercommitTracker";
const READER_EXCEPTION = `Code: 241. DB::Exception: ${OOM}. (MEMORY_LIMIT_EXCEEDED) (version 26.9.7.9 (official build))`;
const SHARD_LEADER_EXCEPTION = `Code: 241. DB::Exception: Received from ch-s1r2:9000. DB::Exception: ${OOM}.\nStack trace:\n\n0. DB::Exception::Exception`;
const INITIATOR_EXCEPTION = `Code: 241. DB::Exception: Received from ch-s1r1:9000. DB::Exception: Received from ch-s1r2:9000. DB::Exception: ${OOM}. Stack trace:\n\n0. DB::Exception::Exception`;
const ABORTED = 'Code: 236. DB::NetException: Client has dropped the connection, cancel the query. (ABORTED) (version 26.9.7.9 (official build))';

const executions = [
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
    expect(report.statusOf('s1-leader', 'ch-s1r1')).toBe('propagated');
    // Same host, matched by short name.
    expect(report.statusOf('root', 'ch-s1r2')).toBe('propagated');
    expect(report.statusOf('s1-reader-a', 'ch-s1r1')).toBe('cancelled');
    expect(report.statusOf('s2-leader', 'ch-s2r1')).toBe('cancelled');
    expect(report.statusOf('s2-scalar', 'ch-s2r2')).toBe('completed');
    expect(report.counts).toEqual({ failed: 1, propagated: 2, cancelled: 2, completed: 1 });
  });

  it('describes each status in ClickHouse terms: code, error name and the nearest hop', () => {
    const report = classifyDistributedFailures(executions);

    expect(report.detailOf('s1-reader-b', 'ch-s1r2')).toEqual({
      status: 'failed', code: 241, errorName: 'MEMORY_LIMIT_EXCEEDED', message: OOM,
    });
    expect(describeFailureStatus(report.detailOf('s1-reader-b', 'ch-s1r2'))).toBe('Failed · 241 MEMORY_LIMIT_EXCEEDED');
    // The coordinator row carries only the message, so its code comes from the
    // text; the forwarded text has no error name before the stack trace.
    expect(describeFailureStatus(report.detailOf('root', 'ch-s1r2'))).toBe('Propagated · 241 · received from ch-s1r1');
    expect(describeFailureStatus(report.detailOf('s1-leader', 'ch-s1r1'))).toBe('Propagated · 241 · received from ch-s1r2');
    expect(describeFailureStatus(report.detailOf('s2-leader', 'ch-s2r1'))).toBe('Cancelled · 236 ABORTED');
    expect(describeFailureStatus(report.detailOf('s2-scalar', 'ch-s2r2'))).toBeUndefined();
  });
});
