/**
 * Failure status of each execution in a distributed query.
 *
 * One error in a distributed query shows up on many query_log rows: the
 * execution where it started, every parent that received it over the wire
 * ("Received from host:port. DB::Exception: ..."), and every sibling the
 * initiator cancelled once it gave up. Each execution gets one status so the
 * views can show where the error started instead of painting every row red.
 */

export type DistributedFailureStatus = 'failed' | 'downstream_failure' | 'cancelled' | 'completed';

/** Display names, kept in one place so a status can be renamed without touching the views. */
export const DISTRIBUTED_FAILURE_STATUS_LABELS: Record<DistributedFailureStatus, string> = {
  failed: 'Failed',
  downstream_failure: 'Downstream failure',
  cancelled: 'Cancelled',
  completed: 'Completed',
};

/**
 * Exception codes ClickHouse raises when a query is stopped by its caller:
 * 236 ABORTED (the connection to the caller dropped), 394 QUERY_WAS_CANCELLED,
 * 735 QUERY_WAS_CANCELLED_BY_CLIENT.
 */
export const CANCELLATION_EXCEPTION_CODES: ReadonlySet<number> = new Set([236, 394, 735]);

export interface DistributedFailureInput {
  queryId: string;
  hostname: string;
  /** query_log.exception_code; 0 or absent when the query finished. */
  exceptionCode?: number;
  /** query_log.exception. */
  exception?: string;
}

export interface DistributedFailureOrigin {
  /** Set when the execution that failed has a query_log row in the input. */
  queryId?: string;
  /** Host where the error started: the execution's host, or the last hop of a received error. */
  hostname: string;
  code?: number;
  /** The error text without the code prefix, the forwarding hops and the stack trace. */
  message: string;
}

export interface DistributedFailureReport {
  /** Status of one execution; executions not in the input are completed. */
  statusOf: (queryId: string, hostname: string) => DistributedFailureStatus;
  /** Where the error started. Undefined when nothing failed. */
  origin?: DistributedFailureOrigin;
  /** Number of executions per status. */
  counts: Record<DistributedFailureStatus, number>;
}

const RECEIVED_FROM = /Received from ([^\s]+?)(?::\d+)?\. /g;
const CODE_PREFIX = /^Code: (\d+)\.\s*/;

function hostIdentity(hostname: string): string {
  return hostname.split('.')[0] || hostname;
}

function executionKey(queryId: string, hostname: string): string {
  return `${queryId}:${hostIdentity(hostname)}`;
}

function exceptionCodeOf(input: DistributedFailureInput): number | undefined {
  if (input.exceptionCode) return input.exceptionCode;
  const match = input.exception?.match(CODE_PREFIX);
  return match ? Number(match[1]) : undefined;
}

/** Hosts a received error passed through, nearest first. The last one is where it started. */
export function receivedFromHosts(exception: string | undefined): string[] {
  if (!exception) return [];
  return [...exception.matchAll(RECEIVED_FROM)].map(match => match[1]);
}

/** The error text alone: no code prefix, forwarding hops, error name, version or stack trace. */
export function distributedErrorMessage(exception: string): string {
  let text = exception.split(/\n|Stack trace/)[0];
  for (;;) {
    const next = text
      .replace(CODE_PREFIX, '')
      .replace(/^DB::\w*Exception:\s*/, '')
      .replace(/^Received from [^\s]+\.\s*/, '');
    if (next === text) break;
    text = next;
  }
  return text
    .replace(/\s*\(version .*$/, '')
    // The error name repeats the code shown beside the message.
    .replace(/\s*\([A-Z_]+\)$/, '')
    .replace(/[\s.:]+$/, '')
    .trim();
}

function statusOfInput(input: DistributedFailureInput): DistributedFailureStatus {
  const code = exceptionCodeOf(input);
  if (!code && !input.exception) return 'completed';
  if (code != null && CANCELLATION_EXCEPTION_CODES.has(code)) return 'cancelled';
  if (receivedFromHosts(input.exception).length > 0) return 'downstream_failure';
  return 'failed';
}

/**
 * Classifies every execution of one distributed query. A failed execution
 * raised the error itself; a downstream failure received it from a child; a
 * cancelled one was stopped by its caller.
 */
export function classifyDistributedFailures(executions: DistributedFailureInput[]): DistributedFailureReport {
  const statusByKey = new Map<string, DistributedFailureStatus>();
  const counts: Record<DistributedFailureStatus, number> = {
    failed: 0, downstream_failure: 0, cancelled: 0, completed: 0,
  };
  for (const execution of executions) {
    const status = statusOfInput(execution);
    statusByKey.set(executionKey(execution.queryId, execution.hostname), status);
    counts[status] += 1;
  }

  const failed = executions.find(execution => statusOfInput(execution) === 'failed');
  let origin: DistributedFailureOrigin | undefined;
  if (failed) {
    origin = {
      queryId: failed.queryId,
      hostname: failed.hostname,
      code: exceptionCodeOf(failed),
      message: distributedErrorMessage(failed.exception ?? ''),
    };
  } else {
    // The execution that raised the error has no row here (query_log not
    // flushed, or a host outside the input). The received error still names
    // its host and carries its text.
    const downstream = executions.find(execution => statusOfInput(execution) === 'downstream_failure');
    const hops = receivedFromHosts(downstream?.exception);
    if (downstream && hops.length > 0) {
      origin = {
        hostname: hops[hops.length - 1],
        code: exceptionCodeOf(downstream),
        message: distributedErrorMessage(downstream.exception ?? ''),
      };
    }
  }

  return {
    statusOf: (queryId, hostname) => statusByKey.get(executionKey(queryId, hostname)) ?? 'completed',
    origin,
    counts,
  };
}

/**
 * Headline for a failed distributed query, e.g.
 * "Failed: Shard 1 replica on ch-s1r2 · code 241 · 2 downstream failures · 3 cancelled".
 * The error text is left out: it is long, and the origin carries it.
 * `participant` names the origin in the caller's terms (role and host).
 */
export function describeDistributedFailure(report: DistributedFailureReport, participant: string): string | undefined {
  const { origin, counts } = report;
  if (!origin) return undefined;
  const parts = [`${DISTRIBUTED_FAILURE_STATUS_LABELS.failed}: ${participant}`];
  if (origin.code != null) parts.push(`code ${origin.code}`);
  if (counts.downstream_failure > 0) {
    parts.push(`${counts.downstream_failure} ${DISTRIBUTED_FAILURE_STATUS_LABELS.downstream_failure.toLowerCase()}${counts.downstream_failure === 1 ? '' : 's'}`);
  }
  if (counts.cancelled > 0) {
    parts.push(`${counts.cancelled} ${DISTRIBUTED_FAILURE_STATUS_LABELS.cancelled.toLowerCase()}`);
  }
  return parts.join(' · ');
}
