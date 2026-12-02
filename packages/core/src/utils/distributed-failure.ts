/**
 * Failure status of each execution in a distributed query.
 *
 * One error in a distributed query shows up on many query_log rows: the
 * execution where it started, every parent that received it over the wire
 * ("Received from host:port. DB::Exception: ..."), and every sibling the
 * initiator cancelled once it gave up. Each execution gets one status so the
 * views can show where the error started instead of painting every row red.
 */

export type DistributedFailureStatus = 'failed' | 'propagated' | 'cancelled' | 'completed';

/** Display names, kept in one place so a status can be renamed without touching the views. */
export const DISTRIBUTED_FAILURE_STATUS_LABELS: Record<DistributedFailureStatus, string> = {
  failed: 'Failed',
  propagated: 'Propagated',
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

export interface DistributedFailureDetail {
  status: DistributedFailureStatus;
  code?: number;
  /** For a propagated error, the host it came from (the nearest hop), as ClickHouse named it. */
  receivedFrom?: string;
  /** The error text without code prefix, hops, error name or stack trace. */
  message?: string;
}

export interface DistributedFailureReport {
  /** Status of one execution; executions not in the input are completed. */
  statusOf: (queryId: string, hostname: string) => DistributedFailureStatus;
  /** Status, code, source host and message of one execution. */
  detailOf: (queryId: string, hostname: string) => DistributedFailureDetail;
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

function detailOfInput(input: DistributedFailureInput): DistributedFailureDetail {
  const code = exceptionCodeOf(input);
  if (!code && !input.exception) return { status: 'completed' };
  const message = input.exception ? distributedErrorMessage(input.exception) : undefined;
  if (code != null && CANCELLATION_EXCEPTION_CODES.has(code)) return { status: 'cancelled', code, message };
  const hops = receivedFromHosts(input.exception);
  if (hops.length > 0) return { status: 'propagated', code, receivedFrom: hops[0], message };
  return { status: 'failed', code, message };
}

/**
 * Classifies every execution of one distributed query. A failed execution
 * raised the error itself; a propagated one received it from a child; a
 * cancelled one was stopped by its caller.
 */
export function classifyDistributedFailures(executions: DistributedFailureInput[]): DistributedFailureReport {
  const detailByKey = new Map<string, DistributedFailureDetail>();
  const counts: Record<DistributedFailureStatus, number> = {
    failed: 0, propagated: 0, cancelled: 0, completed: 0,
  };
  for (const execution of executions) {
    const detail = detailOfInput(execution);
    detailByKey.set(executionKey(execution.queryId, execution.hostname), detail);
    counts[detail.status] += 1;
  }
  const detailOf = (queryId: string, hostname: string): DistributedFailureDetail =>
    detailByKey.get(executionKey(queryId, hostname)) ?? { status: 'completed' };

  return {
    statusOf: (queryId, hostname) => detailOf(queryId, hostname).status,
    detailOf,
    counts,
  };
}

/**
 * What a status means for one execution, for a hover row, e.g.
 * "Propagated · error from ch-s1r2 (code 241)". Undefined when it completed.
 */
export function describeFailureStatus(detail: DistributedFailureDetail): string | undefined {
  const code = detail.code != null ? ` (code ${detail.code})` : '';
  const label = DISTRIBUTED_FAILURE_STATUS_LABELS[detail.status];
  if (detail.status === 'failed') return `${label} · raised the error${code}`;
  if (detail.status === 'propagated') return `${label} · error from ${detail.receivedFrom}${code}`;
  if (detail.status === 'cancelled') return `${label} · stopped by its caller${code}`;
  return undefined;
}
