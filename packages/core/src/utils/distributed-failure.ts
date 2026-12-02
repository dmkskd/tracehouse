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
  /** ClickHouse error name from the exception text, e.g. MEMORY_LIMIT_EXCEEDED, when present. */
  errorName?: string;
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

/** ClickHouse error name in an exception's first line, e.g. "(TOO_SLOW)" gives TOO_SLOW. */
export function exceptionErrorName(exception: string | undefined): string | undefined {
  const firstLine = exception?.split(/\n|Stack trace/)[0] ?? '';
  const names = [...firstLine.matchAll(/\(([A-Z][A-Z0-9_]+)\)/g)];
  return names.length > 0 ? names[names.length - 1][1] : undefined;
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
  const errorName = exceptionErrorName(input.exception);
  if (code != null && CANCELLATION_EXCEPTION_CODES.has(code)) return { status: 'cancelled', code, errorName, message };
  const hops = receivedFromHosts(input.exception);
  if (hops.length > 0) return { status: 'propagated', code, errorName, receivedFrom: hops[0], message };
  return { status: 'failed', code, errorName, message };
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

/** exception_code with its error name when known, e.g. "241 MEMORY_LIMIT_EXCEEDED". */
export function formatExceptionCode(detail: DistributedFailureDetail): string | undefined {
  if (detail.code == null) return undefined;
  return detail.errorName ? `${detail.code} ${detail.errorName}` : String(detail.code);
}

/**
 * One line for a status, e.g. "Propagated · 241 MEMORY_LIMIT_EXCEEDED · received from ch-s1r1".
 * Undefined when it completed.
 */
export function describeFailureStatus(detail: DistributedFailureDetail): string | undefined {
  if (detail.status === 'completed') return undefined;
  const code = formatExceptionCode(detail);
  return [
    DISTRIBUTED_FAILURE_STATUS_LABELS[detail.status],
    ...(code ? [code] : []),
    ...(detail.receivedFrom ? [`received from ${detail.receivedFrom}`] : []),
  ].join(' · ');
}
