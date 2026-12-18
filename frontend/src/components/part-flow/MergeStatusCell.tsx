import { mergeStatus, type MinuteMerge } from '@tracehouse/core';
import { countLabel } from './format';

/** Status of the merge in the row's bar; without one, failed merges with the part as a source in the minute. */
export function MergeStatusCell({ merge, failedInMinute, errorCode, errorName }: { merge: MinuteMerge | null; failedInMinute: number; errorCode: number; errorName: string }) {
  const status = mergeStatus(merge, failedInMinute);
  if (status === 'running') return <td className="muted">{`running · ${Math.round(merge!.progress * 100)}%`}</td>;
  if (status === 'failed' && merge) return <td className="err">{`failed · ${merge.error} ${merge.errorName}`}</td>;
  if (status === 'failed') return <td className="err">{`failed ×${countLabel(failedInMinute)} · ${errorCode} ${errorName}`}</td>;
  if (status === 'none') return <td />;
  return <td className="muted">{status}</td>;
}
