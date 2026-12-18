import { render } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import type { MinuteMerge } from '@tracehouse/core';
import { MergeStatusCell } from '../MergeStatusCell';

const merge = (over: Partial<MinuteMerge>): MinuteMerge => ({ host: 'ch-s2r1', database: 'db', table: 't', partition: '1797562800', part: '1797562800_121_242_3',
  kind: 'MergeParts', reason: 'RegularMerge', sources: 11, sourceParts: ['1797562800_121_152_2'], bytes: 0, sizeGroup: -1,
  startMs: Date.UTC(2026, 11, 18, 9, 48, 30), endMs: Date.UTC(2026, 11, 18, 9, 53, 54), error: 0, errorName: 'OK', exception: '', running: false, progress: 1, ...over });

const cell = (node: React.ReactElement) => render(<table><tbody><tr>{node}</tr></tbody></table>).container.querySelector('td')!;

describe('Part flow merge status', () => {
  it('reports the merge in the bar: a failed merge after the minute is failed, with no failures in the minute', () => {
    const td = cell(<MergeStatusCell merge={merge({ error: 241, errorName: 'MEMORY_LIMIT_EXCEEDED' })} failedInMinute={0} errorCode={0} errorName="" />);
    expect(td.textContent).toBe('failed · 241 MEMORY_LIMIT_EXCEEDED');
    expect(td.className).toBe('err');
  });
  it('reports ok, cancelled and running from the merge, ignoring failures in the minute', () => {
    expect(cell(<MergeStatusCell merge={merge({})} failedInMinute={3} errorCode={241} errorName="MEMORY_LIMIT_EXCEEDED" />).textContent).toBe('ok');
    expect(cell(<MergeStatusCell merge={merge({ error: 236, errorName: 'ABORTED' })} failedInMinute={0} errorCode={0} errorName="" />).textContent).toBe('cancelled');
    expect(cell(<MergeStatusCell merge={merge({ running: true, progress: .42 })} failedInMinute={0} errorCode={0} errorName="" />).textContent).toBe('running · 42%');
  });
  it('without a merge: failures in the minute, else empty', () => {
    expect(cell(<MergeStatusCell merge={null} failedInMinute={2} errorCode={241} errorName="MEMORY_LIMIT_EXCEEDED" />).textContent).toBe('failed ×2 · 241 MEMORY_LIMIT_EXCEEDED');
    expect(cell(<MergeStatusCell merge={null} failedInMinute={0} errorCode={0} errorName="" />).textContent).toBe('');
  });
});
