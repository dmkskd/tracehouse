import { cleanup, render, screen, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { LifecycleCanvas } from './LifecycleCanvas';
import type { LifecycleData } from './usePartLifecycle';
import { MiB, mergeResultsByGroup, type Operation } from './model';

afterEach(cleanup);
const operation = (extra: Partial<Operation> = {}): Operation => ({ name: 'p_1_2_1', kind: 'merge', outcome: 'success', partition: 'p', time: 1, duration: 1000, bytes: 20 * MiB, rows: 1000, sources: [], error: '', code: 0, sourceGroups: [0], workGroup: 0, resultGroup: 2, sourceAges: [], ...extra });
const operations = [operation(), operation(), operation({ kind: 'download' }), operation({ kind: 'mutation' }), operation({ outcome: 'failed', resultGroup: null })];
const data: LifecycleData = { contextKey: 'test', current: [{ bucket: 2, parts: 999, bytes: 1024, rows: 9999 }], operations, reads: [], running: [], mutations: [], partitions: [], errors: {}, truncated: false, readsTruncated: false, start: new Date(0), end: new Date(3600000), received: new Date(), sourceStart: new Date(0) };
const props = { data, magnitude: 'parts' as const, selected: 2, onSelect: vi.fn(), readParts: null, motion: false, onSelectReads: vi.fn() };
describe('historical interval activity presentation', () => {
  it('separates successful local merge outputs from downloads, mutations, failures and current counts', () => {
    expect(mergeResultsByGroup(operations)[2]).toEqual({ parts: 2, bytes: 40 * MiB, rows: 2000 });
    render(<LifecycleCanvas {...props} historical />);
    const group = screen.getByRole('button', { name: 'Inspect 10–100 MiB' });
    expect(within(group).getByText('2')).toBeInTheDocument();
    expect(within(group).getByText('merge results produced')).toBeInTheDocument();
    expect(group.querySelectorAll('path[fill="#d9e6fd"]')).toHaveLength(2);
    expect(screen.queryByText('999')).not.toBeInTheDocument();
    expect(screen.queryByText('count unavailable')).not.toBeInTheDocument();
    expect(screen.getByText('2 merges')).toBeInTheDocument();
    expect(screen.getByText('Cost unavailable')).toBeInTheDocument();
  });
  it('uses actual rows written for historical glyph magnitude and labels that population', () => {
    render(<LifecycleCanvas {...props} historical magnitude="rows" />);
    expect(screen.getByText(/rows written by successful local merges/)).toBeInTheDocument();
    expect(screen.getByText(/not unique table data/)).toBeInTheDocument();
  });
  it('keeps current mode on active parts rather than interval merge results', () => {
    render(<LifecycleCanvas {...props} historical={false} />);
    const group = screen.getByRole('button', { name: 'Inspect 10–100 MiB' });
    expect(within(group).getByText('999')).toBeInTheDocument();
    expect(within(group).getByText('active parts now')).toBeInTheDocument();
  });
  it('summarizes same-group merges without drawing self-loop arrows', () => {
    render(<LifecycleCanvas {...props} data={{ ...data, operations: [operation({ workGroup: 2, resultGroup: 2 })] }} historical={false} />);
    expect(screen.getByText('1 merge within group')).toBeInTheDocument();
    expect(screen.queryByText('1 merges')).not.toBeInTheDocument();
    expect(screen.queryByText('1 merge')).not.toBeInTheDocument();
  });
});
