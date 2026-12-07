import React, { useState } from 'react';
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { ColumnFilterButton } from '../ColumnFilterButton';
import { choiceColumnFilter, numericColumnFilter } from '../../../utils/columnFilterSpecs';

interface Filter { minMs?: number; maxMs?: number; kind?: string[] }
const duration = numericColumnFilter<Filter>({ kind: 'duration_ms', minKey: 'minMs', maxKey: 'maxMs', placeholder: '>1s' });

function Harness({ initial = {}, onChange }: { initial?: Filter; onChange: (patch: Partial<Filter>) => void }) {
  const [filter, setFilter] = useState<Filter>(initial);
  return (
    <div>
      <ColumnFilterButton label="Duration" spec={duration} filter={filter} onFilterChange={patch => { onChange(patch); setFilter(f => ({ ...f, ...patch })); }} />
      <button type="button" onClick={() => setFilter({})}>clear elsewhere</button>
      <span data-testid="outside">outside</span>
    </div>
  );
}

afterEach(() => { cleanup(); vi.useRealTimers(); });

describe('ColumnFilterButton', () => {
  it('applies typed text when the panel closes before the pause ends', () => {
    const onChange = vi.fn();
    render(<Harness onChange={onChange} />);
    fireEvent.click(screen.getByRole('button', { name: 'Filter Duration' }));
    fireEvent.change(screen.getByRole('textbox', { name: 'Filter Duration' }), { target: { value: '>1s' } });
    fireEvent.mouseDown(screen.getByTestId('outside'));
    expect(onChange).toHaveBeenCalledWith({ minMs: 1001, maxMs: undefined });
    expect(screen.getByRole('button', { name: 'Filter Duration: >1s' })).toBeTruthy();
  });

  it('follows a change made elsewhere instead of re-applying old text', () => {
    vi.useFakeTimers();
    const onChange = vi.fn();
    render(<Harness initial={{ minMs: 1001 }} onChange={onChange} />);
    fireEvent.click(screen.getByRole('button', { name: 'Filter Duration: >1s' }));
    fireEvent.click(screen.getByRole('button', { name: 'clear elsewhere' }));
    act(() => { vi.advanceTimersByTime(1000); });
    expect(onChange).not.toHaveBeenCalled();
    expect((screen.getByRole('textbox', { name: 'Filter Duration' }) as HTMLInputElement).value).toBe('');
  });

  it('shows an error when choice values fail to load', async () => {
    const kinds = choiceColumnFilter<Filter>({ key: 'kind', loadOptions: () => Promise.reject(new Error('no grant')) });
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    render(<ColumnFilterButton label="Type" spec={kinds} filter={{}} onFilterChange={() => undefined} />);
    fireEvent.click(screen.getByRole('button', { name: 'Filter Type' }));
    expect(await screen.findByText('Could not load values: no grant')).toBeTruthy();
  });
});
