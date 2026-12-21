import { act, render, screen } from '@testing-library/react';
import { useEffect } from 'react';
import { MemoryRouter, useNavigate, type NavigateFunction } from 'react-router-dom';
import { describe, expect, it } from 'vitest';
import { useLinkArrival } from '../useReturnToOrigin';

function Probe({ onNavigate }: { onNavigate: (navigate: NavigateFunction) => void }) {
  const navigate = useNavigate();
  useEffect(() => onNavigate(navigate), [navigate, onNavigate]);
  return <span data-testid="visit">{useLinkArrival()}</span>;
}
const visit = () => screen.getByTestId('visit').textContent;

describe('useLinkArrival', () => {
  it('counts links from the location just left, and keeps the count on the page\'s own URL updates', () => {
    let navigate: NavigateFunction = () => undefined;
    render(<MemoryRouter initialEntries={['/merges?tab=partflow&pf_table=x']}><Probe onNavigate={next => { navigate = next; }} /></MemoryRouter>);
    const from = { path: '/merges?tab=partflow&pf_table=x', label: 'Part flow' };
    // Part flow links to a merge.
    act(() => navigate('/merges?md_part=a', { state: { from } }));
    expect(visit()).toBe('1');
    // Merges rewrites its own URL, keeping that origin.
    act(() => navigate('/merges?md_part=a&timeRange=3+HOUR', { state: { from } }));
    act(() => navigate('/merges?tab=partflow&pf_table=x', { state: { from } }));
    expect(visit()).toBe('1');
    // A second part link from Part flow.
    act(() => navigate('/merges?md_part=b', { state: { from } }));
    expect(visit()).toBe('2');
    // Closing the merge returns to the origin without state.
    act(() => navigate(from.path));
    expect(visit()).toBe('2');
  });
});
