import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { MemoryRouter } from 'react-router-dom';
import { QueryExplorer } from '../QueryExplorer';

const mocks = vi.hoisted(() => ({ run: vi.fn() }));
vi.mock('../../../providers/ClickHouseProvider', () => {
  const services = {
    interactiveQueryService: { run: mocks.run, supportsExplicitQueryId: () => false },
    databaseExplorer: { getFunctions: async () => [] },
  };
  return { useClickHouseServices: () => services };
});
vi.mock('../editor/SqlEditor', () => ({
  SqlEditor: ({ value, onChange }: { value: string; onChange: (value: string) => void }) =>
    <textarea aria-label="Query SQL" value={value} onChange={event => onChange(event.target.value)} />,
}));
vi.mock('../charts3d', () => ({ Chart3DCanvas: () => <div data-testid="3d-chart" /> }));
const values = new Map<string, string>();
vi.stubGlobal('localStorage', { getItem: (key: string) => values.get(key) ?? null, setItem: (key: string, value: string) => values.set(key, value), removeItem: (key: string) => values.delete(key) });

const query = (type = 'bar', style = '2d') => `-- @chart: type=${type} style=${style} group_by=region value=metric series=kind axes=a:metric,b:total ranges=a:0..100,b:0..100
-- @summary: value=total label='Total' unit=s
-- @summary: value=count label='Count'
SELECT 1`;
const rows = [{ region: 'West', metric: 2, kind: 'Work', total: 64, count: '454' }];
beforeEach(() => { values.clear(); mocks.run.mockReset().mockResolvedValue(rows); });
afterEach(cleanup);

describe('Query Explorer structured summaries', () => {
  it.each(['bar', 'line', 'area', 'pie', 'grouped_bar', 'stacked_bar', 'grouped_line', 'radar'])(
    'renders the shared summary for its supported %s chart', async type => {
      render(<MemoryRouter><QueryExplorer urlState={{ sql: query(type), view: 'chart' }} /></MemoryRouter>);
      expect(await screen.findByLabelText('Total: 64 s')).toHaveTextContent('1.1 min');
      expect(screen.getByLabelText('Count: 454')).toHaveTextContent('454');
      fireEvent.click(screen.getByRole('button', { name: 'Table', exact: true }));
      expect(screen.getByLabelText('Total: 64 s')).toBeInTheDocument();
    },
  );

  it('binds summary configuration to executed SQL instead of unexecuted editor changes', async () => {
    render(<MemoryRouter><QueryExplorer urlState={{ sql: query(), view: 'chart' }} /></MemoryRouter>);
    await screen.findByLabelText('Total: 64 s');
    fireEvent.change(screen.getByLabelText('Query SQL'), { target: { value: query().replace("label='Total'", "label='Unexecuted'") } });
    expect(screen.getByLabelText('Total: 64 s')).toBeInTheDocument();
    expect(screen.queryByLabelText('Unexecuted: 64 s')).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: /Run Query/ }));
    expect(await screen.findByLabelText('Unexecuted: 64 s')).toBeInTheDocument();
  });

  it('keeps the newest summary after an older request finishes', async () => {
    let completeOld!: (rows: Record<string, unknown>[]) => void;
    mocks.run.mockImplementationOnce(() => new Promise(resolve => { completeOld = resolve; }));
    render(<MemoryRouter><QueryExplorer urlState={{ sql: query(), view: 'chart' }} /></MemoryRouter>);
    fireEvent.change(screen.getByLabelText('Query SQL'), { target: { value: query().replace("label='Total'", "label='New result'") } });
    // A pending request disables Run Query; changing the time range starts a replacement request.
    fireEvent.click(screen.getByRole('button', { name: '6h', exact: true }));
    await screen.findByLabelText('New result: 64 s');
    await act(async () => { completeOld([{ ...rows[0], total: 999 }]); });
    expect(screen.getByLabelText('New result: 64 s')).toBeInTheDocument();
    expect(screen.queryByLabelText('Total: 999 s')).not.toBeInTheDocument();
  });

  it('does not display metrics in 3D but retains them when switching to table view', async () => {
    render(<MemoryRouter><QueryExplorer urlState={{ sql: query('bar', '3d'), view: 'chart' }} /></MemoryRouter>);
    expect(await screen.findByText('Summaries are available in 2D or table view.')).toBeInTheDocument();
    expect(screen.queryByLabelText('Result summary')).not.toBeInTheDocument();
    fireEvent.click(screen.getByRole('button', { name: 'Table', exact: true }));
    expect(screen.getByLabelText('Total: 64 s')).toBeInTheDocument();
  });
});

describe('Query Explorer table fullscreen', () => {
  it.each(['button', 'keyboard'])('expands and exits table results using the %s without rerunning SQL', async method => {
    const onUrlStateChange = vi.fn();
    render(<MemoryRouter><QueryExplorer urlState={{ sql: 'SELECT region FROM example', view: 'table' }} onUrlStateChange={onUrlStateChange} /></MemoryRouter>);
    await screen.findByText('West');
    const results = screen.getByRole('region', { name: 'Query results' });
    const runs = mocks.run.mock.calls.length;
    if (method === 'button') {
      fireEvent.click(screen.getByRole('button', { name: 'Expand table to fullscreen' }));
    } else {
      fireEvent.keyDown(window, { key: 'f' });
    }
    expect(results).toHaveStyle({ position: 'fixed' });
    expect(onUrlStateChange).toHaveBeenLastCalledWith(expect.objectContaining({ fullscreen: true }));
    expect(screen.getByText('West')).toBeInTheDocument();
    if (method === 'button') {
      fireEvent.click(screen.getByRole('button', { name: 'Exit table fullscreen' }));
    } else {
      fireEvent.keyDown(window, { key: 'Escape' });
    }
    expect(results).toHaveStyle({ position: 'relative' });
    expect(onUrlStateChange).toHaveBeenLastCalledWith(expect.objectContaining({ fullscreen: undefined }));
    expect(mocks.run).toHaveBeenCalledTimes(runs);
  });

  it('restores fullscreen for text-only results and ignores shortcuts while editing SQL', async () => {
    mocks.run.mockResolvedValue([{ region: 'West' }]);
    render(<MemoryRouter><QueryExplorer urlState={{ sql: 'SELECT region FROM example', view: 'table', fullscreen: true }} /></MemoryRouter>);
    await screen.findByText('West');
    const results = screen.getByRole('region', { name: 'Query results' });
    expect(results).toHaveStyle({ position: 'fixed' });
    fireEvent.keyDown(screen.getByLabelText('Query SQL'), { key: 'f' });
    expect(results).toHaveStyle({ position: 'fixed' });
    fireEvent.keyDown(window, { key: 'Escape' });
    expect(results).toHaveStyle({ position: 'relative' });
    expect(screen.getByRole('button', { name: 'Chart', exact: true })).toBeDisabled();
  });
});


describe('Query Explorer fullscreen control consistency', () => {
  it.each(['table', '2d', '3d'] as const)('uses one viewport control for %s results in both fullscreen states', async mode => {
    render(<MemoryRouter><QueryExplorer urlState={{ sql: query('bar', mode === '3d' ? '3d' : '2d'), view: mode === 'table' ? 'table' : 'chart' }} /></MemoryRouter>);
    if (mode === '3d') await screen.findByTestId('3d-chart');
    else await screen.findByLabelText('Total: 64 s');
    if (mode === 'table') fireEvent.click(screen.getByRole('button', { name: 'Table', exact: true }));
    const target = mode === 'table' ? 'table' : 'chart';
    const button = await screen.findByRole('button', { name: `Expand ${target} to fullscreen` });
    expect(screen.getAllByTitle('Fullscreen (f)')).toHaveLength(1);
    expect(button).toHaveStyle({ position: 'absolute', right: '16px', bottom: '16px', width: '32px', height: '32px' });
    // The control is a sibling of the scroll viewport, so scrolling results
    // cannot move it offscreen or change its offset.
    expect(button.parentElement).toHaveStyle({ position: 'relative' });
    expect(button.previousElementSibling).toHaveStyle({ overflow: 'auto' });
    fireEvent.click(button);
    const exit = screen.getByRole('button', { name: `Exit ${target} fullscreen` });
    expect(exit).toHaveStyle({ right: '16px', bottom: '16px', width: '32px', height: '32px' });
    fireEvent.click(exit);
    expect(screen.getByRole('button', { name: `Expand ${target} to fullscreen` })).toBeInTheDocument();
  });
});
