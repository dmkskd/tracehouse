import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import PartLifecycle from './PartLifecycle';

const state = vi.hoisted(() => ({ services: null as unknown }));
vi.mock('../../providers/ClickHouseProvider', () => ({ useClickHouseServices: () => state.services }));
vi.mock('../../stores/clusterStore', () => ({ useClusterStore: (selector: (value: { clusterName: string }) => unknown) => selector({ clusterName: 'prod' }) }));
afterEach(cleanup);
function install(engine = 'ReplicatedMergeTree', hosts = ['a', 'b', 'c', 'd'], failingHost = 'a') {
  const tables = hosts.map((host, index) => ({ host, database: 'app', table: 'events', uuid: `00000000-0000-0000-0000-00000000000${index + 1}`, engine, engine_full: '' }));
  const query = vi.fn().mockImplementation(async (sql: string) => {
    if (sql.includes(':catalog')) return tables;
    if (sql.includes(':Replication identity')) return tables.map((row, index) => ({ ...row, zookeeper_name: 'default', zookeeper_path: `/shard${Math.floor(index / 2) + 1}`, replica_name: row.host, total_replicas: 2 }));
    if (sql.includes(':Shard placement')) return tables.map((row, index) => ({ observer: row.host, cluster: 'prod', shard_num: Math.floor(index / 2) + 1, is_local: 1 }));
    if (sql.includes(':overviewCoverage')) return tables.map(row => ({ ...row, instance_uuid: row.uuid }));
    if (sql.includes(':overviewParts')) return tables.map((row, index) => ({ ...row, partition_id: 'p', parts: 200 - index * 10, bytes: 1000 }));
    if (sql.includes(':overviewActivity')) return [{ ...tables.find(row => row.host === failingHost), failed: 3, mutation_failed: 0 }];
    if (sql.includes(':currentParts')) return [{ bucket: 0, parts: 8, bytes: 1000, rows: 10 }];
    return [];
  });
  state.services = { adapter: { executeQuery: query } };
  return query;
}
describe('logical table entry and replica drill-down', () => {
  it('opens the lifecycle without an infrastructure choice and explains its automatic focus', async () => {
    const query = install();
    render(<PartLifecycle />);
    await screen.findByRole('img', { name: /Current active parts by size/ });
    await screen.findByText(/3 recorded failed merge\/mutation attempts/);
    const select = screen.getByRole('combobox', { name: 'Logical table' });
    expect(select.querySelectorAll('option')).toHaveLength(1);
    expect(select.textContent).toBe('app.events');
    expect(screen.queryByRole('button', { name: 'Inspect replica →' })).not.toBeInTheDocument();
    expect(screen.getByText('Compare servers').closest('details')).not.toHaveAttribute('open');
    expect(await screen.findByRole('button', { name: 'Inspect Shard 1', exact: true })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Inspect Shard 2', exact: true })).toBeInTheDocument();
    expect(query.mock.calls.some(([sql]) => sql.includes(':currentParts'))).toBe(true);
    fireEvent.click(screen.getByText('Compare servers'));
    fireEvent.click(screen.getByRole('button', { name: 'Inspect Shard 1, replica b' }));
    await screen.findByText(/Diagram: Shard 1, replica b/);
    await waitFor(() => expect(query.mock.calls.filter(([sql]) => sql.includes(':currentParts')).at(-1)?.[0]).toContain("hostName() = 'b'"));
    fireEvent.click(screen.getByRole('button', { name: 'Refresh' }));
    await screen.findByText(/Diagram: Shard 1, replica b/);
    fireEvent.click(screen.getByRole('button', { name: 'Return to automatic focus' }));
    await screen.findByText(/Diagram: Shard 1, replica a/);
  });
  it('finds the failing replica without asking the user which shard to inspect', async () => {
    const query = install('ReplicatedMergeTree', ['a', 'b', 'c', 'd'], 'd');
    render(<PartLifecycle />);
    await screen.findByText(/Diagram: Shard 2, replica d/);
    await screen.findByRole('img', { name: /Current active parts by size/ });
    // The detail waits for the comparison's focus; no preliminary load of the first instance.
    expect(query.mock.calls.filter(([sql]) => sql.includes(':currentParts')).every(([sql]) => sql.includes("hostName() = 'd'"))).toBe(true);
  });
  it('drills into a shard from the graph while keeping server comparisons optional', async () => {
    const query = install('ReplicatedMergeTree', ['a', 'b', 'c', 'd'], 'd');
    render(<PartLifecycle />);
    await screen.findByText(/Diagram: Shard 2, replica d/);
    fireEvent.click(await screen.findByRole('button', { name: 'Inspect Shard 1', exact: true }));
    await screen.findByText(/Diagram: Shard 1, replica a/);
    expect(screen.getByText('Compare servers').closest('details')).not.toHaveAttribute('open');
    await waitFor(() => expect(query.mock.calls.filter(([sql]) => sql.includes(':currentParts')).at(-1)?.[0]).toContain("hostName() = 'a'"));
  });
  it('retains an optional partition inspection inside the existing lifecycle view', async () => {
    const query = install();
    render(<PartLifecycle />);
    await screen.findByText(/3 recorded failed merge\/mutation attempts/);
    fireEvent.click(screen.getByText('Compare servers'));
    fireEvent.click(await screen.findByRole('button', { name: 'p · 200 parts →' }));
    await screen.findByRole('img', { name: /Current active parts by size/ });
    expect(screen.getByRole('combobox', { name: 'Partition' })).toHaveValue('p');
    await waitFor(() => expect(query.mock.calls.filter(([sql]) => sql.includes(':currentParts')).at(-1)?.[0]).toContain("partition_id = 'p'"));
  });
  it('enters a single local instance without asking users to choose a server', async () => {
    install('MergeTree', ['a']);
    render(<PartLifecycle />);
    await screen.findByRole('img', { name: /Current active parts by size/ });
    expect(screen.getByRole('combobox', { name: 'Logical table' }).textContent).toBe('app.events');
    expect(screen.getByText('Compare servers').closest('details')).not.toHaveAttribute('open');
  });
  it('shows SharedMergeTree explicitly without fetching replica part counts', async () => {
    const query = install('SharedMergeTree', ['a', 'b']);
    render(<PartLifecycle />);
    await screen.findByText(/SharedMergeTree uses shared part metadata/);
    expect(query.mock.calls.some(([sql]) => sql.includes(':currentParts') || sql.includes(':overviewParts'))).toBe(false);
  });
});
