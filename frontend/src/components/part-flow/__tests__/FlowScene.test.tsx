import { render } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { emptyFlow, type LoadedFlow } from '@tracehouse/core';
import { FlowScene } from '../FlowScene';

function fixture(): LoadedFlow {
  const minutes = Array.from({ length: 60 }, (_, i) => Date.UTC(2026, 0, 1, 0, i));
  const counts = minutes.map(() => [100, 0, 123, 101, 0, 0]);
  return { key: 'test', start: new Date(minutes[0]), end: new Date(minutes[59]), data: {
    ...emptyFlow({}), minutes, history: { avg: counts, max: counts, min: counts },
    rates: minutes.map(() => ({ newParts: 0, downloaded: 0, removed: 0, failed: 11, failedGroups: [0, 0, 11, 0, 0, 0], insertedParts: 0, dropped: 0, merges: 0, mergedParts: 0 })),
    limits: { host: 'server-a', partition: 'p', total: 123, groups: [0, 0, 123, 0, 0, 0], delay: 200, throw: 300 },
  } };
}

describe('Part flow failure and limit rendering', () => {
  it('colours only the proportional number of blocks and caps the overlay at group height', () => {
    const flow = fixture();
    // One attempt rounds up to a visible block; high counts saturate the group.
    flow.data.rates![0].failedGroups[2] = 1;
    flow.data.rates![1].failedGroups[2] = 10000;
    const { container } = render(<FlowScene flow={flow} value="avg" selectedGroup={null} onSelectGroup={() => {}} scopeHint="test" />);
    const overlays = container.querySelectorAll('[data-failed-blocks]');
    expect(overlays[0].getAttribute('data-failed-blocks')).toBe('1');
    expect(overlays[1].getAttribute('data-failed-blocks')).toBe('15');
    expect(overlays[2].getAttribute('data-failed-blocks')).toBe('2');
    expect(overlays[2].getAttribute('fill')).toBe('#c64c59');
    expect(overlays[2].getAttribute('stroke')).toBeNull();
  });

  it('draws a partition threshold only when the selected server and partition match the history', () => {
    const props = { flow: fixture(), value: 'avg' as const, selectedGroup: null, onSelectGroup: () => {}, partition: 'p', scopeHint: 'test' };
    const { container, rerender } = render(<FlowScene {...props} limitAppliesToHistory={false} />);
    expect(container.querySelectorAll('line[stroke-dasharray="5 4"]')).toHaveLength(0);
    rerender(<FlowScene {...props} limitAppliesToHistory />);
    expect(container.querySelectorAll('line[stroke-dasharray="5 4"]').length).toBeGreaterThan(0);
  });
});
