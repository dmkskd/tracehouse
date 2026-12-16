import { fireEvent, render, screen } from '@testing-library/react';
import { beforeAll, describe, expect, it, vi } from 'vitest';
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
    const { container } = render(<FlowScene flow={flow} value="avg" selected={null} onSelect={() => {}} scopeHint="test" />);
    const overlays = container.querySelectorAll('[data-failed-blocks]');
    expect(overlays[0].getAttribute('data-failed-blocks')).toBe('1');
    expect(overlays[1].getAttribute('data-failed-blocks')).toBe('15');
    expect(overlays[2].getAttribute('data-failed-blocks')).toBe('2');
    expect(overlays[2].getAttribute('fill')).toBe('#c64c59');
    expect(overlays[2].getAttribute('stroke')).toBeNull();
  });

  it('draws a partition threshold only when the selected server and partition match the history', () => {
    const props = { flow: fixture(), value: 'avg' as const, selected: null, onSelect: () => {}, partition: 'p', scopeHint: 'test' };
    const { container, rerender } = render(<FlowScene {...props} limitAppliesToHistory={false} />);
    expect(container.querySelectorAll('line[stroke-dasharray="5 4"]')).toHaveLength(0);
    rerender(<FlowScene {...props} limitAppliesToHistory />);
    expect(container.querySelectorAll('line[stroke-dasharray="5 4"]').length).toBeGreaterThan(0);
  });
});

describe('Part flow pointer', () => {
  // jsdom has no SVG geometry: screen coordinates pass through as SVG coordinates.
  beforeAll(() => {
    vi.stubGlobal('DOMPoint', class { constructor(public x: number, public y: number) {} matrixTransform() { return this; } });
    Object.defineProperty(SVGElement.prototype, 'getScreenCTM', { configurable: true, value: () => ({ inverse: () => ({}) }) });
  });
  // Fixture column 10: 101 parts in 100 MiB–1 GiB at the bottom (y 380 up), L0 on top of the stack, empty above y ~150.
  const setup = () => {
    const onSelect = vi.fn();
    const { container } = render(<FlowScene flow={fixture()} value="avg" selected={null} onSelect={onSelect} scopeHint="test" />);
    return { onSelect, container, layer: container.querySelector('[data-pointer-layer]')! };
  };
  const x = 64 + 10.5 * (1160 / 60);

  it('shows the size group of the block under the pointer and selects it on click', () => {
    const { onSelect, container, layer } = setup();
    fireEvent.mouseMove(layer, { clientX: x, clientY: 375 });
    expect(container.querySelector('[data-block-tooltip]')?.textContent).toContain('100 MiB–1 GiB');
    expect(container.querySelector('[data-outlined-block]')?.getAttribute('data-outlined-block')).toBe('100 MiB–1 GiB');
    fireEvent.click(layer);
    expect(onSelect).toHaveBeenCalledWith({ group: 3, column: expect.objectContaining({ startMs: Date.UTC(2026, 0, 1, 0, 10) }) });
  });

  it('shows the column tooltip above the stack and pins the column on click', () => {
    const { onSelect, container, layer } = setup();
    fireEvent.mouseMove(layer, { clientX: x, clientY: 145 });
    expect(container.querySelector('[data-block-tooltip]')).toBeNull();
    expect(screen.getByText(/avg active parts/)).toBeInTheDocument();
    fireEvent.click(layer);
    expect(onSelect).not.toHaveBeenCalled();
    fireEvent.mouseLeave(layer);
    expect(screen.getByText(/· pinned/)).toBeInTheDocument();
  });
});
