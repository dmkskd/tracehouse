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
  it('explains each change-lane axis tick on hover or focus without a static axis legend', () => {
    const flow = fixture();
    flow.data.pool = { host: 'server-a', freeToLower: 8, minutes: flow.data.minutes.map(() => ({ size: 32, tasks: 4, scope: 1 })) };
    const { container } = render(<FlowScene flow={flow} value="avg" selected={null} onSelect={() => {}} scopeHint="test" />);
    expect(container.textContent).not.toContain('Left axis:');
    expect(container.textContent).not.toContain('Right axis:');
    for (const [tick, text] of [
      ['left-+1', '+1: increase in active parts'], ['left-−1', '−1: decrease in active parts'], ['left-0', '0: no change in active parts'],
      ['right-32', '32 concurrent task slots'], ['right-24', 'ClickHouse reduces the maximum merge size.'], ['right-0', 'Background bars · minute average'],
    ]) {
      const target = container.querySelector(`[data-change-axis-tick="${tick}"]`)!;
      fireEvent.mouseEnter(target);
      expect(container.querySelector('[data-change-axis-tooltip]')?.textContent).toContain(text);
      fireEvent.mouseLeave(target);
      expect(container.querySelector('[data-change-axis-tooltip]')).toBeNull();
    }
    const capacity = container.querySelector('[data-change-axis-tick="right-32"]')!;
    fireEvent.focus(capacity);
    expect(container.querySelector('[data-change-axis-tooltip]')?.textContent).toContain('Merge / mutation pool capacity');
    fireEvent.blur(capacity);
    expect(container.querySelector('[data-change-axis-tooltip]')).toBeNull();
  });

  it('outlines distinct affected parts, preserving size-group fill and ignoring repeated attempts for height', () => {
    const flow = fixture();
    const start = flow.data.minutes[0], sources = Array.from({ length: 10 }, (_, i) => `part-${i}`);
    flow.data.mergeActivity = {
      parts: [...sources.map(key => ({ key, group: 2, bornMs: start - 60000, diedMs: null, count: 1 })),
        { key: 'remaining', group: 2, bornMs: start - 60000, diedMs: null, count: 113 }],
      failures: [0, 1].flatMap(minute => Array.from({ length: minute ? 100 : 1 }, () => ({ timeMs: start + minute * 60000 + 1000, sources, groups: [2] }))),
      successes: [],
    };
    const { container } = render(<FlowScene flow={flow} value="avg" selected={null} onSelect={() => {}} scopeHint="test" />);
    const overlays = container.querySelectorAll('[data-affected-parts]');
    expect(overlays).toHaveLength(2);
    expect(overlays[0].getAttribute('data-affected-parts')).toBe('10');
    expect(overlays[0].getAttribute('height')).toBe(overlays[1].getAttribute('height'));
    expect(overlays[0].getAttribute('fill')).toBe('none');
    expect(overlays[0].getAttribute('stroke')).toBe('#c64c59');
    expect(container.querySelector('[data-failed-blocks]')).toBeNull();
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

  it('separates affected parts from attempts and makes the last-success reference explicit', () => {
    const flow = fixture(), start = flow.data.minutes[0];
    flow.data.mergeActivity = {
      parts: [{ key: 'part', group: 3, bornMs: start - 60000, diedMs: null, count: 1 }],
      failures: Array.from({ length: 10 }, () => ({ timeMs: start + 10 * 60000 + 1000, sources: ['part'], groups: [3] })),
      successes: [{ timeMs: start + 5 * 60000, groups: [3] }, { timeMs: start + 20 * 60000, groups: [3] }],
    };
    const { container } = render(<FlowScene flow={flow} value="avg" selected={null} onSelect={() => {}} scopeHint="test" />);
    fireEvent.mouseMove(container.querySelector('[data-pointer-layer]')!, { clientX: x, clientY: 375 });
    const tooltip = container.querySelector('[data-block-tooltip]')!;
    expect(tooltip.textContent).toContain('Involved in failed merges1 / 1');
    expect(tooltip.textContent).toContain('Failed attempts involving this group10');
    expect(tooltip.textContent).toContain('Last successful merge from this group');
    expect(tooltip.textContent).toContain('6m before interval end');
  });
});
