import { describe, it, expect } from 'vitest';
import {
  DEFAULT_HIDDEN_QUERY_ACTIVITY_COLUMNS,
  dropPosition,
  moveQueryActivityColumn,
  resolveQueryActivityColumnOrder,
  visibleQueryActivityColumns,
} from '../queryActivityColumns';

const ids = (columns: { id: string }[]) => columns.map(column => column.id);

describe('visibleQueryActivityColumns', () => {
  it('keeps ID and Query even when listed as hidden', () => {
    const visible = ids(visibleQueryActivityColumns([], ['id', 'query', 'latency']));
    expect(visible).toContain('id');
    expect(visible).toContain('query');
    expect(visible).not.toContain('latency');
  });

  it('shows the default set in default order', () => {
    expect(ids(visibleQueryActivityColumns([], DEFAULT_HIDDEN_QUERY_ACTIVITY_COLUMNS)))
      .toEqual(['shape', 'id', 'type', 'status', 'started', 'user', 'server', 'query', 'duration', 'cpu', 'calls', 'memory', 'latency']);
  });

  it('follows the saved order', () => {
    const order = moveQueryActivityColumn(resolveQueryActivityColumnOrder([]), 'latency', 0);
    expect(ids(visibleQueryActivityColumns(order, DEFAULT_HIDDEN_QUERY_ACTIVITY_COLUMNS)).slice(0, 2)).toEqual(['latency', 'shape']);
  });
});

describe('resolveQueryActivityColumnOrder', () => {
  it('drops unknown ids and places a column missing from the saved order after its default predecessor', () => {
    // Saved before 'cpu', 'calls' and 'latency' existed, with 'duration' moved first.
    const saved = ['duration', 'shape', 'id', 'type', 'status', 'started', 'user', 'server', 'query',
      'memory', 'rows_read', 'bytes_read', 'result', 'pruning', 'removed_column'];
    const order = resolveQueryActivityColumnOrder(saved);
    expect(order.slice(0, 3)).toEqual(['duration', 'cpu', 'calls']);
    expect(order.slice(order.indexOf('memory'), order.indexOf('memory') + 2)).toEqual(['memory', 'latency']);
    expect(order).not.toContain('removed_column');
    expect(order).toHaveLength(17);
  });
});

describe('dropPosition', () => {
  it('lands the dragged column above the drop target in both directions', () => {
    const order = resolveQueryActivityColumnOrder([]);
    const down = moveQueryActivityColumn(order, 'shape', dropPosition(order, 'shape', order.indexOf('status')));
    expect(down.slice(0, 4)).toEqual(['id', 'type', 'shape', 'status']);
    const up = moveQueryActivityColumn(order, 'status', dropPosition(order, 'status', order.indexOf('id')));
    expect(up.slice(0, 3)).toEqual(['shape', 'status', 'id']);
  });
});
