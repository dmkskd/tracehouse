import { describe, it, expect } from 'vitest';
import {
  dropPosition,
  moveColumn,
  resolveColumnOrder,
  visibleColumns,
} from '../tableColumns';
import { DEFAULT_HIDDEN_QUERY_ACTIVITY_COLUMNS, QUERY_ACTIVITY_COLUMNS } from '../../components/query/queryActivityColumns';

const ids = (columns: { id: string }[]) => columns.map(column => column.id);

describe('visibleColumns', () => {
  it('keeps ID and Query even when listed as hidden', () => {
    const visible = ids(visibleColumns(QUERY_ACTIVITY_COLUMNS, resolveColumnOrder(QUERY_ACTIVITY_COLUMNS, []), ['id', 'query', 'latency']));
    expect(visible).toContain('id');
    expect(visible).toContain('query');
    expect(visible).not.toContain('latency');
  });

  it('shows the default set in default order', () => {
    expect(ids(visibleColumns(QUERY_ACTIVITY_COLUMNS, resolveColumnOrder(QUERY_ACTIVITY_COLUMNS, []), DEFAULT_HIDDEN_QUERY_ACTIVITY_COLUMNS)))
      .toEqual(['shape', 'id', 'type', 'status', 'started', 'user', 'server', 'query', 'duration', 'cpu', 'calls', 'memory', 'latency']);
  });

  it('follows the saved order', () => {
    const order = moveColumn(resolveColumnOrder(QUERY_ACTIVITY_COLUMNS, []), 'latency', 0);
    expect(ids(visibleColumns(QUERY_ACTIVITY_COLUMNS, order, DEFAULT_HIDDEN_QUERY_ACTIVITY_COLUMNS)).slice(0, 2)).toEqual(['latency', 'shape']);
  });
});

describe('resolveColumnOrder', () => {
  it('drops unknown ids and places a column missing from the saved order after its default predecessor', () => {
    // Saved before 'cpu', 'calls' and 'latency' existed, with 'duration' moved first.
    const saved = ['duration', 'shape', 'id', 'type', 'status', 'started', 'user', 'server', 'query',
      'memory', 'rows_read', 'bytes_read', 'result', 'pruning', 'removed_column'];
    const order = resolveColumnOrder(QUERY_ACTIVITY_COLUMNS, saved);
    expect(order.slice(0, 3)).toEqual(['duration', 'cpu', 'calls']);
    expect(order.slice(order.indexOf('memory'), order.indexOf('memory') + 2)).toEqual(['memory', 'latency']);
    expect(order).not.toContain('removed_column');
    expect(order).toHaveLength(17);
  });
});

describe('dropPosition', () => {
  it('lands the dragged column above the drop target in both directions', () => {
    const order = resolveColumnOrder(QUERY_ACTIVITY_COLUMNS, []);
    const down = moveColumn(order, 'shape', dropPosition(order, 'shape', order.indexOf('status')));
    expect(down.slice(0, 4)).toEqual(['id', 'type', 'shape', 'status']);
    const up = moveColumn(order, 'status', dropPosition(order, 'status', order.indexOf('id')));
    expect(up.slice(0, 3)).toEqual(['shape', 'status', 'id']);
  });
});
