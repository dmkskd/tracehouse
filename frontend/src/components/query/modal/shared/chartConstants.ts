export type ChartMetric = 'duration' | 'cpu' | 'memory' | 'rows' | 'status';

export const METRIC_COLORS: Record<ChartMetric, string> = {
  duration: '#58a6ff',
  cpu: '#f59e0b',
  memory: '#10b981',
  rows: '#3b82f6',
  status: '#f85149',
};

export const QUERY_KIND_COLORS: Record<string, string> = {
  SELECT: '#3b82f6', INSERT: '#f59e0b', ALTER: '#ef4444',
  CREATE: '#22c55e', DROP: '#f43f5e', SYSTEM: '#8b5cf6', OPTIMIZE: '#06b6d4',
};

