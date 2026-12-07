/**
 * Query Store - Zustand store for managing query monitoring state
 * 
 * This store handles running queries and query history with filtering/sorting.
 * 
 */

import { create } from 'zustand';
import { useMonitoringCapabilitiesStore } from './monitoringCapabilitiesStore';
import type {
  QueryMetrics,
  QueryHistoryItem,
  QueryAnalyzer,
} from '@tracehouse/core';
import { useGlobalLastUpdatedStore } from './refreshSettingsStore';
import { DEFAULT_INTERVAL_MS } from '../services/pollingService';
import { resolveTrackerTimeRange, type ResolvedTrackerTimeRange } from '../utils/trackerTimeRange';

// Re-export core types for consumers that import from this store.
// RunningQuery is an alias for QueryMetrics (core name) to preserve
// backward compatibility with existing component code.
export type RunningQuery = QueryMetrics;
export type { QueryHistoryItem };

/** Default history lookback window in milliseconds (1 hour). */
export const DEFAULT_HISTORY_WINDOW_MS = 1 * 60 * 60 * 1000;

// Filter options for query history
export interface QueryHistoryFilter {
  quickFilter?: 'running' | 'recent' | 'failed' | 'slow';
  timeRange?: string;
  startTime?: string;
  endTime?: string;
  /** Exact user names (filter-bar chips, ?user= links) */
  user?: string[];
  /** Parts of user names, case-insensitive (User column filter) */
  userContains?: string[];
  queryId?: string[];
  queryText?: string;
  /** Inclusive bounds; the column filters and filter bar set them from text like ">1s <5s". */
  minDurationMs?: number;
  maxDurationMs?: number;
  minMemoryBytes?: number;
  maxMemoryBytes?: number;
  minCpuUs?: number;
  maxCpuUs?: number;
  minCalls?: number;
  maxCalls?: number;
  hostname?: string[];
  limit?: number;
  excludeAppQueries?: boolean;
  queryKind?: string[];
  status?: string[];
  exceptionCode?: number[];
  database?: string[];
  table?: string[];
}

// Sort options for query history
export type SortField = 
  | 'query_start_time' 
  | 'query_duration_ms' 
  | 'read_rows' 
  | 'read_bytes' 
  | 'result_rows' 
  | 'memory_usage'
  | 'efficiency_score'
  | 'cpu_time_us'
  | 'calls'
  | 'status'
  | 'query_kind'
  | 'user'
  | 'hostname';

export type SortDirection = 'asc' | 'desc';

export interface QueryHistorySort {
  field: SortField;
  direction: SortDirection;
}

// WebSocket connection status (kept for backward compatibility)
export type WebSocketStatus = 'disconnected' | 'connecting' | 'connected' | 'error';

// Legacy WebSocket message types (kept for backward compatibility)
export type QueryWebSocketMessage =
  | { type: 'queries'; data: { queries: RunningQuery[] } | RunningQuery[]; timestamp: string }
  | { type: 'error'; error: string; timestamp: string }
  | { type: 'connected'; connectionId: string; timestamp: string };

// Query store state
interface QueryState {
  runningQueries: RunningQuery[];
  
  queryHistory: QueryHistoryItem[];
  
  selectedQuery: RunningQuery | QueryHistoryItem | null;
  selectedQueryType: 'running' | 'history' | null;
  
  historyFilter: QueryHistoryFilter;
  historySort: QueryHistorySort;
  
  // Polling/connection state (kept for backward compatibility)
  wsStatus: WebSocketStatus;
  wsError: string | null;
  lastUpdated: Date | null;
  
  // Loading states
  isLoadingHistory: boolean;
  isKillingQuery: boolean;
  
  // Error state
  error: string | null;
  
  // Actions
  setRunningQueries: (queries: RunningQuery[]) => void;
  setQueryHistory: (history: QueryHistoryItem[]) => void;
  selectQuery: (query: RunningQuery | QueryHistoryItem | null, type: 'running' | 'history' | null) => void;
  setHistoryFilter: (filter: Partial<QueryHistoryFilter>) => void;
  /** Replace the filter with the defaults plus `filter`: a link describes the whole state. */
  resetHistoryFilter: (filter?: Partial<QueryHistoryFilter>) => void;
  setHistorySort: (sort: QueryHistorySort) => void;
  setWsStatus: (status: WebSocketStatus) => void;
  setWsError: (error: string | null) => void;
  setIsLoadingHistory: (loading: boolean) => void;
  setIsKillingQuery: (killing: boolean) => void;
  setError: (error: string | null) => void;
  clearError: () => void;
  clearQueries: () => void;
}

// Default filter: last 1 hour, limit 100
const DEFAULT_HISTORY_FILTER: QueryHistoryFilter = {
  timeRange: '1 HOUR',
  limit: 100,
};

export const useQueryStore = create<QueryState>((set) => ({
  // Initial state
  runningQueries: [],
  queryHistory: [],
  selectedQuery: null,
  selectedQueryType: null,
  
  historyFilter: DEFAULT_HISTORY_FILTER,
  
  // Default sort: by start time descending
  historySort: {
    field: 'query_start_time',
    direction: 'desc',
  },
  
  wsStatus: 'connecting',
  wsError: null,
  lastUpdated: null,
  isLoadingHistory: false,
  isKillingQuery: false,
  error: null,

  // Actions
  setRunningQueries: (queries) => {
    set({ 
      runningQueries: queries, 
      lastUpdated: new Date(),
      wsError: null,
    });
    useGlobalLastUpdatedStore.getState().touch();
  },
  
  setQueryHistory: (history) => {
    set({ queryHistory: history });
    useGlobalLastUpdatedStore.getState().touch();
  },
  
  selectQuery: (query, type) => set({ 
    selectedQuery: query, 
    selectedQueryType: type,
  }),
  
  setHistoryFilter: (filter) => set((state) => ({
    historyFilter: { ...state.historyFilter, ...filter },
  })),

  resetHistoryFilter: (filter = {}) => set({
    historyFilter: { ...DEFAULT_HISTORY_FILTER, ...filter },
  }),
  
  setHistorySort: (sort) => set({ historySort: sort }),
  
  setWsStatus: (status) => set({ wsStatus: status }),
  
  setWsError: (error) => set({ 
    wsError: error, 
    wsStatus: error ? 'error' : 'disconnected',
  }),
  
  setIsLoadingHistory: (loading) => set({ isLoadingHistory: loading }),
  
  setIsKillingQuery: (killing) => set({ isKillingQuery: killing }),
  
  setError: (error) => set({ error }),
  
  clearError: () => set({ error: null }),
  
  clearQueries: () => set({
    runningQueries: [],
    queryHistory: [],
    selectedQuery: null,
    selectedQueryType: null,
    lastUpdated: null,
  }),
}));

/**
 * QueryWebSocket — polls QueryAnalyzer service for running queries.
 * Replaces the old WebSocket-based approach with polling via the service layer.
 * Maintains the same external API (connect/disconnect/isConnected) for
 * backward compatibility.
 */
export class QueryWebSocket {
  private intervalId: ReturnType<typeof setInterval> | null = null;
  private queryAnalyzer: QueryAnalyzer;
  private pollingIntervalMs: number;
  private resultLimit?: number;
  private isRunning = false;

  constructor(
    queryAnalyzer: QueryAnalyzer,
    pollingIntervalMs: number = DEFAULT_INTERVAL_MS,
    resultLimit?: number,
  ) {
    this.queryAnalyzer = queryAnalyzer;
    this.pollingIntervalMs = pollingIntervalMs;
    this.resultLimit = resultLimit;
  }

  /**
   * Start polling for running queries
   */
  connect(): void {
    if (this.isRunning) return;

    this.isRunning = true;
    const store = useQueryStore.getState();
    store.setWsStatus('connected');
    store.setWsError(null);

    // Fetch immediately, then start interval
    this.fetchQueries();
    if (this.pollingIntervalMs > 0) {
      this.intervalId = setInterval(() => this.fetchQueries(), this.pollingIntervalMs);
    }
  }

  /**
   * Stop polling
   */
  disconnect(): void {
    this.isRunning = false;
    if (this.intervalId) {
      clearInterval(this.intervalId);
      this.intervalId = null;
    }

    const store = useQueryStore.getState();
    store.setWsStatus('disconnected');
  }

  /**
   * Check if polling is active
   */
  isConnected(): boolean {
    return this.isRunning;
  }

  /**
   * Fetch running queries from the QueryAnalyzer service
   */
  private async fetchQueries(): Promise<void> {
    const store = useQueryStore.getState();
    try {
      const queries = await this.queryAnalyzer.getRunningQueries(this.resultLimit, {
        normalizedQueryHash: useMonitoringCapabilitiesStore.getState().flags.hasProcessesNormalizedQueryHash,
      });
      store.setRunningQueries(queries);
    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : 'Failed to fetch queries';
      store.setWsError(errorMessage);
    }
  }
}

/**
 * API functions for query operations.
 * 
 * Each function accepts a QueryAnalyzer service instance (from ClickHouseProvider)
 * instead of a connectionId string.
 */
export const queryApi = {
  /**
   * Fetch running queries
   */
  async fetchRunningQueries(service: QueryAnalyzer, limit?: number): Promise<RunningQuery[]> {
    return service.getRunningQueries(limit, {
      normalizedQueryHash: useMonitoringCapabilitiesStore.getState().flags.hasProcessesNormalizedQueryHash,
    });
  },

  /**
   * Fetch query history with filters
   */
  async fetchQueryHistory(
    service: QueryAnalyzer,
    filter: QueryHistoryFilter,
    sort?: QueryHistorySort,
    range: ResolvedTrackerTimeRange = resolveTrackerTimeRange(
      filter.timeRange, filter.startTime, filter.endTime,
    ),
  ): Promise<QueryHistoryItem[]> {
    const { startTime, endTime } = range;
    // Core owns the conservative event_date buffer; pass the actual UTC day.
    const startDate = new Date(startTime)
      .toISOString()
      .split('T')[0]!;

    return service.getQueryHistory({
      start_date: startDate!,
      start_time: startTime,
      end_time: endTime,
      limit: filter.limit ?? 100,
      user: filter.user,
      user_contains: filter.userContains,
      query_id: filter.queryId,
      query_text: filter.queryText,
      min_duration_ms: filter.minDurationMs,
      max_duration_ms: filter.maxDurationMs,
      min_memory_bytes: filter.minMemoryBytes,
      max_memory_bytes: filter.maxMemoryBytes,
      min_cpu_us: filter.minCpuUs,
      max_cpu_us: filter.maxCpuUs,
      min_calls: filter.minCalls,
      max_calls: filter.maxCalls,
      exclude_app_queries: filter.excludeAppQueries,
      query_kind: filter.queryKind,
      status: filter.status,
      exception_code: filter.exceptionCode,
      database: filter.database,
      table: filter.table,
      hostname: filter.hostname,
      order_by: sort?.field,
      order_dir: sort?.direction,
    });
  },

  /**
   * Kill a running query
   */
  async killQuery(service: QueryAnalyzer, queryId: string): Promise<{ success: boolean; message: string }> {
    try {
      await service.killQuery(queryId);
      return { success: true, message: 'Query killed successfully' };
    } catch (error) {
      return { success: false, message: error instanceof Error ? error.message : 'Unknown error' };
    }
  },
};

// Re-export shared formatters for backward compatibility
export { formatBytes, formatDuration } from '../utils/formatters';

/**
 * Format number with thousands separator
 */
export function formatNumber(num: number): string {
  return num.toLocaleString();
}

/**
 * Sort query history items
 */
/** Running first, then errors, then successes when sorting by status descending. */
function statusRank(item: QueryHistoryItem): number {
  if (item.type === 'running') return 2;
  return item.exception || item.type === 'error' || item.type === 'ExceptionWhileProcessing' ? 1 : 0;
}

/**
 * @param callsByHash executions per normalized_query_hash, from the latency
 *   trends; only used when sorting by 'calls'.
 */
export function sortQueryHistory(
  items: QueryHistoryItem[],
  sort: QueryHistorySort,
  callsByHash?: (hash: string | undefined) => number | undefined,
): QueryHistoryItem[] {
  return [...items].sort((a, b) => {
    let aVal: number | string;
    let bVal: number | string;
    
    switch (sort.field) {
      case 'query_start_time':
        aVal = new Date(a.query_start_time).getTime();
        bVal = new Date(b.query_start_time).getTime();
        break;
      case 'query_duration_ms':
        aVal = a.query_duration_ms;
        bVal = b.query_duration_ms;
        break;
      case 'read_rows':
        aVal = a.read_rows;
        bVal = b.read_rows;
        break;
      case 'read_bytes':
        aVal = a.read_bytes;
        bVal = b.read_bytes;
        break;
      case 'result_rows':
        aVal = a.result_rows;
        bVal = b.result_rows;
        break;
      case 'memory_usage':
        aVal = a.memory_usage;
        bVal = b.memory_usage;
        break;
      case 'efficiency_score':
        aVal = a.efficiency_score ?? -1;
        bVal = b.efficiency_score ?? -1;
        break;
      case 'cpu_time_us':
        aVal = a.cpu_time_us ?? -1;
        bVal = b.cpu_time_us ?? -1;
        break;
      case 'calls':
        aVal = a.calls ?? callsByHash?.(a.normalized_query_hash) ?? -1;
        bVal = b.calls ?? callsByHash?.(b.normalized_query_hash) ?? -1;
        break;
      case 'status':
        aVal = statusRank(a);
        bVal = statusRank(b);
        break;
      case 'query_kind':
        aVal = a.query_kind.toLowerCase();
        bVal = b.query_kind.toLowerCase();
        break;
      case 'user':
        aVal = a.user.toLowerCase();
        bVal = b.user.toLowerCase();
        break;
      case 'hostname':
        aVal = (a.hostname ?? '').toLowerCase();
        bVal = (b.hostname ?? '').toLowerCase();
        break;
      default:
        return 0;
    }
    
    if (sort.direction === 'asc') {
      return aVal < bVal ? -1 : aVal > bVal ? 1 : 0;
    } else {
      return aVal > bVal ? -1 : aVal < bVal ? 1 : 0;
    }
  });
}

export default useQueryStore;
