import { tracehouseLocalStorage } from '@tracehouse/core';
import { parseOptionalTimestampMicros } from '@tracehouse/core';
/**
 * DistributedQueryTopology — Gantt-style timeline showing coordinator + node sub-queries.
 * Renders inline metrics on each bar and supports click-to-navigate between queries.
 */

import React, { useMemo, useState } from 'react';
import {
  classifyDistributedFailures,
  describeDistributedFailure,
  DISTRIBUTED_FAILURE_STATUS_LABELS,
  distributedNodeRoleLabel,
  inferDistributedTopology,
  participantCoordinate,
  localReadTitle,
  topologyRoleTitle,
  type DistributedFailureStatus,
  type DistributedQueryExecutionInput,
  type DistributedTopology,
  type DistributedTopologyNode,
  type SubQueryInfo,
} from '@tracehouse/core';
import { useUrlState } from '../../../../hooks/useUrlState';
import { QUERY_DETAILS_SHARE_SCHEMA } from '../../../../hooks/useQueryDeepLink';
import { formatDurationMs } from '../../../../utils/formatters';
import { formatBytes } from '../../../../stores/databaseStore';
import { computeTimeBreakdown, threadTimeContext, TIME_BREAKDOWN_EVENTS } from '@tracehouse/core';
import { SEGMENT_COLORS, SEGMENT_HINTS, pct, threadTimeNote } from './timeBreakdownDisplay';
import { DistributedFlowDiagram } from './DistributedFlowDiagram';
import {
  CANCELLED_COLOR,
  COORD_COLOR,
  ERROR_COLOR,
  FAILURE_STATUS_MARKERS,
  failureStatusColor,
  HOVER_TRANSITION,
  INSERT_COLOR,
  NESTED_COORDINATOR_COLOR,
  NODE_COLOR,
  OBJECT_WORKER_COLOR,
  REPLICA_READER_COLOR,
  SHARD_LEADER_COLOR,
  topologyRoleColor,
} from './distributedTopologyPresentation';
import { TimeBreakdownPopover } from './TimeBreakdownPopover';
import { nodeMetricFacts } from './distributedFlowLabels';

export interface TopologyCoordinator {
  query_id: string;
  hostname: string;
  query_duration_ms: number;
  query_start_time_microseconds: string;
  memory_usage: number;
  read_rows: number;
  /** length(thread_ids), when query_log gave it. Names the breakdown's denominator. */
  thread_count?: number;
  exception?: string;
  exception_code?: number;
}

interface DistributedQueryTopologyProps {
  coordinator: TopologyCoordinator;
  subQueries: SubQueryInfo[];
  inferredTopology?: DistributedTopology | null;
  /** The query_id currently being viewed (to highlight "you are here") */
  activeQueryId: string;
  /** Navigate to a query by ID */
  onNavigate: (queryId: string) => void;
  isLoading?: boolean;
}

const MUTED_COLOR = 'var(--text-muted)';

type TopologyView = 'timeline' | 'flow';
const VIEW_STORAGE_KEY = 'tracehouse.distributedTopology.view';

/** Narrow a raw qd_topo param to a view, so junk in the URL falls back to local state. */
function topologyViewParam(value: string | null | undefined): TopologyView | null {
  return value === 'timeline' || value === 'flow' ? value : null;
}

function loadTopologyView(): TopologyView {
  if (typeof window === 'undefined') return 'timeline';
  try {
    return tracehouseLocalStorage.getItem(VIEW_STORAGE_KEY) === 'flow' ? 'flow' : 'timeline';
  } catch {
    return 'timeline';
  }
}

function saveTopologyView(view: TopologyView): void {
  if (typeof window === 'undefined') return;
  try {
    tracehouseLocalStorage.setItem(VIEW_STORAGE_KEY, view);
  } catch {
    // Keep the in-memory choice when storage is unavailable.
  }
}
function stableHostColor(host: string, index = 0): string {
  let hash = 0;
  for (let i = 0; i < host.length; i += 1) {
    hash = ((hash << 5) - hash + host.charCodeAt(i)) | 0;
  }
  const hue = Math.abs(hash + index * 47) % 360;
  return `hsl(${hue} 72% 48%)`;
}

/** Parse ClickHouse microsecond timestamp to epoch microseconds */

/**
 * A hostname trimmed to its first segment, for when a participant has no
 * coordinate.
 *
 * This used to infer `s1r2` from names shaped like `chi-…-0-1-0` and
 * `ch-s1r2`. That reads a coordinate out of a string someone chose, and the
 * string is under no obligation to agree with the cluster: a host configured
 * as `ch-s1r1` in one cluster is `s1r1` there and `s1r1` of `default` too,
 * while its actual numbering lives in system.clusters. Guessing produced a
 * confident answer for deployments whose naming happened to match, and a bare
 * hash for the rest, from data that was equally available in both cases. The
 * coordinate now comes from system.clusters via participantCoordinate, and
 * this is only the fallback name for a host we could not place.
 */
function shortHost(hostname: string): string {
  return hostname.split('.')[0] || hostname;
}

function fmtCompact(n: number): string {
  if (n < 1000) return n.toString();
  if (n < 1_000_000) return `${(n / 1000).toFixed(1)}K`;
  if (n < 1_000_000_000) return `${(n / 1_000_000).toFixed(1)}M`;
  return `${(n / 1_000_000_000).toFixed(1)}B`;
}

function roleLabel(node?: DistributedTopologyNode): string {
  if (!node) return 'Child';
  return distributedNodeRoleLabel(node.role, node.shardNum);
}

function coordinatorRoleLabel(topology: DistributedTopology): string {
  if (topology.localRead) {
    const shard = topology.localRead.shardNum != null && topology.localRead.replicaNum != null
      ? `s${topology.localRead.shardNum}r${topology.localRead.replicaNum}`
      // Says which replica is unknown, rather than naming the local_reader role.
      : 'local replica';
    return `${topologyRoleTitle('coordinator')} + local read (${shard})`;
  }
  return topology.clusterAllReplicas
    ? `${topologyRoleTitle('coordinator')} · all-replicas fan-out`
    : topologyRoleTitle('coordinator');
}

function roleColor(node: DistributedTopologyNode | undefined, status: DistributedFailureStatus): string {
  if (status === 'failed') return ERROR_COLOR;
  if (status === 'cancelled') return CANCELLED_COLOR;
  if (!node) return NODE_COLOR;
  return topologyRoleColor(node.role, false);
}

function hostIdentity(hostname: string): string {
  return hostname.split('.')[0] || hostname;
}

function roleOrder(role?: DistributedTopologyNode['role']): number {
  if (role === 'insert_forwarder') return 0;
  if (role === 'async_insert_flush') return 1;
  if (role === 'shard_leader') return 0;
  if (role === 'nested_coordinator') return 0;
  if (role === 'replica_reader') return 1;
  return 2;
}

export const DistributedQueryTopology: React.FC<DistributedQueryTopologyProps> = ({
  coordinator,
  subQueries,
  inferredTopology,
  activeQueryId,
  onNavigate,
  isLoading,
}) => {
  const topology = useMemo(() => {
    const executions: DistributedQueryExecutionInput[] = [
      {
        queryId: coordinator.query_id,
        initialQueryId: coordinator.query_id,
        isInitialQuery: true,
        hostname: coordinator.hostname,
        queryKind: 'Select',
        queryStartTimeMicroseconds: coordinator.query_start_time_microseconds,
        queryDurationMs: coordinator.query_duration_ms,
        readRows: coordinator.read_rows,
        memoryUsage: coordinator.memory_usage,
      },
      ...subQueries.map((sq): DistributedQueryExecutionInput => ({
        queryId: sq.query_id,
        initialQueryId: coordinator.query_id,
        isInitialQuery: false,
        hostname: sq.hostname,
        queryKind: 'Select',
        queryStartTimeMicroseconds: sq.query_start_time_microseconds,
        queryDurationMs: sq.query_duration_ms,
        readRows: sq.read_rows,
        readBytes: sq.read_bytes,
        memoryUsage: sq.memory_usage,
        queryPreview: sq.query_preview,
      })),
    ];

    if (inferredTopology) return inferredTopology;

    return inferDistributedTopology({
      rootQueryId: coordinator.query_id,
      executions,
      capabilities: {
        profileEvents: false,
        processorsProfileLog: false,
        systemClusters: false,
        textLog: false,
      },
    });
  }, [coordinator, subQueries, inferredTopology]);

  const nodeByQueryId = useMemo(() => {
    const byQueryId = new Map<string, DistributedTopologyNode[]>();
    for (const node of topology.nodes) {
      const existing = byQueryId.get(node.queryId);
      if (existing) existing.push(node);
      else byQueryId.set(node.queryId, [node]);
    }
    return byQueryId;
  }, [topology.nodes]);

  const asyncLinkByInsertQueryId = useMemo(() => {
    const links = new Map<string, typeof topology.asyncInsertLinks[number]>();
    for (const link of topology.asyncInsertLinks) links.set(link.queryId, link);
    return links;
  }, [topology.asyncInsertLinks]);

  const asyncLinkByFlushQueryId = useMemo(() => {
    const links = new Map<string, typeof topology.asyncInsertLinks[number]>();
    for (const link of topology.asyncInsertLinks) links.set(link.flushQueryId, link);
    return links;
  }, [topology.asyncInsertLinks]);

  const hostColorByIdentity = useMemo(() => {
    const hosts = [...new Set(
      topology.nodes
        .filter(node => node.role !== 'coordinator' && node.role !== 'insert_client')
        .map(node => hostIdentity(node.hostname)),
    )].sort();
    const colors = new Map<string, string>();
    hosts.forEach((host, index) => colors.set(host, stableHostColor(host, index)));
    return colors;
  }, [topology.nodes]);

  const coordinatorReaderIds = useMemo(() => {
    const leaderKeys = new Set(
      topology.nodes
        .filter(node => node.role === 'shard_leader')
        .map(node => `${node.shardNum ?? 'unknown'}:${hostIdentity(node.hostname)}:${node.queryId}`),
    );
    return new Set(
      topology.nodes
        .filter(node => node.role === 'replica_reader')
        .filter(node => leaderKeys.has(`${node.shardNum ?? 'unknown'}:${hostIdentity(node.hostname)}:${node.queryId}`))
        .map(node => node.id),
    );
  }, [topology.nodes]);

  // Navigating to a child query remounts this component, so the chosen view has
  // to live outside it or every click would drop the user back on the timeline.
  // The URL wins when present, so a copied link opens on the view it was shared
  // from instead of the recipient's stored preference.
  const { state: sharedState, update: updateSharedState } = useUrlState(QUERY_DETAILS_SHARE_SCHEMA);
  const urlView = topologyViewParam(sharedState.qd_topo);
  const [storedView, setStoredView] = useState<TopologyView>(loadTopologyView);
  const view = urlView ?? storedView;
  const setView = (next: TopologyView) => {
    setStoredView(next);
    saveTopologyView(next);
    updateSharedState({ qd_topo: next });
  };

  const failureReport = useMemo(
    () => classifyDistributedFailures([
      {
        queryId: coordinator.query_id,
        hostname: coordinator.hostname,
        exceptionCode: coordinator.exception_code,
        exception: coordinator.exception,
      },
      ...subQueries.map(sq => ({
        queryId: sq.query_id,
        hostname: sq.hostname,
        exceptionCode: sq.exception_code,
        exception: sq.exception,
      })),
    ]),
    [coordinator, subQueries],
  );

  const timeline = useMemo(() => {
    const coordStartUs = parseOptionalTimestampMicros(coordinator.query_start_time_microseconds);
    const coordDurationUs = coordinator.query_duration_ms * 1000;
    const totalDurationUs = Math.max(1, coordDurationUs);
    const richChildNodes = inferredTopology
      ? topology.nodes.filter(node => node.role !== 'coordinator' && node.role !== 'insert_client')
      : [];

    const nodeQueries = richChildNodes.length > 0
      ? richChildNodes.map((node, i) => {
        const matchingSubQuery = subQueries.find(sq => sq.query_id === node.queryId && shortHost(sq.hostname) === shortHost(node.hostname));
        const nodeStartUs = parseOptionalTimestampMicros(matchingSubQuery?.query_start_time_microseconds || node.queryStartTimeMicroseconds || '');
        const durationUs = node.queryDurationMs * 1000;
        const insertLink = node.role === 'insert_forwarder' ? asyncLinkByInsertQueryId.get(node.queryId) : undefined;
        const flushLink = node.role === 'async_insert_flush' ? asyncLinkByFlushQueryId.get(node.queryId) : undefined;
        const baseRoleLabel = coordinatorReaderIds.has(node.id)
          ? localReadTitle(node.shardNum)
          : roleLabel(node);
        return {
          queryId: node.queryId,
          hostname: node.hostname,
          label: participantCoordinate(node.shardNum, node.replicaNum) ?? shortHost(node.hostname),
          roleLabel: insertLink
            ? `${baseRoleLabel} -> ${insertLink.flushQueryId.slice(0, 8)}`
            : flushLink
              ? `${baseRoleLabel} <- ${flushLink.queryId.slice(0, 8)}`
              : baseRoleLabel,
          role: node.role,
          shardNum: node.shardNum,
          replicaNum: node.replicaNum,
          linkedQueryId: insertLink?.flushQueryId ?? flushLink?.queryId,
          color: roleColor(node, failureReport.statusOf(node.queryId, node.hostname)),
          hostColor: hostColorByIdentity.get(hostIdentity(node.hostname)) ?? NODE_COLOR,
          durationMs: node.queryDurationMs,
          memoryUsage: matchingSubQuery?.memory_usage ?? 0,
          readRows: node.readRows,
          // Only the child row carries it; inferred nodes are built from
          // evidence that does not include thread_ids.
          threads: matchingSubQuery?.thread_count,
          profileEvents: node.profileEvents,
          failureStatus: failureReport.statusOf(node.queryId, node.hostname),
          offsetUs: Math.max(0, nodeStartUs > 0 ? nodeStartUs - coordStartUs : 0),
          durationUs,
          sortIndex: i,
        };
      })
      : subQueries.map((sq, i) => {
        const nodeStartUs = parseOptionalTimestampMicros(sq.query_start_time_microseconds);
        const nodeDurationUs = sq.query_duration_ms * 1000;
        const node = nodeByQueryId.get(sq.query_id)?.find(candidate => shortHost(candidate.hostname) === shortHost(sq.hostname));
        const insertLink = node?.role === 'insert_forwarder' ? asyncLinkByInsertQueryId.get(sq.query_id) : undefined;
        const flushLink = node?.role === 'async_insert_flush' ? asyncLinkByFlushQueryId.get(sq.query_id) : undefined;
        const baseRoleLabel = (nodeByQueryId.get(sq.query_id)?.length ?? 0) > 1 ? 'multi-role?' : roleLabel(node);
        return {
          queryId: sq.query_id,
          hostname: sq.hostname,
          label: participantCoordinate(node?.shardNum, node?.replicaNum) ?? shortHost(sq.hostname),
          roleLabel: insertLink
            ? `${baseRoleLabel} -> ${insertLink.flushQueryId.slice(0, 8)}`
            : flushLink
              ? `${baseRoleLabel} <- ${flushLink.queryId.slice(0, 8)}`
              : baseRoleLabel,
          role: node?.role,
          shardNum: node?.shardNum,
          replicaNum: node?.replicaNum,
          linkedQueryId: insertLink?.flushQueryId ?? flushLink?.queryId,
          color: roleColor(node, failureReport.statusOf(sq.query_id, sq.hostname)),
          hostColor: hostColorByIdentity.get(hostIdentity(sq.hostname)) ?? NODE_COLOR,
          durationMs: sq.query_duration_ms,
          memoryUsage: sq.memory_usage,
          readRows: sq.read_rows,
          threads: sq.thread_count,
          // Prefer the topology node's full ProfileEvents map; fall back to the
          // counters SUB_QUERIES carries so the composition survives when
          // topology inference finds nothing.
          profileEvents: node?.profileEvents ?? sq.profileEvents,
          failureStatus: failureReport.statusOf(sq.query_id, sq.hostname),
          offsetUs: Math.max(0, nodeStartUs - coordStartUs),
          durationUs: nodeDurationUs,
          sortIndex: i,
        };
      });

    nodeQueries.sort((a, b) => {
      if (topology.kind === 'parallel_replicas_select') {
        return (a.shardNum ?? 9999) - (b.shardNum ?? 9999) ||
          roleOrder(a.role) - roleOrder(b.role) ||
          a.offsetUs - b.offsetUs ||
          b.durationUs - a.durationUs ||
          a.sortIndex - b.sortIndex;
      }
      if (topology.kind === 'distributed_insert') {
        return (a.shardNum ?? 9999) - (b.shardNum ?? 9999) ||
          (a.replicaNum ?? 9999) - (b.replicaNum ?? 9999) ||
          roleOrder(a.role) - roleOrder(b.role) ||
          a.offsetUs - b.offsetUs ||
          b.durationUs - a.durationUs ||
          a.sortIndex - b.sortIndex;
      }
      return a.offsetUs - b.offsetUs || b.durationUs - a.durationUs || a.sortIndex - b.sortIndex;
    });

    return { coordDurationUs, totalDurationUs, nodeQueries };
  }, [asyncLinkByFlushQueryId, asyncLinkByInsertQueryId, coordinator, coordinatorReaderIds, failureReport, hostColorByIdentity, inferredTopology, nodeByQueryId, subQueries, topology.kind, topology.nodes]);

  if (isLoading) {
    return (
      <div style={{ fontSize: 11, color: 'var(--text-muted)', padding: '8px 0' }}>
        Loading topology…
      </div>
    );
  }

  if (subQueries.length === 0) return null;

  const fmtMs = formatDurationMs;
  const LABEL_W = 150;
  const METRIC_W = 70;

  const renderedChildCount = timeline.nodeQueries.length;
  const distinctNodeCount = new Set(timeline.nodeQueries.map(row => row.hostname || row.queryId)).size;
  const expectedParticipants = topology.clusterAllReplicas?.expectedParticipants;
  const localParticipants = topology.clusterAllReplicas?.localParticipantsOnInitiator ?? 0;
  const participantLabel = topology.clusterAllReplicas
    ? expectedParticipants != null
      ? ` · ${expectedParticipants} expected participant${expectedParticipants === 1 ? '' : 's'}${localParticipants > 0 ? ` (${localParticipants} local folded)` : ''}`
      : ` · all replicas targeted${localParticipants > 0 ? ` (${localParticipants} local folded)` : ''}`
    : '';
  const maxNodeQueryDuration = Math.max(...timeline.nodeQueries.map(row => row.durationMs));
  const overhead = coordinator.query_duration_ms - maxNodeQueryDuration;
  const visibleRoles = new Set(timeline.nodeQueries.map(row => row.role).filter(Boolean));
  const insertPairs = topology.kind === 'distributed_insert' && topology.asyncInsertLinks.length > 0
    ? topology.asyncInsertLinks.map((link, index) => {
      const insertNode = topology.nodes.find(node => node.queryId === link.queryId);
      const flushNode = topology.nodes.find(node => node.queryId === link.flushQueryId);
      const node = insertNode ?? flushNode;
      return {
        link,
        insertNode,
        flushNode,
        shardNum: node?.shardNum,
        replicaNum: node?.replicaNum,
        hostname: node?.hostname ?? link.hostname ?? '',
        color: node ? (hostColorByIdentity.get(hostIdentity(node.hostname)) ?? INSERT_COLOR) : INSERT_COLOR,
        sortIndex: index,
      };
    }).sort((a, b) =>
      (a.shardNum ?? 9999) - (b.shardNum ?? 9999) ||
      (a.replicaNum ?? 9999) - (b.replicaNum ?? 9999) ||
      a.sortIndex - b.sortIndex,
    )
    : [];
  // The coordinator's own counters live on its topology node, not on the
  // coordinator summary row that drives the header.
  const coordinatorProfileEvents = topology.nodes.find(
    node => node.role === 'coordinator' && node.queryId === coordinator.query_id,
  )?.profileEvents;

  const processorCompatibility = inferredTopology
    ? topology.processorProfileCompatibility
    : undefined;

  const failureOrigin = failureReport.origin;
  const failureOriginNode = failureOrigin?.queryId
    ? topology.nodes.find(node => node.queryId === failureOrigin.queryId && hostIdentity(node.hostname) === hostIdentity(failureOrigin.hostname))
    : undefined;
  const failureSummary = failureOrigin && describeDistributedFailure(
    failureReport,
    failureOriginNode
      ? `${failureOriginNode.role === 'coordinator' ? topologyRoleTitle('coordinator') : roleLabel(failureOriginNode)} on ${shortHost(failureOrigin.hostname)}`
      : shortHost(failureOrigin.hostname),
  );

  return (
    <div>
      {/* Header */}
      <div style={{
        display: 'flex', justifyContent: 'space-between', alignItems: 'center',
        marginBottom: 8,
      }}>
        <div style={{ fontSize: 9, color: MUTED_COLOR, textTransform: 'uppercase', letterSpacing: '1px' }}>
          Distributed Query ({renderedChildCount} remote {renderedChildCount === 1 ? 'query' : 'queries'} · {distinctNodeCount} remote node{distinctNodeCount !== 1 ? 's' : ''}{participantLabel})
        </div>
        <div style={{ display: 'flex', alignItems: 'center', gap: 12 }}>
          {overhead > 0 && (
            <div style={{ fontSize: 10, color: 'var(--text-muted)' }}>
              Coordinator overhead: <span style={{ color: COORD_COLOR, fontFamily: 'var(--font-mono, monospace)' }}>{fmtMs(overhead)}</span>
            </div>
          )}
          <div style={{ display: 'flex', border: '1px solid var(--border-secondary)', borderRadius: 4, overflow: 'hidden' }}>
            {(['timeline', 'flow'] as const).map(candidate => (
              <button
                key={candidate}
                type="button"
                onClick={() => setView(candidate)}
                aria-pressed={view === candidate}
                title={candidate === 'timeline'
                  ? 'When each participant ran, on a shared time axis'
                  : 'Who dispatched to whom, and how many rows came back'}
                style={{
                  border: 'none',
                  padding: '3px 10px',
                  fontSize: 10,
                  textTransform: 'uppercase',
                  letterSpacing: '0.8px',
                  cursor: 'pointer',
                  background: view === candidate ? 'var(--bg-hover, rgba(88, 166, 255, 0.15))' : 'transparent',
                  color: view === candidate ? 'var(--text-primary)' : MUTED_COLOR,
                }}
              >
                {candidate}
              </button>
            ))}
          </div>
        </div>
      </div>

      {failureSummary && (
        <div
          data-testid="distributed-failure-summary"
          style={{
            marginBottom: 8,
            padding: '6px 8px',
            border: `1px solid ${ERROR_COLOR}`,
            borderRadius: 4,
            fontSize: 11,
            fontFamily: 'var(--font-mono, monospace)',
            lineHeight: 1.4,
          }}
        >
          <div style={{ color: ERROR_COLOR, fontWeight: 600 }}>
            {FAILURE_STATUS_MARKERS.failed} {failureSummary}
          </div>
          {failureOrigin?.message && (
            <div
              title={failureOrigin.message}
              style={{
                color: 'var(--text-secondary)',
                fontSize: 10,
                overflow: 'hidden',
                textOverflow: 'ellipsis',
                display: '-webkit-box',
                WebkitLineClamp: 2,
                WebkitBoxOrient: 'vertical',
              }}
            >
              {failureOrigin.message}
            </div>
          )}
        </div>
      )}

      {processorCompatibility && processorCompatibility.mode !== 'full' && (
        <div
          data-testid="processor-profile-compatibility"
          style={{
            marginBottom: 8,
            padding: '6px 8px',
            border: '1px solid var(--border-primary)',
            borderRadius: 4,
            color: processorCompatibility.mode === 'legacy' ? NODE_COLOR : MUTED_COLOR,
            fontSize: 10,
            lineHeight: 1.4,
          }}
        >
          {processorCompatibility.message}
        </div>
      )}

      {view === 'flow' ? (
        <DistributedFlowDiagram
          topology={topology}
          activeQueryId={activeQueryId}
          onNavigate={onNavigate}
          hostLabel={shortHost}
          failureStatusOf={failureReport.statusOf}
        />
      ) : (
      <>
      {/* Time axis */}
      <div style={{
        display: 'flex', justifyContent: 'space-between',
        marginLeft: LABEL_W, marginRight: METRIC_W,
        marginBottom: 3,
        fontSize: 9, color: 'var(--text-muted)', fontFamily: 'var(--font-mono, monospace)',
      }}>
        <span>0</span>
        <span>{fmtMs(coordinator.query_duration_ms / 4)}</span>
        <span>{fmtMs(coordinator.query_duration_ms / 2)}</span>
        <span>{fmtMs(coordinator.query_duration_ms * 3 / 4)}</span>
        <span>{fmtMs(coordinator.query_duration_ms)}</span>
      </div>
      <div style={{ marginLeft: LABEL_W, marginRight: METRIC_W, height: 1, background: 'var(--border-primary)', marginBottom: 6 }} />

      {insertPairs.length > 0 && (
        <div style={{
          marginLeft: LABEL_W,
          marginRight: METRIC_W,
          marginBottom: 8,
          color: MUTED_COLOR,
          fontSize: 10,
          lineHeight: 1.45,
        }}>
          Each lane pairs the remote table INSERT with the async insert flush recorded in <code style={{ fontFamily: 'var(--font-mono, monospace)' }}>system.asynchronous_insert_log</code>.
          The coordinator span before the lanes is the top-level INSERT work before those remote insert/flush query-log rows appear.
        </div>
      )}

      {/* Coordinator bar */}
      <TopologyBar
        queryId={coordinator.query_id}
        label={topologyRoleTitle('coordinator')}
        hostname={coordinator.hostname}
        leftPct={0}
        widthPct={100}
        color={COORD_COLOR}
        hostColor={COORD_COLOR}
        durationMs={coordinator.query_duration_ms}
        memoryUsage={coordinator.memory_usage}
        readRows={coordinator.read_rows}
        threads={coordinator.thread_count}
        profileEvents={coordinatorProfileEvents}
        failureStatus={failureReport.statusOf(coordinator.query_id, coordinator.hostname)}
        isActive={activeQueryId === coordinator.query_id}
        onClick={() => onNavigate(coordinator.query_id)}
        isCoordinator
        roleLabel={coordinatorRoleLabel(topology)}
        labelWidth={LABEL_W}
        metricWidth={METRIC_W}
      />

      {/* Separator */}
      <div style={{ marginLeft: LABEL_W, marginRight: METRIC_W, height: 1, background: 'var(--border-primary)', margin: '4px 0', opacity: 0.5 }} />

      {/* Node sub-query bars */}
      {insertPairs.length > 0 ? insertPairs.map((pair, i) => (
        <InsertPairBar
          key={`${pair.link.queryId}:${pair.link.flushQueryId}:${pair.hostname}:${i}`}
          pair={pair}
          coordinatorStartUs={parseOptionalTimestampMicros(coordinator.query_start_time_microseconds)}
          totalDurationUs={timeline.totalDurationUs}
          labelWidth={LABEL_W}
          metricWidth={METRIC_W}
          activeQueryId={activeQueryId}
          onNavigate={onNavigate}
        />
      )) : timeline.nodeQueries.map((row, i) => {
        const leftPct = (row.offsetUs / timeline.totalDurationUs) * 100;
        const widthPct = Math.max(0.5, (row.durationUs / timeline.totalDurationUs) * 100);
        return (
          <TopologyBar
            key={`${row.queryId}:${row.hostname}:${i}`}
            queryId={row.queryId}
            label={row.label}
            hostname={row.hostname}
            roleLabel={row.roleLabel}
            indentLevel={row.role === 'replica_reader' ? 1 : 0}
            leftPct={leftPct}
            widthPct={widthPct}
            color={row.color}
            hostColor={row.hostColor}
            durationMs={row.durationMs}
            memoryUsage={row.memoryUsage}
            readRows={row.readRows}
            threads={row.threads}
            profileEvents={row.profileEvents}
            failureStatus={row.failureStatus}
            isActive={activeQueryId === row.queryId}
            onClick={() => onNavigate(row.queryId)}
            labelWidth={LABEL_W}
            metricWidth={METRIC_W}
          />
        );
      })}

      {/* Legend */}
      <div style={{ marginTop: 10, marginLeft: LABEL_W, display: 'flex', gap: 16, flexWrap: 'wrap', fontSize: 10, color: 'var(--text-muted)' }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 4 }}>
          <div style={{ width: 8, height: 8, borderRadius: 2, background: COORD_COLOR }} />
          Coordinator
        </div>
        {visibleRoles.has('shard_leader') && (
          <div style={{ display: 'flex', alignItems: 'center', gap: 4 }}>
            <div style={{ width: 8, height: 8, borderRadius: 2, background: SHARD_LEADER_COLOR }} />
            Shard coordinator
          </div>
        )}
        {visibleRoles.has('nested_coordinator') && (
          <div style={{ display: 'flex', alignItems: 'center', gap: 4 }}>
            <div style={{ width: 8, height: 8, borderRadius: 2, background: NESTED_COORDINATOR_COLOR }} />
            Nested coordinator
          </div>
        )}
        {visibleRoles.has('replica_reader') && (
          <div style={{ display: 'flex', alignItems: 'center', gap: 4 }}>
            <div style={{ width: 8, height: 8, borderRadius: 2, background: REPLICA_READER_COLOR }} />
            Reader
          </div>
        )}
        {!visibleRoles.has('shard_leader') && !visibleRoles.has('nested_coordinator') && !visibleRoles.has('replica_reader') && (
          <div style={{ display: 'flex', alignItems: 'center', gap: 4 }}>
            <div style={{ width: 8, height: 8, borderRadius: 2, background: NODE_COLOR }} />
            Child execution
          </div>
        )}
        {visibleRoles.has('object_storage_worker') || visibleRoles.has('hybrid_segment') ? (
          <div style={{ display: 'flex', alignItems: 'center', gap: 4 }}>
            <div style={{ width: 8, height: 8, borderRadius: 2, background: OBJECT_WORKER_COLOR }} />
            Storage worker
          </div>
        ) : null}
        {visibleRoles.has('insert_forwarder') || visibleRoles.has('async_insert_flush') ? (
          <div style={{ display: 'flex', alignItems: 'center', gap: 4 }}>
            <div style={{ width: 8, height: 8, borderRadius: 2, background: INSERT_COLOR }} />
            Distributed table INSERT
          </div>
        ) : null}
        {(['failed', 'downstream_failure', 'cancelled'] as const)
          .filter(status => failureReport.counts[status] > 0)
          .map(status => (
            <div key={status} style={{ display: 'flex', alignItems: 'center', gap: 4 }}>
              <span style={{ color: failureStatusColor(status), fontFamily: 'var(--font-mono, monospace)' }}>{FAILURE_STATUS_MARKERS[status]}</span>
              {DISTRIBUTED_FAILURE_STATUS_LABELS[status]}
            </div>
          ))}
      </div>
      </>
      )}
    </div>
  );
};

const InsertPairBar: React.FC<{
  pair: {
    link: NonNullable<DistributedTopology['asyncInsertLinks']>[number];
    insertNode?: DistributedTopologyNode;
    flushNode?: DistributedTopologyNode;
    shardNum?: number;
    replicaNum?: number;
    hostname: string;
    color: string;
  };
  coordinatorStartUs: number;
  totalDurationUs: number;
  labelWidth: number;
  metricWidth: number;
  activeQueryId: string;
  onNavigate: (queryId: string) => void;
}> = ({ pair, coordinatorStartUs, totalDurationUs, labelWidth, metricWidth, activeQueryId, onNavigate }) => {
  const fmtMs = formatDurationMs;
  const laneLabel = participantCoordinate(pair.shardNum, pair.replicaNum) ?? shortHost(pair.hostname);
  const insertStartUs = parseOptionalTimestampMicros(pair.insertNode?.queryStartTimeMicroseconds ?? '');
  const flushStartUs = parseOptionalTimestampMicros(pair.flushNode?.queryStartTimeMicroseconds ?? '');
  const insertLeftPct = Math.max(0, ((insertStartUs - coordinatorStartUs) / totalDurationUs) * 100);
  const flushLeftPct = Math.max(0, ((flushStartUs - coordinatorStartUs) / totalDurationUs) * 100);
  const insertWidthPct = Math.max(0.5, ((pair.insertNode?.queryDurationMs ?? 0) * 1000 / totalDurationUs) * 100);
  const flushWidthPct = Math.max(0.5, ((pair.flushNode?.queryDurationMs ?? 0) * 1000 / totalDurationUs) * 100);
  const insertActive = activeQueryId === pair.link.queryId;
  const flushActive = activeQueryId === pair.link.flushQueryId;
  const tableName = [pair.link.database, pair.link.table].filter(Boolean).join('.') || pair.flushNode?.tables?.[0] || '';
  const tooltip = [
    `insert_query_id: ${pair.link.queryId}`,
    `flush_query_id: ${pair.link.flushQueryId}`,
    tableName ? `table: ${tableName}` : '',
    `host: ${pair.hostname || '-'}`,
    pair.link.rows ? `rows: ${pair.link.rows.toLocaleString()}` : '',
    pair.link.bytes ? `bytes: ${formatBytes(pair.link.bytes)}` : '',
    pair.link.status ? `status: ${pair.link.status}` : '',
  ].filter(Boolean).join('\n');
  const linkButtonStyle: React.CSSProperties = {
    border: 'none',
    background: 'transparent',
    padding: 0,
    color: MUTED_COLOR,
    fontSize: 8,
    lineHeight: 1,
    fontFamily: 'var(--font-mono, monospace)',
    cursor: 'pointer',
    textAlign: 'left',
  };

  return (
    <div
      title={tooltip}
      style={{
        display: 'flex',
        alignItems: 'center',
        minHeight: 42,
        marginBottom: 3,
        borderRadius: 3,
        background: insertActive || flushActive ? 'var(--bg-hover)' : 'transparent',
      }}
    >
      <div style={{
        width: labelWidth,
        flexShrink: 0,
        position: 'relative',
        paddingLeft: 8,
        paddingRight: 6,
        fontSize: 10,
        fontFamily: 'var(--font-mono, monospace)',
        color: pair.color,
        overflow: 'hidden',
        textOverflow: 'ellipsis',
        whiteSpace: 'nowrap',
      }}>
        <span style={{
          position: 'absolute',
          left: 0,
          top: 5,
          bottom: 5,
          width: 3,
          borderRadius: 1,
          background: pair.color,
        }} />
        <span>{laneLabel}</span>
        <span style={{ display: 'flex', alignItems: 'center', gap: 4, marginTop: 2, color: MUTED_COLOR, fontSize: 8, lineHeight: 1 }}>
          <button
            type="button"
            onClick={() => onNavigate(pair.link.queryId)}
            title={`Open remote table INSERT ${pair.link.queryId}`}
            style={linkButtonStyle}
          >
            insert
          </button>
          <span>{'->'}</span>
          <button
            type="button"
            onClick={() => onNavigate(pair.link.flushQueryId)}
            title={`Open async insert flush ${pair.link.flushQueryId}`}
            style={linkButtonStyle}
          >
            flush
          </button>
        </span>
      </div>

      <div style={{ flex: 1, position: 'relative', height: 32, background: 'var(--bg-tertiary)', borderRadius: 3, overflow: 'hidden' }}>
        <button
          type="button"
          onClick={() => onNavigate(pair.link.queryId)}
          title={pair.insertNode?.queryPreview || tooltip}
          style={{
            position: 'absolute',
            left: `${insertLeftPct}%`,
            top: 3,
            width: `${Math.min(100 - insertLeftPct, insertWidthPct)}%`,
            height: 12,
            minWidth: 8,
            border: insertActive ? '1px solid #58a6ff' : 'none',
            borderRadius: 2,
            background: INSERT_COLOR,
            opacity: insertActive ? 1 : 0.62,
            cursor: 'pointer',
            padding: 0,
            color: '#fff',
            fontSize: 8,
            fontFamily: 'var(--font-mono, monospace)',
            textAlign: 'left',
            paddingLeft: 4,
            overflow: 'hidden',
            whiteSpace: 'nowrap',
          }}
        >
          insert
        </button>
        <button
          type="button"
          onClick={() => onNavigate(pair.link.flushQueryId)}
          title={pair.flushNode?.queryPreview || tooltip}
          style={{
            position: 'absolute',
            left: `${flushLeftPct}%`,
            bottom: 3,
            width: `${Math.min(100 - flushLeftPct, flushWidthPct)}%`,
            height: 12,
            minWidth: 8,
            border: flushActive ? '1px solid #58a6ff' : 'none',
            borderRadius: 2,
            background: '#f59e0b',
            opacity: flushActive ? 1 : 0.42,
            cursor: 'pointer',
            padding: 0,
            color: '#1f2937',
            fontSize: 8,
            fontFamily: 'var(--font-mono, monospace)',
            textAlign: 'left',
            paddingLeft: 4,
            overflow: 'hidden',
            whiteSpace: 'nowrap',
          }}
        >
          flush
        </button>
        <span style={{
          position: 'absolute',
          left: `${Math.min(99, Math.max(0, flushLeftPct))}%`,
          top: 2,
          bottom: 2,
          width: 1,
          background: 'rgba(245, 158, 11, 0.65)',
          opacity: 0.7,
          pointerEvents: 'none',
        }} />
      </div>

      <div style={{
        width: metricWidth,
        flexShrink: 0,
        textAlign: 'right',
        fontSize: 9,
        fontFamily: 'var(--font-mono, monospace)',
        color: 'var(--text-muted)',
        paddingLeft: 6,
        lineHeight: 1.35,
      }}>
        <button
          type="button"
          onClick={() => onNavigate(pair.link.queryId)}
          title={`Open remote table INSERT ${pair.link.queryId}`}
          style={{ ...linkButtonStyle, display: 'block', width: '100%', textAlign: 'right', color: insertActive ? '#58a6ff' : 'var(--text-muted)', fontSize: 9, lineHeight: 1.35 }}
        >
          {pair.insertNode ? fmtMs(pair.insertNode.queryDurationMs) : '-'}
        </button>
        <button
          type="button"
          onClick={() => onNavigate(pair.link.flushQueryId)}
          title={`Open async insert flush ${pair.link.flushQueryId}`}
          style={{ ...linkButtonStyle, display: 'block', width: '100%', textAlign: 'right', color: flushActive ? '#58a6ff' : 'var(--text-muted)', fontSize: 9, lineHeight: 1.35 }}
        >
          {pair.flushNode ? fmtMs(pair.flushNode.queryDurationMs) : '-'}
        </button>
      </div>
    </div>
  );
};

/** Single bar in the topology Gantt */
const TopologyBar: React.FC<{
  queryId: string;
  label: string;
  hostname?: string;
  leftPct: number;
  widthPct: number;
  color: string;
  hostColor: string;
  durationMs: number;
  memoryUsage: number;
  readRows: number;
  /**
   * length(thread_ids) for this participant. Optional: older child rows and
   * inferred nodes may not carry it, and the panel simply omits the word.
   */
  threads?: number;
  /** Raw ProfileEvents for this node, used to paint the bar's composition. */
  profileEvents?: Record<string, number | string | undefined>;
  failureStatus: DistributedFailureStatus;
  isActive: boolean;
  isCoordinator?: boolean;
  roleLabel: string;
  indentLevel?: number;
  onClick: () => void;
  labelWidth: number;
  metricWidth: number;
}> = ({
  queryId, label, hostname, leftPct, widthPct, color, durationMs, memoryUsage, readRows, threads, profileEvents,
  failureStatus, isActive, isCoordinator, roleLabel, indentLevel = 0, onClick, labelWidth, metricWidth, hostColor,
}) => {
  const fmtMs = formatDurationMs;

  // Composition is computed for the hover panel only — deliberately not painted
  // onto the bar. This bar sits on a time axis, so any colouring across it reads
  // as a sequence of phases ("CPU, then queue, then parked") when the parts are
  // a composition with no order. The bar keeps meaning one thing: elapsed time.
  const breakdown = useMemo(
    () => computeTimeBreakdown(profileEvents, { wallClockMs: durationMs }),
    [profileEvents, durationMs],
  );

  // Same panel as the Overview bar: the composition needs a legend and named
  // counters to be readable, which a native title tooltip cannot give.
  const [anchorRect, setAnchorRect] = useState<DOMRect | null>(null);
  // Role is the panel's title, so it is not repeated as a fact. The metric rows
  // come from the same helper the flow view's panel uses, so the two views name
  // the same numbers in the same order; only the row formatting differs, since
  // a bar chart of many rows reads better with 65.0M than with 64,980,417.
  const facts = [
    { label: 'query_id', value: queryId },
    { label: 'host', value: hostname || label },
    ...nodeMetricFacts({ durationMs, memoryUsage, readRows }, { formatRows: fmtCompact }),
  ];

  return (
    <div
      onClick={onClick}
      style={{
        display: 'flex', alignItems: 'center', minHeight: 30, marginBottom: 2,
        cursor: 'pointer',
        borderRadius: 3,
        transition: `background ${HOVER_TRANSITION}`,
        background: isActive ? 'var(--bg-hover)' : 'transparent',
      }}
      onMouseEnter={e => { e.currentTarget.style.background = 'var(--bg-hover)'; }}
      onMouseLeave={e => { e.currentTarget.style.background = isActive ? 'var(--bg-hover)' : 'transparent'; }}
    >
      {anchorRect && (
        <TimeBreakdownPopover
          anchor={anchorRect}
          title={isCoordinator ? topologyRoleTitle('coordinator') : roleLabel}
          facts={facts}
          denominatorNote={threadTimeNote(threadTimeContext(breakdown, { wallClockMs: durationMs, threads }))}
          segments={breakdown.segments.map(segment => ({
            label: segment.label,
            color: SEGMENT_COLORS[segment.key],
            pct: pct(segment.share),
            hint: SEGMENT_HINTS[segment.key],
            source: TIME_BREAKDOWN_EVENTS[segment.key],
          }))}
          layers={[]}
          caveats={breakdown.normalized ? ['! counters overlapped past total; scaled to fit'] : []}
          // Non-interactive: these rows are meant to be compared, and a panel
          // that captures the pointer traps you on the row you just read.
          interactive={false}
          // Same frosted overlay the flow view uses: it opens over the rows
          // being compared, so it has to be readable through.
          variant="overlay"
        />
      )}
      {/* Label */}
      <div style={{
        width: labelWidth, flexShrink: 0,
        position: 'relative',
        fontSize: 10, fontFamily: 'var(--font-mono, monospace)',
        color: isActive ? (isCoordinator ? COORD_COLOR : hostColor) : 'var(--text-muted)',
        overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap',
        paddingRight: 6,
        fontWeight: isActive || isCoordinator ? 600 : 400,
        paddingLeft: isCoordinator ? 0 : 8 + indentLevel * 14,
      }}>
        {!isCoordinator && indentLevel > 0 && (
          <>
            <span style={{
              position: 'absolute',
              left: 1,
              top: 0,
              bottom: 0,
              width: 1,
              background: 'var(--border-primary)',
            }} />
            <span style={{
              position: 'absolute',
              left: 1,
              top: 11,
              width: indentLevel * 14 - 2,
              height: 1,
              background: 'var(--border-primary)',
            }} />
          </>
        )}
        {!isCoordinator && (
          <span style={{
            position: 'absolute',
            left: indentLevel * 14,
            top: 3,
            bottom: 3,
            width: isActive ? 4 : 3,
            borderRadius: 1,
            background: hostColor,
          }} />
        )}
        <span title={hostname || label} style={{ color: isCoordinator ? COORD_COLOR : hostColor }}>{label}</span>
        <span style={{
          display: 'block',
          marginTop: 1,
          fontSize: 8,
          color: isCoordinator ? COORD_COLOR : MUTED_COLOR,
          fontFamily: 'var(--font-mono, monospace)',
          lineHeight: 1,
        }}>
          {roleLabel}
        </span>
      </div>

      {/* Bar track */}
      <div style={{
        flex: 1, position: 'relative', height: 16,
        background: 'var(--bg-tertiary)', borderRadius: 3, overflow: 'hidden',
      }}>
        <div
          onMouseEnter={event => setAnchorRect(event.currentTarget.getBoundingClientRect())}
          onMouseLeave={() => setAnchorRect(null)}
          style={{
            position: 'absolute',
            left: `${leftPct}%`,
            width: `${widthPct}%`,
            height: '100%',
            background: color,
            borderRadius: 2,
            // The error path stays at full strength so it reads against the
            // dimmed rows around it.
            opacity: isActive || failureStatus === 'failed' || failureStatus === 'downstream_failure' ? 1 : 0.38,
            border: 'none',
            // A downstream failure keeps its role colour and gets a red
            // outline: the error passed through it but started elsewhere.
            boxShadow: [
              failureStatus === 'downstream_failure' ? `inset 0 0 0 2px ${ERROR_COLOR}` : '',
              isActive
                ? `0 0 0 2px ${isCoordinator ? 'rgba(88, 166, 255, 0.18)' : 'rgba(88, 166, 255, 0.22)'}, 0 0 12px rgba(88, 166, 255, 0.18)`
                : '',
            ].filter(Boolean).join(', ') || 'none',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'flex-start',
            paddingLeft: 4,
            paddingRight: 4,
            boxSizing: 'border-box',
            minWidth: 0,
          }}
        >
          {/* Inline metrics on the bar */}
          {widthPct > 12 && (
            <span style={{
              fontSize: 9, color: '#fff', fontFamily: 'var(--font-mono, monospace)',
              whiteSpace: 'nowrap', overflow: 'hidden', textOverflow: 'ellipsis',
              textShadow: '0 1px 2px rgba(0,0,0,0.5)',
              fontWeight: 500,
            }}>
              {fmtMs(durationMs)}
              {widthPct > 25 && ` · ${formatBytes(memoryUsage)}`}
              {widthPct > 40 && ` · ${fmtCompact(readRows)} rows`}
            </span>
          )}
        </div>
      </div>

      {/* Right-side duration (always visible, even for tiny bars) */}
      <div style={{
        width: metricWidth, flexShrink: 0, textAlign: 'right',
        fontSize: 10, fontFamily: 'var(--font-mono, monospace)',
        color: failureStatusColor(failureStatus),
        paddingLeft: 6,
      }}
        title={failureStatus === 'completed' ? undefined : DISTRIBUTED_FAILURE_STATUS_LABELS[failureStatus]}
      >
        {FAILURE_STATUS_MARKERS[failureStatus] ? `${FAILURE_STATUS_MARKERS[failureStatus]} ` : ''}{fmtMs(durationMs)}
      </div>
    </div>
  );
};

export default DistributedQueryTopology;
