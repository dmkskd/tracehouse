export { extractLiterals, diffLiterals, extractQueryParameters, formatLiteral } from './query-literals.js';
export { randomUUID } from './uuid.js';
export type { QueryLiteral, LiteralDiff } from './query-literals.js';
export {
  classifyActiveMerge,
  classifyMergeHistory,
  getMergeCategoryInfo,
  refineCategoryWithRowDiff,
  classifyMutationCommand,
  isPatchPart,
  isDeduplicatingEngine,
  markReplicaMerges,
  markReplicaMergeHistory,
  MERGE_CATEGORIES,
  ALL_MERGE_CATEGORIES,
  MUTATION_SUBTYPES,
  isCategoryClientSideOnly,
} from './merge-classification.js';
export type { MergeCategory, MergeCategoryInfo, MutationSubtype, MutationSubtypeInfo } from './merge-classification.js';
export { parseTimeValue } from './time.js';
export { parseAbsoluteTimestamp, parseAbsoluteTimestampMicros, parseOptionalTimestampMicros, normalizeAbsoluteTimestamp, parseUtcDateTimeInput, hasExplicitOffset } from './absolute-timestamp.js';
export { timeAxisValues, timeAxisDomain, timeAxisTicks, relativeIntervalMs, resolveDashboardWindow, zoomSelection, MIN_ZOOM_SPAN_MS, type TimeWindow } from './time-axis.js';
export { resolveEventIdentity } from './event-identity.js';
export { parseClickHouseVersion, isClickHouseVersionAtLeast } from './clickhouse-version.js';
export type { ClickHouseVersion } from './clickhouse-version.js';
export { leadingSqlKeyword, isSelectStatement } from './sql-statement.js';
export { parseTTL, formatTTLDuration } from './ttl-parser.js';
export { parsePartName, getLevelFromName, isMergedPart, isMutatedPart, stripMutationVersion, getPartLevelGroupKey, MUTATION_GROUP_KEY } from './part-name-parser.js';
export { parseVerticalMergeProgress } from './vertical-merge-progress.js';
export type { VerticalMergeProgress, VerticalMergeSegment } from './vertical-merge-progress.js';
export {
  mergeXRayAxisOriginMs, mergeCpuSeriesOnAxis, verticalMergeBandsOnAxis, mergeQueryIdFromLogs,
  layoutBandsInWindow, stripMagnifierAt, placeStripLens, narrowBandGroups, stageResources,
  STRIP_MIN_READABLE_PX, STRIP_POINTER_REACH_PX, STRIP_LENS_WIDTH_PX,
} from './merge-xray-overlays.js';
export type {
  MergeCpuPoint, MergeCpuSeries, MergeColumnBand,
  BandLayout, StripMagnifier, NarrowBandGroup, StageResources,
} from './merge-xray-overlays.js';
export { explainMissingMergeSamples } from './merge-samples-diagnosis.js';
export type { MissingMergeSamplesKind, MissingMergeSamplesExplanation } from './merge-samples-diagnosis.js';
export { computeMergeEta, pickThroughputEstimate } from './merge-eta.js';
export type { MergeEtaInfo } from './merge-eta.js';
export { deriveHealth, mergeThroughputHealth, worstHealth, isMergeStuck } from './merge-health.js';
export type { Health, HealthNode, ThroughputMap } from './merge-health.js';
export { deriveQueryHealth, isQueryStuck } from './query-health.js';
export { parseNumericFilter, formatNumericFilter, parseTextFilter } from './column-filter.js';
export type { NumericFilterKind, NumericRange, NumericFilterResult } from './column-filter.js';
export { percentile, durationPercentiles, latencySpread, latencyConsistency, latencyBucketSeconds, formatBucketSeconds, isQueryHash, LATENCY_TREND_BUCKETS } from './latency.js';
export type { LatencyPercentiles, LatencyConsistency } from './latency.js';
export { peakSustainedCores } from './xray-peaks.js';
export type { PeakCores, ClampablePeakSample } from './xray-peaks.js';
export { DEFAULT_OBJECT_STORAGE_PRICING_PROFILE, summarizeObjectStorageProfile } from './object-storage-profile.js';
export type { ObjectStorageCostEstimate, ObjectStorageEvent, ObjectStoragePricingProfile, ObjectStorageProfileSummary } from './object-storage-profile.js';
export { detectTimestamp, timestampToDate, formatCell, parseReadableBytes } from './format-cell.js';
export type { TimestampUnit } from './format-cell.js';
export { pearson, spearman, crossCorrelation, crossCorrelationDetail, rollingCorrelation, minMaxNormalize, normalizePanelData, correlateToFocused, correlationToOpacity, correlationStrength, computeInsightsAndLags, interpretCorrelation, CORRELATION_ALGORITHMS, CORRELATION_THRESHOLDS, ROLLING_WINDOW_TRIGGER, ROLLING_WINDOW_THRESHOLD } from './correlation.js';
export type { CorrelationFn, CorrelationAlgorithm, CorrelationInsight, CorrelationStrength, CrossCorrelationResult, NormalizedSeries, CorrelationResult, CorrelatedWindow } from './correlation.js';
export { processLanesData, aggregateLanes, rankLanes, computeLaneBreakdowns, formatLaneLabels, formatTimeLabels, buildMergeTotalsMap, buildCombinedSystemTotals, buildChannelGrid, STRESS_COMPONENTS, MERGE_CHANNEL_MAP } from './resource-lanes-processor.js';
export type { ResourceChannel, ViewMode, StressScale, LaneResourceBreakdown, ProcessedLanes } from './resource-lanes-processor.js';
export { computeTimeBreakdown, dominantSegment, waitShare, threadTimeContext } from './time-breakdown.js';
export type { TimeBreakdown, TimeBreakdownKey, TimeBreakdownSegment, ProfileEventsInput, ThreadTimeContext } from './time-breakdown.js';
export { TIME_BREAKDOWN_EVENTS, TIME_BREAKDOWN_DENOMINATOR } from './time-breakdown.js';
export { summarizePipelineStall, mapPipelineStallRow, pipelineStallHint } from './pipeline-stall.js';
export type { PipelineStall, PipelineStallKind, PipelineStallRow } from './pipeline-stall.js';
export { classifyBlockedFrame, summarizeBlockedStacks, describeBlockedStacks, mapBlockedStackRow, totalBlockedSamples, MIN_BLOCKED_SAMPLES } from './blocked-stacks.js';
export type { BlockedCategory, BlockedStackRow, BlockedCategorySummary } from './blocked-stacks.js';
export {
  buildOperationRows,
  countOperationRows,
  notableMergeReason,
  chartHiddenOperationKinds,
  filterOperationRowsByKind,
  isOperationKindShown,
  OPERATION_KINDS,
  toggleOperationKind,
  findOperationRow,
  getOperationMetric,
  matchesOperationSearch,
  maxOperationMetric,
  operationKeyFor,
  operationHighlightKey,
  operationRowHighlightKey,
  operationTotals,
  parseOperationTimestamp,
  summarizeOperations,
} from './timeline-operations.js';
export type {
  OperationCounts,
  OperationKind,
  OperationKindSelection,
  OperationMetricMode,
  OperationRow,
  OperationRowInput,
  OperationRowOptions,
  OperationScope,
  OperationSelectionKey,
  OperationSortDir,
  OperationSortField,
  OperationTotalsInput,
  OperationHostSummary,
  OperationSummary,
} from './timeline-operations.js';
export { DEFAULT_TIMELINE_FILTERS, MIN_MEMORY_CHOICES, MIN_DURATION_CHOICES, TIMELINE_FILTER_PARAMS, cleanTimelineFilters, readTimelineFilters,
  resolveTimelineFilters, describeTimelineFilters, explainListedOperations, passesThresholds, formatBytesThreshold, formatDurationThreshold, timelineFilterParams } from './timeline-filters.js';
export type { TimelineFilters } from './timeline-filters.js';
export { TRACKING_PARAMS, trackingParamsFor, activeTracking, tracksParts, readTracking, describeTracking } from './timeline-tracking.js';
export type { TrackingDimension } from './timeline-tracking.js';
export { buildOperationContext, buildOperationSpan, operationsOverlap } from './operation-context.js';
export type { OperationContext, OperationSpan } from './operation-context.js';
export { buildInstantBreakdown, measuredValueAt, operationAverageRate, selectServerSeries } from './operation-instant.js';
export type { InstantBreakdown, InstantBreakdownInput, InstantBreakdownOptions, InstantSegment } from './operation-instant.js';
export { packLanes } from './arena-lanes.js';
export type { LaneItem } from './arena-lanes.js';
export { resolveDeepLink, buildQueryLinkUrl, buildMergeLinkUrl, buildMergeRecordLinkUrl, buildPartFlowLinkUrl, describeLinkStatus } from './deep-link-resolution.js';
export type { ResolveDeepLinkOptions, DeepLinkKind, PartFlowLink } from './deep-link-resolution.js';
export { describeErrorCounterState } from './error-counter-state.js';

export { attributeTimeline, measureTimelineSeries } from './timeline-attribution.js';
export type { AttributionSelection, AttributionBasis, AttributionOptions, AttributedOperation, AttributedSource, TimelineAttribution } from './timeline-attribution.js';

export { TRACEHOUSE_STORAGE_PREFIX, storageKey, createTracehouseStorage, tracehouseLocalStorage, tracehouseSessionStorage } from './browser-storage.js';
export {
  CANCELLATION_EXCEPTION_CODES, DISTRIBUTED_FAILURE_STATUS_LABELS, classifyDistributedFailures, describeFailureStatus, exceptionErrorName, formatExceptionCode,
  distributedErrorMessage, receivedFromHosts,
} from './distributed-failure.js';
export type { DistributedFailureDetail, DistributedFailureInput, DistributedFailureReport, DistributedFailureStatus } from './distributed-failure.js';
export { filterByArenaHosts, filterActivityByArenaHosts, summarizeArenaHostResources } from './arena-host-filter.js';
