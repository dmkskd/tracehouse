import { useEffect, useState } from 'react';
import {
  processorProfileCompatibilityFromMonitoringCapabilities,
  type DistributedTopology,
  type QuerySeries,
  type QueryDetail as QueryDetailType,
  type SubQueryInfo,
} from '@tracehouse/core';
import { useClickHouseServices } from '../../../../providers/ClickHouseProvider';
import { useMonitoringCapabilitiesStore } from '../../../../stores/monitoringCapabilitiesStore';
import type { TopologyCoordinator } from '../shared/DistributedQueryTopology';

export function useQueryTopology(activeQuery: QuerySeries | null, queryDetail: QueryDetailType | null) {
  const services = useClickHouseServices();
  const monitoringCapabilities = useMonitoringCapabilitiesStore(state => state.capabilities);
  const capabilityProbeStatus = useMonitoringCapabilitiesStore(state => state.probeStatus);
  const [subQueries, setSubQueries] = useState<SubQueryInfo[]>([]);
  const [isLoading, setIsLoading] = useState(false);
  const [coordinator, setCoordinator] = useState<TopologyCoordinator | null>(null);
  const [distributedTopology, setDistributedTopology] = useState<DistributedTopology | null>(null);
  const [resolvedQueryId, setResolvedQueryId] = useState<string | null>(null);

  useEffect(() => {
    setSubQueries([]);
    setIsLoading(false);
    setCoordinator(null);
    setDistributedTopology(null);
    setResolvedQueryId(null);
  }, [activeQuery?.query_id]);

  useEffect(() => {
    if (capabilityProbeStatus === 'idle' || capabilityProbeStatus === 'probing') return;
    if (!queryDetail || !services || !activeQuery || subQueries.length > 0 || isLoading) return;
    const processorCompatibility =
      processorProfileCompatibilityFromMonitoringCapabilities(monitoringCapabilities);

    if (queryDetail.is_initial_query === 1) {
      // Viewing the coordinator — fetch its sub-queries
      setIsLoading(true);
      setCoordinator({
        query_id: queryDetail.query_id,
        hostname: queryDetail.hostname,
        query_duration_ms: queryDetail.query_duration_ms,
        query_start_time_microseconds: queryDetail.query_start_time_microseconds,
        memory_usage: queryDetail.memory_usage,
        read_rows: queryDetail.read_rows,
        thread_count: queryDetail.thread_ids?.length,
        exception: queryDetail.exception,
        exception_code: queryDetail.exception_code,
      });
      Promise.all([
        services.queryAnalyzer.getSubQueries(activeQuery.query_id, activeQuery.start_time),
        services.queryAnalyzer.getDistributedTopology(
          activeQuery.query_id,
          activeQuery.start_time,
          processorCompatibility,
        ).catch(() => null),
      ])
        .then(([children, richTopology]) => {
          setSubQueries(children);
          setDistributedTopology(richTopology);
        })
        .catch((err) => console.error('Failed to fetch sub-queries:', err))
        .finally(() => {
          setIsLoading(false);
          setResolvedQueryId(activeQuery.query_id);
        });
    } else if (queryDetail.is_initial_query === 0 && queryDetail.initial_query_id) {
      // Viewing a sub-query — fetch coordinator detail + all sibling sub-queries
      setIsLoading(true);
      Promise.all([
        services.queryAnalyzer.getQueryDetail(queryDetail.initial_query_id),
        services.queryAnalyzer.getSubQueries(queryDetail.initial_query_id, activeQuery.start_time),
        services.queryAnalyzer.getDistributedTopology(
          queryDetail.initial_query_id,
          activeQuery.start_time,
          processorCompatibility,
        ).catch(() => null),
      ])
        .then(([coordDetail, siblings, richTopology]) => {
          if (coordDetail) {
            setCoordinator({
              query_id: coordDetail.query_id,
              hostname: coordDetail.hostname,
              query_duration_ms: coordDetail.query_duration_ms,
              query_start_time_microseconds: coordDetail.query_start_time_microseconds,
              memory_usage: coordDetail.memory_usage,
              read_rows: coordDetail.read_rows,
              thread_count: coordDetail.thread_ids?.length,
              exception: coordDetail.exception,
              exception_code: coordDetail.exception_code,
            });
          }
          setSubQueries(siblings);
          setDistributedTopology(richTopology);
        })
        .catch((err) => console.error('Failed to fetch topology:', err))
        .finally(() => {
          setIsLoading(false);
          setResolvedQueryId(activeQuery.query_id);
        });
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [queryDetail, services, monitoringCapabilities, capabilityProbeStatus]);

  return {
    subQueries,
    isLoading,
    coordinator,
    distributedTopology,
    isResolved: resolvedQueryId === activeQuery?.query_id,
  };
}
