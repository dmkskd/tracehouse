/**
 * ClickHouseProvider — React context that provides an IClickHouseAdapter
 * and pre-built service instances to the component tree.
 *
 * The adapter is created from the active connection profile stored in
 * the connectionStore. When no profile is active the context value is null,
 * allowing consumers to show a connection form. The context stays null until
 * cluster detection has settled, so consumers never issue a query while
 * {{cluster_aware:...}} would still resolve to the local node only.
 *
 * connection profile and injects it into Service_Layer classes.
 */

import {
  createContext,
  useContext,
  useMemo,
  useEffect,
  useRef,
  useState,
  type ReactNode,
} from 'react';
import {
  DatabaseExplorer,
  QueryAnalyzer,
  InteractiveQueryService,
  QueryExecutionAnalysisService,
  ColumnCostService,
  MetricsCollector,
  MergeTracker,
  TimelineService,
  EventsService,
  EventContextService,
  TraceService,
  AnalyticsService,
  ObservabilityMapService,
  PartFlowService,
  LinkResolver,
  ClusterService,
  ClusterAwareAdapter,
  EnvironmentDetector,
} from '@tracehouse/core';
import { BrowserAdapter } from '@tracehouse/core/adapters/browser-adapter';
import { ProxyAdapter } from '@tracehouse/core';
import type { ConnectionConfig } from '@tracehouse/core';
import { useConnectionStore } from '../stores/connectionStore';
import { useProxyStore } from '../stores/proxyStore';
import {
  CAPABILITY_GATE_TIMEOUT_MS,
  isCapabilityGateOpen,
  useMonitoringCapabilitiesStore,
} from '../stores/monitoringCapabilitiesStore';
import { useClusterStore } from '../stores/clusterStore';
import { useProfileEventDescriptionsStore } from '../stores/profileEventDescriptionsStore';
import { useEnvironmentStore } from '../stores/environmentStore';
import { buildConfig } from '../buildConfig';
import { connectionServiceIdentity } from './clickHouseProviderModel';
import { 
  ClickHouseContext, 
  type ClickHouseServices,
  useClickHouseServices,
  useRequiredClickHouseServices,
} from '@tracehouse/ui-shared';

// Re-export hooks for backward compatibility
export { useClickHouseServices, useRequiredClickHouseServices };
export type { ClickHouseServices };

/** True while a connection exists but its services are still withheld. */
const ConnectionPreparingContext = createContext(false);

export function useConnectionPreparing(): boolean {
  return useContext(ConnectionPreparingContext);
}

// ---------------------------------------------------------------------------
// Helper: build services from a ConnectionConfig
// ---------------------------------------------------------------------------

function buildServices(config: ConnectionConfig, proxyUrl?: string | null): {
  services: ClickHouseServices;
  clusterAdapter: ClusterAwareAdapter;
  close: () => Promise<void>;
} {
  const rawAdapter = proxyUrl
    ? new ProxyAdapter(config, proxyUrl)
    : new BrowserAdapter(config);
  const adapter = new ClusterAwareAdapter(rawAdapter);
  const envDetector = new EnvironmentDetector(adapter);
  return {
    services: {
      adapter,
      databaseExplorer: new DatabaseExplorer(adapter),
      queryAnalyzer: new QueryAnalyzer(adapter, envDetector),
      interactiveQueryService: new InteractiveQueryService(adapter),
      queryExecutionAnalysisService: new QueryExecutionAnalysisService(adapter),
      columnCostService: new ColumnCostService(adapter),
      metricsCollector: new MetricsCollector(adapter),
      mergeTracker: new MergeTracker(adapter),
      timelineService: new TimelineService(adapter),
      eventsService: new EventsService(adapter),
      eventContextService: new EventContextService(adapter),
      traceService: new TraceService(adapter),
      analyticsService: new AnalyticsService(adapter),
      observabilityMapService: new ObservabilityMapService(adapter),
      partFlowService: new PartFlowService(adapter),
      linkResolver: new LinkResolver(adapter),
      environmentDetector: envDetector,
    },
    clusterAdapter: adapter,
    close: () => 'close' in rawAdapter && typeof rawAdapter.close === 'function'
      ? (rawAdapter as BrowserAdapter).close()
      : Promise.resolve(),
  };
}

// ---------------------------------------------------------------------------
// Provider component
// ---------------------------------------------------------------------------

export interface ClickHouseProviderProps {
  children: ReactNode;
}

export function ClickHouseProvider({ children }: ClickHouseProviderProps) {
  const profiles = useConnectionStore((s) => s.profiles);
  const activeProfileId = useConnectionStore((s) => s.activeProfileId);
  const proxyUrl = useProxyStore((s) => s.enabled ? s.url : null);

  // Resolve the active profile's config (if any)
  const activeConfig = useMemo<ConnectionConfig | null>(() => {
    if (!activeProfileId) return null;
    const profile = profiles.find((p) => p.id === activeProfileId);
    if (!profile) return null;
    // The stored profile has password stripped — build a config with empty
    // password. The user will need to supply the password at connect-time
    // (handled by the connection form / store).
    return {
      host: profile.config.host,
      port: profile.config.port,
      user: profile.config.user ?? 'default',
      password: ((profile.config as unknown as Record<string, unknown>).password as string) ?? '',
      database: profile.config.database ?? 'default',
      secure: profile.config.secure ?? false,
      connect_timeout: profile.config.connect_timeout ?? 10,
      send_receive_timeout: profile.config.send_receive_timeout ?? 300,
    };
  }, [profiles, activeProfileId]);

  // Stable key to detect config changes — include activeProfileId so that
  // switching between profiles with identical host/port/user still triggers
  // a full service rebuild (different passwords, different logical connection).
  const configKey = connectionServiceIdentity(
    activeProfileId,
    activeConfig,
    proxyUrl,
  );

  // Track the previous close function so we can clean up
  const closeRef = useRef<(() => Promise<void>) | null>(null);
  const clusterAdapterRef = useRef<ClusterAwareAdapter | null>(null);

  const unresolvedValue = useMemo<ClickHouseServices | null>(() => {
    // Clean up previous adapter
    if (closeRef.current) {
      closeRef.current().catch(() => {/* ignore close errors */});
      closeRef.current = null;
    }
    clusterAdapterRef.current = null;

    if (!activeConfig) return null;

    const { services, clusterAdapter, close } = buildServices(activeConfig, proxyUrl);
    closeRef.current = close;
    clusterAdapterRef.current = clusterAdapter;
    return services;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [configKey]);

  // Services are withheld from consumers until cluster detection has settled.
  // Until then ClusterAwareAdapter still has clusterName === null, so every
  // {{cluster_aware:...}} reference resolves to the local node only — a
  // deep-linked fetch (e.g. ?qd_id=) firing in that window silently misses
  // rows that live on another replica. The Grafana plugin gates the same way
  // (ServiceProvider.tsx: `clusterReady ? unresolvedServices : null`).
  // They are also withheld until the first capability probe settles, so pages
  // never start against unknown capabilities and re-run once it finishes.
  const [clusterReady, setClusterReady] = useState(false);
  const capabilityGateOpen = useMonitoringCapabilitiesStore(isCapabilityGateOpen);
  const value = clusterReady && capabilityGateOpen ? unresolvedValue : null;

  // Cleanup on unmount
  useEffect(() => {
    return () => {
      if (closeRef.current) {
        closeRef.current().catch(() => {/* ignore close errors */});
        closeRef.current = null;
      }
    };
  }, []);

  // Detect cluster topology before probing capabilities. Behavioral probes
  // must use the same local/distributed query path as feature queries.
  useEffect(() => {
    const clusterStore = useClusterStore.getState();
    const capStore = useMonitoringCapabilitiesStore.getState();
    if (!unresolvedValue) {
      clusterStore.reset();
      capStore.reset();
      setClusterReady(false);
      return;
    }

    setClusterReady(false);
    // Drop the previous connection's result so the gate waits for this one.
    capStore.reset();
    capStore.setProbeStatus('probing');
    let cancelled = false;
    const configuredCluster = buildConfig.defaultConnection.cluster;

    const detectPromise = configuredCluster
      ? ClusterService.detect(unresolvedValue.adapter, configuredCluster)
      : ClusterService.detect(unresolvedValue.adapter);

    detectPromise.then(info => {
      if (!cancelled) {
        // Set cluster name on the wrapper so all queries get rewritten automatically
        clusterAdapterRef.current?.setClusterName(info.clusterName);
        const clusterChanged = clusterStore.clusterName !== info.clusterName;
        clusterStore.setCluster(info);
        // Cluster changes trigger a probe through the subscription below.
        // Probe explicitly when a new connection resolves to the same name.
        if (!clusterChanged) {
          void capStore.refresh(unresolvedValue.adapter).catch(() => {});
        }
        setClusterReady(true);
        if (info.clusterName) {
          console.log(`[ClusterDetect] Cluster '${info.clusterName}' detected (${info.replicaCount} replicas) — queries will use clusterAllReplicas()`);
        } else {
          console.log('[ClusterDetect] No cluster detected — single-node mode');
        }
      }
    }).catch(() => {
      if (!cancelled) {
        // Mark detection as complete even on failure — otherwise the UI
        // stays stuck on "Detecting cluster topology..." forever.
        clusterAdapterRef.current?.setClusterName(null);
        const clusterChanged = clusterStore.clusterName !== null;
        clusterStore.setCluster({ clusterName: null, replicaCount: 1, shardCount: 1, availableClusters: [] });
        if (!clusterChanged) {
          void capStore.refresh(unresolvedValue.adapter).catch(() => {});
        }
        setClusterReady(true);
      }
    });

    return () => { cancelled = true; };
  }, [unresolvedValue]);

  // A hung probe must not keep pages waiting indefinitely.
  useEffect(() => {
    if (!unresolvedValue || !clusterReady) return;
    const timer = setTimeout(
      () => useMonitoringCapabilitiesStore.getState().expireFirstProbe(),
      CAPABILITY_GATE_TIMEOUT_MS,
    );
    return () => clearTimeout(timer);
  }, [unresolvedValue, clusterReady]);

  // A completed capability refresh can restore access after grants change.
  useEffect(() => useMonitoringCapabilitiesStore.subscribe((state, prev) => {
    if (state.capabilities && state.capabilities !== prev.capabilities) {
      unresolvedValue?.eventsService.resetSourceAccess();
    }
  }), [unresolvedValue]);

  // Sync cluster changes to the adapter and refresh behavioral capabilities
  // because the distributed query path may differ between clusters.
  useEffect(() => {
    const unsub = useClusterStore.subscribe((state, prev) => {
      if (state.clusterName !== prev.clusterName) {
        clusterAdapterRef.current?.setClusterName(state.clusterName);
        if (unresolvedValue) {
          unresolvedValue.eventsService.resetSourceAccess();
          void useMonitoringCapabilitiesStore.getState()
            .refresh(unresolvedValue.adapter)
            .catch(() => {});
        }
        if (state.clusterName) {
          console.log(`[ClusterSwitch] Switched to cluster '${state.clusterName}'`);
        } else {
          console.log('[ClusterSwitch] Switched to single-node mode');
        }
      }
    });
    return unsub;
  }, [unresolvedValue]);

  // Detect runtime environment (container, k8s, cgroup limits) when connection changes
  useEffect(() => {
    const envStore = useEnvironmentStore.getState();
    if (!unresolvedValue) {
      envStore.reset();
      return;
    }

    let cancelled = false;
    envStore.setProbing(true);
    unresolvedValue.environmentDetector.detect().then(info => {
      if (!cancelled) {
        envStore.setEnvironment(info);
        if (info.isCgroupLimited) {
          console.log(`[EnvDetect] Container detected: ${info.effectiveCores} vCPUs (host: ${info.hostCores}), k8s=${info.isKubernetes}`);
        }
      }
    }).catch(() => {
      if (!cancelled) envStore.reset();
    });

    return () => { cancelled = true; };
  }, [unresolvedValue]);

  // Fetch profile event descriptions at connection time, refresh every 60s
  useEffect(() => {
    const descStore = useProfileEventDescriptionsStore.getState();
    if (!unresolvedValue) {
      descStore.reset();
      return;
    }

    let cancelled = false;
    const fetch = () => {
      unresolvedValue.queryAnalyzer.fetchProfileEventDescriptions().then(map => {
        if (!cancelled) {
          descStore.setDescriptions(map);
        }
      }).catch(() => {});
    };

    fetch();
    const interval = setInterval(fetch, 60_000);

    return () => { cancelled = true; clearInterval(interval); };
  }, [unresolvedValue]);

  return (
    <ClickHouseContext.Provider value={value}>
      <ConnectionPreparingContext.Provider value={unresolvedValue !== null && value === null}>
        {children}
      </ConnectionPreparingContext.Provider>
    </ClickHouseContext.Provider>
  );
}
