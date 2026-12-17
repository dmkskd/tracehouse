import { TracehouseHeaderContext } from '../../providers/TracehouseHeaderContext';


import { selectQueryXRaySource } from '@tracehouse/core';
import { acceptDashboardImport, inspectDashboardImport } from '@tracehouse/core/analytics/dashboard-import';
import { XRaySourceBadge } from '../query/modal/XRaySourceBadge';
import { useQueryXRaySelection } from '../query/query-xray-preference';
/**
 * DashboardViewer - renders a dashboard as a grid of panels, each executing
 * its referenced preset query and displaying a mini chart + data table.
 *
 * Also provides a dashboard list/selector, create/edit/delete/import/export UI.
 */

import React, { useState, useContext, useEffect, useCallback, useMemo, useRef } from 'react';
import { createTracehousePortal as createPortal } from '../../providers/TracehousePortal';
import { useUrlState } from '../../hooks/useUrlState';
import { defineShareSchema } from '../../share/shareSchema';
import { useClickHouseServices } from '../../providers/ClickHouseProvider';
import { sourceTag, TAB_ANALYTICS } from '@tracehouse/core';
import { type Query } from './types';
import { buildCustomQuerySql } from './customQueries';
import { resolveQueryXRaySQL, resolveTimeRange, resolveDrillParams } from './templateResolution';
import { formatClickHouseError } from '../../utils/errorFormatters';
import {
  type ChartType,
  evaluateQueryVersionCompatibility,
  parseChartDirective,
  resolveQueryRef,
  parseQueryMetadata,
  parseSummaryDirectives,
  chartClickAction,
  chartClickHint,
  type ChartClickAction,
  type SummaryDirectives,
} from './metaLanguage';
import { usePageLink } from './usePageLink';
import { useDashboardEvents } from './useDashboardEvents';
import { createCustomTimeRange } from '../../utils/customTimeRange';
import { EventLayerMenu } from '../events/EventLayerControls';
import { buildAnalyticsEventUrl, emptyEventFilter, eventFilterFromLists, filterEvents, type EventFilter } from '../events/event-model';
import { useAppLocation, useNavigate } from '../../hooks/useAppLocation';
import { LinkQueryModal } from './LinkQueryModal';
import { PartInspector } from '../database/PartInspector';
import { databaseApi } from '../../stores/databaseStore';
import type { OperationalEvent, PartDetailInfo, QuerySeries, TimeWindow } from '@tracehouse/core';
import type { QueryModalTab } from '../query/modal/QueryDetailModal';
import { TimeRangePicker } from '../common/TimeRangePicker';
import {
  buildChartData, buildGroupedChartData, buildGroupedStackedChartData, isGroupedChartType, sortRows,
  ChartRenderer, isTimeSeriesChartType, OverlayChart, chartColorByIndex, compactFormatter,
  type ChartDataPoint, type GroupedChartData, type GroupedStackedChartData, type DrillDownEvent, type CorrelationEntry,
} from './charts';
import { Chart3DCanvas } from './charts3d';
import { ResultsTable } from './ResultsTable';
import { SqlEditor } from './editor/SqlEditor';
import {
  type Dashboard,
  type DashboardPanel,
  type DashboardFilter,
  DASHBOARD_GROUPS,
  resolvePanel,
  panelDisplayTitle,
  loadDashboards,
  upsertDashboard,
  deleteDashboard,
  dashboardMatchesSearch,
  exportDashboardJson,
  getDashboardQueries,
} from './dashboards';

/** State listed here must survive copying a built-in Analytics dashboard URL. */
export const ANALYTICS_DASHBOARD_SHARE_SCHEMA = defineShareSchema({
  dashboard: { type: 'string' },
  dashboard_time: { type: 'string', default: '1 HOUR', persistDefault: true },
  dashboard_filters: { type: 'string' },
  dashboard_focus: { type: 'string' },
  dashboard_focus_all: { type: 'string' },
  dashboard_fullscreen: { type: 'string' },
  dashboard_crosshair: { type: 'string' },
  dashboard_overlay: { type: 'string' },
  dashboard_events: { type: 'string' },
  dashboard_event_severity: { type: 'string[]' },
  dashboard_event_category: { type: 'string[]' },
  dashboard_event_kind: { type: 'string[]' },
});
import {
  adjacentPanelIndex,
  adjacentSectionPanelIndex,
  dashboardOwnsEscape,
  dashboardOwnsFocusNavigation,
  DASHBOARD_ESCAPE_LAYER_SELECTOR,
  filterDashboardPanelSections,
  groupDashboardPanels,
  panelOwnsShortcut,
  type DashboardPanelSection,
} from './dashboardFocusStage';
import { useMonitoringCapabilitiesStore } from '../../stores/monitoringCapabilitiesStore';
import { useUserPreferenceStore } from '../../stores/userPreferenceStore';
import { copyToClipboard } from '@tracehouse/ui-shared';
import { css, keyframes } from '@emotion/css';
import { useDashboardScrollFocus } from './useDashboardScrollFocus';
import { ChartSummary } from './ChartSummary';

const popupRevealAnimation = keyframes`from { opacity: 0; transform: scale(0.96) translateY(8px); filter: blur(6px); }
          to   { opacity: 1; transform: scale(1)    translateY(0);   filter: blur(0);   }`;
const panelColourInAnimation = keyframes`from { opacity: 0; transform: translateY(6px); filter: grayscale(1) brightness(0.6); }
          to   { opacity: 1; transform: translateY(0);   filter: grayscale(0) brightness(1);   }`;
const previewPanelClass = css`
  & {
    animation: ${panelColourInAnimation} 0.45s cubic-bezier(0.22, 1, 0.36, 1) both;
  }
`;

// ─── Panel component - executes one preset query and shows result ───

interface PanelResult {
  columns: string[];
  rows: Record<string, unknown>[];
  summaries?: SummaryDirectives;
}

type PanelView = 'chart' | 'table';

const dashboardExportMenuClass = css`
  position: fixed;
  z-index: 100000;
  min-width: 210px;
  padding: 6px;
  border: 1px solid var(--border-primary);
  border-radius: 12px;
  background: var(--bg-secondary);
  box-shadow: var(--shadow-lg);

  button {
    display: flex;
    align-items: center;
    width: 100%;
    min-height: 40px;
    padding: 10px 12px;
    border: 0;
    border-radius: 7px;
    background: transparent;
    color: var(--text-secondary);
    font: inherit;
    font-size: 12px;
    text-align: left;
    cursor: pointer;
    transition: background 120ms ease, color 120ms ease;
  }

  button:hover,
  button:focus-visible {
    background: var(--bg-card-hover, rgba(139, 92, 246, 0.08));
    color: var(--text-primary);
  }

  button:focus-visible {
    outline: 2px solid var(--accent-primary, #8b5cf6);
    outline-offset: 2px;
  }
`;

const FOCUS_STAGE_RAIL_WIDTH = 312;
const FOCUS_STAGE_READING_WIDTH = 1120;
const FOCUS_STAGE_CHART_HEIGHT = 'clamp(300px, 38vh, 430px)';
const FOCUS_STAGE_Z_INDEX = 800;
const FOCUS_STAGE_RAIL_Z_INDEX = FOCUS_STAGE_Z_INDEX + 1;

function resolveFocusStageTop(appHeader: HTMLElement | null | undefined): number {
  return appHeader ? Math.max(48, Math.round(appHeader.getBoundingClientRect().bottom)) : 48;
}

/** Data reported by a panel for cross-panel correlation. */
export interface PanelTimeSeriesInfo {
  name: string;
  color: string;
  unit?: string;
  /** Map from label (timestamp string) → numeric value */
  dataByLabel: Map<string, number>;
}

interface FocusStageContext {
  viewportTop: number;
  sectionName: string;
  sectionPosition: number;
  sectionPanelCount: number;
  panelPosition: number;
  panelCount: number;
  items: FocusStageItem[];
  onSelectPanel: (index: number) => void;
  onPreviousPanel: () => void;
  onNextPanel: () => void;
  onNextSection: () => void;
  allPanelsExpanded: boolean;
  onToggleAllPanels: () => void;
  filterControls?: React.ReactNode;
}

interface FocusStageItem {
  globalIndex: number;
  title: string;
  description?: string;
  sectionName: string;
  sectionPanelCount: number;
  startsSection: boolean;
  latestValue?: number;
  unit?: string;
  sparklineValues?: number[];
  sparklineColor?: string;
}

const FocusStageHeader: React.FC<{
  context: FocusStageContext;
  onExit: () => void;
}> = ({ context, onExit }) => (
  <div role="region" aria-label="Focus view controls" style={{
    position: 'sticky', top: 0, zIndex: 4,
    minHeight: 56, flexShrink: 0, display: 'flex', alignItems: 'center', gap: 12, flexWrap: 'wrap',
    padding: '12px 18px', background: 'var(--bg-secondary)', borderBottom: '1px solid var(--border-primary)',
    boxShadow: '0 3px 12px rgba(0,0,0,0.04)',
  }}>
    <button
      onClick={context.onNextSection}
      title="Jump to the next dashboard section (])"
      style={{
        display: 'inline-flex', alignItems: 'center', gap: 7, height: 30, padding: '0 10px',
        color: 'var(--accent-primary, #6366f1)', background: 'rgba(99,102,241,0.10)',
        border: '1px solid rgba(99,102,241,0.24)', borderRadius: 6, cursor: 'pointer',
        fontSize: 11, fontWeight: 600, whiteSpace: 'nowrap',
      }}
    >
      <span>{context.sectionName}</span>
      <span style={{ opacity: 0.68, fontFamily: 'monospace', fontSize: 9 }}>
        {context.sectionPosition}/{context.sectionPanelCount}
      </span>
      <span>›</span>
    </button>
    <span style={{
      color: 'var(--text-muted)', fontFamily: 'monospace', fontSize: 10,
      fontWeight: 600, letterSpacing: '0.05em', textTransform: 'uppercase',
    }}>
      Panel {context.panelPosition} of {context.panelCount}
    </span>
    <div style={{ marginLeft: 'auto', display: 'flex', alignItems: 'center', gap: 6 }}>
      <button onClick={context.onPreviousPanel} style={focusStageNavButtonStyle} title="Previous panel (↑)">← Previous</button>
      <button onClick={context.onNextPanel} style={focusStageNavButtonStyle} title="Next panel (↓)">Next →</button>
      <button
        onClick={context.onToggleAllPanels}
        aria-pressed={context.allPanelsExpanded}
        style={{
          ...focusStageNavButtonStyle,
          color: context.allPanelsExpanded ? 'var(--accent-primary, #6366f1)' : 'var(--text-secondary)',
          background: context.allPanelsExpanded ? 'rgba(99,102,241,0.10)' : 'var(--bg-secondary)',
          borderColor: context.allPanelsExpanded ? 'rgba(99,102,241,0.28)' : 'var(--border-primary)',
        }}
        title={context.allPanelsExpanded ? 'Return to one-panel focus view' : 'Expand every dashboard panel'}
      >
        {context.allPanelsExpanded ? 'Collapse all' : 'Expand all'}
      </button>
      <button onClick={onExit} style={focusStageNavButtonStyle} title="Close focus view, return to the dashboard grid (Esc)">Close ✕</button>
    </div>
    {context.filterControls && <div style={{ flexBasis: '100%', minWidth: 0 }}>{context.filterControls}</div>}
  </div>
);

const FocusAccordionRows: React.FC<{
  items: FocusStageItem[];
  onSelectPanel: (index: number) => void;
}> = ({ items, onSelectPanel }) => {
  if (items.length === 0) return null;
  return (
    <div role="list" aria-label="Collapsed dashboard panels" style={{
      width: 'calc(100% - 36px)', maxWidth: FOCUS_STAGE_READING_WIDTH,
      margin: '0 auto', flexShrink: 0,
    }}>
      {items.map(item => (
        <React.Fragment key={item.globalIndex}>
          {item.startsSection && (
            <div style={{
              height: 38, display: 'flex', alignItems: 'center', gap: 9,
              padding: '7px 3px 0', color: 'var(--text-muted)',
              borderBottom: '1px solid var(--border-primary)',
              fontSize: 11, fontWeight: 700,
            }}>
              <span>{item.sectionName}</span>
              <span style={{ opacity: 0.62, fontWeight: 500 }}>{item.sectionPanelCount} panels</span>
            </div>
          )}
          <button
            role="listitem"
            onClick={() => onSelectPanel(item.globalIndex)}
            aria-label={`Expand ${item.title}`}
            style={{
              width: '100%', height: 58, display: 'grid',
              gridTemplateColumns: '28px 8px minmax(0, 1fr) minmax(110px, 190px) 20px',
              gap: 10, alignItems: 'center',
              marginTop: 8, padding: '0 14px', color: 'var(--text-secondary)', background: 'var(--bg-secondary)',
              border: '1px solid var(--border-primary)', borderRadius: 8,
              cursor: 'pointer', textAlign: 'left', fontFamily: 'inherit',
              transition: 'background 0.15s ease, border-color 0.15s ease, transform 0.15s ease',
            }}
          >
            <span style={{ color: 'var(--text-muted)', fontFamily: 'monospace', fontSize: 9, textAlign: 'center' }}>
              {String(item.globalIndex + 1).padStart(2, '0')}
            </span>
            <span style={{
              width: 6, height: 6, borderRadius: '50%',
              background: chartColorByIndex(item.globalIndex), opacity: 0.65,
            }} />
            <span style={{ minWidth: 0, display: 'flex', alignItems: 'baseline', gap: 10, overflow: 'hidden' }}>
              <span style={{
                minWidth: 0, maxWidth: item.description ? '46%' : '100%',
                flexShrink: item.description ? 0 : 1,
                overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap',
                fontSize: 12, fontWeight: 650,
              }}>
                {item.title}
              </span>
              {item.description && (
                <span style={{
                  minWidth: 0, flex: 1, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap',
                  color: 'var(--text-secondary)', opacity: 0.74,
                  fontSize: 11, fontWeight: 450,
                }}>
                  {item.description}
                </span>
              )}
            </span>
            <span style={{
              minWidth: 0, display: 'flex', alignItems: 'center', justifyContent: 'flex-end', gap: 12,
            }}>
              {item.latestValue !== undefined && (
                <span style={{
                  color: 'var(--text-muted)', textAlign: 'right',
                  fontFamily: 'monospace', fontSize: 10, fontWeight: 600, whiteSpace: 'nowrap',
                }}>
                  {compactFormatter(item.unit)(item.latestValue)}
                </span>
              )}
              {item.sparklineValues && item.sparklineValues.length > 1 && (
                <FocusSparkline values={item.sparklineValues} color={item.sparklineColor ?? chartColorByIndex(item.globalIndex)} />
              )}
            </span>
            <span aria-hidden="true" style={{ color: 'var(--text-muted)', fontSize: 15, textAlign: 'right' }}>›</span>
          </button>
        </React.Fragment>
      ))}
    </div>
  );
};

const FocusSparkline: React.FC<{ values: number[]; color: string }> = ({ values, color }) => {
  const canvasRef = useRef<HTMLCanvasElement>(null);

  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas || values.length < 2) return;
    const width = 74;
    const height = 28;
    const ratio = window.devicePixelRatio || 1;
    canvas.width = width * ratio;
    canvas.height = height * ratio;
    const context = canvas.getContext('2d');
    if (!context) return;
    context.scale(ratio, ratio);
    context.clearRect(0, 0, width, height);
    const min = Math.min(...values);
    const max = Math.max(...values);
    const range = max - min || 1;
    const padding = 2;
    context.beginPath();
    values.forEach((value, index) => {
      const x = padding + (index / (values.length - 1)) * (width - padding * 2);
      const y = height - padding - ((value - min) / range) * (height - padding * 2);
      if (index === 0) context.moveTo(x, y);
      else context.lineTo(x, y);
    });
    context.strokeStyle = color;
    context.lineWidth = 1.6;
    context.lineJoin = 'round';
    context.lineCap = 'round';
    context.stroke();
  }, [color, values]);

  return <canvas ref={canvasRef} width={74} height={28} aria-hidden="true" style={{ width: 74, height: 28, flexShrink: 0 }} />;
};

const FocusSectionLabel: React.FC<{ name: string; count: number }> = ({ name, count }) => (
  <div style={{
    width: 'calc(100% - 36px)', maxWidth: FOCUS_STAGE_READING_WIDTH, height: 38,
    margin: '0 auto', display: 'flex', alignItems: 'center', gap: 9,
    padding: '7px 3px 0', boxSizing: 'border-box',
    color: 'var(--text-muted)', borderBottom: '1px solid var(--border-primary)',
    fontSize: 11, fontWeight: 700,
  }}>
    <span>{name}</span>
    <span style={{ opacity: 0.62, fontWeight: 500 }}>{count} panels</span>
  </div>
);

const PanelActionsMenu: React.FC<{
  sourceUrl?: string;
  loading: boolean;
  onOpenEditor: () => void;
  onRefresh: () => void;
}> = ({ sourceUrl, loading, onOpenEditor, onRefresh }) => {
  const [open, setOpen] = useState(false);
  const [position, setPosition] = useState({ top: 0, left: 0 });
  const buttonRef = useRef<HTMLButtonElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);
  const sourceHost = useMemo(() => {
    if (!sourceUrl) return '';
    try {
      return new URL(sourceUrl).hostname.replace(/^www\./, '');
    } catch {
      return 'external URL';
    }
  }, [sourceUrl]);

  const close = useCallback(() => setOpen(false), []);
  const toggle = useCallback(() => {
    if (open) {
      close();
      return;
    }
    const rect = buttonRef.current?.getBoundingClientRect();
    if (rect) {
      const menuWidth = 250;
      setPosition({
        top: rect.bottom + 6,
        left: Math.max(8, Math.min(rect.right - menuWidth, window.innerWidth - menuWidth - 8)),
      });
    }
    setOpen(true);
  }, [close, open]);

  useEffect(() => {
    if (!open) return;
    const firstItem = menuRef.current?.querySelector<HTMLElement>('[role="menuitem"]');
    firstItem?.focus();
    const handlePointerDown = (event: MouseEvent) => {
      const target = event.target as Node;
      if (!menuRef.current?.contains(target) && !buttonRef.current?.contains(target)) close();
    };
    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        event.preventDefault();
        event.stopImmediatePropagation();
        close();
        buttonRef.current?.focus();
        return;
      }
      if (!['ArrowDown', 'ArrowUp', 'Home', 'End'].includes(event.key)) return;
      const items = Array.from(menuRef.current?.querySelectorAll<HTMLElement>('[role="menuitem"]:not([disabled])') ?? []);
      if (items.length === 0) return;
      event.preventDefault();
      const currentIndex = items.indexOf(document.activeElement as HTMLElement);
      const nextIndex = event.key === 'Home'
        ? 0
        : event.key === 'End'
          ? items.length - 1
          : event.key === 'ArrowDown'
            ? (currentIndex + 1 + items.length) % items.length
            : (currentIndex - 1 + items.length) % items.length;
      items[nextIndex]?.focus();
    };
    window.addEventListener('mousedown', handlePointerDown);
    window.addEventListener('keydown', handleKeyDown, true);
    window.addEventListener('resize', close);
    window.addEventListener('scroll', close, true);
    return () => {
      window.removeEventListener('mousedown', handlePointerDown);
      window.removeEventListener('keydown', handleKeyDown, true);
      window.removeEventListener('resize', close);
      window.removeEventListener('scroll', close, true);
    };
  }, [close, open]);

  return (
    <>
      <button
        ref={buttonRef}
        onClick={toggle}
        aria-haspopup="menu"
        aria-expanded={open}
        aria-label="More panel actions"
        title="More panel actions"
        style={{
          background: open ? 'var(--bg-card-hover, rgba(88,166,255,0.1))' : 'none',
          border: 'none', borderRadius: 4, cursor: 'pointer', color: 'var(--text-muted)',
          fontSize: 15, lineHeight: 1, padding: '1px 6px 4px', opacity: open ? 1 : 0.75,
        }}
      >
        ⋯
      </button>
      {open && createPortal(
        <div
          ref={menuRef}
          role="menu"
          aria-label="Panel actions"
          style={{
            position: 'fixed', top: position.top, left: position.left, zIndex: 100000,
            width: 250, padding: 5, background: 'var(--bg-secondary)',
            border: '1px solid var(--border-primary)', borderRadius: 8,
            boxShadow: '0 10px 30px rgba(0,0,0,0.18)',
          }}
        >
          <button
            role="menuitem"
            onClick={() => { close(); onOpenEditor(); }}
            style={panelMenuItemStyle}
            {...panelMenuInteractionProps}
          >
            <span style={panelMenuIconStyle}>↗</span>
            <span>Open in query editor</span>
          </button>
          {sourceUrl && (
            <a
              role="menuitem"
              href={sourceUrl}
              target="_blank"
              rel="noopener noreferrer"
              onClick={close}
              title={`Open ${sourceUrl} in a new tab`}
              style={{ ...panelMenuItemStyle, textDecoration: 'none' }}
              {...panelMenuInteractionProps}
            >
              <span style={{
                ...panelMenuIconStyle,
                fontFamily: 'Arial, sans-serif',
                fontSize: 11,
                transform: 'scale(0.68)',
              }}>🔗︎</span>
              <span style={{ minWidth: 0, display: 'flex', flexDirection: 'column', gap: 2 }}>
                <span>Open source link</span>
                <span style={{
                  color: 'var(--text-muted)', fontSize: 9,
                  overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap',
                }}>
                  {sourceHost} · new tab
                </span>
              </span>
            </a>
          )}
          <div style={{ height: 1, margin: '4px 6px', background: 'var(--border-secondary)' }} />
          <button
            role="menuitem"
            disabled={loading}
            onClick={() => { close(); onRefresh(); }}
            style={{
              ...panelMenuItemStyle,
              cursor: loading ? 'not-allowed' : 'pointer',
              opacity: loading ? 0.45 : 1,
            }}
            {...panelMenuInteractionProps}
          >
            <span style={panelMenuIconStyle}>↻</span>
            <span>{loading ? 'Refreshing…' : 'Refresh panel'}</span>
          </button>
        </div>,
        document.body,
      )}
    </>
  );
};

const DashboardPanelCard: React.FC<{
  panel: DashboardPanel;
  queries: Query[];
  timeRangeOverride: string | null;
  dashboardId: string;
  isFocused: boolean;
  onToggleFocus: () => void;
  isFullscreen: boolean;
  onToggleFullscreen: () => void;
  isHidden: boolean;
  hoveredTimestamp?: string | null;
  onTimestampHover?: (label: string | null) => void;
  onTimeSeriesData?: (info: PanelTimeSeriesInfo | null) => void;
  correlationValues?: CorrelationEntry[];
  isHoveredPanel?: boolean;
  /** Global filter params from the dashboard filter bar - merged into drill params */
  filterParams?: Record<string, string>;
  onTableSelect?: (table: string) => void;
  /** Index in the dashboard panel list - used to assign distinct overlay colors */
  panelIndex?: number;
  onOpenQueryDetail?: (query: QuerySeries, opts?: { tab?: QueryModalTab }) => void;
  onOpenQuery?: (query: Query, dashboardId: string) => void;
  focusStage?: FocusStageContext;
  isFocusStageActive?: boolean;
  /** Read-only rendering for the dashboard list hover preview: no panel controls, fills its grid cell. */
  preview?: boolean;
  /** Dashboard window and events shared by every time-axis chart on the dashboard. */
  timeWindow?: TimeWindow | null;
  events?: readonly OperationalEvent[];
  /** Drag-to-zoom on a time-axis chart sets the dashboard time range. */
  onTimeZoom?: (window: TimeWindow) => void;
  onEventClick?: (event: OperationalEvent) => void;
}> = ({ panel, queries, timeRangeOverride, dashboardId, isFocused, onToggleFocus, isFullscreen, onToggleFullscreen, isHidden, hoveredTimestamp, onTimestampHover, onTimeSeriesData, correlationValues, isHoveredPanel, filterParams, onTableSelect, panelIndex, onOpenQueryDetail, onOpenQuery, focusStage, isFocusStageActive = false, preview = false, timeWindow, events, onTimeZoom, onEventClick }) => {
  const services = useClickHouseServices();
  const xraySelection = useQueryXRaySelection();
  const xrayMeta = useMemo(() => selectQueryXRaySource(xraySelection), [xraySelection]);
  const requiredCapability = useMonitoringCapabilitiesStore(state => (
    panel.requiredCapability
      ? state.capabilities?.capabilities.find(
          capability => capability.id === panel.requiredCapability,
        )
      : undefined
  ));
  const capabilityServerVersion = useMonitoringCapabilitiesStore(
    state => state.capabilities?.serverVersion,
  );
  const capabilityProbeStatus = useMonitoringCapabilitiesStore(state => state.probeStatus);
  const capabilityUnavailable = requiredCapability?.available === false;
  const originalPreset = resolvePanel(panel, queries);
  const [drillPreset, setDrillPreset] = useState<Query | null>(null);
  const [drillParams, setDrillParams] = useState<Record<string, string>>({});
  const preset = drillPreset ?? originalPreset;
  const versionCompatibility = useMemo(
    () => evaluateQueryVersionCompatibility(
      preset?.directives.requires?.clickhouseMinVersion,
      capabilityServerVersion,
      capabilityProbeStatus === 'idle' || capabilityProbeStatus === 'probing',
    ),
    [preset, capabilityServerVersion, capabilityProbeStatus],
  );
  const versionUnavailable = versionCompatibility.status !== 'compatible';
  const [result, setResult] = useState<PanelResult | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const runIdRef = useRef(0);
  const invalidateRun = useCallback(() => { runIdRef.current++; }, []);
  const [view, setView] = useState<PanelView>('chart');
  const [sortCol, setSortCol] = useState<string | null>(null);
  const [sortDir, setSortDir] = useState<'asc' | 'desc'>('desc');
  const [hovered, setHovered] = useState(false);
  const expanded = isFocused || isFullscreen;
  const focusedPanelRef = useRef<HTMLDivElement>(null);
  const focusedItemPosition = isFocused && focusStage
    ? focusStage.items.findIndex(item => item.globalIndex === panelIndex)
    : -1;
  const focusedItem = focusedItemPosition >= 0 ? focusStage?.items[focusedItemPosition] : undefined;
  const focusItemsBefore = focusedItemPosition >= 0 ? focusStage?.items.slice(0, focusedItemPosition) ?? [] : [];
  const focusItemsAfter = focusedItemPosition >= 0 ? focusStage?.items.slice(focusedItemPosition + 1) ?? [] : [];

  useEffect(() => {
    if (!isFocused) return;
    const frame = window.requestAnimationFrame(() => {
      focusedPanelRef.current?.scrollIntoView({ block: 'start', behavior: 'smooth' });
    });
    return () => window.cancelAnimationFrame(frame);
  }, [isFocused, panelIndex]);

  // F toggles fullscreen and Shift+F toggles Focus Stage. Escape is handled
  // once at dashboard level in capture phase so embedded shells cannot consume it.
  useEffect(() => {
    const handler = (e: KeyboardEvent) => {
      const target = e.target;
      if (
        target instanceof HTMLInputElement ||
        target instanceof HTMLTextAreaElement ||
        target instanceof HTMLSelectElement ||
        (target instanceof HTMLElement && (target.isContentEditable || target.closest('[role="menu"]')))
      ) return;
      if (e.ctrlKey || e.metaKey || e.altKey) return;
      if (e.key.toLowerCase() === 'f' && panelOwnsShortcut(expanded, hovered, isHidden)) {
        e.preventDefault();
        if (e.shiftKey) onToggleFocus();
        else onToggleFullscreen();
      }
    };
    window.addEventListener('keydown', handler);
    return () => window.removeEventListener('keydown', handler);
  }, [expanded, hovered, isFocused, isFullscreen, isHidden, onToggleFocus, onToggleFullscreen]);

  // Both expanded modes own the viewport and lock page scrolling.
  useEffect(() => {
    if (expanded) {
      document.body.style.overflow = 'hidden';
      return () => { document.body.style.overflow = ''; };
    }
  }, [expanded]);

  const openInEditor = useCallback(() => {
    if (!preset) return;
    onOpenQuery?.(preset, dashboardId);
  }, [preset, onOpenQuery, dashboardId]);

  const run = useCallback(async (overridePreset?: Query, overrideParams?: Record<string, string>) => {
    const p = overridePreset ?? preset;
    if (!services || !p || capabilityUnavailable) return;
    const compatibility = evaluateQueryVersionCompatibility(
      p.directives.requires?.clickhouseMinVersion,
      capabilityServerVersion,
      capabilityProbeStatus === 'idle' || capabilityProbeStatus === 'probing',
    );
    if (compatibility.status !== 'compatible') return;
    const runId = ++runIdRef.current;
    setLoading(true);
    setError(null);
    setResult(null);
    try {
      let sql = resolveTimeRange(resolveQueryXRaySQL(p.sql, xraySelection), p.directives.meta?.interval, timeRangeOverride);
      sql = resolveDrillParams(sql, { ...filterParams, ...(overrideParams ?? drillParams) });
      const rows = await services.interactiveQueryService.run<Record<string, unknown>>(
        sql,
        sourceTag(TAB_ANALYTICS, preview ? 'dashboardPreview' : 'dashboardPanel'),
      );
      if (runId !== runIdRef.current) return;
      const columns = rows.length > 0 ? Object.keys(rows[0]) : [];
      setResult({ columns, rows, summaries: parseSummaryDirectives(p.sql) });
    } catch (e) {
      if (runId === runIdRef.current) setError(e instanceof Error ? e.message : String(e));
    } finally {
      if (runId === runIdRef.current) setLoading(false);
    }
  }, [
    services,
    preset,
    timeRangeOverride,
    drillParams,
    filterParams,
    capabilityUnavailable,
    capabilityServerVersion,
    capabilityProbeStatus,
    xraySelection,
    preview,
  ]);

  useEffect(() => {
    if (services && preset && !capabilityUnavailable && !versionUnavailable) {
      run();
    }
    return invalidateRun;
  }, [run, services, preset, capabilityUnavailable, versionUnavailable, invalidateRun]);

  useEffect(() => {
    if (!versionUnavailable) return;
    setLoading(false);
    setError(null);
    setResult(null);
  }, [versionUnavailable]);

  // Re-run when time range changes (explicit trigger for prop changes)
  const prevTimeRange = React.useRef(timeRangeOverride);
  useEffect(() => {
    if (
      prevTimeRange.current !== timeRangeOverride
      && services
      && preset
      && !capabilityUnavailable
      && !versionUnavailable
    ) {
      prevTimeRange.current = timeRangeOverride;
      run();
    }
  }, [timeRangeOverride, run, services, preset, capabilityUnavailable, versionUnavailable]);

  // Build chart data from result
  const chartDirective = useMemo(() => preset ? parseChartDirective(preset.sql) : null, [preset]);
  const chartData = useMemo((): ChartDataPoint[] => {
    if (!result || result.rows.length === 0) return [];
    const isTimeSeries = !!chartDirective?.type && isTimeSeriesChartType(chartDirective.type);
    return buildChartData(result.rows, result.columns, chartDirective?.groupByColumn, chartDirective?.valueColumn, isTimeSeries ? undefined : 50, chartDirective?.descriptionColumn);
  }, [result, chartDirective]);

  const groupedChartData = useMemo((): GroupedChartData[] => {
    if (!result || !chartDirective?.groupByColumn || !chartDirective?.valueColumn) return [];
    const isTimeSeries = !!chartDirective?.type && isTimeSeriesChartType(chartDirective.type);
    return buildGroupedChartData(result.rows, chartDirective.groupByColumn, chartDirective.valueColumn, chartDirective.seriesColumn, chartDirective.valueColumns, isTimeSeries ? undefined : 30);
  }, [result, chartDirective]);

  const groupedStackedData = useMemo((): GroupedStackedChartData | null => {
    if (chartDirective?.type !== 'grouped_stacked_bar') return null;
    if (!result || !chartDirective.groupByColumn || !chartDirective.clusterColumn || !chartDirective.seriesColumn || !chartDirective.valueColumn) return null;
    // Cap x-buckets so the clustered-and-stacked bars stay legible.
    return buildGroupedStackedChartData(result.rows, chartDirective.groupByColumn, chartDirective.clusterColumn, chartDirective.seriesColumn, chartDirective.valueColumn, 12);
  }, [result, chartDirective]);

  const hasChartDirective = !!(chartDirective?.type || preset?.directives.chart?.type);
  const chartType: ChartType = chartDirective?.type || preset?.directives.chart?.type || 'bar';
  const chartStyle = chartDirective?.visualization || preset?.directives.chart?.style || '2d';
  const effectiveChartStyle = chartType === 'radar' ? '2d' : chartStyle;
  const chartUnit = chartDirective?.unit;
  const chartColor = chartDirective?.color;
  const isGroupedChart = isGroupedChartType(chartType);
  const isTimeSeries = isTimeSeriesChartType(chartType);
  const hasChart = hasChartDirective && (chartType === 'radar'
    ? !!result && result.rows.length > 0 && (!!chartDirective?.valuesColumn || !!chartDirective?.axes && Object.keys(chartDirective.axes).length > 0)
    : chartType === 'grouped_stacked_bar' ? !!groupedStackedData && groupedStackedData.rows.length > 0
    : isGroupedChart ? groupedChartData.length > 0 : chartData.length > 0);

  // Report time-series data upward for correlation
  useEffect(() => {
    if (!onTimeSeriesData) return;
    if (!isTimeSeries || !hasChart || !preset) { onTimeSeriesData(null); return; }
    const dataByLabel = new Map<string, number>();
    if (isGroupedChart && groupedChartData.length > 0) {
      // Sum all series values per timestamp (e.g. TCP + MySQL + HTTP + Interserver)
      for (const d of groupedChartData) {
        const sum = d.groups.reduce((acc, g) => acc + (g.value ?? 0), 0);
        dataByLabel.set(d.label, sum);
      }
    } else {
      for (const d of chartData) dataByLabel.set(d.label, d.value);
    }
    onTimeSeriesData({ name: preset.name, color: chartColor || chartColorByIndex(panelIndex ?? 0), unit: chartUnit, dataByLabel });
  }, [onTimeSeriesData, isTimeSeries, isGroupedChart, hasChart, chartData, groupedChartData, preset, chartColor, chartUnit]);

  // Drill-down support
  const isDrillable = !!(preset?.directives.drill?.on && preset?.directives.drill?.into) &&
    (!result || result.columns.includes(preset.directives.drill.on));
  const isDrilled = drillPreset !== null;

  const handleDrillDown = useCallback((event: DrillDownEvent) => {
    if (!preset?.directives.drill?.on || !preset?.directives.drill?.into) return;
    const target = resolveQueryRef(preset.directives.drill.into, preset.group, queries);
    if (!target) return;
    const selectsTable = preset.directives.drill.on === 'tbl' && !!onTableSelect;
    if (selectsTable) onTableSelect(event.label);
    const newParams = { ...drillParams, [preset.directives.drill.on]: event.label };
    setDrillPreset(target);
    // The dashboard filter owns tbl after a table click. Do not retain a stale
    // panel-local tbl that would override later dropdown selections.
    const storedParams = { ...newParams };
    if (selectsTable) delete storedParams.tbl;
    setDrillParams(storedParams);
    setResult(null);
    setTimeout(() => run(target, newParams), 0);
  }, [preset, drillParams, run, queries, onTableSelect]);

  const handleDrillReset = useCallback(() => {
    setDrillPreset(null);
    setDrillParams({});
    setResult(null);
    setTimeout(() => run(originalPreset ?? undefined, {}), 0);
  }, [originalPreset, run]);

  // ArrowLeft key undoes drill-down
  const drillResetRef = useRef(handleDrillReset);
  drillResetRef.current = handleDrillReset;
  useEffect(() => {
    if (!isDrilled) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.target instanceof HTMLInputElement || e.target instanceof HTMLTextAreaElement) return;
      if (e.key === 'ArrowLeft') { e.preventDefault(); drillResetRef.current(); }
    };
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [isDrilled]);

  // @link support
  const [linkModal, setLinkModal] = useState<{ targetQuery: Query; params: Record<string, string> } | null>(null);
  const isLinkable = !!(preset?.directives.link?.on && preset?.directives.link?.into) &&
    (!result || result.columns.includes(preset.directives.link.on));

  const handleLinkClick = useCallback((column: string, value: string) => {
    if (!preset?.directives.link?.into) return;
    const target = resolveQueryRef(preset.directives.link.into, preset.group, queries);
    if (!target) return;
    setLinkModal({ targetQuery: target, params: { [column]: value } });
  }, [preset, queries]);

  // @part_link support - open PartInspector for a part name
  const [partLinkTarget, setPartLinkTarget] = useState<{ partName: string; database: string; table: string } | null>(null);
  const [partLinkDetail, setPartLinkDetail] = useState<PartDetailInfo | null>(null);
  const [partLinkLoading, setPartLinkLoading] = useState(false);
  const isPartLinkable = !!(preset?.directives.partLink?.on) &&
    (!result || result.columns.includes(preset.directives.partLink.on));

  const resolvePartLink = useCallback((partName: string, row?: Record<string, unknown>) => {
    const pl = preset?.directives.partLink;
    if (!pl || !partName) return;
    // Resolve database/table from row columns first, then drill params
    const db = String(row?.[pl.database] ?? drillParams[pl.database] ?? filterParams?.[pl.database] ?? '');
    const tbl = String(row?.[pl.table] ?? drillParams[pl.table] ?? filterParams?.[pl.table] ?? '');
    if (db && tbl) {
      setPartLinkTarget({ partName, database: db, table: tbl });
    }
  }, [preset, drillParams, filterParams]);

  const handlePartLinkClick = useCallback((_column: string, value: string, row: Record<string, unknown>) => {
    resolvePartLink(value, row);
  }, [resolvePartLink]);

  /** Chart click handler for @part_link - looks up the row by matching the group_by column. */
  const handlePartLinkChartClick = useCallback((event: DrillDownEvent) => {
    const pl = preset?.directives.partLink;
    if (!pl || !result) return;
    // Find the row whose part-link column matches the clicked label
    const row = result.rows.find(r => String(r[pl.on]) === event.label);
    resolvePartLink(event.label, row ?? undefined);
  }, [preset, result, resolvePartLink]);

  // Fetch part detail when target changes
  useEffect(() => {
    if (!partLinkTarget || !services) {
      setPartLinkDetail(null);
      return;
    }
    let cancelled = false;
    setPartLinkLoading(true);
    databaseApi.fetchPartDetail(services.databaseExplorer, partLinkTarget.database, partLinkTarget.table, partLinkTarget.partName)
      .then(detail => { if (!cancelled) setPartLinkDetail(detail); })
      .catch(() => { /* PartInspector handles null detail gracefully */ })
      .finally(() => { if (!cancelled) setPartLinkLoading(false); });
    return () => { cancelled = true; };
  }, [partLinkTarget, services]);

  // @query_link / @merge_link: open the clicked query or merge on its page (usePageLink)
  const pageLink = usePageLink(preset?.directives, result?.rows);
  // @part_flow_link opens the Part flow tab, shown only with experimental features on.
  const experimentalEnabled = useUserPreferenceStore(s => s.experimentalEnabled);
  const isQueryLinkable = !!(preset?.directives.queryLink?.on) &&
    (!result || result.columns.includes(preset.directives.queryLink.on));
  const isMergeLinkable = !!(preset?.directives.mergeLink?.on) &&
    (!result || result.columns.includes(preset.directives.mergeLink.on));

  // What a chart click does, and its tooltip hint: one action per panel (core chartClickAction)
  const chartClick = useMemo(() => {
    const action = preset ? chartClickAction(preset.directives, result?.columns) : null;
    if (!action) return { onClick: undefined, hint: undefined };
    const handlers: Record<ChartClickAction, (event: DrillDownEvent) => void> = {
      drill: handleDrillDown,
      partLink: handlePartLinkChartClick,
      queryLink: event => pageLink.openLabel('queryLink', event.label),
      mergeLink: event => pageLink.openLabel('mergeLink', event.label),
      objectLink: event => pageLink.openObjectLabel(event.label),
    };
    return { onClick: handlers[action], hint: chartClickHint(action, preset?.directives.drill?.into) };
  }, [preset, result?.columns, handleDrillDown, handlePartLinkChartClick, pageLink]);

  if (!preset) {
    const expandedTop = isFocused ? focusStage?.viewportTop ?? 48 : 48;
    return (
      <div data-dashboard-panel-index={panelIndex} style={expanded ? {
        position: 'fixed', top: expandedTop, left: 0, right: isFocused ? FOCUS_STAGE_RAIL_WIDTH : 0, bottom: 0,
        zIndex: isFocused ? FOCUS_STAGE_Z_INDEX : 1999,
        background: 'var(--bg-primary)', display: 'flex', flexDirection: 'column',
        overflowX: 'hidden', overflowY: isFocused ? 'auto' : 'hidden',
      } : {
        ...panelStyle,
        ...(preview ? { height: '100%', overflow: 'hidden' } : {}),
        display: isHidden ? 'none' : 'flex',
        borderColor: isFocusStageActive ? 'rgba(99,102,241,0.62)' : 'var(--border-primary)',
        boxShadow: isFocusStageActive ? '0 0 0 2px rgba(99,102,241,0.10)' : undefined,
      }}>
        {isFocused && focusStage && <FocusStageHeader context={focusStage} onExit={onToggleFocus} />}
        {isFocused && focusStage && <FocusAccordionRows items={focusItemsBefore} onSelectPanel={focusStage.onSelectPanel} />}
        {isFocused && focusedItem?.startsSection && (
          <FocusSectionLabel name={focusedItem.sectionName} count={focusedItem.sectionPanelCount} />
        )}
        <div ref={focusedPanelRef} style={{
          padding: 16, color: 'var(--text-muted)', fontSize: 12,
          width: isFocused ? 'calc(100% - 36px)' : undefined,
          maxWidth: isFocused ? FOCUS_STAGE_READING_WIDTH : undefined,
          margin: isFocused ? '8px auto' : undefined, boxSizing: 'border-box',
          scrollMarginTop: 64, border: isFocused ? '1px solid var(--border-primary)' : undefined,
          borderRadius: isFocused ? 8 : undefined, background: isFocused ? 'var(--bg-secondary)' : undefined,
        }}>
          Unknown query: <code>{panel.queryName}</code>
        </div>
        {isFocused && focusStage && <FocusAccordionRows items={focusItemsAfter} onSelectPanel={focusStage.onSelectPanel} />}
      </div>
    );
  }

  const expandedTop = isFocused ? focusStage?.viewportTop ?? 48 : 48;
  return (
    <div
      data-dashboard-panel-index={panelIndex}
      onMouseEnter={() => setHovered(true)}
      onMouseLeave={() => setHovered(false)}
      style={expanded ? {
        position: 'fixed', top: expandedTop, left: 0, right: isFocused ? FOCUS_STAGE_RAIL_WIDTH : 0, bottom: 0,
        zIndex: isFocused ? FOCUS_STAGE_Z_INDEX : 1999, background: 'var(--bg-primary)',
        display: 'flex', flexDirection: 'column', overflowX: 'hidden', overflowY: isFocused ? 'auto' : 'hidden',
      } : {
        ...panelStyle,
        ...(preview ? { height: '100%', overflow: 'hidden' } : {}),
        display: isHidden ? 'none' : 'flex',
        borderColor: isFocusStageActive ? 'rgba(99,102,241,0.62)' : 'var(--border-primary)',
        boxShadow: isFocusStageActive ? '0 0 0 2px rgba(99,102,241,0.10)' : undefined,
      }}>
      {isFocused && focusStage && <FocusStageHeader context={focusStage} onExit={onToggleFocus} />}
      {isFocused && focusStage && <FocusAccordionRows items={focusItemsBefore} onSelectPanel={focusStage.onSelectPanel} />}
      {isFocused && focusedItem?.startsSection && (
        <FocusSectionLabel name={focusedItem.sectionName} count={focusedItem.sectionPanelCount} />
      )}
      <div
        ref={focusedPanelRef}
        style={{
          padding: expanded ? '16px 20px 8px' : '10px 14px 6px',
          display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start',
          width: isFocused ? 'calc(100% - 36px)' : undefined,
          maxWidth: isFocused ? FOCUS_STAGE_READING_WIDTH : undefined,
          margin: isFocused ? '8px auto 0' : undefined, boxSizing: 'border-box',
          scrollMarginTop: 64,
          border: isFocused ? '1px solid rgba(99,102,241,0.34)' : undefined,
          borderBottom: isFocused ? '1px solid var(--border-secondary)' : undefined,
          borderRadius: isFocused ? '8px 8px 0 0' : undefined,
          background: isFocused ? 'var(--bg-secondary)' : undefined,
          boxShadow: isFocused ? '0 7px 24px rgba(42,49,68,0.07)' : undefined,
        }}
      >
        <div style={{ flex: 1, minWidth: 0 }}>
          <div style={{ fontSize: expanded ? 18 : 12, fontWeight: 600, color: 'var(--text-primary)', lineHeight: 1.3, display: 'flex', alignItems: 'center', gap: 6 }}>
            {isDrilled && (
              <button onClick={handleDrillReset}
                style={{ background: 'none', border: 'none', cursor: 'pointer', color: 'var(--accent-primary, #6366f1)', fontSize: 11, padding: 0 }}
                title="Back to original query">
                ←
              </button>
            )}
            {preset.name}
            {isDrillable && !isDrilled && (
              <span title={`Click chart to drill into ${preset.directives.drill?.into}`}
                style={{ fontSize: 8, padding: '1px 4px', borderRadius: 3, background: 'rgba(99,102,241,0.15)', color: 'var(--accent-primary, #6366f1)', border: '1px solid rgba(99,102,241,0.25)', fontWeight: 500, whiteSpace: 'nowrap' }}>
                drill
              </span>
            )}
            {isDrilled && (
              <span style={{ fontSize: 9, color: 'var(--text-muted)', fontWeight: 400 }}>
                ({Object.entries(drillParams).map(([, v]) => v).join(' → ')})
              </span>
            )}
          </div>
          {preset.sql.includes('{{query_xray_overlay:') && (
            <div style={{ fontSize: 11, marginTop: 4 }}><XRaySourceBadge meta={xrayMeta} /></div>
          )}
          {preset.description && (
            <div style={{ fontSize: expanded ? 13 : 10, color: 'var(--text-muted)', marginTop: 2, lineHeight: 1.3 }}>{preset.description}</div>
          )}
        </div>
        {!preview && <div style={{ display: 'flex', alignItems: 'center', gap: 2, flexShrink: 0 }}>
          {result && hasChart && (
            <div style={{ display: 'flex', borderRadius: 4, overflow: 'hidden', border: '1px solid var(--border-primary)' }}>
              <button onClick={() => setView('chart')}
                style={{ ...viewToggleStyle, background: view === 'chart' ? 'var(--bg-card-hover, rgba(88,166,255,0.1))' : 'transparent', color: view === 'chart' ? 'var(--text-primary)' : 'var(--text-muted)' }}
                title="Chart view">◩</button>
              <button onClick={() => setView('table')}
                style={{ ...viewToggleStyle, background: view === 'table' ? 'var(--bg-card-hover, rgba(88,166,255,0.1))' : 'transparent', color: view === 'table' ? 'var(--text-primary)' : 'var(--text-muted)', borderLeft: '1px solid var(--border-primary)' }}
                title="Table view">☰</button>
            </div>
          )}
          <button
            onClick={onToggleFocus}
            aria-label={isFocused ? 'Exit focus mode' : 'Focus panel'}
            style={{
              width: 20, height: 17, display: 'grid', placeItems: 'center', padding: 0,
              color: isFocused ? 'var(--accent-primary, #6366f1)' : 'var(--text-muted)',
              background: isFocused ? 'rgba(99,102,241,0.10)' : 'transparent',
              border: isFocused ? '1px solid rgba(99,102,241,0.24)' : '1px solid transparent',
              borderRadius: 4, cursor: 'pointer', fontSize: 13, lineHeight: 1,
            }}
            title={isFocused ? 'Exit focus mode (Shift+F or Esc)' : 'Focus panel (Shift+F) — keep the dashboard map visible'}
          >
            ◎
          </button>
          <button onClick={onToggleFullscreen}
            style={{ background: 'none', border: 'none', cursor: 'pointer', color: 'var(--text-muted)', fontSize: 15, padding: '1px 5px 3px', opacity: 0.78, lineHeight: 1 }}
            title={isFullscreen ? 'Exit fullscreen (Esc)' : 'Fullscreen (F)'}>
            {isFullscreen ? '⤓' : '⤢'}
          </button>
          <PanelActionsMenu
            sourceUrl={preset.directives.source}
            loading={loading}
            onOpenEditor={openInEditor}
            onRefresh={() => { void run(); }}
          />
        </div>}
      </div>
      <div style={{
        padding: expanded ? '0 8px 8px' : '0 14px 10px',
        flex: isFocused ? '0 0 auto' : 1, minHeight: 0,
        overflowX: 'hidden', overflowY: 'visible', display: 'flex', flexDirection: 'column',
        width: isFocused ? 'calc(100% - 36px)' : undefined,
        maxWidth: isFocused ? FOCUS_STAGE_READING_WIDTH : undefined,
        margin: isFocused ? '0 auto 8px' : undefined, boxSizing: 'border-box',
        border: isFocused ? '1px solid rgba(99,102,241,0.34)' : undefined,
        borderTop: isFocused ? 'none' : undefined,
        borderRadius: isFocused ? '0 0 8px 8px' : undefined,
        background: isFocused ? 'var(--bg-secondary)' : undefined,
        boxShadow: isFocused ? '0 7px 24px rgba(42,49,68,0.07)' : undefined,
      }}>
        {capabilityUnavailable && (
          <div style={{
            color: 'var(--text-muted)',
            fontSize: 11,
            padding: '20px 0',
            textAlign: 'center',
          }}>
            Source unavailable · {requiredCapability?.label ?? panel.requiredCapability}
            {requiredCapability?.detail ? ` · ${requiredCapability.detail}` : ''}
          </div>
        )}
        {!capabilityUnavailable && versionCompatibility.status !== 'compatible' && (
          <div
            role="status"
            style={{
              color: versionCompatibility.status === 'checking' ? 'var(--text-muted)' : '#d29922',
              fontSize: 11,
              padding: '20px 0',
              textAlign: 'center',
            }}
          >
            {versionCompatibility.message}
          </div>
        )}
        {!capabilityUnavailable && !versionUnavailable && loading && <div style={{ color: 'var(--text-muted)', fontSize: 11, padding: '20px 0', textAlign: 'center' }}>Loading…</div>}
        {!capabilityUnavailable && !versionUnavailable && error && (() => {
          const fmt = formatClickHouseError(error);
          return (
            <div style={{ color: fmt.isPermissionError ? '#d29922' : '#f85149', fontSize: 11, padding: '8px 0', cursor: 'help' }} title={error}>
              ⚠ {fmt.message}
            </div>
          );
        })()}
        {!capabilityUnavailable && !versionUnavailable && !loading && !error && result && (
          <>
            <ChartSummary rows={result.rows} config={result.summaries}
              unavailableReason={view === 'chart' && effectiveChartStyle === '3d' ? 'Summaries are available in 2D or table view.' : undefined} />
            {/* Chart view */}
            {view === 'chart' && hasChart && (
              <div style={{
                marginBottom: expanded ? 0 : 6,
                flex: isFocused ? '0 0 auto' : 1,
                height: isFocused ? FOCUS_STAGE_CHART_HEIGHT : undefined,
                minHeight: isFocused ? 280 : expanded || preview ? 0 : (chartStyle === '3d' ? 250 : 180),
              }}>
                {effectiveChartStyle === '3d' ? (
                  <Chart3DCanvas key={isFullscreen ? 'fullscreen' : isFocused ? 'focus' : 'normal'} data={chartData} type={chartType}
                    orientation={chartDirective?.orientation}
                    groupedData={isGroupedChart ? groupedChartData : undefined}
                    isFullscreen={isFullscreen}
                    onDrillDown={chartClick.onClick}
                    unit={chartUnit} />
                ) : (
                  <ChartRenderer chartType={chartType} data={chartData} groupedData={groupedChartData} groupedStackedData={groupedStackedData ?? undefined}
                    rawRows={result.rows} radarConfig={chartDirective ?? undefined}
                    orientation={chartDirective?.orientation} fullHeight unit={chartUnit} color={chartColor}
                    onDrillDown={chartClick.onClick}
                    clickHint={chartClick.hint}
                    valueColumns={chartDirective?.valueColumns} renderMode={chartDirective?.render}
                    hoveredTimestamp={hoveredTimestamp} onTimestampHover={onTimestampHover} correlationValues={correlationValues} currentPanelName={preset?.name} isHoveredPanel={isHoveredPanel}
                    timeWindow={timeWindow} events={events} onTimeZoom={onTimeZoom} onEventClick={onEventClick} />
                )}
              </div>
            )}

            {/* Table view */}
            {(view === 'table' || !hasChart) && (() => {
              const handleSort = (col: string) => {
                if (sortCol === col) setSortDir(d => d === 'asc' ? 'desc' : 'asc');
                else { setSortCol(col); setSortDir('desc'); }
              };
              const sortedRows = sortCol ? sortRows(result.rows, sortCol, sortDir) : result.rows;
              return (
                <div style={{
                  flex: 1, overflow: 'auto', borderRadius: 4, border: '1px solid var(--border-secondary)',
                  height: isFocused ? 'min(62vh, 620px)' : undefined,
                  minHeight: isFocused ? 280 : undefined,
                }}>
                  <ResultsTable
                    columns={result.columns}
                    rows={sortedRows}
                    sortColumn={sortCol}
                    sortDirection={sortDir}
                    onSort={handleSort}
                    linkOnColumn={isLinkable ? preset?.directives.link?.on : undefined}
                    cellStyles={preset?.directives.cellStyles}
                    onLinkClick={isLinkable ? handleLinkClick : undefined}
                    drillOnColumn={isDrillable ? preset?.directives.drill?.on : undefined}
                    onDrillClick={isDrillable ? ((_col: string, value: string) => handleDrillDown({ label: value, value: 0 })) : undefined}
                    drillIntoQuery={isDrillable ? preset?.directives.drill?.into : undefined}
                    partLinkOnColumn={isPartLinkable ? preset?.directives.partLink?.on : undefined}
                    onPartLinkClick={isPartLinkable ? handlePartLinkClick : undefined}
                    mergeLinkOnColumn={isMergeLinkable ? preset?.directives.mergeLink?.on : undefined}
                    onMergeLinkClick={isMergeLinkable ? row => pageLink.openRow('mergeLink', row) : undefined}
                    queryLinkOnColumn={isQueryLinkable ? preset?.directives.queryLink?.on : undefined}
                    onQueryLinkClick={isQueryLinkable ? row => pageLink.openRow('queryLink', row) : undefined}
                    objectLinkColumns={preset?.directives.objectLinks?.map(link => link.on)}
                    onObjectLinkClick={pageLink.openObject}
                    partFlowLinkColumns={experimentalEnabled ? preset?.directives.partFlowLinks?.map(link => link.on) : undefined}
                    onPartFlowLinkClick={pageLink.openPartFlow}
                    compact
                    enableRowDetails
                  />
                </div>
              );
            })()}

            <div style={{ fontSize: 10, color: 'var(--text-muted)', marginTop: 4, flexShrink: 0 }}>
              {result.rows.length} row{result.rows.length !== 1 ? 's' : ''}
            </div>
          </>
        )}
      </div>
      {isFocused && focusStage && <FocusAccordionRows items={focusItemsAfter} onSelectPanel={focusStage.onSelectPanel} />}
      {linkModal && (
        <LinkQueryModal
          targetQuery={linkModal.targetQuery}
          params={linkModal.params}
          parentDrillParams={drillParams}
          timeRangeOverride={timeRangeOverride}
          onClose={() => setLinkModal(null)}
          onOpenQueryDetail={onOpenQueryDetail}
        />
      )}
      {partLinkTarget && (
        <PartInspector
          partDetail={partLinkDetail}
          isLoading={partLinkLoading}
          onClose={() => { setPartLinkTarget(null); setPartLinkDetail(null); }}
          breadcrumbPath={[partLinkTarget.database, partLinkTarget.table]}
          database={partLinkTarget.database}
          table={partLinkTarget.table}
          zIndex={100000}
        />
      )}
    </div>
  );
}

/** Keyboard legend for the focus rail, laid out as a two-column key/label grid. */
const FOCUS_RAIL_SHORTCUTS: [keys: string, label: string][] = [
  ['↑ ↓', 'Panels'],
  ['[ ]', 'Sections'],
  ['⏎', 'First match'],
  ['⇧F', 'Focus'],
  ['F', 'Fullscreen'],
  ['Esc', 'Back to grid'],
];

const focusRailKeyStyle: React.CSSProperties = {
  flexShrink: 0, minWidth: 22, padding: '1px 5px', color: 'var(--text-primary)',
  background: 'var(--bg-primary)', border: '1px solid var(--border-primary)',
  borderRadius: 4, fontFamily: 'inherit', fontSize: 9.5, lineHeight: '15px',
  textAlign: 'center', whiteSpace: 'nowrap',
};

const FocusStageRail: React.FC<{
  queries: Query[];
  viewportTop: number;
  dashboardTitle: string;
  /** Already narrowed by `filterQuery`; ↑/↓ walk this same set. */
  visibleSections: DashboardPanelSection[];
  totalPanels: number;
  filterQuery: string;
  onFilterQueryChange: (query: string) => void;
  focusedPanelIndex: number;
  onSelectPanel: (index: number) => void;
}> = ({
  queries, viewportTop, dashboardTitle, visibleSections, totalPanels,
  filterQuery, onFilterQueryChange, focusedPanelIndex, onSelectPanel,
}) => {
  const activeItemRef = useRef<HTMLButtonElement>(null);
  const searchInputRef = useRef<HTMLInputElement>(null);
  const visiblePanels = visibleSections.reduce((count, section) => count + section.panels.length, 0);
  const isFiltering = filterQuery.trim().length > 0;

  useEffect(() => {
    activeItemRef.current?.scrollIntoView({ block: 'nearest' });
  }, [focusedPanelIndex]);

  // Enter focuses the first match so filtering alone can drive navigation.
  const handleSearchKeyDown = (event: React.KeyboardEvent<HTMLInputElement>) => {
    if (event.key === 'Escape') {
      event.stopPropagation();
      if (isFiltering) {
        event.preventDefault();
        onFilterQueryChange('');
      } else {
        searchInputRef.current?.blur();
      }
      return;
    }
    if (event.key === 'Enter') {
      const first = visibleSections[0]?.panels[0];
      if (first) {
        event.preventDefault();
        onSelectPanel(first.globalIndex);
      }
    }
  };

  return (
    <aside
      aria-label="Dashboard panel navigator"
      style={{
        position: 'fixed', top: viewportTop, right: 0, bottom: 0, zIndex: FOCUS_STAGE_RAIL_Z_INDEX,
        width: FOCUS_STAGE_RAIL_WIDTH, display: 'flex', flexDirection: 'column',
        background: 'var(--bg-secondary)', borderLeft: '1px solid var(--border-primary)',
        boxShadow: '-8px 0 24px rgba(0,0,0,0.08)',
      }}
    >
      <div style={{
        flexShrink: 0, padding: '14px 14px 11px',
        borderBottom: '1px solid var(--border-primary)', background: 'var(--bg-secondary)',
      }}>
        <div style={{
          color: 'var(--text-muted)', fontSize: 9, fontWeight: 700,
          letterSpacing: '0.08em', textTransform: 'uppercase',
        }}>
          Dashboard map · {isFiltering ? `${visiblePanels} of ${totalPanels}` : totalPanels} panels
        </div>
        <div style={{
          marginTop: 5, color: 'var(--text-primary)', fontSize: 12, fontWeight: 600,
          whiteSpace: 'nowrap', overflow: 'hidden', textOverflow: 'ellipsis',
        }}>
          {dashboardTitle}
        </div>
        <div style={{ position: 'relative', marginTop: 9 }}>
          <span style={{
            position: 'absolute', left: 8, top: '50%', transform: 'translateY(-50%)',
            color: 'var(--text-muted)', fontSize: 10, pointerEvents: 'none',
          }}>⌕</span>
          <input
            ref={searchInputRef}
            type="text"
            value={filterQuery}
            onChange={event => onFilterQueryChange(event.target.value)}
            onKeyDown={handleSearchKeyDown}
            placeholder="Filter panels…"
            aria-label="Filter dashboard panels"
            style={{
              width: '100%', height: 26, padding: '0 24px 0 22px',
              color: 'var(--text-primary)', background: 'var(--bg-primary)',
              border: '1px solid var(--border-primary)', borderRadius: 6,
              fontSize: 10.5, fontFamily: 'inherit', outline: 'none',
            }}
          />
          {isFiltering && (
            <button
              onClick={() => { onFilterQueryChange(''); searchInputRef.current?.focus(); }}
              title="Clear filter (Esc)"
              aria-label="Clear panel filter"
              style={{
                position: 'absolute', right: 4, top: '50%', transform: 'translateY(-50%)',
                width: 18, height: 18, display: 'flex', alignItems: 'center', justifyContent: 'center',
                color: 'var(--text-muted)', background: 'none', border: 'none',
                borderRadius: 4, cursor: 'pointer', fontSize: 11, lineHeight: 1,
              }}
            >
              ✕
            </button>
          )}
        </div>
      </div>
      <div style={{ flex: 1, minHeight: 0, overflowY: 'auto', padding: 8 }}>
        {isFiltering && visibleSections.length === 0 && (
          <div style={{ padding: '14px 8px', color: 'var(--text-muted)', fontSize: 10.5 }}>
            No panels match “{filterQuery.trim()}”.
          </div>
        )}
        {visibleSections.map((section, sectionIndex) => {
          const isActiveSection = section.panels.some(entry => entry.globalIndex === focusedPanelIndex);
          const sectionLabel = section.name ?? 'General';
          return (
            <section
              key={`${sectionLabel}-${sectionIndex}`}
              style={{
                marginBottom: 7, padding: '0 4px 4px', borderRadius: 8,
                border: isActiveSection ? '1px solid rgba(99,102,241,0.24)' : '1px solid transparent',
                background: isActiveSection ? 'rgba(99,102,241,0.06)' : 'transparent',
              }}
            >
              <button
                onClick={() => onSelectPanel(section.panels[0]?.globalIndex ?? focusedPanelIndex)}
                style={{
                  position: 'sticky', top: 0, zIndex: 1, width: '100%', minHeight: 28,
                  display: 'flex', alignItems: 'center', justifyContent: 'space-between',
                  padding: '5px 5px 4px', color: isActiveSection ? 'var(--accent-primary, #6366f1)' : 'var(--text-muted)',
                  background: isActiveSection ? 'var(--bg-secondary)' : 'var(--bg-secondary)',
                  border: 'none', cursor: 'pointer', textAlign: 'left',
                  fontSize: 9, fontWeight: 700, letterSpacing: '0.06em', textTransform: 'uppercase',
                }}
                title={`Focus the first panel in ${sectionLabel}`}
              >
                <span>{sectionLabel}</span>
                <span style={{ opacity: 0.65, fontFamily: 'monospace', letterSpacing: 0 }}>{section.panels.length}</span>
              </button>
              {section.panels.map(({ panel, globalIndex }) => {
                const active = globalIndex === focusedPanelIndex;
                const title = panelDisplayTitle(panel, queries);
                return (
                  <button
                    key={`${panel.queryName}-${globalIndex}`}
                    ref={active ? activeItemRef : undefined}
                    aria-current={active ? 'true' : undefined}
                    onClick={() => onSelectPanel(globalIndex)}
                    style={{
                      width: '100%', minHeight: 38, display: 'grid',
                      gridTemplateColumns: '22px 8px minmax(0, 1fr)', gap: 7, alignItems: 'center',
                      padding: '5px 7px', color: active ? 'var(--text-primary)' : 'var(--text-secondary)',
                      background: active ? 'var(--bg-primary)' : 'transparent',
                      border: active ? '1px solid var(--border-primary)' : '1px solid transparent',
                      borderRadius: 6, cursor: 'pointer', textAlign: 'left',
                      boxShadow: active ? '0 2px 7px rgba(0,0,0,0.06)' : 'none',
                    }}
                    title={title}
                  >
                    <span style={{
                      color: 'var(--text-muted)', fontFamily: 'monospace',
                      fontSize: 9, textAlign: 'right',
                    }}>
                      {String(globalIndex + 1).padStart(2, '0')}
                    </span>
                    <span style={{
                      width: 6, height: 6, borderRadius: '50%',
                      background: chartColorByIndex(globalIndex), opacity: active ? 1 : 0.55,
                    }} />
                    <span style={{
                      minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap',
                      fontSize: 10.5, fontWeight: active ? 600 : 500,
                    }}>
                      {title}
                    </span>
                  </button>
                );
              })}
            </section>
          );
        })}
      </div>
      <div style={{
        flexShrink: 0, padding: '8px 10px', borderTop: '1px solid var(--border-primary)',
        display: 'grid', gridTemplateColumns: 'repeat(2, minmax(0, 1fr))', gap: '5px 10px',
      }}>
        {FOCUS_RAIL_SHORTCUTS.map(([keys, label]) => (
          <div key={label} style={{
            display: 'flex', alignItems: 'center', gap: 5, minWidth: 0,
            color: 'var(--text-secondary)', fontSize: 10,
          }}>
            <kbd style={focusRailKeyStyle}>{keys}</kbd>
            <span style={{ minWidth: 0, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
              {label}
            </span>
          </div>
        ))}
      </div>
    </aside>
  );
};

/** Extract a short, human-readable label from a source URL. */
function sourceLabel(url: string): string {
  try {
    const u = new URL(url);
    const host = u.hostname.replace(/^www\./, '');
    const path = u.pathname.replace(/^\//, '').replace(/\/$/, '');
    if (host === 'github.com' && path) {
      const parts = path.split('/');
      // "owner/repo/blob/branch/deep/path/file.cpp" → "owner/repo · file.cpp"
      if (parts.length > 4 && (parts[2] === 'blob' || parts[2] === 'tree')) {
        return `${parts[0]}/${parts[1]} · ${parts[parts.length - 1]}`;
      }
      // "owner/repo" → "owner/repo"
      return parts.slice(0, 2).join('/');
    }
    // "clickhouse.com/docs/guides/developer/debugging-memory-issues" → last meaningful segment
    const segments = path.split('/').filter(Boolean);
    const last = segments[segments.length - 1] ?? '';
    const label = last.length > 25 ? last.slice(0, 22) + '…' : last;
    return label ? `${host} · ${label}` : host;
  } catch {
    return url;
  }
}

const viewToggleStyle: React.CSSProperties = {
  background: 'none', border: 'none', cursor: 'pointer',
  fontSize: 11, padding: '2px 6px', lineHeight: 1,
};;

const panelMenuItemStyle: React.CSSProperties = {
  width: '100%', minHeight: 34, display: 'flex', alignItems: 'center', gap: 10,
  padding: '7px 9px', color: 'var(--text-secondary)', background: 'transparent',
  border: 'none', borderRadius: 5, cursor: 'pointer', textAlign: 'left',
  fontSize: 11, fontFamily: 'inherit',
};

const panelMenuIconStyle: React.CSSProperties = {
  width: 24, flexShrink: 0, color: 'var(--text-muted)',
  fontFamily: 'monospace', fontSize: 10, textAlign: 'center',
};

const panelMenuInteractionProps = {
  onMouseEnter: (event: React.MouseEvent<HTMLElement>) => {
    event.currentTarget.style.background = 'var(--bg-card-hover, rgba(88,166,255,0.1))';
  },
  onMouseLeave: (event: React.MouseEvent<HTMLElement>) => {
    event.currentTarget.style.background = 'transparent';
  },
  onFocus: (event: React.FocusEvent<HTMLElement>) => {
    event.currentTarget.style.background = 'var(--bg-card-hover, rgba(88,166,255,0.1))';
  },
  onBlur: (event: React.FocusEvent<HTMLElement>) => {
    event.currentTarget.style.background = 'transparent';
  },
};

const focusStageNavButtonStyle: React.CSSProperties = {
  height: 30, padding: '0 10px', color: 'var(--text-secondary)',
  background: 'var(--bg-secondary)', border: '1px solid var(--border-primary)',
  borderRadius: 6, cursor: 'pointer', fontSize: 10.5, fontWeight: 500,
};

const panelStyle: React.CSSProperties = {
  background: 'var(--bg-card, var(--bg-secondary))',
  border: '1px solid var(--border-primary)',
  borderRadius: 8,
  display: 'flex',
  flexDirection: 'column',
  overflowX: 'hidden',
  overflowY: 'visible',
  height: '100%',
};

// ─── Dashboard editor modal ───

interface EditorProps {
  initial?: Dashboard;
  onSave: (d: Omit<Dashboard, 'builtin'>) => void;
  onCancel: () => void;
}

const DashboardEditor: React.FC<EditorProps> = ({ initial, onSave, onCancel }) => {
  const [title, setTitle] = useState(initial?.title ?? '');
  const [description, setDescription] = useState(initial?.description ?? '');
  const [columns, setColumns] = useState<1 | 2 | 3 | 4>(initial?.columns ?? 2);
  const [panels, setPanels] = useState<DashboardPanel[]>(initial?.panels ?? []);
  const [addQuery, setAddQuery] = useState('');
  const [filters, setFilters] = useState<DashboardFilter[]>(initial?.filters ?? []);
  const [queryDefinitions, setQueryDefinitions] = useState<Record<string, string>>(() => Object.fromEntries(
    (initial?.queries ?? []).map(sql => {
      const query = parseQueryMetadata(sql, 'custom');
      return [query ? `${query.group}#${query.name}` : '', sql];
    }),
  ));
  const [queryError, setQueryError] = useState<string | null>(null);
  const ownedSql = Object.values(queryDefinitions);
  const scopedQueries = getDashboardQueries({ queries: ownedSql });
  const invalidQuery = Object.entries(queryDefinitions).some(([ref, sql]) => {
    const query = parseQueryMetadata(sql, 'custom');
    return !query || `${query.group}#${query.name}` !== ref;
  });

  const availableQueries = scopedQueries
    .filter(q => !panels.some(p => p.queryName === `${q.group}#${q.name}`))
    .sort((a, b) => a.group.localeCompare(b.group) || a.name.localeCompare(b.name));

  const handleAdd = () => {
    if (!addQuery) return;
    setPanels(prev => [...prev, { queryName: addQuery }]);  // addQuery is already namespaced
    setAddQuery('');
  };

  const handleRemove = (idx: number) => {
    setPanels(prev => prev.filter((_, i) => i !== idx));
  };

  const handleMoveUp = (idx: number) => {
    if (idx === 0) return;
    setPanels(prev => {
      const next = [...prev];
      [next[idx - 1], next[idx]] = [next[idx], next[idx - 1]];
      return next;
    });
  };

  const handleMoveDown = (idx: number) => {
    setPanels(prev => {
      if (idx >= prev.length - 1) return prev;
      const next = [...prev];
      [next[idx], next[idx + 1]] = [next[idx + 1], next[idx]];
      return next;
    });
  };

  const canSave = title.trim().length > 0 && panels.length > 0 && !invalidQuery;

  const embedPanels = (selected: DashboardPanel[]) => {
    try {
      const bundled = JSON.parse(exportDashboardJson({ id: '', title: 'Panel', columns: 1, panels: selected, queries: ownedSql }, true)) as Dashboard;
      setQueryDefinitions(Object.fromEntries((bundled.queries ?? []).map(sql => {
        const query = parseQueryMetadata(sql, 'custom')!;
        return [`${query.group}#${query.name}`, sql];
      })));
      setQueryError(null);
    } catch (error) {
      setQueryError(error instanceof Error ? error.message : 'Unable to embed queries');
    }
  };

  return (
    <div style={{ padding: 24, maxWidth: 600 }}>
      <h3 style={{ margin: '0 0 20px', fontSize: 16, fontWeight: 600, color: 'var(--text-primary)' }}>
        {initial ? 'Edit Dashboard' : 'New Dashboard'}
      </h3>

      <label style={labelStyle}>Title</label>
      <input value={title} onChange={e => setTitle(e.target.value)} placeholder="My Dashboard"
        style={inputStyle} />

      <label style={labelStyle}>Description (optional)</label>
      <input value={description} onChange={e => setDescription(e.target.value)} placeholder="What this dashboard monitors"
        style={inputStyle} />

      <label style={labelStyle}>Grid Columns</label>
      <div className="tabs" style={{ display: 'inline-flex', marginBottom: 16 }}>
        {([1, 2, 3, 4] as const).map(n => (
          <button key={n} onClick={() => setColumns(n)}
            className={`tab${columns === n ? ' active' : ''}`}
            style={{ border: 'none', padding: '6px 16px', fontSize: 13 }}>
            {n}
          </button>
        ))}
      </div>

      <label style={labelStyle}>Panels ({panels.length})</label>
      <div style={{
        marginBottom: 16, borderRadius: 8, border: '1px solid var(--border-primary)',
        background: 'var(--bg-secondary)', overflow: 'hidden',
      }}>
        {panels.length === 0 && (
          <div style={{ padding: '12px 14px', fontSize: 12, color: 'var(--text-muted)', fontStyle: 'italic' }}>
            No panels added yet
          </div>
        )}
        {panels.map((p, i) => {
          const resolved = resolvePanel(p, scopedQueries);
          return (
            <React.Fragment key={i}>
              {/* Section badge - shown above the panel that starts a section */}
              {p.section && (
                <div style={{
                  display: 'flex', alignItems: 'center', gap: 6, padding: '4px 14px',
                  background: 'var(--bg-primary)', borderBottom: '1px solid var(--border-secondary)',
                }}>
                  <span style={{ fontSize: 10, fontWeight: 600, color: 'var(--text-muted)', letterSpacing: '0.04em', textTransform: 'uppercase' }}>
                    ▼ {p.section}
                  </span>
                  <button
                    onClick={() => {
                      const name = prompt('Section name (empty to remove):', p.section);
                      if (name === null) return;
                      setPanels(prev => prev.map((pp, j) => j === i ? { ...pp, section: name || undefined } : pp));
                    }}
                    style={{ ...iconBtnStyle, fontSize: 9 }}
                    title="Rename section"
                  >edit</button>
                </div>
              )}
              <div style={{
                display: 'flex', alignItems: 'center', gap: 6, padding: '6px 14px',
                borderBottom: i < panels.length - 1 ? '1px solid var(--border-secondary)' : 'none'
              }}>
                <span style={{ flex: 1, fontSize: 12, color: resolved ? 'var(--text-secondary)' : '#f85149' }}>
                  {resolved?.name ?? p.queryName}{!resolved && ' (not found)'}
                </span>
                {resolved && !queryDefinitions[`${resolved.group}#${resolved.name}`] && (
                  <button onClick={() => embedPanels([p])} style={{ ...iconBtnStyle, fontSize: 10 }} title="Copy this query and its drill/link targets into the dashboard">Embed SQL</button>
                )}
                {resolved && queryDefinitions[`${resolved.group}#${resolved.name}`] && <span style={{ fontSize: 10, color: 'var(--text-muted)' }}>embedded</span>}
                {!p.section && (
                  <button
                    onClick={() => {
                      const name = prompt('Section name:');
                      if (!name) return;
                      setPanels(prev => prev.map((pp, j) => j === i ? { ...pp, section: name } : pp));
                    }}
                    style={{ ...iconBtnStyle, fontSize: 9 }}
                    title="Start a new section here"
                  >§</button>
                )}
                <button onClick={() => handleMoveUp(i)} disabled={i === 0} style={iconBtnStyle} title="Move up">↑</button>
                <button onClick={() => handleMoveDown(i)} disabled={i === panels.length - 1} style={iconBtnStyle} title="Move down">↓</button>
                <button onClick={() => handleRemove(i)} style={{ ...iconBtnStyle, color: '#f85149' }} title="Remove">×</button>
              </div>
            </React.Fragment>
          );
        })}
      </div>

      <div style={{ display: 'flex', gap: 8, marginBottom: 24 }}>
        <select value={addQuery} onChange={e => setAddQuery(e.target.value)}
          style={{ ...inputStyle, flex: 1, marginBottom: 0 }}>
          <option value="">Add a preset query…</option>
          {availableQueries.map(q => (
            <option key={`${q.group}#${q.name}`} value={`${q.group}#${q.name}`}>{q.group} - {q.name}</option>
          ))}
        </select>
        <button onClick={handleAdd} disabled={!addQuery}
          style={{ ...primaryBtnStyle, opacity: addQuery ? 1 : 0.4, cursor: addQuery ? 'pointer' : 'not-allowed' }}>
          Add
        </button>
      </div>

      <div style={{ marginBottom: 24 }}>
        <div style={labelStyle}>Dashboard queries ({ownedSql.length})</div>
        <p style={{ fontSize: 12, color: 'var(--text-muted)' }}>Embedded queries belong to this dashboard. Edit SQL and chart directives below; keep @meta title and group unchanged to preserve references.</p>
        <div style={{ display: 'flex', gap: 8, marginBottom: 12 }}>
          <button onClick={() => embedPanels(panels)} style={secondaryBtnStyle}>Embed all queries</button>
          <button onClick={() => {
            let index = 1;
            while (scopedQueries.some(query => query.name === `Dashboard query ${index}` && query.group === 'Custom')) index++;
            const name = `Dashboard query ${index}`;
            const ref = `Custom#${name}`;
            setQueryDefinitions(previous => ({ ...previous, [ref]: buildCustomQuerySql(name, '', 'SELECT 1 AS value', 'Custom') }));
            setPanels(previous => [...previous, { queryName: ref }]);
          }} style={secondaryBtnStyle}>+ New embedded query</button>
        </div>
        {(queryError || invalidQuery) && <div role="alert" style={{ color: '#f85149', fontSize: 12, marginBottom: 12 }}>{queryError ?? 'Each query must retain its original @meta title and group.'}</div>}
        {Object.entries(queryDefinitions).map(([ref, sql]) => (
          <details key={ref} style={{ marginBottom: 8, border: '1px solid var(--border-primary)', borderRadius: 6 }}>
            <summary style={{ padding: 10, color: 'var(--text-secondary)', fontSize: 12, cursor: 'pointer' }}>{ref}</summary>
            <div style={{ height: 240, position: 'relative', borderTop: '1px solid var(--border-primary)' }}>
              <SqlEditor value={sql} onChange={value => setQueryDefinitions(previous => ({ ...previous, [ref]: value }))} />
            </div>
          </details>
        ))}
      </div>

      <label style={labelStyle}>Filters ({filters.length})</label>
      <div style={{
        marginBottom: 16, borderRadius: 8, border: '1px solid var(--border-primary)',
        background: 'var(--bg-secondary)', overflow: 'hidden',
      }}>
        {filters.length === 0 && (
          <div style={{ padding: '12px 14px', fontSize: 12, color: 'var(--text-muted)', fontStyle: 'italic' }}>
            No filters - panels will show all data
          </div>
        )}
        {filters.map((f, i) => (
          <div key={i} style={{ padding: '8px 14px', borderBottom: i < filters.length - 1 ? '1px solid var(--border-secondary)' : 'none' }}>
            <div style={{ display: 'flex', gap: 6, marginBottom: 4 }}>
              <input value={f.param} placeholder="param (e.g. tbl)"
                onChange={e => setFilters(prev => prev.map((ff, j) => j === i ? { ...ff, param: e.target.value } : ff))}
                style={{ ...inputStyle, flex: 1, marginBottom: 0, fontSize: 11 }} />
              <input value={f.label} placeholder="Label (e.g. Table)"
                onChange={e => setFilters(prev => prev.map((ff, j) => j === i ? { ...ff, label: e.target.value } : ff))}
                style={{ ...inputStyle, flex: 1, marginBottom: 0, fontSize: 11 }} />
              <button onClick={() => setFilters(prev => prev.filter((_, j) => j !== i))}
                style={{ ...iconBtnStyle, color: '#f85149' }} title="Remove filter">×</button>
            </div>
            <input value={f.query} placeholder="SQL query returning values (first column used)"
              onChange={e => setFilters(prev => prev.map((ff, j) => j === i ? { ...ff, query: e.target.value } : ff))}
              style={{ ...inputStyle, width: '100%', marginBottom: 0, fontSize: 11, fontFamily: "'Share Tech Mono',monospace" }} />
          </div>
        ))}
      </div>
      <button onClick={() => setFilters(prev => [...prev, { param: '', label: '', query: '' }])}
        style={{ ...secondaryBtnStyle, fontSize: 11, marginBottom: 24 }}>
        + Add Filter
      </button>

      <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end', borderTop: '1px solid var(--border-secondary)', paddingTop: 16 }}>
        <button onClick={onCancel} style={secondaryBtnStyle}>Cancel</button>
        <button onClick={() => {
          const cleanFilters = filters.filter(f => f.param.trim() && f.query.trim()).map(f => ({ ...f, param: f.param.trim(), label: f.label.trim() || f.param.trim(), query: f.query.trim() }));
          onSave({ id: initial?.builtin ? '' : initial?.id ?? '', title: title.trim(), description: description.trim() || undefined, source: initial?.source, group: initial?.builtin ? 'Custom' : initial?.group, category: initial?.category, columns, panels, queries: ownedSql, filters: cleanFilters });
        }}
          disabled={!canSave}
          style={{ ...primaryBtnStyle, opacity: canSave ? 1 : 0.4, cursor: canSave ? 'pointer' : 'not-allowed' }}>
          {initial ? 'Save Changes' : 'Create Dashboard'}
        </button>
      </div>
    </div>
  );
};

const labelStyle: React.CSSProperties = { display: 'block', fontSize: 10, fontWeight: 500, color: 'var(--text-muted)', marginBottom: 6, textTransform: 'uppercase', letterSpacing: '0.3px' };
const inputStyle: React.CSSProperties = { width: '100%', padding: '8px 12px', fontSize: 13, borderRadius: 6, border: '1px solid var(--border-input, var(--border-primary))', background: 'var(--bg-input, var(--bg-tertiary))', color: 'var(--text-primary)', marginBottom: 16, boxSizing: 'border-box', fontFamily: 'inherit', transition: 'border-color 0.15s ease' };
const iconBtnStyle: React.CSSProperties = { background: 'none', border: 'none', cursor: 'pointer', color: 'var(--text-muted)', fontSize: 14, padding: '2px 4px', transition: 'color 0.15s ease' };
const primaryBtnStyle: React.CSSProperties = { padding: '7px 18px', fontSize: 12, borderRadius: 7, border: '1px solid var(--border-primary)', background: 'var(--bg-primary)', color: 'var(--text-primary)', fontWeight: 600, cursor: 'pointer', transition: 'all 0.15s ease', boxShadow: '0 1px 3px rgba(0,0,0,0.08)' };
const secondaryBtnStyle: React.CSSProperties = { padding: '7px 18px', fontSize: 12, borderRadius: 7, border: '1px solid var(--border-primary)', background: 'var(--bg-secondary)', color: 'var(--text-secondary)', cursor: 'pointer', transition: 'all 0.15s ease' };
/** Hidden severities, categories and kinds from the dashboard URL. */
function dashboardEventFilter(state: {
  dashboard_event_severity?: string[];
  dashboard_event_category?: string[];
  dashboard_event_kind?: string[];
}): EventFilter {
  return eventFilterFromLists({
    severities: state.dashboard_event_severity,
    categories: state.dashboard_event_category,
    kinds: state.dashboard_event_kind,
  });
}

const dashboardHeaderGroupStyle: React.CSSProperties = {
  display: 'flex',
  alignItems: 'center',
  gap: 4,
  padding: 4,
  borderRadius: 8,
  border: '1px solid var(--border-primary)',
  background: 'var(--bg-tertiary)',
};
const dashboardHeaderButtonStyle: React.CSSProperties = {
  display: 'inline-flex',
  alignItems: 'center',
  justifyContent: 'center',
  gap: 5,
  minHeight: 28,
  padding: '4px 12px',
  fontSize: 11,
  fontWeight: 600,
  whiteSpace: 'nowrap',
};

// ─── Import/Export modal ───

const ImportModal: React.FC<{ dashboards: Dashboard[]; onImport: (dashboard: Omit<Dashboard, 'builtin'>) => void; onClose: () => void }> = ({ dashboards, onImport, onClose }) => {
  const [json, setJson] = useState('');
  const [err, setErr] = useState<string | null>(null);
  const [nameOverride, setNameOverride] = useState<string | null>(null);
  const [sqlAcknowledged, setSqlAcknowledged] = useState(false);
  const importOptions = useMemo(() => ({
    nameOverride,
    existingTitles: dashboards.map(dashboard => dashboard.title),
    sqlAcknowledged,
  }), [nameOverride, dashboards, sqlAcknowledged]);
  const inspection = useMemo(() => inspectDashboardImport(json, importOptions), [json, importOptions]);
  const embeddedSql = inspection.ok ? inspection.embeddedSql : [];
  const name = inspection.title;
  const nameClash = inspection.nameClash;

  const handleImport = () => {
    try {
      onImport(acceptDashboardImport(json, importOptions));
    } catch (e) {
      setErr(e instanceof Error ? e.message : 'Invalid JSON');
    }
  };

  return (
    <div style={{ position: 'fixed', inset: 0, zIndex: 1000, display: 'flex', alignItems: 'center', justifyContent: 'center', background: 'rgba(0,0,0,0.5)' }}
      onClick={onClose}>
      <div style={{ background: 'var(--bg-secondary)', borderRadius: 8, border: '1px solid var(--border-primary)', padding: 20, width: 500, maxHeight: '80vh', overflow: 'auto' }}
        onClick={e => e.stopPropagation()}>
        <h3 style={{ margin: '0 0 12px', fontSize: 14, fontWeight: 600, color: 'var(--text-primary)' }}>Import Dashboard JSON</h3>
        <div role="note" aria-label="SQL safety" style={{
          marginBottom: 14, padding: '10px 12px', borderRadius: 4,
          border: '1px solid rgba(var(--color-warning-rgb), 0.45)',
          borderLeft: '4px solid var(--color-warning)',
          background: 'rgba(var(--color-warning-rgb), 0.1)',
          color: 'var(--text-primary)', fontSize: 12, lineHeight: 1.5,
        }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 7, fontWeight: 600, marginBottom: 4 }}>
            <span aria-hidden="true" style={{ color: 'var(--color-warning)', fontSize: 16 }}>⚠</span>
            SQL safety
          </div>
          Dashboards may contain SQL that runs automatically when opened, using your connection's permissions.
          {' '}Only import from sources you trust and use a <strong>read-only ClickHouse user</strong>.
        </div>
        <textarea value={json} onChange={e => { setJson(e.target.value); setErr(null); setSqlAcknowledged(false); }}
          placeholder='Paste dashboard JSON here…'
          style={{ width: '100%', height: 200, padding: 10, fontSize: 12, fontFamily: "'Share Tech Mono',monospace", borderRadius: 4, border: '1px solid var(--border-primary)', background: 'var(--bg-card)', color: 'var(--text-primary)', resize: 'vertical', boxSizing: 'border-box' }} />
        <label htmlFor="import-dashboard-name" style={{ ...labelStyle, marginTop: 14 }}>Dashboard name</label>
        <input id="import-dashboard-name" value={name}
          onChange={event => { setNameOverride(event.target.value); setErr(null); }}
          aria-invalid={nameClash}
          aria-describedby={nameClash ? 'import-dashboard-name-clash' : undefined}
          placeholder="Dashboard name"
          style={{ ...inputStyle, marginBottom: 0, border: nameClash ? '1px solid #f85149' : inputStyle.border }} />
        {nameClash && <div id="import-dashboard-name-clash" role="alert" style={{ color: '#f85149', fontSize: 11, marginTop: 6 }}>
          A dashboard named “{name.trim()}” already exists. Choose another name.
        </div>}
        {inspection.ok && embeddedSql.length === 0 && <div role="status" style={{
          marginTop: 14, padding: '10px 12px', borderRadius: 4,
          border: '1px solid rgba(var(--color-success-rgb), 0.35)',
          background: 'rgba(var(--color-success-rgb), 0.08)',
          color: 'var(--text-primary)', fontSize: 12, lineHeight: 1.5,
        }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 7, fontWeight: 600, marginBottom: 4 }}>
            <span aria-hidden="true" style={{ color: 'var(--color-success)' }}>✓</span>
            No embedded SQL detected
          </div>
          This JSON contains no embedded query or filter SQL. Panels can still run queries already available in TraceHouse.
        </div>}
        {embeddedSql.length > 0 && <div role="alert" style={{ marginTop: 14, padding: 10, borderRadius: 4, border: '1px solid #f0883e', background: 'rgba(240,136,62,0.08)' }}>
          <div style={{ fontSize: 12, fontWeight: 600, color: '#f0883e', marginBottom: 6 }}>
            ⚠ This dashboard contains {embeddedSql.length} SQL statement{embeddedSql.length === 1 ? '' : 's'}
          </div>
          <div style={{ fontSize: 11, color: 'var(--text-secondary)', marginBottom: 8, lineHeight: 1.5 }}>
            Panel and filter SQL can run automatically when the dashboard opens; drill and link queries run when used. SQL runs with your connection's permissions, which may allow writes and DDL. Review it before importing.
          </div>
          {embeddedSql.map((item, index) => (
            <details key={index} style={{ marginBottom: 4 }}>
              <summary style={{ fontSize: 11, color: 'var(--text-primary)', cursor: 'pointer' }}>{item.kind === 'filter' ? 'Filter' : 'Query'}: {item.label}</summary>
              <pre style={{ margin: '4px 0 0', padding: 8, fontSize: 11, fontFamily: "'Share Tech Mono',monospace", background: 'var(--bg-card)', color: 'var(--text-primary)', borderRadius: 4, whiteSpace: 'pre-wrap', wordBreak: 'break-word', maxHeight: 200, overflow: 'auto' }}>{item.sql}</pre>
            </details>
          ))}
          <label style={{ display: 'flex', alignItems: 'center', gap: 6, marginTop: 8, fontSize: 11, color: 'var(--text-primary)', cursor: 'pointer' }}>
            <input type="checkbox" checked={sqlAcknowledged} onChange={event => setSqlAcknowledged(event.target.checked)} />
            I have reviewed this SQL and trust its source
          </label>
        </div>}
        {(err || (json.trim() && !inspection.ok)) && <div role="alert" style={{ color: '#f85149', fontSize: 11, marginTop: 6 }}>⚠ {err ?? (!inspection.ok ? inspection.error : '')}</div>}
        <div style={{ display: 'flex', gap: 8, justifyContent: 'flex-end', marginTop: 12 }}>
          <button onClick={onClose} style={secondaryBtnStyle}>Cancel</button>
          <button onClick={handleImport} disabled={!inspection.canImport} style={{ ...primaryBtnStyle, opacity: inspection.canImport ? 1 : 0.4 }}>Import</button>
        </div>
      </div>
    </div>
  );
};

// ─── Hover preview popup ───

const noop = () => {};

const DashboardPreviewPopup: React.FC<{
  dashboard: Dashboard;
  anchor: DOMRect;
  timeRangeOverride: string | null;
}> = ({ dashboard, anchor, timeRangeOverride }) => {
  const queries = useMemo(() => getDashboardQueries(dashboard), [dashboard]);
  const POPUP_W = 720;
  const POPUP_H = 560;
  const CARD_GAP = 12; // gap between card and popup edge
  const SCREEN_PAD = 10; // min distance from viewport edges
  const maxLeft = window.innerWidth - SCREEN_PAD - POPUP_W;
  const maxTop = window.innerHeight - SCREEN_PAD - POPUP_H;

  // Fixed beside the hovered card (right, then left); below/above it when neither side fits
  let left: number;
  let top: number;
  if (anchor.right + CARD_GAP <= maxLeft) {
    left = anchor.right + CARD_GAP;
    top = anchor.top;
  } else if (anchor.left - CARD_GAP - POPUP_W >= SCREEN_PAD) {
    left = anchor.left - CARD_GAP - POPUP_W;
    top = anchor.top;
  } else {
    left = anchor.left;
    top = anchor.bottom + CARD_GAP <= maxTop ? anchor.bottom + CARD_GAP : anchor.top - CARD_GAP - POPUP_H;
  }
  // Hard-clamp to viewport
  left = Math.max(SCREEN_PAD, Math.min(left, maxLeft));
  top = Math.max(SCREEN_PAD, Math.min(top, maxTop));

  const cols = Math.min(dashboard.columns, 2); // at most 2 cols in preview
  const PANEL_H = 220;
  const MAX_PANELS = cols * 2;

  return (
    <div style={{
      position: 'fixed',
      left,
      top,
      width: POPUP_W,
      height: POPUP_H,
      zIndex: 9000,
      background: 'var(--bg-card, var(--bg-secondary))',
      backdropFilter: 'blur(18px) saturate(1.4)',
      WebkitBackdropFilter: 'blur(18px) saturate(1.4)',
      border: '1px solid rgba(var(--accent-primary-rgb, 99,102,241), 0.55)',
      borderRadius: 12,
      boxShadow: '0 20px 60px rgba(0,0,0,0.55), inset 0 1px 0 rgba(255,255,255,0.06)',
      opacity: 0.88,
      overflow: 'hidden',
      display: 'flex',
      flexDirection: 'column',
      pointerEvents: 'none',
      animation: `${popupRevealAnimation} 0.5s cubic-bezier(0.22,1,0.36,1) both`,
    }}>

      {/* Header */}
      <div style={{
        padding: '10px 16px 8px',
        flexShrink: 0,
        borderBottom: '1px solid var(--border-secondary)',
        display: 'flex',
        alignItems: 'baseline',
        gap: 10,
      }}>
        <span style={{ fontSize: 13, fontWeight: 700, color: 'var(--text-primary)' }}>{dashboard.title}</span>
        {dashboard.description && (
          <span style={{ fontSize: 11, color: 'var(--text-muted)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
            {dashboard.description}
          </span>
        )}
      </div>
      {/* Mini grid */}
      <div style={{
        flex: 1,
        padding: 12,
        overflow: 'hidden',
        display: 'grid',
        gridTemplateColumns: `repeat(${cols}, minmax(0, 1fr))`,
        gridAutoRows: `${PANEL_H}px`,
        gap: 10,
        alignContent: 'start',
      }}>
        {dashboard.panels.slice(0, MAX_PANELS).map((panel, i) => (
          <div
            key={`${panel.queryName}-${i}`}
            className={previewPanelClass}
            style={{ animationDelay: `${i * 0.12}s`, minHeight: 0, minWidth: 0 }}
          >
            <DashboardPanelCard
              panel={panel}
              queries={queries}
              timeRangeOverride={timeRangeOverride}
              dashboardId={dashboard.id}
              isFocused={false}
              onToggleFocus={noop}
              isFullscreen={false}
              onToggleFullscreen={noop}
              isHidden={false}
              panelIndex={i}
              preview
            />
          </div>
        ))}
      </div>
      {/* Footer hint */}
      <div style={{ flexShrink: 0, padding: '5px 16px 7px', fontSize: 10, color: 'var(--text-muted)', borderTop: '1px solid var(--border-secondary)' }}>
        Click to open · showing {Math.min(dashboard.panels.length, MAX_PANELS)} of {dashboard.panels.length} panels
      </div>
    </div>
  );
};

// ─── Dashboard list (3-column) with hover preview ───

const DashboardListView: React.FC<{
  dashboards: Dashboard[];
  timeRangeOverride: string | null;
  onOpen: (id: string) => void;
  onImport: () => void;
  onNew: () => void;
}> = ({ dashboards, timeRangeOverride, onOpen, onImport, onNew }) => {
  const previewEnabled = useUserPreferenceStore(s => s.dashboardPreviewEnabled);
  const setPreviewEnabled = useUserPreferenceStore(s => s.setDashboardPreviewEnabled);
  const [search, setSearch] = useState('');
  const [hoveredId, setHoveredId] = useState<string | null>(null);
  const [anchorRect, setAnchorRect] = useState<DOMRect | null>(null);
  const containerRef = useRef<HTMLDivElement>(null);
  const hoverTimer = useRef<ReturnType<typeof setTimeout> | null>(null);

  const handleMouseEnter = (id: string, e: React.MouseEvent<HTMLDivElement>) => {
    (e.currentTarget as HTMLDivElement).style.borderColor = 'var(--accent-primary)';
    if (!previewEnabled) return;
    // start 600ms delay before showing preview
    if (hoverTimer.current) clearTimeout(hoverTimer.current);
    const card = e.currentTarget as HTMLDivElement;
    hoverTimer.current = setTimeout(() => {
      setHoveredId(id);
      setAnchorRect(card.getBoundingClientRect());
    }, 600);
  };
  const handleMouseLeave = (e: React.MouseEvent<HTMLDivElement>) => {
    if (hoverTimer.current) { clearTimeout(hoverTimer.current); hoverTimer.current = null; }
    setHoveredId(null);
    setAnchorRect(null);
    (e.currentTarget as HTMLDivElement).style.borderColor = 'var(--border-primary)';
  };

  const filteredDashboards = useMemo(
    () => dashboards.filter(dashboard => dashboardMatchesSearch(dashboard, search)),
    [dashboards, search],
  );
  const hoveredDashboard = hoveredId ? filteredDashboards.find(d => d.id === hoveredId) : null;

  // Group dashboards by top-level group, flat within each group (no sub-category headers)
  const grouped = useMemo(() => {
    const groups = DASHBOARD_GROUPS.map(g => ({ group: g.name, color: g.color, items: [] as Dashboard[] }));
    for (const d of filteredDashboards) {
      const g = groups.find(g => g.group === (d.group ?? 'Custom'));
      (g ?? groups[groups.length - 1]).items.push(d);
    }
    return groups.filter(g => g.items.length > 0);
  }, [filteredDashboards]);

  const renderDashboardCard = (d: Dashboard, color: string) => (
    <div
      key={d.id}
      onClick={() => onOpen(d.id)}
      onMouseEnter={e => handleMouseEnter(d.id, e)}
      onMouseLeave={handleMouseLeave}
      style={{ ...panelStyle, cursor: 'pointer', padding: 16, transition: 'border-color 0.15s', position: 'relative' }}
    >
      {/* Category tag - top right */}
      {d.category && (() => {
        const CATEGORY_COLORS: Record<string, string> = {
          General: '#6366f1', Queries: '#3b82f6', Storage: '#22c55e',
          Merges: '#f59e0b', Resources: '#ec4899', Replication: '#8b5cf6',
          Altinity: '#2dd4bf', 'ClickHouse.com': '#f97316', 'ClickHouse Cloud': '#14b8a6',
        };
        const c = CATEGORY_COLORS[d.category] ?? '#94a3b8';
        return (
          <span style={{ position: 'absolute', top: 8, right: 8, fontSize: 9, fontWeight: 500, color: c, background: `${c}20`, padding: '2px 6px', borderRadius: 4 }}>
            {d.category}
          </span>
        );
      })()}
      <div style={{ fontSize: 14, fontWeight: 600, color: 'var(--text-primary)', marginBottom: 4, paddingRight: d.category ? 70 : 0 }}>{d.title}</div>
      {d.description && <div style={{ fontSize: 11, color: 'var(--text-muted)', marginBottom: 8, lineHeight: 1.4 }}>{d.description}</div>}
      <div style={{ fontSize: 10, color: 'var(--text-tertiary)' }}>
        {d.panels.length} panel{d.panels.length !== 1 ? 's' : ''} · {d.columns} col{d.columns !== 1 ? 's' : ''}
        {d.builtin && <span style={{ marginLeft: 8, color }}>built-in</span>}
        {d.source && (
          <a href={d.source} target="_blank" rel="noopener noreferrer"
            onClick={e => e.stopPropagation()}
            style={{ marginLeft: 8, color: 'var(--accent-primary, #6366f1)', textDecoration: 'none', whiteSpace: 'nowrap' }}>
            {sourceLabel(d.source)}
          </a>
        )}
      </div>
    </div>
  );

  return (
    <div ref={containerRef} style={{ padding: 24, overflow: 'auto', height: '100%', position: 'relative' }}>
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: 20 }}>
        <span style={{ fontSize: 14, fontWeight: 600, color: 'var(--text-primary)' }}>Dashboards</span>
        <div style={{ display: 'flex', gap: 6 }}>
          <button onClick={onImport} style={secondaryBtnStyle}>Import JSON</button>
          <button onClick={onNew} style={secondaryBtnStyle}>+ New Dashboard</button>
        </div>
      </div>

      <div role="search" style={{ display: 'flex', alignItems: 'center', gap: 12, width: '100%', minWidth: 0, marginBottom: 22 }}>
        <div style={{ position: 'relative', flex: '1 1 auto', width: '100%', minWidth: 0 }}>
          <input
            type="text"
            value={search}
            onChange={event => {
              setSearch(event.target.value);
              setHoveredId(null);
              setAnchorRect(null);
            }}
            onKeyDown={event => {
              if (event.key === 'Escape' && search) {
                event.preventDefault();
                setSearch('');
              }
            }}
            className="tracehouse-dashboard-filter-input"
            style={{ width: '100%', minWidth: 0, maxWidth: 'none' }}
            aria-label="Filter dashboards"
            placeholder="Filter dashboards by name, category, source, or panel…"
          />
          {search && (
            <button
              onClick={() => setSearch('')}
              aria-label="Clear dashboard filter"
              title="Clear filter"
              style={{
                position: 'absolute', top: '50%', right: 9, transform: 'translateY(-50%)',
                width: 24, height: 24, display: 'grid', placeItems: 'center',
                padding: 0, border: 'none', borderRadius: 5,
                background: 'transparent', color: 'var(--text-muted)',
                cursor: 'pointer', fontSize: 16, lineHeight: 1,
              }}
            >
              ×
            </button>
          )}
        </div>
        <label
          title="Show a live preview of a dashboard after hovering its card for 600ms"
          style={{ display: 'flex', alignItems: 'center', gap: 6, flexShrink: 0, cursor: 'pointer', color: 'var(--text-tertiary)', fontSize: 11, whiteSpace: 'nowrap' }}
        >
          <input
            type="checkbox"
            checked={previewEnabled}
            onChange={e => setPreviewEnabled(e.target.checked)}
            style={{ margin: 0, accentColor: 'var(--accent-primary)' }}
          />
          Preview on hover
        </label>
        <span style={{ minWidth: 96, color: 'var(--text-tertiary)', fontSize: 11, textAlign: 'right', whiteSpace: 'nowrap' }}>
          {search
            ? `${filteredDashboards.length} of ${dashboards.length}`
            : `${dashboards.length} dashboard${dashboards.length === 1 ? '' : 's'}`}
        </span>
      </div>

      {grouped.map(({ group, color, items }) => (
        <div key={group} style={{ marginBottom: 24 }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 8, marginBottom: 10 }}>
            <div style={{ width: 3, height: 16, borderRadius: 2, background: color }} />
            <span style={{ fontSize: 12, fontWeight: 600, color: 'var(--text-secondary)', textTransform: 'uppercase', letterSpacing: '0.5px' }}>{group}</span>
            <span style={{ fontSize: 10, color: 'var(--text-tertiary)' }}>({items.length})</span>
          </div>
          <div style={{ display: 'grid', gridTemplateColumns: 'repeat(3, 1fr)', gap: 12 }}>
            {items.map(d => renderDashboardCard(d, color))}
          </div>
        </div>
      ))}

      {dashboards.length === 0 && (
        <div style={{ textAlign: 'center', padding: '40px 0', color: 'var(--text-muted)', fontSize: 13 }}>
          No dashboards yet. Create one or import a JSON definition.
        </div>
      )}

      {dashboards.length > 0 && filteredDashboards.length === 0 && (
        <div style={{ textAlign: 'center', padding: '56px 0', color: 'var(--text-muted)', fontSize: 13 }}>
          <div style={{ marginBottom: 12 }}>No dashboards match “{search.trim()}”.</div>
          <button onClick={() => setSearch('')} className="tab dashboard-header-action" style={dashboardHeaderButtonStyle}>
            Clear filter
          </button>
        </div>
      )}

      {/* Hover preview - fixed position, anchored to the hovered card */}
      {hoveredDashboard && anchorRect && (
        <DashboardPreviewPopup
          dashboard={hoveredDashboard}
          anchor={anchorRect}
          timeRangeOverride={timeRangeOverride}
        />
      )}
    </div>
  );
};

// ─── Dashboard filter bar ───

const DashboardFilterBar: React.FC<{
  filters: DashboardFilter[];
  filterValues: Record<string, string>;
  onFilterChange: (param: string, value: string) => void;
}> = ({ filters, filterValues, onFilterChange }) => {
  const services = useClickHouseServices();
  const [options, setOptions] = useState<Record<string, string[]>>({});

  // Fetch each filter's option list once (independent, static queries).
  useEffect(() => {
    if (!services) return;
    let cancelled = false;
    for (const f of filters) {
      services.interactiveQueryService.run<Record<string, unknown>>(
        f.query,
        sourceTag(TAB_ANALYTICS, 'dashboardFilter'),
      )
        .then(rows => {
          if (cancelled) return;
          const col = rows.length > 0 ? Object.keys(rows[0])[0] : '';
          const values = rows.map(r => String(r[col] ?? ''));
          setOptions(prev => ({ ...prev, [f.param]: values }));
        })
        .catch(() => { /* ignore */ });
    }
    return () => { cancelled = true; };
  }, [services, filters]);

  // Client-side cascade: a filter with `dependsOn` set shows only the options
  // scoped to the parent filter's current value. For the db→table case the
  // option values are 'database.table', so we keep those under 'database.'.
  // This needs no extra queries and can't destabilise the fetch above.
  const visibleOptions = useCallback((f: DashboardFilter): string[] => {
    const all = options[f.param] ?? [];
    const parent = f.dependsOn;
    if (!parent) return all;
    const parentValue = filterValues[parent];
    if (!parentValue) return all;
    return all.filter(v => v === parentValue || v.startsWith(parentValue + '.'));
  }, [options, filterValues]);

  // If a dependent filter's selection falls outside its parent's scope (e.g. the
  // database changed), clear it. Only touches filter values, never the fetch.
  useEffect(() => {
    for (const f of filters) {
      if (!f.dependsOn) continue;
      const current = filterValues[f.param];
      if (current && !visibleOptions(f).includes(current)) onFilterChange(f.param, '');
    }
  }, [filters, filterValues, visibleOptions, onFilterChange]);

  return (
    <div style={{ display: 'flex', gap: 8, alignItems: 'center', flexWrap: 'wrap' }}>
      {filters.map(f => (
        <div key={f.param} style={{ display: 'flex', alignItems: 'center', gap: 4 }}>
          <span style={{ fontSize: 11, color: 'var(--text-tertiary)' }}>{f.label}:</span>
          <select
            aria-label={f.label}
            value={filterValues[f.param] ?? ''}
            onChange={e => onFilterChange(f.param, e.target.value)}
            style={{
              fontSize: 11,
              padding: '4px 6px',
              background: 'var(--bg-card)',
              color: 'var(--text-primary)',
              border: '1px solid var(--border-primary)',
              borderRadius: 4,
              maxWidth: 250,
            }}
          >
            <option value="">All</option>
            {visibleOptions(f).map(v => (
              <option key={v} value={v}>{v}</option>
            ))}
          </select>
        </div>
      ))}
    </div>
  );
};

// ─── Main DashboardViewer ───

type ViewState = { mode: 'list' } | { mode: 'view'; dashboardId: string } | { mode: 'edit'; dashboard?: Dashboard; returnDashboardId?: string } | { mode: 'import' };

function dashboardPanelIndex(value: string | null): number | null {
  if (value === null) return null;
  const parsed = Number(value);
  return Number.isInteger(parsed) && parsed >= 0 ? parsed : null;
}

function dashboardFilters(value: string | null): Record<string, string> {
  if (!value) return {};
  try {
    const parsed = JSON.parse(value);
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return {};
    return Object.fromEntries(
      Object.entries(parsed).filter((entry): entry is [string, string] => typeof entry[1] === 'string'),
    );
  } catch {
    return {};
  }
}

export const DashboardViewer: React.FC<{
  initialDashboardId?: string;
  onOpenQueryDetail?: (query: QuerySeries, opts?: { tab?: QueryModalTab }) => void;
  onOpenQuery?: (query: Query, dashboardId: string) => void;
  /** Bumped by the host (e.g. re-clicking the active Dashboards tab) to return an open dashboard to the list. */
  listRequestKey?: number;
}> = ({ initialDashboardId, onOpenQueryDetail, onOpenQuery, listRequestKey }) => {
  const appHeaderRef = useContext(TracehouseHeaderContext);
  const { state: sharedState, update: updateSharedState } = useUrlState(ANALYTICS_DASHBOARD_SHARE_SCHEMA);
  const dashboardIdFromUrl = sharedState.dashboard ?? initialDashboardId;
  const [dashboards, setDashboards] = useState<Dashboard[]>(() => loadDashboards());
  const [focusedPanelIndex, setFocusedPanelIndex] = useState<number | null>(() => dashboardPanelIndex(sharedState.dashboard_focus ?? null));
  const [allFocusPanelsExpanded, setAllFocusPanelsExpanded] = useState(() => sharedState.dashboard_focus_all === '1');
  const [fullscreenPanelIndex, setFullscreenPanelIndex] = useState<number | null>(() => dashboardPanelIndex(sharedState.dashboard_fullscreen ?? null));
  const [focusStageTop, setFocusStageTop] = useState(() => resolveFocusStageTop(appHeaderRef?.current));
  const [railFilterQuery, setRailFilterQuery] = useState('');
  const [toast, setToast] = useState<string | null>(null);
  const [exportMenuPosition, setExportMenuPosition] = useState<{ top: number; right: number } | null>(null);
  const exportButtonRef = useRef<HTMLDivElement>(null);
  const exportMenuRef = useRef<HTMLDivElement>(null);
  const previousUrlDashboardId = useRef(dashboardIdFromUrl);
  const restoringNavigation = useRef(false);

  useEffect(() => {
    if (!exportMenuPosition) return;
    exportMenuRef.current?.querySelector<HTMLButtonElement>('button')?.focus();
    const closeOutside = (event: PointerEvent) => {
      if (event.target instanceof Node && !exportButtonRef.current?.contains(event.target) && !exportMenuRef.current?.contains(event.target)) setExportMenuPosition(null);
    };
    const closeOnEscape = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return;
      event.preventDefault();
      event.stopImmediatePropagation();
      setExportMenuPosition(null);
      exportButtonRef.current?.querySelector<HTMLButtonElement>('[aria-haspopup]')?.focus();
    };
    const close = () => setExportMenuPosition(null);
    document.addEventListener('pointerdown', closeOutside);
    window.addEventListener('keydown', closeOnEscape, true);
    window.addEventListener('resize', close);
    return () => {
      document.removeEventListener('pointerdown', closeOutside);
      window.removeEventListener('keydown', closeOnEscape, true);
      window.removeEventListener('resize', close);
    };
  }, [exportMenuPosition]);

  const setDashboardCoordinates = useCallback((updates: Record<string, string | string[] | null>) => {
    if ('dashboard' in updates) {
      const dashboard = updates.dashboard;
      previousUrlDashboardId.current = typeof dashboard === 'string' ? dashboard : initialDashboardId;
    }
    updateSharedState(Object.fromEntries(
      Object.entries(updates).map(([key, value]) => [key, value ?? undefined]),
    ));
  }, [updateSharedState, initialDashboardId]);

  const selectFocusedPanel = useCallback((panelIndex: number) => {
    setFocusedPanelIndex(panelIndex);
  }, []);

  const exitFocusStage = useCallback(() => {
    setFocusedPanelIndex(null);
    setAllFocusPanelsExpanded(false);
    setRailFilterQuery('');
  }, []);

  useEffect(() => {
    if (focusedPanelIndex === null) return;
    const updateTop = () => setFocusStageTop(resolveFocusStageTop(appHeaderRef?.current));
    const frame = window.requestAnimationFrame(updateTop);
    window.addEventListener('resize', updateTop);
    return () => {
      window.cancelAnimationFrame(frame);
      window.removeEventListener('resize', updateTop);
    };
  }, [focusedPanelIndex, appHeaderRef]);
  useEffect(() => {
    if (!toast) return;
    const t = setTimeout(() => setToast(null), 2500);
    return () => clearTimeout(t);
  }, [toast]);
  const [view, setView] = useState<ViewState>(() => {
    if (dashboardIdFromUrl) {
      const dbs = loadDashboards();
      if (dbs.some(d => d.id === dashboardIdFromUrl)) {
        return { mode: 'view', dashboardId: dashboardIdFromUrl };
      }
    }
    return { mode: 'list' };
  });

  // Restore dashboard identity from the address bar, including back/forward.
  useEffect(() => {
    // Local edits/clones also change dashboards. Only navigation should restore
    // the URL's dashboard; otherwise it fights the editor and URL sync effects.
    if (previousUrlDashboardId.current === dashboardIdFromUrl) return;
    previousUrlDashboardId.current = dashboardIdFromUrl;
    restoringNavigation.current = true;
    if (dashboardIdFromUrl && dashboards.some(d => d.id === dashboardIdFromUrl)) {
      setView({ mode: 'view', dashboardId: dashboardIdFromUrl });
    } else if (!dashboardIdFromUrl) {
      setView(current => current.mode === 'view' ? { mode: 'list' } : current);
    }
  }, [dashboardIdFromUrl, dashboards]);

  // Host asked for the list (same as the back button). Only react to bumps after mount:
  // the viewer remounts on tab switches and must not drop a dashboard restored from the URL.
  // Leave the editor/import flows alone.
  const mountedListRequestKey = useRef(listRequestKey);
  useEffect(() => {
    if (listRequestKey === mountedListRequestKey.current) return;
    mountedListRequestKey.current = listRequestKey;
    setView(current => current.mode === 'view' ? { mode: 'list' } : current);
  }, [listRequestKey]);
  const [timeRangeOverride, setTimeRangeOverride] = useState<string | null>(() => sharedState.dashboard_time ?? '1 HOUR');
  // Ranges in effect before each drag-to-zoom, most recent last; Zoom out steps back through them.
  const [zoomHistory, setZoomHistory] = useState<Array<string | null>>([]);
  const zoomToWindow = useCallback((selected: TimeWindow) => {
    const range = createCustomTimeRange(new Date(selected.startMs).toISOString(), new Date(selected.endMs).toISOString());
    if (!range) return;
    setZoomHistory(history => [...history, timeRangeOverride]);
    setTimeRangeOverride(range);
  }, [timeRangeOverride]);
  const zoomOut = useCallback(() => {
    if (zoomHistory.length === 0) return;
    setTimeRangeOverride(zoomHistory[zoomHistory.length - 1]);
    setZoomHistory(zoomHistory.slice(0, -1));
  }, [zoomHistory]);
  const pickTimeRange = useCallback((range: string | null) => {
    setZoomHistory([]);
    setTimeRangeOverride(range);
  }, []);

  // ─── Global dashboard filters ───
  const [filterValues, setFilterValues] = useState<Record<string, string>>(() => dashboardFilters(sharedState.dashboard_filters ?? null));
  const handleFilterChange = useCallback((param: string, value: string) => {
    setFilterValues(prev => {
      if (!value) {
        const next = { ...prev };
        delete next[param];
        return next;
      }
      return { ...prev, [param]: value };
    });
  }, []);
  // Reset filters when switching dashboards
  const activeDashboardIdForFilters = view.mode === 'view' ? view.dashboardId : null;
  const previousDashboardId = useRef(activeDashboardIdForFilters);
  useEffect(() => {
    if (previousDashboardId.current !== activeDashboardIdForFilters) {
      previousDashboardId.current = activeDashboardIdForFilters;
      setFilterValues(
        activeDashboardIdForFilters === dashboardIdFromUrl
          ? dashboardFilters(sharedState.dashboard_filters ?? null)
          : {},
      );
    }
  }, [activeDashboardIdForFilters, dashboardIdFromUrl, sharedState.dashboard_filters]);

  // ─── Overlay mode ───
  const [overlayVisible, setOverlayVisible] = useState(() => sharedState.dashboard_overlay === '1');

  // ─── Events layer: a link that turns events on wins, otherwise the viewer's last choice ───
  const preferredEventsVisible = useUserPreferenceStore(s => s.analyticsEventsVisible);
  const persistEventsVisible = useUserPreferenceStore(s => s.setAnalyticsEventsVisible);
  const [eventsVisible, setEventsVisible] = useState(() => sharedState.dashboard_events === '1' || preferredEventsVisible);
  const changeEventsVisible = useCallback((visible: boolean) => {
    setEventsVisible(visible);
    persistEventsVisible(visible);
  }, [persistEventsVisible]);
  const [eventFilter, setEventFilter] = useState<EventFilter>(() => dashboardEventFilter(sharedState));

  // ─── Cross-panel correlation ───
  const [correlationEnabled, setCorrelationEnabled] = useState(() => sharedState.dashboard_crosshair === '1');
  const [hoveredTimestamp, setHoveredTimestamp] = useState<string | null>(null);
  const [hoveredPanelIndex, setHoveredPanelIndex] = useState<number | null>(null);
  // Keep last non-null timestamp so the strip doesn't flicker away on mouse leave
  const lastTimestampRef = useRef<string | null>(null);
  if (hoveredTimestamp) lastTimestampRef.current = hoveredTimestamp;
  const displayTimestamp = hoveredTimestamp ?? lastTimestampRef.current;
  const panelDataRef = useRef<Map<number, PanelTimeSeriesInfo>>(new Map());
  const [panelDataVersion, setPanelDataVersion] = useState(0);
  const panelDataTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const panelCallbacksRef = useRef<Map<number, (info: PanelTimeSeriesInfo | null) => void>>(new Map());

  const handlePanelData = useCallback((panelIndex: number) => {
    let cb = panelCallbacksRef.current.get(panelIndex);
    if (!cb) {
      cb = (info: PanelTimeSeriesInfo | null) => {
        if (info) panelDataRef.current.set(panelIndex, info);
        else panelDataRef.current.delete(panelIndex);
        if (panelDataTimerRef.current) clearTimeout(panelDataTimerRef.current);
        panelDataTimerRef.current = setTimeout(() => setPanelDataVersion(v => v + 1), 100);
      };
      panelCallbacksRef.current.set(panelIndex, cb);
    }
    return cb;
  }, []);

  // Collect correlation values sorted by panel order (matching dashboard layout)
  const correlationValues = useMemo(() => {
    if (!correlationEnabled || !displayTimestamp) return [];
    const entries: [number, CorrelationEntry][] = [];
    for (const [idx, info] of panelDataRef.current) {
      const val = info.dataByLabel.get(displayTimestamp) ?? null;
      entries.push([idx, { name: info.name, color: info.color, value: val, unit: info.unit }]);
    }
    entries.sort((a, b) => a[0] - b[0]);
    return entries.map(([, e]) => e);
  }, [correlationEnabled, displayTimestamp]);

  // Clear correlation state when switching dashboards
  const activeDashboardId = view.mode === 'view' ? view.dashboardId : null;

  // The address bar is the sharing surface. Keep every meaningful dashboard
  // coordinate current so copying it also captures nested dashboard state.
  useEffect(() => {
    // Navigation updates local state above; do not write the previous render's
    // coordinates back over the newly navigated URL in this same commit.
    if (restoringNavigation.current) {
      restoringNavigation.current = false;
      return;
    }
    // Keep the viewed dashboard URL while its editor/import flow is open.
    if (view.mode === 'edit' || view.mode === 'import') return;
    setDashboardCoordinates({
      dashboard: activeDashboardId,
      dashboard_time: activeDashboardId ? timeRangeOverride : null,
      dashboard_filters: activeDashboardId && Object.keys(filterValues).length > 0
        ? JSON.stringify(filterValues)
        : null,
      dashboard_focus: activeDashboardId && focusedPanelIndex !== null ? String(focusedPanelIndex) : null,
      dashboard_focus_all: activeDashboardId && allFocusPanelsExpanded ? '1' : null,
      dashboard_fullscreen: activeDashboardId && fullscreenPanelIndex !== null ? String(fullscreenPanelIndex) : null,
      dashboard_crosshair: activeDashboardId && correlationEnabled ? '1' : null,
      dashboard_overlay: activeDashboardId && overlayVisible ? '1' : null,
      dashboard_events: activeDashboardId && eventsVisible ? '1' : null,
      dashboard_event_severity: activeDashboardId && eventsVisible ? [...eventFilter.hiddenSeverities].sort() : null,
      dashboard_event_category: activeDashboardId && eventsVisible ? [...eventFilter.hiddenCategories].sort() : null,
      dashboard_event_kind: activeDashboardId && eventsVisible ? [...eventFilter.hiddenKinds].sort() : null,
    });
  }, [
    activeDashboardId,
    allFocusPanelsExpanded,
    correlationEnabled,
    eventFilter,
    eventsVisible,
    filterValues,
    focusedPanelIndex,
    fullscreenPanelIndex,
    overlayVisible,
    setDashboardCoordinates,
    timeRangeOverride,
    view.mode,
  ]);

  useEffect(() => {
    panelDataRef.current.clear();
    setHoveredTimestamp(null);
    const restoringUrlDashboard = activeDashboardId === dashboardIdFromUrl;
    setFocusedPanelIndex(restoringUrlDashboard ? dashboardPanelIndex(sharedState.dashboard_focus ?? null) : null);
    setAllFocusPanelsExpanded(restoringUrlDashboard && sharedState.dashboard_focus_all === '1');
    setFullscreenPanelIndex(restoringUrlDashboard ? dashboardPanelIndex(sharedState.dashboard_fullscreen ?? null) : null);
    setCorrelationEnabled(restoringUrlDashboard && sharedState.dashboard_crosshair === '1');
    setOverlayVisible(restoringUrlDashboard && sharedState.dashboard_overlay === '1');
    setEventsVisible((restoringUrlDashboard && sharedState.dashboard_events === '1') || preferredEventsVisible);
    setEventFilter(restoringUrlDashboard ? dashboardEventFilter(sharedState) : emptyEventFilter());
    setTimeRangeOverride(restoringUrlDashboard ? sharedState.dashboard_time ?? '1 HOUR' : '1 HOUR');
    setZoomHistory([]);
    lastTimestampRef.current = null;
  }, [activeDashboardId]); // eslint-disable-line react-hooks/exhaustive-deps

  const activeDashboard = view.mode === 'view'
    ? dashboards.find(d => d.id === view.dashboardId)
    : undefined;
  const dashboardQueries = useMemo(() => getDashboardQueries(activeDashboard), [activeDashboard]);
  const dashboardEvents = useDashboardEvents(timeRangeOverride, activeDashboard !== undefined, eventsVisible);
  const shownEvents = useMemo(
    () => filterEvents(dashboardEvents.events, eventFilter),
    [dashboardEvents.events, eventFilter],
  );
  // Same tab, with a back link to this dashboard URL (time range, events toggle and filter included).
  const navigate = useNavigate();
  const location = useAppLocation();
  const openEvent = useCallback((event: OperationalEvent) => {
    navigate(buildAnalyticsEventUrl(event), {
      state: { from: { path: `${location.pathname}${location.search}`, label: 'Analytics' } },
    });
  }, [navigate, location.pathname, location.search]);

  const handleSave = useCallback((d: Omit<Dashboard, 'builtin'>) => {
    const next = upsertDashboard(dashboards, d);
    setDashboards(next);
    const saved = (d.id ? next.find(x => x.id === d.id) : undefined) ?? next[next.length - 1];
    setView({ mode: 'view', dashboardId: saved.id });
  }, [dashboards]);

  const handleDelete = useCallback((id: string) => {
    if (!confirm('Delete this dashboard?')) return;
    const next = deleteDashboard(dashboards, id);
    setDashboards(next);
    setView({ mode: 'list' });
  }, [dashboards]);

  const handleExport = useCallback((d: Dashboard, includeQueries = false) => {
    setExportMenuPosition(null);
    try {
      const json = exportDashboardJson(d, includeQueries);
      void copyToClipboard(json).then(ok => setToast(
        ok
          ? `Dashboard JSON copied to clipboard (${includeQueries ? 'including queries' : 'dashboard only'})`
          : 'Copy failed: clipboard unavailable',
      ));
    } catch (error) {
      setToast(error instanceof Error ? error.message : 'Dashboard export failed');
    }
  }, []);

  const handleImport = useCallback((imported: Omit<Dashboard, 'builtin'>) => {
    const next = upsertDashboard(dashboards, imported);
    setDashboards(next);
    const added = next[next.length - 1];
    setView({ mode: 'view', dashboardId: added.id });
  }, [dashboards]);

  const handleClone = useCallback((d: Dashboard) => {
    const clone: Omit<Dashboard, 'builtin'> = {
      ...d,
      id: '',
      title: d.title + ' (copy)',
      panels: [...d.panels],
    };
    delete (clone as Dashboard).builtin;
    setView({ mode: 'edit', dashboard: clone, returnDashboardId: d.id });
  }, []);

  // ─── Section collapse state ───
  const [collapsedSections, setCollapsedSections] = useState<Set<string>>(new Set());
  const toggleSection = useCallback((name: string) => {
    setCollapsedSections(prev => {
      const next = new Set(prev);
      if (next.has(name)) next.delete(name);
      else next.add(name);
      return next;
    });
  }, []);

  /** Group panels into sections. Panels without a section field belong to the
   *  section started by the most recent panel that has one. Leading panels
   *  without any section go into a null group (rendered without a header). */
  const panelSections = useMemo(() => {
    return groupDashboardPanels(activeDashboard?.panels ?? []);
  }, [activeDashboard]);

  const focusStageItems = useMemo<FocusStageItem[]>(() => (
    panelSections.flatMap(section => section.panels.map(({ panel, globalIndex }, panelIndex) => {
      const preset = resolvePanel(panel, dashboardQueries);
      const timeSeries = panelDataRef.current.get(globalIndex);
      const values = timeSeries ? Array.from(timeSeries.dataByLabel.values()) : undefined;
      return {
        globalIndex,
        title: preset?.name ?? panel.queryName.split('#').pop() ?? panel.queryName,
        description: preset?.description,
        sectionName: section.name ?? 'General',
        sectionPanelCount: section.panels.length,
        startsSection: panelIndex === 0,
        latestValue: values?.at(-1),
        unit: timeSeries?.unit,
        sparklineValues: values?.slice(-40),
        sparklineColor: timeSeries?.color,
      };
    }))
  ), [panelSections, panelDataVersion, dashboardQueries]);

  /** The rail filter narrows both the rail list and keyboard panel navigation. */
  const navigableSections = useMemo(
    () => filterDashboardPanelSections(panelSections, railFilterQuery, panel => panelDisplayTitle(panel, dashboardQueries)),
    [panelSections, railFilterQuery, dashboardQueries],
  );

  const hasSections = panelSections.some(s => s.name !== null);
  const expandedPanelIndex = allFocusPanelsExpanded
    ? fullscreenPanelIndex
    : focusedPanelIndex ?? fullscreenPanelIndex;
  const focusedSection = focusedPanelIndex === null
    ? undefined
    : panelSections.find(section => section.panels.some(entry => entry.globalIndex === focusedPanelIndex));
  const focusedSectionPanelIndex = focusedSection && focusedPanelIndex !== null
    ? focusedSection.panels.findIndex(entry => entry.globalIndex === focusedPanelIndex)
    : -1;

  const moveFocusedPanel = useCallback((direction: -1 | 1) => {
    setFocusedPanelIndex(current => {
      if (current === null) return current;
      return adjacentPanelIndex(navigableSections, current, direction);
    });
  }, [navigableSections]);

  const moveFocusedSection = useCallback((direction: -1 | 1) => {
    setFocusedPanelIndex(current => {
      if (current === null) return current;
      return adjacentSectionPanelIndex(navigableSections, current, direction);
    });
  }, [navigableSections]);

  const toggleAllFocusPanels = useCallback(() => {
    setAllFocusPanelsExpanded(expanded => !expanded);
  }, []);

  const focusScrollViewport = useRef<HTMLDivElement>(null);
  useDashboardScrollFocus(focusScrollViewport, allFocusPanelsExpanded && fullscreenPanelIndex === null,
    focusedPanelIndex, setFocusedPanelIndex);

  useEffect(() => {
    if (focusedPanelIndex === null && fullscreenPanelIndex === null) return;
    const handleExpandedEscape = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return;
      if (document.querySelector(DASHBOARD_ESCAPE_LAYER_SELECTOR)) return;
      const target = event.target;
      if (
        target instanceof HTMLInputElement ||
        target instanceof HTMLTextAreaElement ||
        target instanceof HTMLSelectElement ||
        (target instanceof HTMLElement && (target.isContentEditable || target.closest('[role="menu"]')))
      ) return;
      event.preventDefault();
      event.stopImmediatePropagation();
      exitFocusStage();
      setFullscreenPanelIndex(null);
    };
    window.addEventListener('keydown', handleExpandedEscape, true);
    return () => window.removeEventListener('keydown', handleExpandedEscape, true);
  }, [exitFocusStage, focusedPanelIndex, fullscreenPanelIndex]);

  useEffect(() => {
    if (focusedPanelIndex === null) return;
    const handleFocusNavigation = (event: KeyboardEvent) => {
      const escapeLayerOpen = document.querySelector(DASHBOARD_ESCAPE_LAYER_SELECTOR) !== null;
      if (!dashboardOwnsFocusNavigation(event, escapeLayerOpen)) return;
      if (event.key === 'ArrowDown') {
        event.preventDefault();
        moveFocusedPanel(1);
      } else if (event.key === 'ArrowUp') {
        event.preventDefault();
        moveFocusedPanel(-1);
      } else if (event.key === ']') {
        event.preventDefault();
        moveFocusedSection(1);
      } else if (event.key === '[') {
        event.preventDefault();
        moveFocusedSection(-1);
      }
    };
    window.addEventListener('keydown', handleFocusNavigation);
    return () => window.removeEventListener('keydown', handleFocusNavigation);
  }, [focusedPanelIndex, moveFocusedPanel, moveFocusedSection]);

  // Escape follows the same layered convention as Grafana: close panel/menu/modal
  // states first, then return from the dashboard detail to its parent list.
  useEffect(() => {
    if (view.mode !== 'view') return;
    const handleDashboardEscape = (event: KeyboardEvent) => {
      const escapeLayerOpen = document.querySelector(DASHBOARD_ESCAPE_LAYER_SELECTOR) !== null;
      if (!dashboardOwnsEscape(
        event,
        focusedPanelIndex !== null || fullscreenPanelIndex !== null,
        escapeLayerOpen,
      )) return;

      event.preventDefault();
      event.stopPropagation();
      setView(current => current.mode === 'view' ? { mode: 'list' } : current);
    };
    // Capture phase is required inside Grafana, whose shell consumes Escape
    // before a window bubble listener can observe it. Semantic foreground
    // layers are detected above and retain priority.
    window.addEventListener('keydown', handleDashboardEscape, true);
    return () => window.removeEventListener('keydown', handleDashboardEscape, true);
  }, [focusedPanelIndex, fullscreenPanelIndex, view.mode]);

  const focusStageContext: FocusStageContext | undefined = (
    focusedPanelIndex !== null &&
    focusedSection &&
    activeDashboard
  ) ? {
      viewportTop: focusStageTop,
      sectionName: focusedSection.name ?? 'General',
      sectionPosition: focusedSectionPanelIndex + 1,
      sectionPanelCount: focusedSection.panels.length,
      panelPosition: focusedPanelIndex + 1,
      panelCount: activeDashboard.panels.length,
      items: focusStageItems,
      onSelectPanel: selectFocusedPanel,
      onPreviousPanel: () => moveFocusedPanel(-1),
      onNextPanel: () => moveFocusedPanel(1),
      onNextSection: () => moveFocusedSection(1),
      allPanelsExpanded: allFocusPanelsExpanded,
      onToggleAllPanels: toggleAllFocusPanels,
      filterControls: activeDashboard.filters?.length
        ? <DashboardFilterBar filters={activeDashboard.filters} filterValues={filterValues} onFilterChange={handleFilterChange} />
        : undefined,
    } : undefined;

  // ─── List view ───
  if (view.mode === 'list') {
    return (
      <DashboardListView
        dashboards={dashboards}
        timeRangeOverride={timeRangeOverride}
        onOpen={id => setView({ mode: 'view', dashboardId: id })}
        onImport={() => setView({ mode: 'import' })}
        onNew={() => setView({ mode: 'edit' })}
      />
    );
  }

  // ─── Import modal ───
  if (view.mode === 'import') {
    return (
      <>
        <ImportModal dashboards={dashboards} onImport={handleImport} onClose={() => setView({ mode: 'list' })} />
        <div style={{ padding: 24, opacity: 0.3 }}>
          <span style={{ color: 'var(--text-muted)' }}>Importing…</span>
        </div>
      </>
    );
  }

  // ─── Editor ───
  if (view.mode === 'edit') {
    return (
      <div style={{ overflow: 'auto', height: '100%' }}>
        <DashboardEditor
          initial={view.dashboard}
          onSave={handleSave}
          onCancel={() => {
            const returnId = view.returnDashboardId ?? view.dashboard?.id;
            setView(returnId ? { mode: 'view', dashboardId: returnId } : { mode: 'list' });
          }}
        />
      </div>
    );
  }

  // ─── Dashboard grid view ───
  if (!activeDashboard) {
    return (
      <div style={{ padding: 24, color: 'var(--text-muted)', fontSize: 13 }}>
        Dashboard not found. <button onClick={() => setView({ mode: 'list' })} style={{ ...secondaryBtnStyle, fontSize: 11 }}>Back to list</button>
      </div>
    );
  }

  return (
    <div style={{ height: '100%', display: 'flex', flexDirection: 'column', overflow: 'hidden' }}>
      {toast && createPortal(
        <div role="status" style={{ position: 'fixed', bottom: 24, right: 24, zIndex: 100001, maxWidth: 'calc(100vw - 48px)', padding: '10px 16px', borderRadius: 6, background: 'var(--bg-secondary)', border: '1px solid var(--border-primary)', color: 'var(--text-primary)', fontSize: 13, boxShadow: '0 4px 12px rgba(0,0,0,0.2)' }}>
          {toast}
        </div>,
        document.body,
      )}
      {/* Dashboard header */}
      <div style={{ flexShrink: 0, padding: '12px 24px', display: 'flex', alignItems: 'center', justifyContent: 'space-between', borderBottom: '1px solid var(--border-primary)', background: 'var(--bg-secondary)' }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 12, minWidth: 0, flex: 1 }}>
          <button
            onClick={() => setView({ mode: 'list' })}
            className="tab dashboard-header-action dashboard-back-button"
            style={{ ...dashboardHeaderButtonStyle, width: 32, height: 32, padding: 0, fontSize: 15, flexShrink: 0 }}
            aria-label="Back to dashboard list"
            title="Back to dashboard list (Esc)"
          >
            <span aria-hidden="true">←</span>
          </button>
          <div style={{ minWidth: 0 }}>
            <div style={{ fontSize: 14, fontWeight: 600, color: 'var(--text-primary)', display: 'flex', alignItems: 'center', gap: 8 }}>
              {activeDashboard.title}
              {activeDashboard.source && (
                <a href={activeDashboard.source} target="_blank" rel="noopener noreferrer"
                  style={{ fontSize: 10, fontWeight: 400, color: 'var(--accent-primary, #6366f1)', textDecoration: 'none', whiteSpace: 'nowrap' }}>
                  {sourceLabel(activeDashboard.source)}
                </a>
              )}
            </div>
            {activeDashboard.description && <div style={{ fontSize: 11, color: 'var(--text-muted)', whiteSpace: 'nowrap', overflow: 'hidden', textOverflow: 'ellipsis' }}>{activeDashboard.description}</div>}
          </div>
        </div>
        <div style={{ display: 'flex', gap: 10, alignItems: 'center', flexShrink: 0 }}>
          <TimeRangePicker value={timeRangeOverride} onChange={pickTimeRange} onZoomOut={zoomHistory.length > 0 ? zoomOut : undefined} customRangeLabel="below" />

          <div role="group" aria-label="Dashboard viewing modes" style={dashboardHeaderGroupStyle}>
            <button
              onClick={() => {
                setFullscreenPanelIndex(null);
                if (activeDashboard.panels.length > 0) selectFocusedPanel(0);
                else exitFocusStage();
              }}
              className="tab dashboard-header-action"
              style={{
                ...dashboardHeaderButtonStyle,
                opacity: activeDashboard.panels.length > 0 ? 1 : 0.45,
                cursor: activeDashboard.panels.length > 0 ? 'pointer' : 'not-allowed',
              }}
              disabled={activeDashboard.panels.length === 0}
              title="Enter focus mode"
            >
              Focus
            </button>
            <button
              onClick={() => { setCorrelationEnabled(e => !e); setHoveredTimestamp(null); }}
              className={`tab dashboard-header-action${correlationEnabled ? ' active' : ''}`}
              style={dashboardHeaderButtonStyle}
              aria-pressed={correlationEnabled}
              title="Sync the crosshair and values across all panels"
            >
              Crosshair
            </button>
            <button
              onClick={() => {
                setOverlayVisible(v => !v);
                // Auto-enable cross-panel data collection for the overlay.
                if (!correlationEnabled) setCorrelationEnabled(true);
              }}
              className={`tab dashboard-header-action${overlayVisible ? ' active' : ''}`}
              style={{ ...dashboardHeaderButtonStyle, position: 'relative' }}
              aria-pressed={overlayVisible}
              title="Overlay all time-series to compare and correlate them"
            >
              Correlate
              <span style={{
                position: 'absolute', top: -5, right: -3,
                fontSize: 7, fontWeight: 700, color: '#eab308',
                background: 'var(--bg-secondary)', border: '1px solid rgba(234, 179, 8, 0.35)',
                borderRadius: 3, padding: '0 3px', lineHeight: '11px',
                textTransform: 'uppercase', letterSpacing: '0.3px', pointerEvents: 'none',
              }}>
                beta
              </span>
            </button>
            <EventLayerMenu
              visible={eventsVisible}
              shownCount={shownEvents.length}
              totalCount={dashboardEvents.events.length}
              filterUniverse={dashboardEvents.events}
              coverage={dashboardEvents.coverage}
              filter={eventFilter}
              onVisibilityChange={changeEventsVisible}
              onFilterChange={setEventFilter}
              error={dashboardEvents.error}
              buttonClassName={active => `tab dashboard-header-action${active ? ' active' : ''}`}
              buttonStyle={dashboardHeaderButtonStyle}
            />
            {hasSections && (
              <button
                onClick={() => {
                  const allNames = panelSections.filter(s => s.name !== null).map(s => s.name!);
                  const allCollapsed = allNames.every(n => collapsedSections.has(n));
                  setCollapsedSections(allCollapsed ? new Set() : new Set(allNames));
                }}
                className="tab dashboard-header-action"
                style={dashboardHeaderButtonStyle}
                title={collapsedSections.size > 0 ? 'Expand all dashboard sections' : 'Collapse all dashboard sections'}
              >
                {collapsedSections.size > 0 ? 'Expand All' : 'Collapse All'}
              </button>
            )}
          </div>

          <div role="group" aria-label="Dashboard operations" style={dashboardHeaderGroupStyle}>
            <button onClick={() => setView({ mode: 'edit', dashboard: activeDashboard })} className="tab dashboard-header-action" style={dashboardHeaderButtonStyle} title="Edit dashboard">Edit</button>
            <button onClick={() => handleClone(activeDashboard)} className="tab dashboard-header-action" style={dashboardHeaderButtonStyle} title="Clone dashboard">Clone</button>
            <div ref={exportButtonRef} style={{ display: 'flex', alignItems: 'center' }}>
              <button aria-label="Export" aria-haspopup="menu" aria-expanded={!!exportMenuPosition}
                className="tab dashboard-header-action" style={dashboardHeaderButtonStyle}
                onClick={() => {
                  const bounds = exportButtonRef.current!.getBoundingClientRect();
                  setExportMenuPosition(previous => previous ? null : { top: bounds.bottom + 6, right: Math.max(8, window.innerWidth - bounds.right) });
                }}>
                Export
                <svg aria-hidden="true" width="11" height="11" viewBox="0 0 20 20" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round"><path d="m5 7.5 5 5 5-5" /></svg>
              </button>
            </div>
            {exportMenuPosition && createPortal(
              <div ref={exportMenuRef} role="menu" aria-label="Export options" className={dashboardExportMenuClass} style={exportMenuPosition}>
                <button role="menuitem" onClick={() => handleExport(activeDashboard)}>Dashboard only</button>
                <button role="menuitem" onClick={() => handleExport(activeDashboard, true)} title="Export panel SQL and drill/link targets with the dashboard">Include queries</button>
              </div>, document.body,
            )}
            {!activeDashboard.builtin && (
              <button
                onClick={() => handleDelete(activeDashboard.id)}
                className="tab dashboard-header-action"
                style={{ ...dashboardHeaderButtonStyle, color: '#f85149' }}
                title="Delete dashboard"
              >
                Delete
              </button>
            )}
          </div>
        </div>
      </div>

      {/* Filter bar */}
      {focusedPanelIndex === null && activeDashboard.filters && activeDashboard.filters.length > 0 && (
        <div style={{ flexShrink: 0, padding: '8px 24px', borderBottom: '1px solid var(--border-primary)', background: 'var(--bg-primary)' }}>
          <DashboardFilterBar filters={activeDashboard.filters} filterValues={filterValues} onFilterChange={handleFilterChange} />
        </div>
      )}

      {/* Grid of panels */}
      <div style={allFocusPanelsExpanded ? {
        position: 'fixed', top: focusStageTop, left: 0, right: FOCUS_STAGE_RAIL_WIDTH, bottom: 0,
        zIndex: FOCUS_STAGE_Z_INDEX, display: 'flex', flexDirection: 'column',
        overflow: 'hidden', background: 'var(--bg-primary)',
      } : { flex: 1, overflow: 'auto', padding: 24 }}>
        {allFocusPanelsExpanded && focusStageContext && (
          <FocusStageHeader context={focusStageContext} onExit={exitFocusStage} />
        )}
        <div ref={focusScrollViewport} style={allFocusPanelsExpanded ? {
          flex: 1, minHeight: 0, overflow: 'auto', padding: '18px 24px 28px',
        } : { display: 'contents' }}>
        {/* Overlay chart panel */}
        {overlayVisible && (
          <div style={{
            height: 420,
            display: 'flex', flexDirection: 'column',
            marginBottom: 16,
            borderBottom: '1px solid var(--border-primary)',
            background: 'var(--bg-primary)',
          }}>
            {activeDashboard.panels.some(panel => {
              const query = resolvePanel(panel, dashboardQueries);
              return query && parseSummaryDirectives(query.sql);
            }) && <div style={{ fontSize: 11, color: 'var(--text-muted)', padding: '4px 12px' }}>Summaries are shown on individual panels, not the combined overlay.</div>}
            <div style={{ flex: 1, minHeight: 0 }}><OverlayChart
              panels={panelDataVersion >= 0 ? Array.from(panelDataRef.current.entries()).sort((a, b) => a[0] - b[0]).map(([, v]) => v) : []}
              timeWindow={dashboardEvents.window}
              events={shownEvents}
              onTimeZoom={zoomToWindow}
              onEventClick={openEvent}
            /></div>
          </div>
        )}
        {panelSections.map((section, sIdx) => {
          const isCollapsed = !allFocusPanelsExpanded &&
            section.name !== null &&
            collapsedSections.has(section.name);
          const isExpandedSection = expandedPanelIndex !== null &&
            section.panels.some(entry => entry.globalIndex === expandedPanelIndex);
          return (
            <React.Fragment key={section.name ?? `__ungrouped_${sIdx}`}>
              {/* Section header - only for named sections */}
              {section.name && expandedPanelIndex === null && (
                <button
                  onClick={() => toggleSection(section.name!)}
                  style={{
                  display: 'flex', alignItems: 'center', gap: 8, width: '100%',
                  padding: '10px 4px', marginTop: sIdx > 0 ? 12 : 0, marginBottom: isCollapsed ? 0 : 8,
                  maxWidth: allFocusPanelsExpanded ? FOCUS_STAGE_READING_WIDTH : undefined,
                  marginLeft: allFocusPanelsExpanded ? 'auto' : undefined,
                  marginRight: allFocusPanelsExpanded ? 'auto' : undefined,
                  background: 'none', border: 'none', borderBottom: '1px solid var(--border-primary)',
                    cursor: 'pointer', textAlign: 'left',
                  }}
                >
                  <span style={{
                    fontSize: 12, color: 'var(--text-muted)',
                    transform: isCollapsed ? 'rotate(-90deg)' : 'rotate(0deg)',
                    transition: 'transform 0.15s ease',
                    display: 'inline-block',
                  }}>▼</span>
                  <span style={{ fontSize: 13, fontWeight: 600, color: 'var(--text-secondary)', letterSpacing: '0.02em' }}>
                    {section.name}
                  </span>
                  <span style={{ fontSize: 11, color: 'var(--text-muted)' }}>
                    ({section.panels.length})
                  </span>
                </button>
              )}
              {/* Panel grid - hidden when collapsed */}
              {(!isCollapsed || isExpandedSection) && (
                <div style={{
                  display: 'grid',
                  gridTemplateColumns: allFocusPanelsExpanded ? 'minmax(0, 1fr)' : `repeat(${activeDashboard.columns}, 1fr)`,
                  gridAutoRows: '420px',
                  gap: 16,
                  position: 'relative', zIndex: 0,
                  width: allFocusPanelsExpanded ? 'calc(100% - 36px)' : undefined,
                  maxWidth: allFocusPanelsExpanded ? FOCUS_STAGE_READING_WIDTH : undefined,
                  margin: allFocusPanelsExpanded ? '0 auto 8px' : undefined,
                  marginBottom: hasSections ? 8 : 0,
                }}>
                  {section.panels.map(({ panel, globalIndex: i }) => (
                    <DashboardPanelCard
                      key={`${panel.queryName}-${i}`}
                      panel={panel}
                      queries={dashboardQueries}
                      onTableSelect={activeDashboard.filters?.some(filter => filter.param === 'tbl') ? table => handleFilterChange('tbl', table) : undefined}
                      timeRangeOverride={timeRangeOverride}
                      dashboardId={activeDashboard.id}
                      isFocused={!allFocusPanelsExpanded && focusedPanelIndex === i}
                      isFocusStageActive={allFocusPanelsExpanded && focusedPanelIndex === i}
                      onToggleFocus={() => {
                        setFullscreenPanelIndex(null);
                        if (allFocusPanelsExpanded) {
                          selectFocusedPanel(i);
                          setAllFocusPanelsExpanded(false);
                        } else if (focusedPanelIndex === i) {
                          exitFocusStage();
                        } else {
                          selectFocusedPanel(i);
                        }
                      }}
                      isFullscreen={fullscreenPanelIndex === i}
                      onToggleFullscreen={() => {
                        exitFocusStage();
                        setFullscreenPanelIndex(prev => prev === i ? null : i);
                      }}
                      isHidden={expandedPanelIndex !== null && expandedPanelIndex !== i}
                      hoveredTimestamp={correlationEnabled ? hoveredTimestamp : undefined}
                      onTimestampHover={correlationEnabled ? (ts: string | null) => { setHoveredTimestamp(ts); if (ts !== null) setHoveredPanelIndex(i); } : undefined}
                      onTimeSeriesData={correlationEnabled || focusedPanelIndex !== null ? handlePanelData(i) : undefined}
                      correlationValues={correlationEnabled ? correlationValues : undefined}
                      isHoveredPanel={correlationEnabled ? hoveredPanelIndex === i : undefined}
                      filterParams={Object.keys(filterValues).length > 0 ? filterValues : undefined}
                      panelIndex={i}
                      onOpenQueryDetail={onOpenQueryDetail}
                      onOpenQuery={onOpenQuery}
                      focusStage={!allFocusPanelsExpanded && focusedPanelIndex === i ? focusStageContext : undefined}
                      timeWindow={dashboardEvents.window}
                      events={shownEvents}
                      onTimeZoom={zoomToWindow}
                      onEventClick={openEvent}
                    />
                  ))}
                </div>
              )}
            </React.Fragment>
          );
        })}
        </div>
      </div>
      {focusedPanelIndex !== null && (
        <FocusStageRail
          queries={dashboardQueries}
          viewportTop={focusStageTop}
          dashboardTitle={activeDashboard.title}
          visibleSections={navigableSections}
          totalPanels={activeDashboard.panels.length}
          filterQuery={railFilterQuery}
          onFilterQueryChange={setRailFilterQuery}
          focusedPanelIndex={focusedPanelIndex}
          onSelectPanel={selectFocusedPanel}
        />
      )}
    </div>
  );
};

export default DashboardViewer;
