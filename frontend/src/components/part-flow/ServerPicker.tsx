import { useState } from 'react';
import { css } from '@emotion/css';
import { instanceKey, type HostLoad, type PartFlowScope, type StorageGroup } from '@tracehouse/core';
import { compactDropdownStyle, dropdownStyle } from '../common/dropdown.styles';
import { useDropdown } from '../common/useDropdown';
import { LoadBar } from './LoadBars';
import { countLabel } from './format';

const panel = css`
  & .dd-panel { width: min(440px, calc(100vw - 48px)); }
  & .sp-label { color: var(--text-muted); font-size: 10px; letter-spacing: .6px; }
  & .sp-group { padding: 8px 6px 2px; color: var(--text-muted); font-size: 10px; letter-spacing: 1px; text-transform: uppercase; }
  & .sp-option { display: grid; grid-template-columns: 14px minmax(0, 1fr) 70px 40px; align-items: center; gap: 8px; padding: 6px; font-size: 12px; cursor: pointer; }
  & .sp-option:hover { background: var(--bg-tertiary); }
  & .sp-option span { overflow-wrap: anywhere; }
  & .sp-num { text-align: right; font-variant-numeric: tabular-nums; color: var(--text-muted); }
  & .dd-all { display: flex; align-items: center; gap: 8px; }
  & .sp-sub { color: var(--text-muted); }
  & .sp-counted { margin-left: 6px; padding: 0 5px; border-radius: 3px; font-size: 10px; color: var(--accent-blue); background: rgba(65,124,223,.12); }
`;

/**
 * Single-choice server scope: all shards with one server each, or one server (and so its shard). Replicas of a shard hold
 * copies of the same parts and are never added up, so servers are not multi-select. Grouped by shard, with each server's
 * max active parts per partition.
 */
export function ServerPicker({ groups, all, counted, load, hint, onAll, onPick, compact }: {
  groups: StorageGroup[]; all: boolean; counted: PartFlowScope[]; load: Map<string, HostLoad> | null; hint: string;
  onAll: () => void; onPick: (instance: PartFlowScope) => void; compact?: boolean;
}) {
  const { open, setOpen, rootRef, triggerRef, searchRef, panelId, onKeyDown } = useDropdown();
  const [search, setSearch] = useState('');
  const choose = (pick: () => void) => { pick(); setOpen(false); };
  const servers = groups.reduce((n, group) => n + group.instances.length, 0);
  const selected = !all && counted.length === 1 ? instanceKey(counted[0]) : null;
  const countedKeys = new Set(counted.map(instanceKey));
  const top = Math.max(1, ...[...(load?.values() ?? [])].map(l => Math.max(l.maxParts, l.delay)));
  const matches = (instance: PartFlowScope) => instance.host.toLowerCase().includes(search.toLowerCase());
  const shown = groups.map(group => ({ group, instances: group.instances.filter(matches) })).filter(item => item.instances.length > 0);
  return <div className={`${dropdownStyle} ${compact ? compactDropdownStyle : ''} ${panel}`} ref={rootRef} onKeyDown={onKeyDown}>
    <div className="dd-dropdown">
      <button type="button" ref={triggerRef} className="dd-trigger" aria-expanded={open} aria-controls={panelId} title={hint} onClick={() => { setSearch(''); setOpen(!open); }}>
        <span className="sp-label">SERVERS</span>
        <span className="dd-summary">{all ? 'All shards' : counted[0]?.host ?? ''}</span><span aria-hidden="true">▾</span>
      </button>
      {open && <div id={panelId} className="dd-panel" role="dialog" aria-label="Servers">
        <input ref={searchRef} className="dd-search" type="search" aria-label="Search servers" placeholder="Search servers…" value={search} onChange={event => setSearch(event.target.value)} />
        <button type="button" className="dd-all" aria-pressed={all} onClick={() => choose(onAll)}>
          <input type="radio" readOnly checked={all} tabIndex={-1} aria-hidden="true" />
          <span>All shards <span className="sp-sub">{`· first replica of each shard (${groups.length} of ${servers} servers)`}</span></span>
        </button>
        <div className="dd-options" role="radiogroup" aria-label="Server">
          {shown.map(({ group, instances }) => <div key={group.key}>
            {groups.length > 1 && <div className="sp-group" title={group.evidence}>{group.label}</div>}
            {instances.map(instance => {
              const key = instanceKey(instance), l = load?.get(instance.host);
              return <label key={key} className="sp-option" title={l ? `${instance.host} · max ${countLabel(l.maxParts)} active parts per partition (partition_id ${l.partition}) · parts_to_delay_insert ${countLabel(l.delay)}` : instance.host}>
                <input type="radio" name={panelId} checked={selected === key} onChange={() => choose(() => onPick(instance))} />
                <span>{instance.host}{all && countedKeys.has(key) && <span className="sp-counted" title="Counted in All shards">counted</span>}</span>
                {l ? <LoadBar parts={l.maxParts} delay={l.delay} scale={top} width={70} /> : <span />}
                <span className="sp-num">{l ? countLabel(l.maxParts) : ''}</span>
              </label>;
            })}
          </div>)}
          {!shown.length && <div className="dd-empty">No matching servers</div>}
        </div>
      </div>}
    </div>
  </div>;
}
