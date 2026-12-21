import { useState } from 'react';
import { TruncatedHost } from '../common/TruncatedHost';
import { updateTimeTravelHostSelection } from './time-travel-host-selection';
import { segmentsStyle } from '../common/segments.styles';
import { dropdownStyle } from '../common/dropdown.styles';
import { useDropdown } from '../common/useDropdown';
import { serverSelectorStyle } from './TimeTravelServerSelector.styles';

interface Props {
  hosts: readonly string[];
  selectedHosts: readonly string[];
  onChange: (hosts: string[]) => void;
  /** Keep constrained layouts compact regardless of cluster size. */
  display?: 'auto' | 'dropdown';
}

export function TimeTravelServerSelector({ hosts, selectedHosts, onChange, display = 'auto' }: Props) {
  const { open, setOpen, rootRef, triggerRef, searchRef, panelId, onKeyDown } = useDropdown();
  const [search, setSearch] = useState('');
  const allSelected = selectedHosts.length === 0 || hosts.every(host => selectedHosts.includes(host));

  const toggleHost = (host: string) => {
    const current = allSelected ? hosts : selectedHosts;
    const next = updateTimeTravelHostSelection(current, host, true);
    if (next.length > 0) onChange(next.length === hosts.length ? [] : next);
  };

  return (
    <div className={`tt-server-selector ${dropdownStyle} ${serverSelectorStyle}`} ref={rootRef} role="group" aria-label="Servers"
      onKeyDown={onKeyDown}>
      {display === 'auto' && hosts.length <= 1 ? (
        <div className={`tt-segments tt-server-tabs ${segmentsStyle}`}>
          <button type="button"
            aria-pressed={allSelected} onClick={() => onChange([])}>All servers</button>
          {hosts.map(host => (
            <button type="button" key={host} aria-label={host}
              aria-pressed={selectedHosts.includes(host)} onClick={event => onChange(updateTimeTravelHostSelection(
                selectedHosts, host, event.shiftKey || event.ctrlKey || event.metaKey,
              ))}
              title={`Select ${host}. Shift, Ctrl, or Command-click to select multiple servers.`}>
              <TruncatedHost name={host} maxLen={10} />
            </button>
          ))}
        </div>
      ) : (
        <div className="dd-dropdown">
          <button type="button" ref={triggerRef} className="dd-trigger"
            aria-label={!allSelected && selectedHosts.length === 1 ? selectedHosts[0] : undefined}
            aria-expanded={open} aria-controls={panelId}
            onClick={() => { setSearch(''); setOpen(!open); }}>
            <span className="dd-summary" title={selectedHosts.length === 1 ? selectedHosts[0] : undefined}>
              {allSelected ? 'All servers' : selectedHosts.length === 1
                ? <TruncatedHost name={selectedHosts[0]} maxLen={18} />
                : `${selectedHosts.length} servers`}
            </span>
            <span aria-hidden="true">▾</span>
          </button>
          {open && (
            <div id={panelId} className="dd-panel">
              <input ref={searchRef} className="dd-search" type="search" aria-label="Search servers"
                placeholder="Search servers…" value={search} onChange={event => setSearch(event.target.value)} />
              <button type="button" className="dd-all" onClick={() => onChange([])}
                aria-pressed={allSelected}>All servers ({hosts.length})</button>
              <div className="dd-options">
                {hosts.filter(host => host.toLowerCase().includes(search.toLowerCase())).map(host => (
                  <div key={host} className="dd-option">
                    <label title={selectedHosts.length === 1 && selectedHosts[0] === host ? 'At least one server must be selected' : host}>
                      <input type="checkbox" checked={allSelected || selectedHosts.includes(host)}
                        disabled={selectedHosts.length === 1 && selectedHosts[0] === host}
                        onChange={() => toggleHost(host)} />
                      <span>{host}</span>
                    </label>
                    <button type="button" className="dd-only" aria-label={`Select only ${host}`}
                      onClick={() => onChange([host])}>Only</button>
                  </div>
                ))}
                {!hosts.some(host => host.toLowerCase().includes(search.toLowerCase())) && (
                  <div className="dd-empty">No matching servers</div>
                )}
              </div>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
